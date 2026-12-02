package woof

import (
	"fmt"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/marcopolo/simnet"
	"github.com/stretchr/testify/require"
)

func randomGraph(rng *rand.Rand, n, d int) [][2]int {
	var pairs [][2]int
	for a := range n {
		for b := a + 1; b < n; b++ {
			pairs = append(pairs, [2]int{a, b})
		}
	}
	rng.Shuffle(len(pairs), func(i, j int) { pairs[i], pairs[j] = pairs[j], pairs[i] })
	deg := make([]int, n)
	var edges [][2]int
	for _, e := range pairs {
		if deg[e[0]] < d && deg[e[1]] < d {
			edges = append(edges, e)
			deg[e[0]]++
			deg[e[1]]++
		}
	}
	return edges
}

// Share of nodes in each region in percent, and one-way latency between regions in ms.
// Copied from pollinate/sim_test.go: us-east, us-west, europe, tokyo, singapore, sydney.
var (
	regionNames   = [6]string{"us-east", "us-west", "europe", "tokyo", "singapore", "sydney"}
	regionShare   = [6]int{25, 10, 35, 12, 10, 8}
	regionLatency = [6][6]time.Duration{
		{5, 33, 40, 75, 110, 100},
		{33, 5, 70, 50, 85, 70},
		{40, 70, 5, 115, 80, 140},
		{75, 50, 115, 5, 35, 55},
		{110, 85, 80, 35, 5, 45},
		{100, 70, 140, 55, 45, 5},
	}
)

func assignRegions(n int, rng *rand.Rand) []int {
	regions := make([]int, 0, n)
	for r, share := range regionShare {
		for range n * share / 100 {
			regions = append(regions, r)
		}
	}
	for len(regions) < n {
		regions = append(regions, 2)
	}
	rng.Shuffle(len(regions), func(i, j int) { regions[i], regions[j] = regions[j], regions[i] })
	return regions
}

func envInt(t *testing.T, name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	require.NoError(t, err, name)
	return n
}

func envDur(t *testing.T, name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	require.NoError(t, err, name)
	return d
}

type e2eParams struct {
	nodes, degree int
	slots, warmup int
	// committees is MAX_COMMITTEES_PER_SLOT_PQ, aggregators is AGGREGATORS_PER_COMMITTEE.
	committees, aggregators int
	proofSize, headerSize   int
	superPct                int
	homeUp, homeDown        int // Mbit/s. Supernodes have 1024/1024.
	seed                    uint64
	hdrDelay, proofDelay    time.Duration
	pubJitter               time.Duration
	wall                    time.Duration
	cfg                     Config
}

type simAggregate struct {
	ta    *testAggregate
	owner int
	pubAt time.Time
}

// slotTraffic counts messages and bytes of one node by slot of the aggregate, direction (1 is sent) and kind.
type slotTraffic [][2][NumKinds]struct{ msgs, bytes atomic.Int64 }

func (st slotTraffic) add(slot uint64, sent bool, kind Kind, size int) {
	if slot >= uint64(len(st)) {
		return
	}
	d := 0
	if sent {
		d = 1
	}
	c := &st[slot][d][kind]
	c.msgs.Add(1)
	c.bytes.Add(int64(size))
}

func (st slotTraffic) get(slot, dir int) (t [NumKinds]Traffic) {
	for k := range t {
		c := &st[slot][dir][k]
		t[k] = Traffic{Msgs: c.msgs.Load(), Bytes: c.bytes.Load()}
	}
	return t
}

func trafficBytes(t [NumKinds]Traffic) int64 {
	var n int64
	for _, x := range t {
		n += x.Bytes
	}
	return n
}

func addTraffic(dst *[NumKinds]Traffic, t [NumKinds]Traffic) {
	for k := range t {
		dst[k].Msgs += t[k].Msgs
		dst[k].Bytes += t[k].Bytes
	}
}

// slotResult holds the results of one slot. sent and recv count messages about the aggregates of the slot.
// window holds the other counters between two slot starts.
type slotResult struct {
	aggregates, pairs, held int
	delays                  []time.Duration
	last                    time.Duration
	nodeLast                [2][]time.Duration // Indexed by class: 0 home, 1 super.
	nodeSent, nodeRecv      [2][]int64
	worst                   int
	sent, recv              [NumKinds]Traffic
	window                  Stats
	minBytes                int64
	headerSize              int
}

func (r slotResult) dupChunks() int64 {
	return r.recv[KindChunk].Msgs + r.recv[KindHeaderChunk].Msgs - int64(r.held)*TotalProofChunks
}

func (r slotResult) dupHeaders() int64 {
	return r.recv[KindHeaderChunk].Msgs - int64(r.held)
}

func addStats(dst *Stats, a, b Stats, sign int64) {
	for k := range NumKinds {
		dst.Sent[k].Msgs += sign * (a.Sent[k].Msgs - b.Sent[k].Msgs)
		dst.Sent[k].Bytes += sign * (a.Sent[k].Bytes - b.Sent[k].Bytes)
		dst.Received[k].Msgs += sign * (a.Received[k].Msgs - b.Received[k].Msgs)
		dst.Received[k].Bytes += sign * (a.Received[k].Bytes - b.Received[k].Bytes)
	}
	d := func(x, y int64) int64 { return sign * (x - y) }
	dst.HeaderBytesSent += d(a.HeaderBytesSent, b.HeaderBytesSent)
	dst.HeaderBytesReceived += d(a.HeaderBytesReceived, b.HeaderBytesReceived)
	dst.ChunksReceived += d(a.ChunksReceived, b.ChunksReceived)
	dst.DuplicateChunks += d(a.DuplicateChunks, b.DuplicateChunks)
	dst.DuplicateChunkBytes += d(a.DuplicateChunkBytes, b.DuplicateChunkBytes)
	dst.DuplicateHeaders += d(a.DuplicateHeaders, b.DuplicateHeaders)
	dst.HeaderChecks += d(a.HeaderChecks, b.HeaderChecks)
	dst.Pushed += d(a.Pushed, b.Pushed)
	dst.Served += d(a.Served, b.Served)
	dst.RequestsIgnored += d(a.RequestsIgnored, b.RequestsIgnored)
	dst.RequestsSent += d(a.RequestsSent, b.RequestsSent)
	dst.RequestExpiries += d(a.RequestExpiries, b.RequestExpiries)
	dst.AnnouncesToComplete += d(a.AnnouncesToComplete, b.AnnouncesToComplete)
	dst.Completed += d(a.Completed, b.Completed)
	dst.Invalid += d(a.Invalid, b.Invalid)
	for r := range NumReasons {
		dst.Rejects[r] += d(a.Rejects[r], b.Rejects[r])
		dst.Ignores[r] += d(a.Ignores[r], b.Ignores[r])
	}
}

func sum(a [NumReasons]int64) int64 {
	var n int64
	for _, x := range a {
		n += x
	}
	return n
}

func quantile[T int64 | time.Duration](xs []T, q float64) T {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	return s[int(q*float64(len(s)-1)+0.5)]
}

func mb(b int64) string {
	return fmt.Sprintf("%.2fMB", float64(b)/1e6)
}

func ms(d time.Duration) string {
	return fmt.Sprintf("%dms", d.Milliseconds())
}

func runE2E(t *testing.T, ep e2eParams) {
	var expired atomic.Bool
	wall := time.AfterFunc(ep.wall, func() { expired.Store(true) })
	defer wall.Stop()
	start := time.Now()
	t.Logf("nodes=%d degree=%d slots=%d (warm-up %d) committees=%d aggregators=%d proof=%dB header=%dB super=%d%% home=%d/%d Mbit/s super=1024/1024 Mbit/s",
		ep.nodes, ep.degree, ep.slots, ep.warmup, ep.committees, ep.aggregators, ep.proofSize, ep.headerSize, ep.superPct, ep.homeUp, ep.homeDown)
	t.Logf("seed=%d headerCheck=%s proofCheck=%s publishJitter=%s pushPeers=%d pushPhase=%s announce=%s maxReq=%d serveLimit=%d reqDelay=%s reqTimeout=%s+%s/B",
		ep.seed, ep.hdrDelay, ep.proofDelay, ep.pubJitter, ep.cfg.PushPeers, ep.cfg.PushPhase, ep.cfg.AnnounceInterval,
		ep.cfg.MaxRequestsPerPeer, ep.cfg.ServeLimit, ep.cfg.RequestDelay, ep.cfg.RequestTimeout, ep.cfg.RequestTimeoutPerByte)

	synctest.Test(t, func(t *testing.T) {
		rng := rand.New(rand.NewPCG(ep.seed, 2))
		regions := assignRegions(ep.nodes, rng)
		super := make([]bool, ep.nodes)
		for _, i := range rng.Perm(ep.nodes)[:ep.nodes*ep.superPct/100] {
			super[i] = true
		}
		class := func(i int) int {
			if super[i] {
				return 1
			}
			return 0
		}
		links := func(i int) simnet.NodeBiDiLinkSettings {
			up, down := ep.homeUp, ep.homeDown
			if super[i] {
				up, down = 1024, 1024
			}
			return simnet.NodeBiDiLinkSettings{
				Uplink:   simnet.LinkSettings{BitsPerSecond: up * simnet.Mibps},
				Downlink: simnet.LinkSettings{BitsPerSecond: down * simnet.Mibps},
			}
		}
		latency := func(a, b int) time.Duration { return regionLatency[regions[a]][regions[b]] * time.Millisecond }
		tn := newTestNet(t, ep.nodes, links, latency)

		cfg := ep.cfg
		cfg.GenesisTime = time.Now().Add(3 * time.Second)
		slotDur := cfg.SlotDuration
		due := func(s int) time.Time { return cfg.GenesisTime.Add(time.Duration(s)*slotDur + slotDur*2/3) }
		world := newTestWorld()
		slots := make([][]simAggregate, ep.slots)
		want := make([]int, ep.nodes)
		for s := range ep.slots {
			perm := rng.Perm(ep.nodes)
			for j := range ep.committees * ep.aggregators {
				ta := world.add(newTestAggregate(uint64(s), uint64(s*100_000+j), ep.proofSize, ep.headerSize, 0))
				owner := perm[j%ep.nodes]
				var jit time.Duration
				if ep.pubJitter > 0 {
					jit = time.Duration(rng.Int64N(int64(ep.pubJitter)))
				}
				slots[s] = append(slots[s], simAggregate{ta: ta, owner: owner, pubAt: due(s).Add(jit)})
				for i := range want {
					if i != owner {
						want[i]++
					}
				}
			}
		}
		traffic := make([]slotTraffic, ep.nodes)
		for i := range ep.nodes {
			app := newTestApp(world, want[i])
			app.hdrDelay, app.proofDelay = ep.hdrDelay, ep.proofDelay
			tr := make(slotTraffic, ep.slots)
			traffic[i] = tr
			ncfg := cfg
			ncfg.OnMessage = func(sent bool, _ peer.ID, id AggregateID, kind Kind, size int) { tr.add(id.Slot, sent, kind, size) }
			tn.startWoof(i, ncfg, app)
		}
		tn.connect(randomGraph(rng, ep.nodes, min(ep.degree, ep.nodes-1)))
		require.True(t, time.Now().Before(cfg.GenesisTime), "connect took too long")
		for _, sa := range slots {
			for _, a := range sa {
				time.AfterFunc(time.Until(a.pubAt), func() { tn.nodes[a.owner].publish(t, a.ta) })
			}
		}

		snap := func() []Stats {
			out := make([]Stats, ep.nodes)
			for i, nd := range tn.nodes {
				out[i] = nd.node.Stats()
			}
			return out
		}
		snaps := [][]Stats{}
		for s := 0; s <= ep.slots && !expired.Load(); s++ {
			end := cfg.GenesisTime.Add(time.Duration(s) * slotDur)
			for time.Now().Before(end) && !expired.Load() {
				time.Sleep(min(time.Second, time.Until(end)))
			}
			if s == ep.slots {
				limit := end.Add(slotDur)
				for _, nd := range tn.nodes {
				wait:
					for !expired.Load() && time.Now().Before(limit) {
						select {
						case <-nd.app.done:
							break wait
						case <-time.After(time.Second):
						}
					}
				}
			}
			snaps = append(snaps, snap())
		}

		var results []slotResult
		for s := range len(snaps) - 1 {
			r := slotResult{aggregates: len(slots[s]), worst: -1, headerSize: ep.headerSize}
			worstLast := time.Duration(-1)
			held := make([]int, ep.nodes)
			for i, nd := range tn.nodes {
				var last time.Duration
				complete := true
				for _, a := range slots[s] {
					if a.owner == i {
						continue
					}
					r.pairs++
					at, ok := nd.app.heldAt(a.ta.id)
					if !ok {
						complete = false
						continue
					}
					held[i]++
					r.delays = append(r.delays, at.Sub(a.pubAt))
					last = max(last, at.Sub(due(s)))
				}
				r.held += held[i]
				if !complete {
					last = time.Hour
				}
				addStats(&r.window, snaps[s+1][i], snaps[s][i], 1)
				sent, recv := traffic[i].get(s, 1), traffic[i].get(s, 0)
				addTraffic(&r.sent, sent)
				addTraffic(&r.recv, recv)
				c := class(i)
				r.nodeLast[c] = append(r.nodeLast[c], last)
				r.nodeSent[c] = append(r.nodeSent[c], trafficBytes(sent))
				r.nodeRecv[c] = append(r.nodeRecv[c], trafficBytes(recv))
				r.last = max(r.last, last)
				if last > worstLast {
					worstLast, r.worst = last, i
				}
			}
			r.minBytes = int64(len(slots[s])) * int64(ep.nodes-1) * int64(ep.proofSize+ep.headerSize)
			results = append(results, r)
			tag := ""
			if s < ep.warmup {
				tag = " (warm-up)"
			}
			t.Logf("slot %d%s:", s, tag)
			logResult(t, r)
			w := r.worst
			var wd Stats
			addStats(&wd, snaps[s+1][w], snaps[s][w], 1)
			wr := traffic[w].get(s, 0)
			t.Logf("  worst node #%d %s %s: holds all at %s, sent=%s recv=%s, duplicate chunks=%d headers=%d, expiries in window=%d",
				w, []string{"home", "super"}[class(w)], regionNames[regions[w]], ms(worstLast),
				mb(trafficBytes(traffic[w].get(s, 1))), mb(trafficBytes(wr)),
				wr[KindChunk].Msgs+wr[KindHeaderChunk].Msgs-int64(held[w])*TotalProofChunks,
				wr[KindHeaderChunk].Msgs-int64(held[w]), wd.RequestExpiries)
		}
		if len(results) > ep.warmup {
			h := slotResult{headerSize: ep.headerSize}
			for _, r := range results[ep.warmup:] {
				h.aggregates += r.aggregates
				h.pairs += r.pairs
				h.held += r.held
				h.delays = append(h.delays, r.delays...)
				h.last = max(h.last, r.last)
				for c := range 2 {
					h.nodeLast[c] = append(h.nodeLast[c], r.nodeLast[c]...)
					h.nodeSent[c] = append(h.nodeSent[c], r.nodeSent[c]...)
					h.nodeRecv[c] = append(h.nodeRecv[c], r.nodeRecv[c]...)
				}
				addTraffic(&h.sent, r.sent)
				addTraffic(&h.recv, r.recv)
				addStats(&h.window, r.window, Stats{}, 1)
				h.minBytes += r.minBytes
			}
			t.Logf("HEADLINE slots %d..%d (node values are per node and slot):", ep.warmup, len(results)-1)
			logResult(t, h)
		}
		var missing int
		for _, r := range results {
			missing += r.pairs - r.held
		}
		if len(results) < ep.slots || missing > 0 {
			t.Errorf("%d (node, aggregate) pairs not held, %d of %d slots measured (wall limit hit: %t)",
				missing, len(results), ep.slots, expired.Load())
		}
		for _, nd := range tn.nodes {
			if n := sum(nd.node.Stats().Rejects); n > 0 {
				t.Errorf("node %d rejected %d messages: %v", nd.i, n, nd.node.Stats().Rejects)
			}
		}
	})
	t.Logf("wall time %s", time.Since(start).Round(time.Millisecond))
}

func logResult(t *testing.T, r slotResult) {
	t.Helper()
	s := r.window
	cls := func(name string, xs [2][]time.Duration) string {
		var b strings.Builder
		for c, n := range []string{"home", "super"} {
			fmt.Fprintf(&b, " %s med=%s max=%s (%d)", n, ms(quantile(xs[c], 0.5)), ms(quantile(xs[c], 1)), len(xs[c]))
		}
		return name + b.String()
	}
	bcls := func(name string, xs [2][]int64) string {
		var b strings.Builder
		for c, n := range []string{"home", "super"} {
			fmt.Fprintf(&b, " %s med=%s max=%s", n, mb(quantile(xs[c], 0.5)), mb(quantile(xs[c], 1)))
		}
		return name + b.String()
	}
	total := trafficBytes(r.sent)
	headerBytes := r.sent[KindHeaderChunk].Msgs * int64(r.headerSize)
	chunkBytes := r.sent[KindChunk].Bytes + r.sent[KindHeaderChunk].Bytes - headerBytes
	t.Logf("  %d aggregates, %d/%d (node, aggregate) pairs held; last node holds all %s after due time",
		r.aggregates, r.held, r.pairs, ms(r.last))
	t.Logf("  delay from publish per (node, aggregate): p50=%s p99=%s max=%s",
		ms(quantile(r.delays, 0.5)), ms(quantile(r.delays, 0.99)), ms(quantile(r.delays, 1)))
	t.Logf("  %s", cls("node holds all, from due time:", r.nodeLast))
	t.Logf("  %s", bcls("sent per node:", r.nodeSent))
	t.Logf("  %s", bcls("recv per node:", r.nodeRecv))
	t.Logf("  sent total=%s chunk=%s header=%s metadata=%s; minimum=%s (each node gets each proof and header once); total/minimum=%.2f",
		mb(total), mb(chunkBytes), mb(headerBytes), mb(r.sent[KindMetadata].Bytes), mb(r.minBytes), float64(total)/float64(max(r.minBytes, 1)))
	t.Logf("  msgs sent metadata=%d chunk=%d header+chunk=%d; duplicate chunks=%d (%.1f%% of needed) duplicate headers=%d",
		r.sent[KindMetadata].Msgs, r.sent[KindChunk].Msgs, r.sent[KindHeaderChunk].Msgs, r.dupChunks(),
		100*float64(r.dupChunks())/float64(max(int64(r.held)*TotalProofChunks, 1)), r.dupHeaders())
	t.Logf("  in slot window: pushed=%d served=%d requests=%d expiries=%d ignored requests=%d announces to complete peers=%d header checks=%d rejects=%d ignores=%d",
		s.Pushed, s.Served, s.RequestsSent, s.RequestExpiries, s.RequestsIgnored, s.AnnouncesToComplete, s.HeaderChecks,
		sum(s.Rejects), sum(s.Ignores))
}

func e2eGC(t *testing.T) {
	// The nodes hold GBs of chunks in the tracking window. A low GOGC keeps the garbage on top of it small.
	old := debug.SetGCPercent(envInt(t, "WOOF_GOGC", 10))
	t.Cleanup(func() { debug.SetGCPercent(old) })
}

func TestE2ESmall(t *testing.T) {
	e2eGC(t)
	cfg := DefaultConfig()
	runE2E(t, e2eParams{
		nodes: 16, degree: 6, slots: 3, warmup: 2, committees: 2, aggregators: 2,
		proofSize: 64 * 1024, headerSize: headerSize, superPct: 20, homeUp: 25, homeDown: 50,
		seed: 1, hdrDelay: time.Millisecond, proofDelay: 5 * time.Millisecond, pubJitter: 200 * time.Millisecond,
		wall: 5 * time.Minute, cfg: cfg,
	})
}
