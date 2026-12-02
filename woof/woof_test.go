package woof

import (
	"bytes"
	"crypto/sha256"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
	"github.com/sukunrt/go-waggle/pb"
)

func eqRejects(t *testing.T, want map[Reason]int64, got [NumReasons]int64, name string) {
	t.Helper()
	for r := range NumReasons {
		require.Equal(t, want[r], got[r], "%s %s", name, r)
	}
}

// TestFullDelivery: every node gets every aggregate, the header goes to a peer at most once, and sending stops at the end.
func TestFullDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 12
		genesis := time.Now()
		world := newTestWorld()
		var aggs []*testAggregate
		for k := range 4 {
			aggs = append(aggs, world.add(newTestAggregate(0, uint64(100+k), 100_000+k, headerSize, 0)))
		}
		owner := func(k int) int { return 3 * k }
		latency := func(a, b int) time.Duration { return time.Duration(5+(a*b+a+b)%30) * time.Millisecond }
		tn := newTestNet(t, n, uniformLinks(50), latency)

		type hkey struct {
			from, to peer.ID
			id       AggregateID
		}
		var mu sync.Mutex
		headers := map[hkey]int{}
		for i := range n {
			cfg := testConfig(genesis)
			me := tn.nodes[i].id
			cfg.OnMessage = func(sent bool, p peer.ID, id AggregateID, kind Kind, _ int) {
				if sent && kind == KindHeaderChunk {
					mu.Lock()
					headers[hkey{me, p, id}]++
					mu.Unlock()
				}
			}
			want := 0
			for k := range aggs {
				if owner(k) != i {
					want++
				}
			}
			app := newTestApp(world, want)
			app.hdrDelay, app.proofDelay = time.Millisecond, 5*time.Millisecond
			tn.startWoof(i, cfg, app)
		}
		tn.connect(randomGraph(rand.New(rand.NewPCG(3, 3)), n, 4))
		for k, ta := range aggs {
			tn.nodes[owner(k)].publish(t, ta)
		}
		for _, nd := range tn.nodes {
			waitDone(t, nd.app, 10*time.Second)
		}
		time.Sleep(100 * time.Millisecond)

		var total Stats
		for i, nd := range tn.nodes {
			st := nd.node.Stats()
			addStats(&total, st, Stats{}, 1)
			require.Zero(t, sum(st.Rejects), "node %d", i)
			require.Zero(t, st.Invalid, "node %d", i)
			for k, ta := range aggs {
				if owner(k) == i {
					continue
				}
				valid, ok := nd.app.verdictOf(ta.id)
				require.True(t, ok && valid, "node %d aggregate %d", i, k)
			}
		}
		mu.Lock()
		require.NotEmpty(t, headers)
		for k, c := range headers {
			require.Equal(t, 1, c, "header sent %d times from %s to %s", c, k.from, k.to)
		}
		mu.Unlock()
		t.Logf("chunks received=%d duplicates=%d headers sent=%d duplicate headers=%d pushed=%d served=%d requests=%d",
			total.ChunksReceived, total.DuplicateChunks, total.Sent[KindHeaderChunk].Msgs, total.DuplicateHeaders,
			total.Pushed, total.Served, total.RequestsSent)
		require.EqualValues(t, (n-1)*len(aggs)*TotalProofChunks, total.ChunksReceived-total.DuplicateChunks)

		time.Sleep(time.Second)
		before := make([]Stats, n)
		for i, nd := range tn.nodes {
			before[i] = nd.node.Stats()
		}
		time.Sleep(2 * time.Second)
		for i, nd := range tn.nodes {
			require.Equal(t, before[i].Sent, nd.node.Stats().Sent, "node %d", i)
		}
	})
}

// TestRequestExpiry: a peer announces every chunk and serves none. The node gets the chunks from another peer.
func TestRequestExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		world := newTestWorld()
		ta := world.add(newTestAggregate(0, 7, 64*1024, headerSize, 0))
		tn := newSmallNet(t, 3)
		cfg := testConfig(genesis)
		node := tn.startWoof(0, cfg, newTestApp(world, 1))
		liar := tn.startRaw(1)
		hcfg := cfg
		hcfg.PushPeers = 0
		honest := tn.startWoof(2, hcfg, newTestApp(world, 0))
		tn.connect([][2]int{{0, 1}, {0, 2}})

		liar.send(t, node, metaMsg(ta.id, allChunks, 0))
		time.Sleep(20 * time.Millisecond)
		start := time.Now()
		honest.publish(t, ta)
		waitDone(t, node.app, 10*time.Second)
		require.Greater(t, time.Since(start), cfg.RequestTimeout)

		st := node.node.Stats()
		require.Positive(t, st.RequestExpiries)
		require.Zero(t, sum(st.Rejects))
		mds := rawMetadata(t, liar, ta.id)
		require.NotEmpty(t, mds)
		require.Zero(t, mds[0].Have, "the first request has an empty have")
		require.NotZero(t, mds[0].Request)
		var asked uint64
		for _, md := range mds {
			require.LessOrEqual(t, ones(md.Request), cfg.MaxRequestsPerPeer)
			require.Zero(t, asked&md.Request, "the node asked the liar for a chunk twice")
			asked |= md.Request
		}
		require.GreaterOrEqual(t, int64(ones(asked)), st.RequestExpiries)

		hs := honest.node.Stats()
		require.Zero(t, hs.Pushed)
		require.EqualValues(t, TotalProofChunks, hs.Served)
		require.EqualValues(t, 1, hs.Sent[KindHeaderChunk].Msgs)
		require.Zero(t, st.DuplicateChunks)
	})
}

// TestLateJoiner: a node that connects after the others hold the aggregates gets them inside the tracking window.
func TestLateJoiner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		world := newTestWorld()
		x := world.add(newTestAggregate(0, 1, 50_000, headerSize, 0))
		y := world.add(newTestAggregate(0, 2, 70_000, headerSize, 0))
		tn := newSmallNet(t, 5)
		cfg := testConfig(genesis)
		wants := []int{1, 1, 2, 2}
		for i, w := range wants {
			tn.startWoof(i, cfg, newTestApp(world, w))
		}
		tn.connect([][2]int{{0, 1}, {1, 2}, {2, 3}, {3, 0}, {0, 2}})
		tn.nodes[0].publish(t, x)
		tn.nodes[1].publish(t, y)
		for _, nd := range tn.nodes[:4] {
			waitDone(t, nd.app, 5*time.Second)
		}
		time.Sleep(2 * time.Second)

		late := tn.startWoof(4, cfg, newTestApp(world, 2))
		tn.connect([][2]int{{4, 2}, {4, 3}})
		waitDone(t, late.app, 5*time.Second)
		time.Sleep(100 * time.Millisecond)
		st := late.node.Stats()
		require.Positive(t, st.RequestsSent)
		require.Zero(t, st.Pushed)
		require.Zero(t, sum(st.Rejects))
		require.LessOrEqual(t, st.Received[KindHeaderChunk].Msgs, int64(2*2), "at most one header per peer and aggregate")
		for _, id := range []AggregateID{x.id, y.id} {
			valid, ok := late.app.verdictOf(id)
			require.True(t, ok && valid)
		}
		require.Less(t, time.Since(genesis), late.node.windowEnd(0).Sub(genesis))
	})
}

// TestEquivocation: the aggregator signed two headers for one slot. A node keeps the first valid one and ignores the other.
func TestEquivocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		world := newTestWorld()
		x := world.add(newTestAggregate(0, 9, 64*1024, headerSize, 1))
		y := world.add(newTestAggregate(0, 9, 64*1024, headerSize, 2))
		require.NotEqual(t, x.id, y.id)
		tn := newSmallNet(t, 3)
		cfg := testConfig(genesis)
		var mu sync.Mutex
		sentIDs := map[AggregateID]int{}
		ncfg := cfg
		ncfg.OnMessage = func(sent bool, _ peer.ID, id AggregateID, _ Kind, _ int) {
			if sent {
				mu.Lock()
				sentIDs[id]++
				mu.Unlock()
			}
		}
		a := tn.startWoof(0, cfg, newTestApp(world, 0))
		b := tn.startWoof(1, cfg, newTestApp(world, 0))
		n := tn.startWoof(2, ncfg, newTestApp(world, 1))
		tn.connect([][2]int{{0, 2}, {1, 2}, {0, 1}})
		a.publish(t, x)
		b.publish(t, y)
		waitDone(t, n.app, 5*time.Second)
		time.Sleep(time.Second)

		_, gotX := n.app.heldAt(x.id)
		_, gotY := n.app.heldAt(y.id)
		require.NotEqual(t, gotX, gotY, "the node holds exactly one of them")
		other := y.id
		if gotY {
			other = x.id
		}
		st := n.node.Stats()
		require.Zero(t, sum(st.Rejects))
		require.Positive(t, st.Ignores[ReasonOtherHeader])
		require.Equal(t, 1, st.Tracked)
		mu.Lock()
		require.Zero(t, sentIDs[other], "the node sent nothing about the other aggregate")
		mu.Unlock()
		for _, nd := range []*testNode{a, b} {
			require.Zero(t, sum(nd.node.Stats().Rejects))
			require.Positive(t, nd.node.Stats().Ignores[ReasonOtherHeader])
		}
	})
}

// TestInvalidMessages: each validation rule drops a bad message and counts the reject or ignore.
func TestInvalidMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		world := newTestWorld()
		x := world.add(newTestAggregate(0, 7, 64*1024, headerSize, 0))
		z := world.add(newTestAggregate(0, 11, 64*1024, headerSize, 0))
		future := world.add(newTestAggregate(5, 12, 1000, headerSize, 0))
		ineligible := newTestAggregate(0, 999, 1000, headerSize, 0)
		tn := newSmallNet(t, 2)
		node := tn.startWoof(0, testConfig(genesis), newTestApp(world, 1))
		raw := tn.startRaw(1)
		tn.connect([][2]int{{0, 1}})
		pcs, root := ProofChunks(x.proof)
		zpcs, _ := ProofChunks(z.proof)
		got, ok := checkHeader(x.id, x.header)
		require.True(t, ok)
		require.Equal(t, root, got)

		step := func(msg *pb.ObjectPieces) {
			raw.send(t, node, msg)
			time.Sleep(30 * time.Millisecond)
		}
		corrupt := pcs[3]
		corrupt.InclusionProof[0][0] ^= 1
		step(chunkMsg(x.id, corrupt, x.header))
		var have uint64
		var hdr []byte
		inspect(node.node, func() { have, hdr = node.node.aggs[x.id].have, node.node.aggs[x.id].header })
		require.Zero(t, have, "the header did not arrive with a valid chunk")
		require.Nil(t, hdr)
		step(chunkMsg(x.id, pcs[4], nil))
		step(chunkMsg(x.id, pcs[5], x.header))
		require.EqualValues(t, 1, node.node.Stats().HeaderChecks, "the verified header is not checked again")
		step(chunkMsg(x.id, pcs[5], nil))
		alias := pcs[6]
		alias.Index += TotalProofChunks
		step(chunkMsg(x.id, alias, nil))
		bad := pcs[7]
		bad.Chunk = append([]byte{0}, bad.Chunk[1:]...)
		step(chunkMsg(x.id, bad, nil))
		step(metaMsg(x.id, 1<<5|1<<8, 0))
		step(metaMsg(x.id, 1<<5, 0))
		step(metaMsg(x.id, 1<<5|1<<8|1<<9, 1<<8))
		step(metaMsg(x.id, 1<<5|1<<8|1<<9, 1<<10|1<<5))
		// Chunk 4 came without the header and was ignored, so a request for it is valid.
		step(metaMsg(x.id, 1<<5|1<<8|1<<9, 1<<4))

		badSig := bytes.Clone(z.header)
		badSig[len(badSig)-1] ^= 1
		step(chunkMsg(z.id, zpcs[0], badSig))
		wrongRoot := z.id
		wrongRoot.HeaderRoot = sha256.Sum256([]byte("other"))
		step(chunkMsg(wrongRoot, zpcs[1], z.header))
		step(chunkMsg(ineligible.id, ProofChunk{}, ineligible.header))
		step(metaMsg(future.id, allChunks, 0))

		oid := x.id.Marshal()
		step(&pb.ObjectPieces{ObjectID: oid[:47], PiecesMetadata: ProofChunkMetadata{}.Marshal()})
		step(&pb.ObjectPieces{ObjectID: oid, PiecesMetadata: []byte{}})
		step(&pb.ObjectPieces{ObjectID: oid, PiecesMetadata: make([]byte, 15)})
		step(&pb.ObjectPieces{ObjectID: oid, Pieces: []byte{1, 2, 3}})
		step(&pb.ObjectPieces{ObjectID: oid, Pieces: make([]byte, MaxMessageSize)})
		time.Sleep(200 * time.Millisecond)

		st := node.node.Stats()
		eqRejects(t, map[Reason]int64{
			ReasonInclusionProof: 2, ReasonRepeat: 1, ReasonIndex: 1, ReasonHave: 1, ReasonRequest: 2,
			ReasonHeader: 2, ReasonID: 1, ReasonMalformed: 5,
		}, st.Rejects, "reject")
		eqRejects(t, map[Reason]int64{ReasonNoHeader: 1, ReasonSlot: 1}, st.Ignores, "ignore")
		require.EqualValues(t, sum(st.Rejects), node.node.RejectsByPeer()[raw.id])
		mds := rawMetadata(t, raw, x.id)
		require.NotEmpty(t, mds)
		require.Equal(t, uint64(1<<5), mds[len(mds)-1].Have)
	})
}

// TestInvalidProof: the final check fails. Nodes do not reject peers for it, and they still serve the chunks.
func TestInvalidProof(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		world := newTestWorld()
		x := world.add(newTestAggregate(0, 3, 64*1024, headerSize, 0))
		x.invalid = true
		tn := newSmallNet(t, 3)
		cfg := testConfig(genesis)
		a := tn.startWoof(0, cfg, newTestApp(world, 0))
		b := tn.startWoof(1, cfg, newTestApp(world, 1))
		c := tn.startWoof(2, cfg, newTestApp(world, 1))
		tn.connect([][2]int{{0, 1}, {1, 2}})
		a.publish(t, x)
		waitDone(t, b.app, 5*time.Second)
		waitDone(t, c.app, 5*time.Second)
		time.Sleep(100 * time.Millisecond)
		for _, nd := range []*testNode{b, c} {
			valid, ok := nd.app.verdictOf(x.id)
			require.True(t, ok)
			require.False(t, valid)
			st := nd.node.Stats()
			require.EqualValues(t, 1, st.Invalid)
			require.Zero(t, sum(st.Rejects))
			var invalid bool
			inspect(nd.node, func() { invalid = nd.node.aggs[x.id].invalid })
			require.True(t, invalid)
		}
		require.Zero(t, sum(a.node.Stats().Rejects))
	})
}

// TestNonCanonicalChunks: the chunks verify against the signed root, but the split differs from compute_proof_chunks.
func TestNonCanonicalChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		world := newTestWorld()
		proof := fill([32]byte{7}, 130)
		chunks := ComputeProofChunks(proof)
		chunks[0], chunks[1] = proof[:2], proof[2:6]
		tree := buildTree(&chunks)
		root := tree[ProofChunkInclusionProofDepth][0]
		h := makeHeader(0, 13, root, headerSize, 0)
		ta := world.add(&testAggregate{
			id:     AggregateID{Slot: 0, AggregatorIndex: 13, HeaderRoot: sha256.Sum256(h[:len(h)-sigSize])},
			header: h, proof: proof, hash: sha256.Sum256(proof),
		})
		tn := newSmallNet(t, 2)
		node := tn.startWoof(0, testConfig(genesis), newTestApp(world, 1))
		raw := tn.startRaw(1)
		tn.connect([][2]int{{0, 1}})
		for i := range TotalProofChunks {
			var hdr []byte
			if i == 0 {
				hdr = h
			}
			pc := ProofChunk{Index: uint8(i), Chunk: chunks[i], InclusionProof: tree.branch(i)}
			raw.send(t, node, chunkMsg(ta.id, pc, hdr))
		}
		time.Sleep(500 * time.Millisecond)
		st := node.node.Stats()
		require.EqualValues(t, 1, st.Completed)
		require.EqualValues(t, 1, st.Invalid)
		require.Zero(t, sum(st.Rejects))
		_, called := node.app.heldAt(ta.id)
		require.False(t, called, "the app gets no aggregate that fails the length check")
	})
}

// TestTrackingWindow: the node discards the state of an aggregate after its tracking window and ignores later messages.
func TestTrackingWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		cfg := testConfig(genesis)
		cfg.SlotDuration = time.Second
		world := newTestWorld()
		x := world.add(newTestAggregate(0, 1, 20_000, headerSize, 0))
		late := world.add(newTestAggregate(1, 2, 20_000, headerSize, 0))
		tn := newSmallNet(t, 3)
		a := tn.startWoof(0, cfg, newTestApp(world, 0))
		n := tn.startWoof(1, cfg, newTestApp(world, 1))
		raw := tn.startRaw(2)
		tn.connect([][2]int{{0, 1}, {2, 1}})
		a.publish(t, x)
		waitDone(t, n.app, 2*time.Second)
		require.Equal(t, 1, n.node.Stats().Tracked)

		end := n.node.windowEnd(0)
		require.Equal(t, genesis.Add(3*time.Second+cfg.ClockDisparity), end)
		time.Sleep(time.Until(end) - 10*time.Millisecond)
		require.Equal(t, 1, n.node.Stats().Tracked)
		time.Sleep(20 * time.Millisecond)
		require.Zero(t, n.node.Stats().Tracked)
		require.Zero(t, a.node.Stats().Tracked)

		pcs, _ := ProofChunks(x.proof)
		raw.send(t, n, chunkMsg(x.id, pcs[0], x.header))
		raw.send(t, n, metaMsg(late.id, allChunks, 0))
		time.Sleep(50 * time.Millisecond)
		st := n.node.Stats()
		require.EqualValues(t, 1, st.Ignores[ReasonSlot])
		require.Equal(t, 1, st.Tracked, "slot 1 is still in its window")
		require.Zero(t, sum(st.Rejects))
	})
}

// TestBoundedCandidates: before it holds a header, a node tracks at most one aggregate per peer for a slot and aggregator.
func TestBoundedCandidates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		genesis := time.Now()
		world := newTestWorld()
		x := world.add(newTestAggregate(0, 21, 20_000, headerSize, 0))
		tn := newSmallNet(t, 4)
		n := tn.startWoof(0, testConfig(genesis), newTestApp(world, 1))
		r1, r2 := tn.startRaw(1), tn.startRaw(2)
		a := tn.startWoof(3, testConfig(genesis), newTestApp(world, 0))
		tn.connect([][2]int{{1, 0}, {2, 0}})
		fake := func(k int) AggregateID {
			id := x.id
			id.HeaderRoot = sha256.Sum256([]byte{byte(k)})
			return id
		}
		for k := range 10 {
			r1.send(t, n, metaMsg(fake(k), allChunks, 0))
			time.Sleep(30 * time.Millisecond)
			require.Equal(t, 1, n.node.Stats().Tracked)
		}
		r2.send(t, n, metaMsg(fake(100), 1, 0))
		time.Sleep(30 * time.Millisecond)
		require.Equal(t, 2, n.node.Stats().Tracked)

		tn.connect([][2]int{{3, 0}})
		a.publish(t, x)
		waitDone(t, n.app, 5*time.Second)
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, 1, n.node.Stats().Tracked, "holding the header ends the tracking of the others")
		require.Zero(t, sum(n.node.Stats().Rejects))
	})
}
