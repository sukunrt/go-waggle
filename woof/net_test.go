package woof

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	mrand "math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/marcopolo/simnet"
	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
	"github.com/sukunrt/go-waggle/conn"
	"github.com/sukunrt/go-waggle/pb"
	"github.com/sukunrt/go-waggle/waggle"
)

const (
	testTopic = "/eth2/00000000/beacon_aggregate_and_proof/ssz_snappy"
	// sigSize is the leanXMSS signature size. headerSize is a header for a committee of 2,048.
	sigSize    = 2404
	headerSize = 2843
	// maxInbound limits the parallel handshakes per node. The quic accept queue holds 32.
	maxInbound = 20
)

type (
	linkFunc    func(i int) simnet.NodeBiDiLinkSettings
	latencyFunc func(a, b int) time.Duration
)

type testNet struct {
	t       *testing.T
	sn      *simnet.Simnet
	ctx     context.Context
	cancel  context.CancelFunc
	nodes   []*testNode
	index   map[netip.Addr]int
	inbound []chan struct{}
	wg      sync.WaitGroup
}

type testNode struct {
	i     int
	id    peer.ID
	tr    *quic.Transport
	ln    *quic.Listener
	w     *waggle.Waggle
	topic *waggle.Topic
	node  *Woof
	app   *testApp

	rawMu sync.Mutex
	rawIn []incoming
}

func uniformLinks(mbps int) linkFunc {
	return func(int) simnet.NodeBiDiLinkSettings {
		return simnet.NodeBiDiLinkSettings{
			Uplink:   simnet.LinkSettings{BitsPerSecond: mbps * simnet.Mibps},
			Downlink: simnet.LinkSettings{BitsPerSecond: mbps * simnet.Mibps},
		}
	}
}

func staticLatency(d time.Duration) latencyFunc {
	return func(int, int) time.Duration { return d }
}

func addrKey(a net.Addr) netip.Addr {
	return a.(*net.UDPAddr).AddrPort().Addr().Unmap()
}

func testCert(t *testing.T) tls.Certificate {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(10 * time.Hour),
		DNSNames:     []string{"woof"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
}

func newTestNet(t *testing.T, n int, links linkFunc, latency latencyFunc) *testNet {
	tn := &testNet{t: t, index: make(map[netip.Addr]int, n)}
	tn.ctx, tn.cancel = context.WithCancel(context.Background())
	tn.sn = &simnet.Simnet{LatencyFunc: func(pk *simnet.Packet) time.Duration {
		return latency(tn.index[addrKey(pk.From)], tn.index[addrKey(pk.To)])
	}}
	cert := testCert(t)
	for i := range n {
		addr := &net.UDPAddr{IP: simnet.IntToPublicIPv4(i), Port: 80}
		tn.index[addrKey(addr)] = i
		tr := &quic.Transport{Conn: tn.sn.NewEndpoint(addr, links(i))}
		ln, err := tr.Listen(&tls.Config{
			Certificates: []tls.Certificate{cert},
			NextProtos:   []string{conn.WaggleProtocolID},
		}, nil)
		require.NoError(t, err)
		tn.nodes = append(tn.nodes, &testNode{
			i:  i,
			id: peer.ID(fmt.Sprintf("peer-%d", i)),
			tr: tr,
			ln: ln,
			w:  waggle.NewWaggle(),
		})
		tn.inbound = append(tn.inbound, make(chan struct{}, maxInbound))
	}
	tn.sn.Start()
	t.Cleanup(tn.close)
	for _, nd := range tn.nodes {
		tn.wg.Go(func() { tn.serve(nd) })
	}
	return tn
}

func newSmallNet(t *testing.T, n int) *testNet {
	return newTestNet(t, n, uniformLinks(100), staticLatency(10*time.Millisecond))
}

func (tn *testNet) close() {
	tn.cancel()
	for _, nd := range tn.nodes {
		if nd.node != nil {
			nd.node.Close()
		} else if nd.topic != nil {
			nd.topic.Close()
		}
	}
	for _, nd := range tn.nodes {
		nd.w.Close()
	}
	tn.wg.Wait()
	for _, nd := range tn.nodes {
		nd.tr.Close()
		nd.tr.Conn.Close()
	}
	tn.sn.Close()
}

func (tn *testNet) serve(nd *testNode) {
	for {
		qc, err := nd.ln.Accept(tn.ctx)
		if err != nil {
			return
		}
		from := tn.nodes[tn.index[addrKey(qc.RemoteAddr())]]
		tn.wg.Go(func() { tn.handleConn(nd, from.id, conn.QUICConn{Conn: qc}) })
	}
}

func (tn *testNet) handleConn(nd *testNode, p peer.ID, c conn.Conn) {
	nd.w.AddPeer(p, c)
	for {
		s, err := c.AcceptStream(tn.ctx)
		if err != nil {
			return
		}
		nd.w.HandleInboundStream(p, s)
	}
}

func (tn *testNet) connect(edges [][2]int) {
	errs := make([]error, len(edges))
	var dials sync.WaitGroup
	for i, e := range edges {
		dials.Go(func() {
			from, to := tn.nodes[e[0]], tn.nodes[e[1]]
			tn.inbound[e[1]] <- struct{}{}
			qc, err := from.tr.Dial(tn.ctx, to.tr.Conn.LocalAddr(), &tls.Config{
				ServerName:         "woof",
				InsecureSkipVerify: true,
				NextProtos:         []string{conn.WaggleProtocolID},
			}, nil)
			<-tn.inbound[e[1]]
			if err != nil {
				errs[i] = err
				return
			}
			tn.wg.Go(func() { tn.handleConn(from, to.id, conn.QUICConn{Conn: qc}) })
		})
	}
	dials.Wait()
	require.NoError(tn.t, errors.Join(errs...))
	time.Sleep(time.Second)
}

func (tn *testNet) startWoof(i int, cfg Config, app *testApp) *testNode {
	nd := tn.nodes[i]
	var wf *Woof
	tp, err := nd.w.NewTopic(testTopic, SendQueueSize, func(ctx context.Context, p peer.ID) { wf.OnSendComplete(ctx, p) })
	require.NoError(tn.t, err)
	wf = New(tp, cfg, app)
	app.w = wf
	nd.topic, nd.node, nd.app = tp, wf, app
	require.NoError(tn.t, tp.Subscribe())
	tn.wg.Go(func() { app.run(tn.ctx) })
	wf.Start()
	return nd
}

func (tn *testNet) startRaw(i int) *testNode {
	nd := tn.nodes[i]
	tp, err := nd.w.NewTopic(testTopic, 0, nil)
	require.NoError(tn.t, err)
	nd.topic = tp
	require.NoError(tn.t, tp.Subscribe())
	tn.wg.Go(func() {
		for {
			from, msg := tp.ReceiveMessage()
			if msg == nil {
				return
			}
			nd.rawMu.Lock()
			nd.rawIn = append(nd.rawIn, incoming{from: from, msg: msg})
			nd.rawMu.Unlock()
		}
	})
	return nd
}

func (nd *testNode) received() []incoming {
	nd.rawMu.Lock()
	defer nd.rawMu.Unlock()
	return append([]incoming(nil), nd.rawIn...)
}

func (nd *testNode) send(t *testing.T, to *testNode, msg *pb.ObjectPieces) {
	for {
		c, err := nd.topic.GetPeerCapacity(to.id)
		require.NoError(t, err)
		if c > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	nd.topic.SendMessage(to.id, msg)
}

func (nd *testNode) publish(t *testing.T, ta *testAggregate) {
	require.NoError(t, nd.node.Publish(ta.id, ta.header, ta.proof))
}

// Fake aggregates. A header is slot, aggregator, proof_chunks_root and filler, then a signature
// derived from the rest. header_root is the SHA-256 of the part before the signature.

type testAggregate struct {
	id      AggregateID
	header  []byte
	proof   []byte
	hash    [32]byte
	invalid bool
}

func fill(seed [32]byte, n int) []byte {
	b := make([]byte, n)
	mrand.NewChaCha8(seed).Read(b)
	return b
}

func makeHeader(slot, aggregator uint64, root Root, size int, salt byte) []byte {
	msg := make([]byte, size-sigSize)
	binary.LittleEndian.PutUint64(msg, slot)
	binary.LittleEndian.PutUint64(msg[8:], aggregator)
	copy(msg[16:], root[:])
	seed := sha256.Sum256(append(binary.LittleEndian.AppendUint64(msg[:16:16], uint64(salt)), 'f'))
	copy(msg[48:], fill(seed, len(msg)-48))
	return append(msg, fill(sha256.Sum256(msg), sigSize)...)
}

func newTestAggregate(slot, aggregator uint64, proofSize, hdrSize int, salt byte) *testAggregate {
	var seed [32]byte
	binary.LittleEndian.PutUint64(seed[:], slot)
	binary.LittleEndian.PutUint64(seed[8:], aggregator)
	seed[16] = salt
	proof := fill(seed, proofSize)
	h := makeHeader(slot, aggregator, ComputeProofChunksRoot(proof), hdrSize, salt)
	return &testAggregate{
		id:     AggregateID{Slot: slot, AggregatorIndex: aggregator, HeaderRoot: sha256.Sum256(h[:len(h)-sigSize])},
		header: h,
		proof:  proof,
		hash:   sha256.Sum256(proof),
	}
}

func checkHeader(id AggregateID, h []byte) (Root, bool) {
	if len(h) < sigSize+48 {
		return Root{}, false
	}
	msg := h[:len(h)-sigSize]
	if binary.LittleEndian.Uint64(msg) != id.Slot || binary.LittleEndian.Uint64(msg[8:]) != id.AggregatorIndex {
		return Root{}, false
	}
	if sha256.Sum256(msg) != id.HeaderRoot || !bytes.Equal(h[len(msg):], fill(sha256.Sum256(msg), sigSize)) {
		return Root{}, false
	}
	return Root(msg[16:48]), true
}

// testWorld holds the eligible aggregators and the aggregates. Nodes share it.
type testWorld struct {
	mu       sync.RWMutex
	eligible map[groupKey]bool
	aggs     map[AggregateID]*testAggregate
}

func newTestWorld() *testWorld {
	return &testWorld{eligible: make(map[groupKey]bool), aggs: make(map[AggregateID]*testAggregate)}
}

func (tw *testWorld) add(ta *testAggregate) *testAggregate {
	tw.mu.Lock()
	defer tw.mu.Unlock()
	tw.eligible[groupKey{ta.id.Slot, ta.id.AggregatorIndex}] = true
	tw.aggs[ta.id] = ta
	return ta
}

// testApp checks headers and proofs on two goroutines, each check after a delay.
type testApp struct {
	world      *testWorld
	w          *Woof
	hdrDelay   time.Duration
	proofDelay time.Duration
	want       int
	done       chan struct{}
	signal     chan struct{}

	mu      sync.Mutex
	hdrQ    []HeaderRequest
	aggQ    []AggregateRequest
	held    map[AggregateID]time.Time
	verdict map[AggregateID]bool
}

func newTestApp(world *testWorld, want int) *testApp {
	return &testApp{
		world:   world,
		want:    want,
		done:    make(chan struct{}),
		signal:  make(chan struct{}, 2),
		held:    make(map[AggregateID]time.Time),
		verdict: make(map[AggregateID]bool),
	}
}

func (a *testApp) CheckID(id AggregateID) Result {
	a.world.mu.RLock()
	defer a.world.mu.RUnlock()
	if a.world.eligible[groupKey{id.Slot, id.AggregatorIndex}] {
		return Accept
	}
	return Reject
}

func (a *testApp) wakeUp() {
	select {
	case a.signal <- struct{}{}:
	default:
	}
}

func (a *testApp) VerifyHeader(req HeaderRequest) {
	a.mu.Lock()
	a.hdrQ = append(a.hdrQ, req)
	a.mu.Unlock()
	a.wakeUp()
}

func (a *testApp) VerifyAggregate(req AggregateRequest) {
	a.mu.Lock()
	a.held[req.ID] = time.Now()
	n := len(a.held)
	a.aggQ = append(a.aggQ, req)
	a.mu.Unlock()
	if n == a.want {
		close(a.done)
	}
	a.wakeUp()
}

// run checks headers before proofs. One check runs at a time, as on one core.
func (a *testApp) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.signal:
		}
		for a.checkNext() {
		}
	}
}

func (a *testApp) checkNext() bool {
	a.mu.Lock()
	if len(a.hdrQ) > 0 {
		hr := a.hdrQ[0]
		a.hdrQ = a.hdrQ[1:]
		a.mu.Unlock()
		if a.hdrDelay > 0 {
			time.Sleep(a.hdrDelay)
		}
		if root, ok := checkHeader(hr.ID, hr.Header); ok {
			a.w.HeaderResult(hr, Accept, root)
		} else {
			a.w.HeaderResult(hr, Reject, Root{})
		}
		return true
	}
	if len(a.aggQ) == 0 {
		a.mu.Unlock()
		return false
	}
	ar := a.aggQ[0]
	a.aggQ[0] = AggregateRequest{}
	a.aggQ = a.aggQ[1:]
	a.mu.Unlock()
	if a.proofDelay > 0 {
		time.Sleep(a.proofDelay)
	}
	a.world.mu.RLock()
	ta := a.world.aggs[ar.ID]
	a.world.mu.RUnlock()
	valid := ta != nil && !ta.invalid && sha256.Sum256(ar.Proof) == ta.hash
	a.mu.Lock()
	a.verdict[ar.ID] = valid
	a.mu.Unlock()
	a.w.AggregateResult(ar, valid)
	return true
}

func (a *testApp) heldAt(id AggregateID) (time.Time, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	at, ok := a.held[id]
	return at, ok
}

func (a *testApp) verdictOf(id AggregateID) (valid, ok bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	valid, ok = a.verdict[id]
	return valid, ok
}

func waitDone(t *testing.T, a *testApp, limit time.Duration) {
	t.Helper()
	select {
	case <-a.done:
	case <-time.After(limit):
		a.mu.Lock()
		n := len(a.held)
		a.mu.Unlock()
		t.Fatalf("node holds %d of %d aggregates after %s", n, a.want, limit)
	}
}

// inspect runs f on the run goroutine of the node and waits for it.
func inspect(w *Woof, f func()) {
	done := make(chan struct{})
	w.post(func() {
		f()
		close(done)
	})
	<-done
}

func testConfig(genesis time.Time) Config {
	cfg := DefaultConfig()
	cfg.GenesisTime = genesis
	return cfg
}

func metaMsg(id AggregateID, have, req uint64) *pb.ObjectPieces {
	return &pb.ObjectPieces{ObjectID: id.Marshal(), PiecesMetadata: ProofChunkMetadata{Have: have, Request: req}.Marshal()}
}

func chunkMsg(id AggregateID, c ProofChunk, header []byte) *pb.ObjectPieces {
	return &pb.ObjectPieces{ObjectID: id.Marshal(), Pieces: EncodePieces(AggregatePiece{SignedHeader: header, Chunk: c})}
}

// rawMetadata returns the ProofChunkMetadata that nd received about id, in order.
func rawMetadata(t *testing.T, nd *testNode, id AggregateID) []ProofChunkMetadata {
	var out []ProofChunkMetadata
	for _, in := range nd.received() {
		if !bytes.Equal(in.msg.ObjectID, id.Marshal()) || in.msg.PiecesMetadata == nil {
			continue
		}
		md, err := UnmarshalProofChunkMetadata(in.msg.PiecesMetadata)
		require.NoError(t, err)
		out = append(out, md)
	}
	return out
}
