package pollinate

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
	testTopic = "pollinate"
	// attesterBase maps a committee position to an attester index: committee*attesterBase + pos.
	attesterBase = 1_000_000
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
	p     *Pollinate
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
		DNSNames:     []string{"pollinate"},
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
		if nd.p != nil {
			nd.p.Close()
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
				ServerName:         "pollinate",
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

func (tn *testNet) startPollinate(i int, cfg Config, app *testApp, subscribe bool) *testNode {
	nd := tn.nodes[i]
	var pl *Pollinate
	tp, err := nd.w.NewTopic(testTopic, SendQueueSize, func(ctx context.Context, p peer.ID) { pl.OnSendComplete(ctx, p) })
	require.NoError(tn.t, err)
	pl = New(tp, cfg, app)
	app.p = pl
	nd.topic, nd.p, nd.app = tp, pl, app
	if subscribe {
		require.NoError(tn.t, pl.Subscribe())
	}
	tn.wg.Go(func() { app.run(tn.ctx) })
	pl.Start()
	return nd
}

func (tn *testNet) startRaw(i int, subscribe bool) *testNode {
	nd := tn.nodes[i]
	tp, err := nd.w.NewTopic(testTopic, 0, nil)
	require.NoError(tn.t, err)
	nd.topic = tp
	if subscribe {
		require.NoError(tn.t, tp.Subscribe())
	}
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

func (nd *testNode) resetReceived() {
	nd.rawMu.Lock()
	nd.rawIn = nil
	nd.rawMu.Unlock()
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

func (nd *testNode) publish(id ObjectID, pos int) {
	nd.p.Publish(id, pos, testPiece(id, pos, nd.p.cfg.SignatureSize))
	if nd.app != nil {
		nd.app.record(id, pos, true)
	}
}

type sigKey struct {
	committee uint64
	pos, size int
}

var sigCache sync.Map

func testSig(id ObjectID, pos, size int) []byte {
	k := sigKey{id.CommitteeIndex, pos, size}
	if v, ok := sigCache.Load(k); ok {
		return v.([]byte)
	}
	h := sha256.Sum256(binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, id.CommitteeIndex), uint64(pos)))
	sig := bytes.Repeat(h[:], size/len(h)+1)[:size]
	sigCache.Store(k, sig)
	return sig
}

func testPiece(id ObjectID, pos, size int) Piece {
	return Piece{AttesterIndex: id.CommitteeIndex*attesterBase + uint64(pos), Signature: testSig(id, pos, size)}
}

type validation struct {
	id    ObjectID
	pos   int
	piece Piece
}

// testApp checks pieces one after another on its own goroutine. Each check takes delay.
type testApp struct {
	p       *Pollinate
	sizes   map[ObjectID]int
	sigSize int
	delay   time.Duration
	want    int
	reject  func(id ObjectID, pos int) bool
	signal  chan struct{}
	done    chan struct{}

	mu    sync.Mutex
	queue []validation
	got   map[ObjectID][]time.Time
	own   map[ObjectID]map[int]bool
	count int
	bad   int
}

func newTestApp(sizes map[ObjectID]int, sigSize int, delay time.Duration, want int) *testApp {
	return &testApp{
		sizes:   sizes,
		sigSize: sigSize,
		delay:   delay,
		want:    want,
		signal:  make(chan struct{}, 1),
		done:    make(chan struct{}),
		got:     make(map[ObjectID][]time.Time),
		own:     make(map[ObjectID]map[int]bool),
	}
}

func (a *testApp) CommitteeSize(id ObjectID) (int, bool) {
	n, ok := a.sizes[id]
	return n, ok
}

func (a *testApp) Position(id ObjectID, attester uint64) (int, bool) {
	n, ok := a.sizes[id]
	if !ok || attester/attesterBase != id.CommitteeIndex {
		return 0, false
	}
	pos := int(attester % attesterBase)
	return pos, pos < n
}

func (a *testApp) Validate(_ peer.ID, id ObjectID, pos int, piece Piece) {
	a.mu.Lock()
	a.queue = append(a.queue, validation{id: id, pos: pos, piece: piece})
	a.mu.Unlock()
	select {
	case a.signal <- struct{}{}:
	default:
	}
}

func (a *testApp) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.signal:
		}
		for {
			a.mu.Lock()
			if len(a.queue) == 0 {
				a.mu.Unlock()
				break
			}
			v := a.queue[0]
			a.queue = a.queue[1:]
			a.mu.Unlock()
			if a.delay > 0 {
				time.Sleep(a.delay)
			}
			want := testPiece(v.id, v.pos, a.sigSize)
			ok := v.piece.AttesterIndex == want.AttesterIndex && bytes.Equal(v.piece.Signature, want.Signature)
			if !ok || (a.reject != nil && a.reject(v.id, v.pos)) {
				if !ok {
					a.mu.Lock()
					a.bad++
					a.mu.Unlock()
				}
				a.p.Reject(v.id, v.pos)
				continue
			}
			a.p.Accept(v.id, v.pos)
			a.record(v.id, v.pos, false)
		}
	}
}

func (a *testApp) record(id ObjectID, pos int, own bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	ts := a.got[id]
	if ts == nil {
		ts = make([]time.Time, a.sizes[id])
		a.got[id] = ts
	}
	if !ts[pos].IsZero() {
		return
	}
	ts[pos] = time.Now()
	if own {
		if a.own[id] == nil {
			a.own[id] = make(map[int]bool)
		}
		a.own[id][pos] = true
	}
	a.count++
	if a.want > 0 && a.count == a.want {
		close(a.done)
	}
}

func (a *testApp) has() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.count
}

func waitDone(t *testing.T, a *testApp, limit time.Duration) {
	t.Helper()
	select {
	case <-a.done:
	case <-time.After(limit):
		t.Fatalf("node has %d of %d attestations after %s", a.has(), a.want, limit)
	}
}
