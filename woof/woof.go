// Package woof implements WOOF (Waggle Proofs): it broadcasts the chunked leanVM proofs of
// aggregates over one waggle topic.
package woof

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/sukunrt/go-waggle/pb"
	"github.com/sukunrt/go-waggle/waggle"
	"google.golang.org/protobuf/proto"
)

// Kind is the kind of a message.
type Kind uint8

const (
	// KindMetadata is a message with a ProofChunkMetadata and no chunk.
	KindMetadata Kind = iota
	// KindChunk is a message with a chunk and no header.
	KindChunk
	// KindHeaderChunk is a message with a chunk and the header.
	KindHeaderChunk
	// NumKinds is the number of kinds.
	NumKinds
)

func (k Kind) String() string {
	switch k {
	case KindMetadata:
		return "metadata"
	case KindChunk:
		return "chunk"
	case KindHeaderChunk:
		return "header+chunk"
	}
	return "unknown"
}

// Result is the result of a check.
type Result uint8

const (
	Accept Result = iota
	Ignore
	Reject
)

// Reason is the validation rule that dropped a message.
type Reason uint8

const (
	// ReasonMalformed: the message exceeds a size limit or does not decode.
	ReasonMalformed Reason = iota
	// ReasonSlot: the slot is in the future or the tracking window ended.
	ReasonSlot
	// ReasonID: App.CheckID did not accept the AggregateID.
	ReasonID
	// ReasonOtherHeader: the node holds the header of another aggregate with the same slot and aggregator.
	ReasonOtherHeader
	// ReasonHeader: App.VerifyHeader did not accept the header.
	ReasonHeader
	// ReasonNoHeader: the message has a chunk without the header and the node holds no header.
	ReasonNoHeader
	// ReasonIndex: chunk.index is not less than TOTAL_PROOF_CHUNKS.
	ReasonIndex
	// ReasonRepeat: the sender sent this chunk index before.
	ReasonRepeat
	// ReasonInclusionProof: the chunk does not verify against proof_chunks_root.
	ReasonInclusionProof
	// ReasonHave: have does not include an earlier have.
	ReasonHave
	// ReasonRequest: request includes a chunk the sender announced or sent.
	ReasonRequest
	// ReasonBuffer: too many messages wait for a header check.
	ReasonBuffer
	// NumReasons is the number of reasons.
	NumReasons
)

func (r Reason) String() string {
	return [...]string{"malformed", "slot", "id", "other-header", "header", "no-header", "index", "repeat",
		"inclusion-proof", "have", "request", "buffer"}[r]
}

// SendQueueSize is the recommended waggle send queue size. A small queue keeps chunks in the node,
// where it can drop a push to a peer that got the chunk meanwhile.
const SendQueueSize = 2

// Config holds the parameters.
type Config struct {
	PushPeers             int           // PUSH_PEERS
	PushPhase             time.Duration // PUSH_PHASE
	AnnounceInterval      time.Duration // ANNOUNCE_INTERVAL
	MaxRequestsPerPeer    int           // MAX_REQUESTS_PER_PEER
	RequestDelay          time.Duration // REQUEST_DELAY
	RequestTimeout        time.Duration // REQUEST_TIMEOUT
	RequestTimeoutPerByte time.Duration // REQUEST_TIMEOUT_PER_BYTE
	// ServeLimit is the number of requested chunks of an aggregate that the node queues for a peer.
	// It ignores more requests, as the Serve rule permits. 0 serves all requests.
	ServeLimit int

	// GenesisTime, SlotDuration, InclusionDelay (MIN_ATTESTATION_INCLUSION_DELAY_PQ) and
	// ClockDisparity (MAXIMUM_GOSSIP_CLOCK_DISPARITY) give the tracking window. GenesisTime must be set.
	GenesisTime    time.Time
	SlotDuration   time.Duration
	InclusionDelay uint64
	ClockDisparity time.Duration

	// MaxBuffered limits the messages about an aggregate that wait for a header check.
	MaxBuffered int

	// OnMessage is called for each sent and received message. size includes the length prefix.
	// It can be nil. It must not block.
	OnMessage func(sent bool, p peer.ID, id AggregateID, kind Kind, size int)
	// OnDrop is called for each message the validation drops. It can be nil. It must not block.
	OnDrop func(p peer.ID, res Result, reason Reason)
}

// DefaultConfig returns the recommended parameters. The caller sets GenesisTime.
func DefaultConfig() Config {
	return Config{
		PushPeers:             2,
		PushPhase:             250 * time.Millisecond,
		AnnounceInterval:      50 * time.Millisecond,
		MaxRequestsPerPeer:    1,
		RequestDelay:          100 * time.Millisecond,
		RequestTimeout:        500 * time.Millisecond,
		RequestTimeoutPerByte: 16 * time.Microsecond,
		ServeLimit:            1,
		SlotDuration:          12 * time.Second,
		InclusionDelay:        2,
		ClockDisparity:        500 * time.Millisecond,
		MaxBuffered:           4 * TotalProofChunks,
	}
}

func (c Config) validate() error {
	if c.GenesisTime.IsZero() || c.SlotDuration <= 0 || c.ClockDisparity < 0 {
		return errors.New("woof: GenesisTime and SlotDuration must be set")
	}
	if c.PushPeers < 0 || c.PushPhase < 0 || c.AnnounceInterval <= 0 || c.MaxRequestsPerPeer <= 0 {
		return errors.New("woof: bad dissemination parameters")
	}
	if c.RequestDelay < 0 || c.RequestTimeout <= 0 || c.RequestTimeoutPerByte < 0 || c.ServeLimit < 0 || c.MaxBuffered <= 0 {
		return errors.New("woof: bad request parameters")
	}
	return nil
}

// App holds the consensus checks. The node calls it from its run goroutine. The calls must not block.
type App interface {
	// CheckID checks that the topic has the fork digest of the epoch of id.Slot (IGNORE) and that
	// id.AggregatorIndex is in an aggregation committee of id.Slot (REJECT). It must be fast.
	CheckID(id AggregateID) Result
	// VerifyHeader starts the header checks of the Validation section: header_root, slot,
	// aggregator, the gossip checks and the signature. The app calls Woof.HeaderResult later.
	VerifyHeader(req HeaderRequest)
	// VerifyAggregate starts the final checks of a complete aggregate. The app calls Woof.AggregateResult later.
	VerifyAggregate(req AggregateRequest)
}

// HeaderRequest is a header to check against its AggregateID.
type HeaderRequest struct {
	ID     AggregateID
	Header []byte
	seq    uint64
}

// AggregateRequest is a complete aggregate to check.
type AggregateRequest struct {
	ID     AggregateID
	Header []byte
	Proof  []byte
	seq    uint64
}

// Traffic counts messages and their bytes.
type Traffic struct {
	Msgs  int64
	Bytes int64
}

// Stats holds the counters of a node.
type Stats struct {
	// Sent and Received are indexed by Kind.
	Sent     [NumKinds]Traffic
	Received [NumKinds]Traffic
	// HeaderBytesSent and HeaderBytesReceived count the uncompressed header bytes in chunk messages.
	HeaderBytesSent     int64
	HeaderBytesReceived int64
	ChunksReceived      int64
	DuplicateChunks     int64
	DuplicateChunkBytes int64
	// DuplicateHeaders counts received headers while the node held the header.
	DuplicateHeaders int64
	HeaderChecks     int64
	Pushed           int64
	Served           int64
	RequestsIgnored  int64
	RequestsSent     int64
	RequestExpiries  int64
	// AnnouncesToComplete counts have updates sent to peers known to hold every chunk.
	AnnouncesToComplete int64
	Completed           int64
	Invalid             int64
	Tracked             int
	Rejects             [NumReasons]int64
	Ignores             [NumReasons]int64
}

type incoming struct {
	from peer.ID
	msg  *pb.ObjectPieces
}

// Woof runs the protocol on one waggle topic.
type Woof struct {
	topic *waggle.Topic
	cfg   Config
	app   App

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	wg        sync.WaitGroup
	incoming  chan incoming
	wake      chan struct{}

	inboxMu sync.Mutex
	inbox   []func()

	statsMu     sync.Mutex
	stats       Stats
	peerRejects map[peer.ID]int64

	rng      *rand.Rand
	seq      uint64
	aggs     map[AggregateID]*aggregate
	groups   map[groupKey]*group
	peers    map[peer.ID]*peerState
	notPeers map[peer.ID]struct{}
	dirty    map[*peerState]struct{}
	reqDirty map[*aggregate]struct{}
	annDirty map[*aggregate]struct{}
	events   eventHeap
	timer    *time.Timer
	timerAt  time.Time
}

type groupKey struct {
	slot, aggregator uint64
}

// group holds the aggregates of one slot and aggregator. Before a header is held, each peer is
// linked to at most one of them, the latest it sent a message about.
type group struct {
	key    groupKey
	held   *aggregate
	aggs   map[Root]*aggregate
	latest map[peer.ID]*aggregate
}

type bufMsg struct {
	from  peer.ID
	md    *ProofChunkMetadata
	piece *AggregatePiece
}

type aggregate struct {
	id      AggregateID
	raw     []byte
	g       *group
	start   time.Time
	removed bool

	header     []byte
	root       Root
	have       uint64
	chunks     [TotalProofChunks][]byte
	proofs     [TotalProofChunks][ProofChunkInclusionProofDepth]Root
	maxLen     int
	firstValid time.Time
	own        bool
	complete   bool
	invalid    bool
	stopped    bool
	verifySeq  uint64

	// reqd marks the missing chunks with an outstanding request.
	reqd  uint64
	peers map[peer.ID]*peerAgg

	pending      *bufMsg
	pendingSeq   uint64
	verified     []byte
	verifiedRoot Root
	buf          []bufMsg
}

// peerAgg is what the node knows about one peer for one aggregate.
type peerAgg struct {
	announced   uint64
	sentBy      uint64
	sentTo      uint64
	pushQ       uint64
	serveQ      uint64
	knowsHeader bool
	told        uint64
	toldOnce    bool
	asked       uint64
	reqPending  uint64
	out         []*outReq
	serving     int
	pushed      int
}

func (pa *peerAgg) known() uint64 {
	return pa.announced | pa.sentBy | pa.sentTo
}

func (pa *peerAgg) findOut(i uint8) *outReq {
	for _, o := range pa.out {
		if o.idx == i {
			return o
		}
	}
	return nil
}

type outReq struct {
	idx  uint8
	sent bool
	done bool
}

type chunkRef struct {
	a   *aggregate
	idx uint8
}

type peerState struct {
	id       peer.ID
	inflight int
	meta     []*aggregate
	metaSet  map[*aggregate]struct{}
	serve    []chunkRef
	push     []chunkRef
}

func (ps *peerState) queued() bool {
	return len(ps.meta) > 0 || len(ps.serve) > 0 || len(ps.push) > 0
}

func (ps *peerState) pending() int {
	return len(ps.meta) + len(ps.serve) + len(ps.push) + ps.inflight
}

type event struct {
	at  time.Time
	seq uint64
	f   func()
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if c := h[i].at.Compare(h[j].at); c != 0 {
		return c < 0
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	old[len(old)-1] = event{}
	*h = old[:len(old)-1]
	return e
}

// New returns a node on topic. Call Start to run it. New panics if cfg is not valid.
// Give OnSendComplete to the topic as onSendComplete, and use SendQueueSize as its send queue size.
func New(topic *waggle.Topic, cfg Config, app App) *Woof {
	if err := cfg.validate(); err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Woof{
		topic:       topic,
		cfg:         cfg,
		app:         app,
		ctx:         ctx,
		cancel:      cancel,
		incoming:    make(chan incoming, 64),
		wake:        make(chan struct{}, 1),
		peerRejects: make(map[peer.ID]int64),
		rng:         rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		aggs:        make(map[AggregateID]*aggregate),
		groups:      make(map[groupKey]*group),
		peers:       make(map[peer.ID]*peerState),
		notPeers:    make(map[peer.ID]struct{}),
		dirty:       make(map[*peerState]struct{}),
		reqDirty:    make(map[*aggregate]struct{}),
		annDirty:    make(map[*aggregate]struct{}),
	}
}

// Start starts the goroutines of the node.
func (w *Woof) Start() {
	w.wg.Go(w.run)
	w.wg.Go(w.receive)
}

// Close stops the node and closes the topic.
func (w *Woof) Close() {
	w.closeOnce.Do(func() {
		w.cancel()
		w.topic.Close()
		w.wg.Wait()
	})
}

// Publish disseminates an aggregate of this node as its aggregator. header must commit to
// ComputeProofChunksRoot(proof). The node keeps proof and header: the caller must not change them.
func (w *Woof) Publish(id AggregateID, header, proof []byte) error {
	if len(header) == 0 || len(header) > MaxSignedAggregateHeaderSize {
		return errors.New("woof: bad header size")
	}
	if len(proof) > MaxStarkProofSize {
		return errors.New("woof: proof too large")
	}
	chunks, root := ProofChunks(proof)
	w.post(func() { w.publish(id, header, &chunks, root) })
	return nil
}

// HeaderResult gives the result of App.VerifyHeader. root is the proof_chunks_root of the header.
func (w *Woof) HeaderResult(req HeaderRequest, res Result, root Root) {
	w.post(func() { w.headerResult(req, res, root) })
}

// AggregateResult gives the result of App.VerifyAggregate.
func (w *Woof) AggregateResult(req AggregateRequest, valid bool) {
	w.post(func() { w.aggregateResult(req, valid) })
}

// StopFetching stops the requests for the chunks of an aggregate. The node still serves the chunks it holds.
func (w *Woof) StopFetching(id AggregateID) {
	w.post(func() {
		if a := w.aggs[id]; a != nil {
			a.stopped = true
		}
	})
}

// OnSendComplete tells the node that a message to peer p left the waggle send queue.
func (w *Woof) OnSendComplete(_ context.Context, p peer.ID) {
	w.post(func() {
		if ps := w.peers[p]; ps != nil {
			ps.inflight = max(ps.inflight-1, 0)
			if ps.queued() {
				w.dirty[ps] = struct{}{}
			}
		}
	})
}

// Stats returns a copy of the counters.
func (w *Woof) Stats() Stats {
	w.statsMu.Lock()
	defer w.statsMu.Unlock()
	return w.stats
}

// RejectsByPeer returns the number of rejected messages per peer.
func (w *Woof) RejectsByPeer() map[peer.ID]int64 {
	w.statsMu.Lock()
	defer w.statsMu.Unlock()
	out := make(map[peer.ID]int64, len(w.peerRejects))
	for p, n := range w.peerRejects {
		out[p] = n
	}
	return out
}

func (w *Woof) post(f func()) {
	w.inboxMu.Lock()
	w.inbox = append(w.inbox, f)
	w.inboxMu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Woof) drainInbox() {
	w.inboxMu.Lock()
	fs := w.inbox
	w.inbox = nil
	w.inboxMu.Unlock()
	for _, f := range fs {
		f()
	}
}

func (w *Woof) stat(f func(s *Stats)) {
	w.statsMu.Lock()
	f(&w.stats)
	w.statsMu.Unlock()
}

func (w *Woof) drop(p peer.ID, res Result, reason Reason) {
	w.statsMu.Lock()
	if res == Reject {
		w.stats.Rejects[reason]++
		w.peerRejects[p]++
	} else {
		w.stats.Ignores[reason]++
	}
	w.statsMu.Unlock()
	if w.cfg.OnDrop != nil {
		w.cfg.OnDrop(p, res, reason)
	}
}

func (w *Woof) count(sent bool, p peer.ID, id AggregateID, kind Kind, size, headerLen int) {
	w.stat(func(s *Stats) {
		t, hb := &s.Received[kind], &s.HeaderBytesReceived
		if sent {
			t, hb = &s.Sent[kind], &s.HeaderBytesSent
		}
		t.Msgs++
		t.Bytes += int64(size)
		*hb += int64(headerLen)
	})
	if w.cfg.OnMessage != nil {
		w.cfg.OnMessage(sent, p, id, kind, size)
	}
}

func frameSize(msg *pb.ObjectPieces) int {
	n := proto.Size(msg)
	var b [binary.MaxVarintLen64]byte
	return n + binary.PutUvarint(b[:], uint64(n))
}

func (w *Woof) receive() {
	for {
		from, msg := w.topic.ReceiveMessage()
		if msg == nil {
			return
		}
		select {
		case w.incoming <- incoming{from: from, msg: msg}:
		case <-w.ctx.Done():
			return
		}
	}
}

func (w *Woof) run() {
	w.timer = time.NewTimer(time.Hour)
	w.timer.Stop()
	defer w.timer.Stop()
	ann := time.NewTimer(time.Duration(w.rng.Int64N(int64(w.cfg.AnnounceInterval))))
	defer ann.Stop()
	w.refreshPeers()
	for {
		select {
		case <-w.ctx.Done():
			return
		case in := <-w.incoming:
			w.handleMessage(in.from, in.msg)
		case <-w.wake:
			w.drainInbox()
		case <-ann.C:
			w.refreshPeers()
			w.announce()
			ann.Reset(w.cfg.AnnounceInterval)
		case <-w.timer.C:
			w.timerAt = time.Time{}
			w.fireEvents()
		}
		for len(w.reqDirty) > 0 {
			for a := range w.reqDirty {
				delete(w.reqDirty, a)
				if !a.removed {
					w.schedule(a)
				}
			}
		}
		w.flushDirty()
		if len(w.events) > 0 && !w.events[0].at.Equal(w.timerAt) {
			w.timerAt = w.events[0].at
			w.timer.Reset(time.Until(w.timerAt))
		}
	}
}

func (w *Woof) at(t time.Time, f func()) {
	w.seq++
	heap.Push(&w.events, event{at: t, seq: w.seq, f: f})
}

func (w *Woof) fireEvents() {
	now := time.Now()
	for len(w.events) > 0 && !w.events[0].at.After(now) {
		e := heap.Pop(&w.events).(event)
		e.f()
	}
}

// slotOK checks that slot is not in the future and that its tracking window has not ended.
func (w *Woof) slotOK(slot uint64, now time.Time) bool {
	c := &w.cfg
	since := now.Sub(c.GenesisTime)
	if since+c.ClockDisparity < 0 || slot > uint64((since+c.ClockDisparity)/c.SlotDuration) {
		return false
	}
	past := since - c.ClockDisparity
	return past < 0 || slot+c.InclusionDelay+1 > uint64(past/c.SlotDuration)
}

func (w *Woof) windowEnd(slot uint64) time.Time {
	c := &w.cfg
	return c.GenesisTime.Add(time.Duration(slot+c.InclusionDelay+1)*c.SlotDuration + c.ClockDisparity)
}

// Peers.

func (w *Woof) refreshPeers() {
	clear(w.notPeers)
	seen := make(map[peer.ID]bool, len(w.peers))
	for _, id := range w.topic.PeersWithCapacity() {
		seen[id] = true
		if w.peers[id] == nil {
			w.addPeer(id)
		}
	}
	for id, ps := range w.peers {
		if seen[id] {
			continue
		}
		if _, err := w.topic.GetPeerCapacity(id); errors.Is(err, waggle.ErrPeerNotFound) {
			w.removePeer(ps)
		}
	}
}

func (w *Woof) peer(id peer.ID) *peerState {
	if ps := w.peers[id]; ps != nil {
		return ps
	}
	if _, ok := w.notPeers[id]; ok {
		return nil
	}
	if _, err := w.topic.GetPeerCapacity(id); err != nil {
		w.notPeers[id] = struct{}{}
		return nil
	}
	return w.addPeer(id)
}

// addPeer adds a peer. The node never told it its have, so it announces each aggregate it holds chunks of.
func (w *Woof) addPeer(id peer.ID) *peerState {
	ps := &peerState{id: id, metaSet: make(map[*aggregate]struct{})}
	w.peers[id] = ps
	delete(w.notPeers, id)
	for _, a := range w.aggs {
		if a.have != 0 {
			w.queueMeta(ps, a)
		}
	}
	return ps
}

// removePeer keeps what the node knows about the chunks of the peer, so that it does not send a chunk twice.
// It announces again if the peer comes back.
func (w *Woof) removePeer(ps *peerState) {
	delete(w.peers, ps.id)
	delete(w.dirty, ps)
	for _, a := range w.aggs {
		if pa := a.peers[ps.id]; pa != nil {
			for _, o := range slices.Clone(pa.out) {
				w.releaseOut(a, pa, o.idx)
			}
			pa.reqPending, pa.pushQ, pa.serveQ, pa.serving = 0, 0, 0, 0
			pa.toldOnce = false
		}
	}
}

func (w *Woof) peerAgg(a *aggregate, id peer.ID) *peerAgg {
	pa := a.peers[id]
	if pa == nil {
		pa = &peerAgg{}
		a.peers[id] = pa
	}
	return pa
}

// Aggregates.

func (w *Woof) newAggregate(id AggregateID) *aggregate {
	k := groupKey{id.Slot, id.AggregatorIndex}
	g := w.groups[k]
	if g == nil {
		g = &group{key: k, aggs: make(map[Root]*aggregate), latest: make(map[peer.ID]*aggregate)}
		w.groups[k] = g
	}
	a := &aggregate{id: id, raw: id.Marshal(), g: g, start: time.Now(), peers: make(map[peer.ID]*peerAgg)}
	g.aggs[id.HeaderRoot] = a
	w.aggs[id] = a
	w.stat(func(s *Stats) { s.Tracked = len(w.aggs) })
	w.at(a.start.Add(w.cfg.RequestDelay), func() {
		if !a.removed {
			w.reqDirty[a] = struct{}{}
		}
	})
	w.at(w.windowEnd(id.Slot), func() { w.removeAggregate(a) })
	return a
}

func (w *Woof) removeAggregate(a *aggregate) {
	if a.removed {
		return
	}
	a.removed = true
	for _, m := range a.buf {
		w.drop(m.from, Ignore, ReasonOtherHeader)
	}
	if a.pending != nil {
		w.drop(a.pending.from, Ignore, ReasonOtherHeader)
	}
	a.buf, a.pending = nil, nil
	delete(w.aggs, a.id)
	delete(w.reqDirty, a)
	delete(w.annDirty, a)
	g := a.g
	delete(g.aggs, a.id.HeaderRoot)
	for p, x := range g.latest {
		if x == a {
			delete(g.latest, p)
		}
	}
	if g.held == a {
		g.held = nil
	}
	if len(g.aggs) == 0 && w.groups[g.key] == g {
		delete(w.groups, g.key)
	}
	for _, ps := range w.peers {
		w.purge(ps, a)
	}
	w.stat(func(s *Stats) { s.Tracked = len(w.aggs) })
}

func (w *Woof) purge(ps *peerState, a *aggregate) {
	if _, ok := ps.metaSet[a]; ok {
		delete(ps.metaSet, a)
		ps.meta = slices.DeleteFunc(ps.meta, func(x *aggregate) bool { return x == a })
	}
	ps.serve = slices.DeleteFunc(ps.serve, func(r chunkRef) bool { return r.a == a })
	ps.push = slices.DeleteFunc(ps.push, func(r chunkRef) bool { return r.a == a })
}

// link applies the bound on aggregates without a header: a peer is linked to the latest one it sent a message about.
func (w *Woof) link(a *aggregate, from peer.ID) {
	if a.header != nil {
		return
	}
	g := a.g
	prev := g.latest[from]
	if prev == a {
		return
	}
	g.latest[from] = a
	if prev == nil {
		return
	}
	if pa := prev.peers[from]; pa != nil {
		for _, o := range slices.Clone(pa.out) {
			w.releaseOut(prev, pa, o.idx)
		}
		delete(prev.peers, from)
		if ps := w.peers[from]; ps != nil {
			w.purge(ps, prev)
		}
	}
	w.maybeDrop(prev)
}

func (w *Woof) maybeDrop(a *aggregate) {
	if !a.removed && a.header == nil && len(a.peers) == 0 && a.pending == nil && len(a.buf) == 0 {
		w.removeAggregate(a)
	}
}

// hold makes a the aggregate of its slot and aggregator and stops tracking the others.
func (w *Woof) hold(a *aggregate, header []byte, root Root) {
	a.header, a.root = header, root
	g := a.g
	g.held = a
	for _, o := range g.aggs {
		if o != a {
			w.removeAggregate(o)
		}
	}
	clear(g.latest)
}

func (w *Woof) publish(id AggregateID, header []byte, chunks *[TotalProofChunks]ProofChunk, root Root) {
	if g := w.groups[groupKey{id.Slot, id.AggregatorIndex}]; g != nil && g.held != nil && g.held.id != id {
		return
	}
	a := w.aggs[id]
	if a == nil {
		a = w.newAggregate(id)
	}
	if a.own || a.complete {
		return
	}
	a.own = true
	if a.header == nil {
		w.hold(a, header, root)
	}
	for i := range chunks {
		if !has(a.have, uint8(i)) {
			w.store(a, chunks[i])
		}
	}
}

// Messages.

func (w *Woof) handleMessage(from peer.ID, msg *pb.ObjectPieces) {
	size := frameSize(msg)
	kind := KindMetadata
	if msg.Pieces != nil {
		kind = KindChunk
	}
	if size > MaxMessageSize {
		w.count(false, from, AggregateID{}, kind, size, 0)
		w.drop(from, Reject, ReasonMalformed)
		return
	}
	id, err := UnmarshalAggregateID(msg.ObjectID)
	var md *ProofChunkMetadata
	if err == nil && msg.PiecesMetadata != nil {
		var m ProofChunkMetadata
		m, err = UnmarshalProofChunkMetadata(msg.PiecesMetadata)
		md = &m
	}
	var piece *AggregatePiece
	if err == nil && msg.Pieces != nil {
		var p AggregatePiece
		p, err = DecodePieces(msg.Pieces)
		piece = &p
	}
	hl := 0
	if err == nil && piece != nil && piece.SignedHeader != nil {
		kind, hl = KindHeaderChunk, len(piece.SignedHeader)
	}
	w.count(false, from, id, kind, size, hl)
	if err != nil {
		w.drop(from, Reject, ReasonMalformed)
		return
	}
	if md == nil && piece == nil {
		return
	}
	if !w.slotOK(id.Slot, time.Now()) {
		w.drop(from, Ignore, ReasonSlot)
		return
	}
	a := w.aggs[id]
	if a == nil {
		if g := w.groups[groupKey{id.Slot, id.AggregatorIndex}]; g != nil && g.held != nil {
			w.drop(from, Ignore, ReasonOtherHeader)
			return
		}
		if res := w.app.CheckID(id); res != Accept {
			w.drop(from, res, ReasonID)
			return
		}
		a = w.newAggregate(id)
	}
	m := bufMsg{from: from, md: md, piece: piece}
	if a.pending != nil {
		if len(a.buf) >= w.cfg.MaxBuffered {
			w.drop(from, Ignore, ReasonBuffer)
			return
		}
		a.buf = append(a.buf, m)
		return
	}
	w.process(a, m)
}

// process handles one message about a. A header check keeps the message, and the later ones, until its result.
func (w *Woof) process(a *aggregate, m bufMsg) {
	w.link(a, m.from)
	if m.piece != nil {
		if a.header == nil {
			h := m.piece.SignedHeader
			switch {
			case h == nil:
				w.drop(m.from, Ignore, ReasonNoHeader)
				return
			case a.verified != nil && bytes.Equal(h, a.verified):
				if !w.checkChunk(a, m.from, m.piece.Chunk, h, a.verifiedRoot) {
					return
				}
			default:
				w.seq++
				a.pending, a.pendingSeq = &m, w.seq
				w.stat(func(s *Stats) { s.HeaderChecks++ })
				w.app.VerifyHeader(HeaderRequest{ID: a.id, Header: h, seq: w.seq})
				return
			}
		} else {
			if m.piece.SignedHeader != nil {
				w.stat(func(s *Stats) { s.DuplicateHeaders++ })
			}
			if !w.checkChunk(a, m.from, m.piece.Chunk, nil, a.root) {
				return
			}
		}
	}
	if m.md != nil {
		w.processMetadata(a, m.from, *m.md)
	}
}

func (w *Woof) headerResult(req HeaderRequest, res Result, root Root) {
	a := w.aggs[req.ID]
	if a == nil || a.pending == nil || a.pendingSeq != req.seq {
		return
	}
	m := *a.pending
	a.pending = nil
	switch res {
	case Accept:
		a.verified, a.verifiedRoot = req.Header, root
		if w.checkChunk(a, m.from, m.piece.Chunk, req.Header, root) && m.md != nil {
			w.processMetadata(a, m.from, *m.md)
		}
	default:
		w.drop(m.from, res, ReasonHeader)
	}
	for len(a.buf) > 0 && a.pending == nil && !a.removed {
		m := a.buf[0]
		a.buf[0] = bufMsg{}
		a.buf = a.buf[1:]
		if res != Accept && a.header == nil && m.piece != nil && bytes.Equal(m.piece.SignedHeader, req.Header) {
			w.drop(m.from, res, ReasonHeader)
			continue
		}
		w.process(a, m)
	}
	if len(a.buf) == 0 {
		a.buf = nil
	}
	w.maybeDrop(a)
}

// checkChunk applies the chunk rules. If header is not nil, the node holds it when the chunk is valid.
func (w *Woof) checkChunk(a *aggregate, from peer.ID, c ProofChunk, header []byte, root Root) bool {
	if c.Index >= TotalProofChunks {
		w.drop(from, Reject, ReasonIndex)
		return false
	}
	pa := w.peerAgg(a, from)
	if has(pa.sentBy, c.Index) {
		w.drop(from, Reject, ReasonRepeat)
		return false
	}
	pa.sentBy |= 1 << c.Index
	w.releaseOut(a, pa, c.Index)
	w.stat(func(s *Stats) { s.ChunksReceived++ })
	if has(a.have, c.Index) {
		if !bytes.Equal(a.chunks[c.Index], c.Chunk) {
			w.drop(from, Reject, ReasonInclusionProof)
			return false
		}
		pa.knowsHeader = true
		w.stat(func(s *Stats) {
			s.DuplicateChunks++
			s.DuplicateChunkBytes += int64(len(c.Chunk))
		})
		return true
	}
	if !VerifyProofChunkInclusionProof(c, root) {
		w.drop(from, Reject, ReasonInclusionProof)
		return false
	}
	if header != nil && a.header == nil {
		w.hold(a, header, root)
	}
	pa.knowsHeader = true
	w.store(a, c)
	return true
}

func (w *Woof) store(a *aggregate, c ProofChunk) {
	i := c.Index
	a.chunks[i], a.proofs[i] = c.Chunk, c.InclusionProof
	a.have |= 1 << i
	a.maxLen = max(a.maxLen, len(c.Chunk))
	if a.firstValid.IsZero() {
		a.firstValid = time.Now()
	}
	w.annDirty[a] = struct{}{}
	w.push(a, i)
	if a.have == allChunks && !a.complete {
		w.completeAggregate(a)
	}
}

func (w *Woof) completeAggregate(a *aggregate) {
	a.complete = true
	if a.own {
		return
	}
	w.stat(func(s *Stats) { s.Completed++ })
	proof, ok := ReconstructProof(&a.chunks)
	if !ok {
		w.invalidate(a)
		return
	}
	w.seq++
	a.verifySeq = w.seq
	w.app.VerifyAggregate(AggregateRequest{ID: a.id, Header: a.header, Proof: proof, seq: w.seq})
}

func (w *Woof) aggregateResult(req AggregateRequest, valid bool) {
	a := w.aggs[req.ID]
	if a == nil || a.verifySeq != req.seq || valid {
		return
	}
	w.invalidate(a)
}

// invalidate stops pushes and requests of an invalid aggregate. The node still serves its chunks.
func (w *Woof) invalidate(a *aggregate) {
	a.invalid = true
	w.stat(func(s *Stats) { s.Invalid++ })
}

func (w *Woof) processMetadata(a *aggregate, from peer.ID, md ProofChunkMetadata) {
	pa := w.peerAgg(a, from)
	if md.Have&pa.announced != pa.announced {
		w.drop(from, Reject, ReasonHave)
		return
	}
	if md.Request&(md.Have|pa.announced|pa.sentBy) != 0 {
		w.drop(from, Reject, ReasonRequest)
		return
	}
	if md.Have != pa.announced {
		pa.announced = md.Have
		pa.knowsHeader = true
		if md.Have&^a.have != 0 {
			w.reqDirty[a] = struct{}{}
		}
	}
	if md.Request == 0 || a.header == nil {
		return
	}
	ps := w.peer(from)
	if ps == nil {
		return
	}
	forEach(md.Request, func(i uint8) {
		if !has(a.have, i) || has(pa.sentTo|pa.serveQ, i) {
			return
		}
		if w.cfg.ServeLimit > 0 && pa.serving >= w.cfg.ServeLimit {
			w.stat(func(s *Stats) { s.RequestsIgnored++ })
			return
		}
		pa.serving++
		pa.serveQ |= 1 << i
		ps.serve = append(ps.serve, chunkRef{a, i})
		w.dirty[ps] = struct{}{}
	})
}

// Dissemination.

func (w *Woof) pushAllowed(a *aggregate) bool {
	return !a.invalid && (a.own || time.Since(a.firstValid) < w.cfg.PushPhase)
}

// push queues chunk i to PushPeers peers that are not known to hold it, with the fewest pending messages first.
func (w *Woof) push(a *aggregate, i uint8) {
	if w.cfg.PushPeers == 0 || !w.pushAllowed(a) {
		return
	}
	type cand struct {
		ps  *peerState
		pa  *peerAgg
		key [2]int
	}
	var cands []cand
	for id, ps := range w.peers {
		pa := w.peerAgg(a, id)
		if has(pa.known()|pa.pushQ|pa.serveQ, i) {
			continue
		}
		cands = append(cands, cand{ps, pa, [2]int{ps.pending(), pa.pushed}})
	}
	w.rng.Shuffle(len(cands), func(x, y int) { cands[x], cands[y] = cands[y], cands[x] })
	slices.SortStableFunc(cands, func(x, y cand) int {
		if x.key[0] != y.key[0] {
			return x.key[0] - y.key[0]
		}
		return x.key[1] - y.key[1]
	})
	for _, c := range cands[:min(w.cfg.PushPeers, len(cands))] {
		c.pa.pushQ |= 1 << i
		c.pa.pushed++
		c.ps.push = append(c.ps.push, chunkRef{a, i})
		w.dirty[c.ps] = struct{}{}
	}
}

func (w *Woof) announce() {
	for a := range w.annDirty {
		delete(w.annDirty, a)
		for id, ps := range w.peers {
			if pa := a.peers[id]; pa == nil || !pa.toldOnce || pa.told != a.have {
				w.queueMeta(ps, a)
			}
		}
	}
}

func (w *Woof) queueMeta(ps *peerState, a *aggregate) {
	if _, ok := ps.metaSet[a]; ok {
		return
	}
	ps.metaSet[a] = struct{}{}
	ps.meta = append(ps.meta, a)
	w.dirty[ps] = struct{}{}
}

// schedule requests missing chunks of a from peers that announced them, rarest first.
// It asks a peer for a chunk again only if it asked each peer that announced the chunk.
func (w *Woof) schedule(a *aggregate) {
	if a.complete || a.invalid || a.stopped || a.own || time.Since(a.start) < w.cfg.RequestDelay {
		return
	}
	missing := allChunks &^ a.have &^ a.reqd
	if missing == 0 {
		return
	}
	type src struct {
		ps *peerState
		pa *peerAgg
	}
	var free []src
	var count [TotalProofChunks]int
	var fresh uint64
	for id, pa := range a.peers {
		ps := w.peers[id]
		if ps == nil || pa.announced&missing == 0 {
			continue
		}
		forEach(pa.announced&missing, func(i uint8) { count[i]++ })
		fresh |= pa.announced & missing &^ pa.asked
		if len(pa.out) < w.cfg.MaxRequestsPerPeer {
			free = append(free, src{ps, pa})
		}
	}
	if len(free) == 0 {
		return
	}
	var idxs []uint8
	forEach(missing, func(i uint8) {
		if count[i] > 0 {
			idxs = append(idxs, i)
		}
	})
	w.rng.Shuffle(len(idxs), func(x, y int) { idxs[x], idxs[y] = idxs[y], idxs[x] })
	slices.SortStableFunc(idxs, func(x, y uint8) int { return count[x] - count[y] })
	for _, i := range idxs {
		best := -1
		for k, s := range free {
			if !has(s.pa.announced, i) || (has(fresh, i) && has(s.pa.asked, i)) {
				continue
			}
			if best < 0 || s.ps.pending() < free[best].ps.pending() {
				best = k
			}
		}
		if best < 0 {
			continue
		}
		s := free[best]
		s.pa.out = append(s.pa.out, &outReq{idx: i})
		s.pa.reqPending |= 1 << i
		s.pa.asked |= 1 << i
		a.reqd |= 1 << i
		w.queueMeta(s.ps, a)
		if len(s.pa.out) >= w.cfg.MaxRequestsPerPeer {
			free = slices.Delete(free, best, best+1)
			if len(free) == 0 {
				return
			}
		}
	}
}

func (w *Woof) releaseOut(a *aggregate, pa *peerAgg, i uint8) {
	o := pa.findOut(i)
	if o == nil {
		return
	}
	o.done = true
	pa.out = slices.DeleteFunc(pa.out, func(x *outReq) bool { return x == o })
	pa.reqPending &^= 1 << i
	a.reqd &^= 1 << i
	w.reqDirty[a] = struct{}{}
}

func (w *Woof) expire(a *aggregate, pa *peerAgg, o *outReq) {
	if a.removed || o.done {
		return
	}
	if !has(a.have, o.idx) {
		w.stat(func(s *Stats) { s.RequestExpiries++ })
	}
	w.releaseOut(a, pa, o.idx)
}

func (w *Woof) requestTimeout(a *aggregate) time.Duration {
	n := a.maxLen
	if n == 0 {
		n = MaxProofChunkSize
	}
	return w.cfg.RequestTimeout + time.Duration(n)*w.cfg.RequestTimeoutPerByte
}

// Sending.

func (w *Woof) flushDirty() {
	for len(w.dirty) > 0 {
		for ps := range w.dirty {
			delete(w.dirty, ps)
			if w.peers[ps.id] == ps {
				w.flush(ps)
			}
		}
	}
}

func (w *Woof) flush(ps *peerState) {
	if !ps.queued() {
		return
	}
	c, err := w.topic.GetPeerCapacity(ps.id)
	if errors.Is(err, waggle.ErrPeerNotFound) {
		w.removePeer(ps)
		return
	}
	for ; err == nil && c > 0; c-- {
		if !w.sendNext(ps) {
			return
		}
	}
}

func (w *Woof) sendNext(ps *peerState) bool {
	for len(ps.meta) > 0 {
		a := ps.meta[0]
		ps.meta = ps.meta[1:]
		delete(ps.metaSet, a)
		if !a.removed && w.sendMeta(ps, a) {
			return true
		}
	}
	for len(ps.serve) > 0 {
		r := ps.serve[0]
		ps.serve = ps.serve[1:]
		pa := w.peerAgg(r.a, ps.id)
		pa.serveQ &^= 1 << r.idx
		pa.serving = max(pa.serving-1, 0)
		if r.a.removed || has(pa.sentTo, r.idx) {
			continue
		}
		w.stat(func(s *Stats) { s.Served++ })
		w.sendChunk(ps, r.a, pa, r.idx)
		return true
	}
	for len(ps.push) > 0 {
		r := ps.push[0]
		ps.push = ps.push[1:]
		pa := w.peerAgg(r.a, ps.id)
		pa.pushQ &^= 1 << r.idx
		if r.a.removed || has(pa.known(), r.idx) || !w.pushAllowed(r.a) {
			continue
		}
		w.stat(func(s *Stats) { s.Pushed++ })
		w.sendChunk(ps, r.a, pa, r.idx)
		return true
	}
	return false
}

// sendMeta sends have and the pending requests. It returns false if there is nothing to tell.
func (w *Woof) sendMeta(ps *peerState, a *aggregate) bool {
	pa := w.peerAgg(a, ps.id)
	forEach(pa.reqPending&a.have, func(i uint8) { w.releaseOut(a, pa, i) })
	reqs := pa.reqPending
	if reqs == 0 && (a.have == 0 || (pa.toldOnce && pa.told == a.have)) {
		return false
	}
	if reqs == 0 && pa.known() == allChunks {
		w.stat(func(s *Stats) { s.AnnouncesToComplete++ })
	}
	at := time.Now().Add(w.requestTimeout(a))
	forEach(reqs, func(i uint8) {
		if o := pa.findOut(i); o != nil {
			o.sent = true
			w.at(at, func() { w.expire(a, pa, o) })
		}
	})
	pa.reqPending = 0
	pa.told, pa.toldOnce = a.have, true
	if reqs != 0 {
		w.stat(func(s *Stats) { s.RequestsSent += int64(ones(reqs)) })
	}
	md := ProofChunkMetadata{Have: a.have, Request: reqs}
	w.send(ps, a.id, KindMetadata, &pb.ObjectPieces{ObjectID: a.raw, PiecesMetadata: md.Marshal()}, 0)
	return true
}

func (w *Woof) sendChunk(ps *peerState, a *aggregate, pa *peerAgg, i uint8) {
	piece := AggregatePiece{Chunk: ProofChunk{Index: i, Chunk: a.chunks[i], InclusionProof: a.proofs[i]}}
	kind, hl := KindChunk, 0
	if !pa.knowsHeader {
		piece.SignedHeader = a.header
		kind, hl = KindHeaderChunk, len(a.header)
	}
	pa.sentTo |= 1 << i
	pa.knowsHeader = true
	w.send(ps, a.id, kind, &pb.ObjectPieces{ObjectID: a.raw, Pieces: EncodePieces(piece)}, hl)
}

func (w *Woof) send(ps *peerState, id AggregateID, kind Kind, msg *pb.ObjectPieces, headerLen int) {
	w.count(true, ps.id, id, kind, frameSize(msg), headerLen)
	ps.inflight++
	w.topic.SendMessage(ps.id, msg)
}
