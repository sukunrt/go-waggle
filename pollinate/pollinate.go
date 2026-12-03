// Package pollinate implements the Pollinate protocol. It broadcasts attestations over one waggle topic.
package pollinate

import (
	"bytes"
	"context"
	"errors"
	"math/bits"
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
	// KindAvailable is a message with available metadata.
	KindAvailable Kind = iota
	// KindRequests is a message with requests metadata.
	KindRequests
	// KindSync is a sync request.
	KindSync
	// KindPieces is a message with pieces.
	KindPieces
	// NumKinds is the number of kinds.
	NumKinds
)

func (k Kind) String() string {
	switch k {
	case KindAvailable:
		return "available"
	case KindRequests:
		return "requests"
	case KindSync:
		return "sync"
	case KindPieces:
		return "pieces"
	}
	return "unknown"
}

// SendQueueSize is the recommended waggle send queue size for the topic of a node.
// A small queue keeps the pieces in the node, which can drop them if the peer gets them from a different peer.
const SendQueueSize = 2

// Config holds the protocol parameters.
type Config struct {
	// DMD is the number of peers that get the available sets on each MDTick.
	DMD    int
	MDTick time.Duration
	// DSync is the number of random peers that get a sync request on each SyncTick. SyncTick 0 turns sync off.
	DSync    int
	SyncTick time.Duration
	// RequestTimeout is the time after which a sent request expires.
	RequestTimeout time.Duration
	// DForward is the number of peers that get a received piece that no other peer is known to have.
	DForward int
	// DPublish is the number of peers that get a local attestation.
	DPublish int
	// BatchSize is the maximum number of pieces in one message.
	BatchSize int
	// SignatureSize is the size of the signature in a piece.
	SignatureSize int
	// OnMessage is called for each sent and received message. It can be nil. It must not block.
	OnMessage func(sent bool, p peer.ID, kind Kind, bytes int)
}

// DefaultConfig returns the recommended parameters.
func DefaultConfig() Config {
	return Config{
		DMD:            10,
		MDTick:         50 * time.Millisecond,
		DSync:          1,
		SyncTick:       500 * time.Millisecond,
		RequestTimeout: 500 * time.Millisecond,
		DForward:       1,
		DPublish:       8,
		BatchSize:      2,
		SignatureSize:  2404,
	}
}

func (c Config) validate() error {
	if c.MDTick <= 0 || c.RequestTimeout <= 0 || c.SyncTick < 0 {
		return errors.New("pollinate: MDTick and RequestTimeout must be positive, SyncTick must not be negative")
	}
	if c.BatchSize <= 0 || c.SignatureSize <= 0 {
		return errors.New("pollinate: BatchSize and SignatureSize must be positive")
	}
	if c.DMD < 0 || c.DSync < 0 || c.DForward < 0 || c.DPublish < 0 {
		return errors.New("pollinate: peer counts must not be negative")
	}
	return nil
}

// App is the application. Pollinate calls it from one goroutine. The calls must not block.
type App interface {
	// CommitteeSize gives the committee size of an object. ok is false if the node does not accept the object.
	CommitteeSize(id ObjectID) (n int, ok bool)
	// Position gives the committee position of an attester. It must be fast.
	Position(id ObjectID, attester uint64) (pos int, ok bool)
	// Validate starts the validation of a received piece. The app calls Accept or Reject later.
	Validate(from peer.ID, id ObjectID, pos int, piece Piece)
}

// Traffic counts messages and their marshaled ObjectPieces bytes.
type Traffic struct {
	Msgs  int64
	Bytes int64
}

// Stats holds the counters of a node.
type Stats struct {
	// Sent and Received are indexed by Kind.
	Sent           [NumKinds]Traffic
	Received       [NumKinds]Traffic
	PiecesSent     int64
	PiecesReceived int64
	// Duplicates counts received pieces that the node had or was validating. DuplicateBytes counts their piece bytes.
	Duplicates     int64
	DuplicateBytes int64
	// RequestsSent counts the requested positions.
	RequestsSent    int64
	RequestExpiries int64
	// PiecesForwarded and PiecesPublished count the piece copies that the forward rule and Publish queue.
	PiecesForwarded int64
	PiecesPublished int64
	// Invalid counts the messages, fields and pieces that the node ignores because they are not valid.
	Invalid int64
}

type incoming struct {
	from peer.ID
	msg  *pb.ObjectPieces
}

// Pollinate runs the protocol on one waggle topic.
type Pollinate struct {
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

	subMu    sync.Mutex
	topicSub bool

	statsMu sync.Mutex
	stats   Stats

	rng      *rand.Rand
	objects  map[ObjectID]*object
	peers    map[peer.ID]*peerState
	notPeers map[peer.ID]struct{}
	dirty    map[*peerState]struct{}
	expQ     []expiry
	expTimer *time.Timer

	subscribed bool
}

type peerState struct {
	id           peer.ID
	lastAnnounce time.Time
	syncReq      bool
	reqs         posQueue
	pieces       posQueue
	ann          annQueue
}

func (ps *peerState) queued() bool {
	return ps.syncReq || len(ps.reqs.order) > 0 || len(ps.ann.order) > 0 || len(ps.pieces.order) > 0
}

// peerObject is what the node knows about one peer for one object.
type peerObject struct {
	has     bitlist
	queued  bitlist
	toldVer uint64
}

type request struct {
	peer  peer.ID
	asked []peer.ID
	sent  bool
	gen   uint64
}

type object struct {
	id         ObjectID
	raw        []byte
	n          int
	removed    bool
	have       bitlist
	validating bitlist
	from       map[int]peer.ID
	pieces     []Piece
	count      int
	ver        uint64
	peers      map[peer.ID]*peerObject
	reqs       map[int]*request
}

func (o *object) peer(id peer.ID) *peerObject {
	po := o.peers[id]
	if po == nil {
		po = &peerObject{has: newBitlist(o.n), queued: newBitlist(o.n)}
		o.peers[id] = po
	}
	return po
}

type expiry struct {
	o   *object
	pos int
	r   *request
	gen uint64
	at  time.Time
}

// New returns a node on topic. Call Start to run it. New panics if cfg is not valid.
// Give OnSendComplete to the topic as onSendComplete to send queued messages without delay.
func New(topic *waggle.Topic, cfg Config, app App) *Pollinate {
	if err := cfg.validate(); err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Pollinate{
		topic:    topic,
		cfg:      cfg,
		app:      app,
		ctx:      ctx,
		cancel:   cancel,
		incoming: make(chan incoming, 64),
		wake:     make(chan struct{}, 1),
		rng:      rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		objects:  make(map[ObjectID]*object),
		peers:    make(map[peer.ID]*peerState),
		notPeers: make(map[peer.ID]struct{}),
		dirty:    make(map[*peerState]struct{}),
	}
}

// Start starts the goroutines of the node.
func (p *Pollinate) Start() {
	p.wg.Go(p.run)
	p.wg.Go(p.receive)
}

// Close stops the node and closes the topic.
func (p *Pollinate) Close() {
	p.closeOnce.Do(func() {
		p.cancel()
		p.topic.Close()
		p.wg.Wait()
	})
}

// Subscribe subscribes the node to the topic. Then the node announces, syncs and requests attestations.
func (p *Pollinate) Subscribe() error {
	p.subMu.Lock()
	defer p.subMu.Unlock()
	if p.topicSub {
		return nil
	}
	if err := p.topic.Subscribe(); err != nil {
		return err
	}
	p.topicSub = true
	p.post(func() { p.subscribed = true })
	return nil
}

// Unsubscribe unsubscribes the node from the topic. The node drops its open requests and keeps its attestations.
func (p *Pollinate) Unsubscribe() {
	p.subMu.Lock()
	defer p.subMu.Unlock()
	if !p.topicSub {
		return
	}
	p.topicSub = false
	p.post(p.unsubscribe)
	p.topic.Unsubscribe()
}

// Publish sends a local attestation to DPublish peers.
func (p *Pollinate) Publish(id ObjectID, pos int, piece Piece) {
	piece.Signature = slices.Clone(piece.Signature)
	p.post(func() { p.publish(id, pos, piece) })
}

// Accept tells the node that the piece at pos is valid.
func (p *Pollinate) Accept(id ObjectID, pos int) {
	p.post(func() { p.accept(id, pos) })
}

// Reject tells the node that the piece at pos is not valid.
func (p *Pollinate) Reject(id ObjectID, pos int) {
	p.post(func() { p.reject(id, pos) })
}

// RemoveObject removes all state of the object.
func (p *Pollinate) RemoveObject(id ObjectID) {
	p.post(func() { p.removeObject(id) })
}

// OnSendComplete tells the node that a message to peer id left the waggle send queue.
func (p *Pollinate) OnSendComplete(_ context.Context, id peer.ID) {
	p.post(func() { p.ready(id) })
}

// Stats returns a copy of the counters.
func (p *Pollinate) Stats() Stats {
	p.statsMu.Lock()
	defer p.statsMu.Unlock()
	return p.stats
}

func (p *Pollinate) post(f func()) {
	p.inboxMu.Lock()
	p.inbox = append(p.inbox, f)
	p.inboxMu.Unlock()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

func (p *Pollinate) drainInbox() {
	p.inboxMu.Lock()
	fs := p.inbox
	p.inbox = nil
	p.inboxMu.Unlock()
	for _, f := range fs {
		f()
	}
}

func (p *Pollinate) unsubscribe() {
	p.subscribed = false
	for _, o := range p.objects {
		clear(o.reqs)
	}
	for _, ps := range p.peers {
		ps.syncReq = false
		ps.reqs = posQueue{}
		ps.ann = annQueue{}
	}
	p.expQ = nil
	p.expTimer.Stop()
}

func (p *Pollinate) stat(f func(s *Stats)) {
	p.statsMu.Lock()
	f(&p.stats)
	p.statsMu.Unlock()
}

func (p *Pollinate) invalid() {
	p.stat(func(s *Stats) { s.Invalid++ })
}

func (p *Pollinate) count(sent bool, id peer.ID, kind Kind, size int) {
	p.stat(func(s *Stats) {
		t := &s.Received[kind]
		if sent {
			t = &s.Sent[kind]
		}
		t.Msgs++
		t.Bytes += int64(size)
	})
	if p.cfg.OnMessage != nil {
		p.cfg.OnMessage(sent, id, kind, size)
	}
}

func (p *Pollinate) receive() {
	for {
		from, msg := p.topic.ReceiveMessage()
		if msg == nil {
			return
		}
		select {
		case p.incoming <- incoming{from: from, msg: msg}:
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *Pollinate) jitter(d time.Duration) time.Duration {
	return time.Duration(p.rng.Int64N(int64(d)))
}

func (p *Pollinate) run() {
	p.expTimer = time.NewTimer(time.Hour)
	p.expTimer.Stop()
	defer p.expTimer.Stop()
	md := time.NewTimer(p.jitter(p.cfg.MDTick))
	defer md.Stop()
	var syncC <-chan time.Time
	var syncT *time.Timer
	if p.cfg.SyncTick > 0 {
		syncT = time.NewTimer(p.jitter(p.cfg.SyncTick))
		defer syncT.Stop()
		syncC = syncT.C
	}
	p.refreshPeers()
	for {
		select {
		case <-p.ctx.Done():
			return
		case in := <-p.incoming:
			p.handleMessage(in.from, in.msg)
		case <-p.wake:
			p.drainInbox()
		case <-md.C:
			p.refreshPeers()
			p.announce()
			for _, ps := range p.peers {
				if ps.queued() {
					p.markDirty(ps)
				}
			}
			md.Reset(p.cfg.MDTick)
		case <-syncC:
			p.sendSync()
			syncT.Reset(p.cfg.SyncTick)
		case <-p.expTimer.C:
			p.expire()
		}
		p.flushDirty()
	}
}

func (p *Pollinate) refreshPeers() {
	clear(p.notPeers)
	seen := make(map[peer.ID]bool, len(p.peers))
	for _, id := range p.topic.PeersWithCapacity() {
		seen[id] = true
		if p.peers[id] == nil {
			p.addPeer(id)
		}
	}
	for id, ps := range p.peers {
		if seen[id] {
			continue
		}
		if _, err := p.topic.GetPeerCapacity(id); errors.Is(err, waggle.ErrPeerNotFound) {
			p.removePeer(ps)
		}
	}
}

func (p *Pollinate) peer(id peer.ID) *peerState {
	if ps := p.peers[id]; ps != nil {
		return ps
	}
	if _, ok := p.notPeers[id]; ok {
		return nil
	}
	if _, err := p.topic.GetPeerCapacity(id); err != nil {
		p.notPeers[id] = struct{}{}
		return nil
	}
	return p.addPeer(id)
}

func (p *Pollinate) addPeer(id peer.ID) *peerState {
	ps := &peerState{id: id}
	p.peers[id] = ps
	delete(p.notPeers, id)
	return ps
}

func (p *Pollinate) removePeer(ps *peerState) {
	delete(p.peers, ps.id)
	delete(p.dirty, ps)
	for _, o := range p.objects {
		delete(o.peers, ps.id)
		for pos, r := range o.reqs {
			if r.peer == ps.id {
				p.rerequest(o, pos, r, ps.id)
			}
		}
	}
}

func (p *Pollinate) markDirty(ps *peerState) {
	p.dirty[ps] = struct{}{}
}

func (p *Pollinate) ready(id peer.ID) {
	if ps := p.peers[id]; ps != nil && ps.queued() {
		p.markDirty(ps)
	}
}

func (p *Pollinate) newObject(id ObjectID) *object {
	n, ok := p.app.CommitteeSize(id)
	if !ok || n <= 0 || n > MaxCommitteeSize {
		return nil
	}
	o := &object{
		id:         id,
		raw:        id.marshal(),
		n:          n,
		have:       newBitlist(n),
		validating: newBitlist(n),
		from:       make(map[int]peer.ID),
		pieces:     make([]Piece, n),
		peers:      make(map[peer.ID]*peerObject),
		reqs:       make(map[int]*request),
	}
	p.objects[id] = o
	return o
}

func (p *Pollinate) removeObject(id ObjectID) {
	o := p.objects[id]
	if o == nil {
		return
	}
	o.removed = true
	delete(p.objects, id)
	for _, ps := range p.peers {
		ps.reqs.remove(o)
		ps.pieces.remove(o)
		ps.ann.remove(o)
	}
}

func kindOf(md metadata, pieces []Piece) Kind {
	switch {
	case len(pieces) > 0:
		return KindPieces
	case md.syncMe:
		return KindSync
	case len(md.requests) > 0:
		return KindRequests
	default:
		return KindAvailable
	}
}

func (p *Pollinate) handleMessage(from peer.ID, msg *pb.ObjectPieces) {
	size := proto.Size(msg)
	if bytes.Equal(msg.ObjectID, syncObjectID) {
		md, err := unmarshalMetadata(msg.PiecesMetadata)
		if err != nil || !md.syncMe {
			p.invalid()
			return
		}
		p.count(false, from, KindSync, size)
		if ps := p.peer(from); ps != nil {
			p.queueSyncReply(ps)
		}
		return
	}
	id, err := unmarshalObjectID(msg.ObjectID)
	if err != nil {
		p.invalid()
		return
	}
	var md metadata
	if len(msg.PiecesMetadata) > 0 {
		if md, err = unmarshalMetadata(msg.PiecesMetadata); err != nil {
			p.invalid()
			return
		}
	}
	pieces, err := unmarshalPieces(msg.Pieces, p.cfg.SignatureSize)
	if err != nil {
		p.invalid()
		return
	}
	p.count(false, from, kindOf(md, pieces), size)

	ps := p.peer(from)
	if md.syncMe && ps != nil {
		p.queueSyncReply(ps)
	}
	o := p.objects[id]
	if o == nil {
		if len(pieces) == 0 && md.available.count() == 0 {
			return
		}
		if o = p.newObject(id); o == nil {
			return
		}
	}
	if len(pieces) > 0 {
		p.handlePieces(ps, from, o, pieces)
	}
	if ps == nil {
		return
	}
	if md.available.n > 0 {
		if md.available.n != o.n {
			p.invalid()
		} else {
			p.handleAvailable(ps, o, md.available)
		}
	}
	if len(md.requests) > 0 {
		p.handleRequests(ps, o, md.requests)
	}
}

func (p *Pollinate) handlePieces(ps *peerState, from peer.ID, o *object, pieces []Piece) {
	pieceSize := int64(8 + p.cfg.SignatureSize)
	for _, pc := range pieces {
		pos, ok := p.app.Position(o.id, pc.AttesterIndex)
		if !ok || pos < 0 || pos >= o.n {
			p.invalid()
			continue
		}
		dup := o.have.get(pos) || o.validating.get(pos)
		p.stat(func(s *Stats) {
			s.PiecesReceived++
			if dup {
				s.Duplicates++
				s.DuplicateBytes += pieceSize
			}
		})
		if ps != nil {
			o.peer(ps.id).has.set(pos)
		}
		if dup {
			continue
		}
		o.validating.set(pos)
		o.from[pos] = from
		o.pieces[pos] = pc
		p.app.Validate(from, o.id, pos, pc)
	}
}

func (p *Pollinate) handleAvailable(ps *peerState, o *object, av bitlist) {
	po := o.peer(ps.id)
	po.has.or(av)
	if !p.subscribed {
		return
	}
	queued := false
	for i, b := range po.has.bits {
		b &^= o.have.bits[i] | o.validating.bits[i]
		for b != 0 {
			pos := i*8 + bits.TrailingZeros8(b)
			b &= b - 1
			if o.reqs[pos] != nil {
				continue
			}
			o.reqs[pos] = &request{peer: ps.id, asked: []peer.ID{ps.id}}
			ps.reqs.push(o, pos)
			queued = true
		}
	}
	if queued {
		p.markDirty(ps)
	}
}

func (p *Pollinate) handleRequests(ps *peerState, o *object, reqs []uint16) {
	po := o.peer(ps.id)
	queued, bad := false, false
	for _, r := range reqs {
		pos := int(r)
		if pos >= o.n {
			bad = true
			continue
		}
		if !o.have.get(pos) || po.queued.get(pos) {
			continue
		}
		po.queued.set(pos)
		ps.pieces.push(o, pos)
		queued = true
	}
	if bad {
		p.invalid()
	}
	if queued {
		p.markDirty(ps)
	}
}

func (p *Pollinate) queueSyncReply(ps *peerState) {
	if !p.subscribed {
		return
	}
	for _, o := range p.objects {
		if o.count > 0 {
			ps.ann.push(o, true)
		}
	}
	p.markDirty(ps)
}

func (p *Pollinate) publish(id ObjectID, pos int, pc Piece) {
	if len(pc.Signature) != p.cfg.SignatureSize {
		return
	}
	o := p.objects[id]
	if o == nil {
		if o = p.newObject(id); o == nil {
			return
		}
	}
	if pos < 0 || pos >= o.n || o.have.get(pos) {
		return
	}
	o.validating.clear(pos)
	delete(o.from, pos)
	p.store(o, pos, pc)
	k := p.push(o, pos, p.cfg.DPublish, "")
	p.stat(func(s *Stats) { s.PiecesPublished += int64(k) })
}

func (p *Pollinate) accept(id ObjectID, pos int) {
	o := p.objects[id]
	if o == nil || !o.validating.get(pos) {
		return
	}
	from := o.from[pos]
	o.validating.clear(pos)
	delete(o.from, pos)
	p.store(o, pos, o.pieces[pos])
	for pid, po := range o.peers {
		if pid != from && po.has.get(pos) {
			return
		}
	}
	k := p.push(o, pos, p.cfg.DForward, from)
	p.stat(func(s *Stats) { s.PiecesForwarded += int64(k) })
}

func (p *Pollinate) reject(id ObjectID, pos int) {
	o := p.objects[id]
	if o == nil || !o.validating.get(pos) {
		return
	}
	from := o.from[pos]
	o.validating.clear(pos)
	delete(o.from, pos)
	o.pieces[pos] = Piece{}
	r := o.reqs[pos]
	if r != nil && r.peer != from {
		return
	}
	if r == nil {
		r = &request{asked: []peer.ID{from}}
		o.reqs[pos] = r
	}
	p.rerequest(o, pos, r, from)
}

func (p *Pollinate) store(o *object, pos int, pc Piece) {
	o.have.set(pos)
	o.pieces[pos] = pc
	o.count++
	o.ver++
	delete(o.reqs, pos)
}

func (p *Pollinate) push(o *object, pos, n int, exclude peer.ID) int {
	if n <= 0 {
		return 0
	}
	var cands []*peerState
	for id, ps := range p.peers {
		if id == exclude {
			continue
		}
		if po := o.peer(id); !po.has.get(pos) && !po.queued.get(pos) {
			cands = append(cands, ps)
		}
	}
	p.rng.Shuffle(len(cands), func(i, j int) { cands[i], cands[j] = cands[j], cands[i] })
	cands = cands[:min(n, len(cands))]
	for _, ps := range cands {
		o.peers[ps.id].queued.set(pos)
		ps.pieces.push(o, pos)
		p.markDirty(ps)
	}
	return len(cands)
}

func (p *Pollinate) rerequest(o *object, pos int, r *request, exclude peer.ID) {
	if !p.subscribed || o.have.get(pos) || o.validating.get(pos) {
		delete(o.reqs, pos)
		return
	}
	var fresh, asked []*peerState
	for id, po := range o.peers {
		ps := p.peers[id]
		if ps == nil || id == exclude || !po.has.get(pos) {
			continue
		}
		if slices.Contains(r.asked, id) {
			asked = append(asked, ps)
		} else {
			fresh = append(fresh, ps)
		}
	}
	cands := fresh
	if len(cands) == 0 {
		cands = asked
	}
	if len(cands) == 0 {
		delete(o.reqs, pos)
		return
	}
	ps := cands[p.rng.IntN(len(cands))]
	if !slices.Contains(r.asked, ps.id) {
		r.asked = append(r.asked, ps.id)
	}
	r.peer, r.sent = ps.id, false
	ps.reqs.push(o, pos)
	p.markDirty(ps)
}

func (p *Pollinate) expire() {
	now := time.Now()
	for len(p.expQ) > 0 && !p.expQ[0].at.After(now) {
		e := p.expQ[0]
		p.expQ[0] = expiry{}
		p.expQ = p.expQ[1:]
		if e.o.removed || e.o.reqs[e.pos] != e.r || e.r.gen != e.gen || !e.r.sent {
			continue
		}
		p.stat(func(s *Stats) { s.RequestExpiries++ })
		p.rerequest(e.o, e.pos, e.r, e.r.peer)
	}
	if len(p.expQ) > 0 {
		p.expTimer.Reset(time.Until(p.expQ[0].at))
	}
}

func (p *Pollinate) pushExpiry(e expiry) {
	p.expQ = append(p.expQ, e)
	if len(p.expQ) == 1 {
		p.expTimer.Reset(time.Until(e.at))
	}
}

func (p *Pollinate) announce() {
	if p.cfg.DMD == 0 || !p.subscribed {
		return
	}
	var cands []*peerState
	for _, ps := range p.peers {
		for _, o := range p.objects {
			if p.stale(ps, o) {
				cands = append(cands, ps)
				break
			}
		}
	}
	p.rng.Shuffle(len(cands), func(i, j int) { cands[i], cands[j] = cands[j], cands[i] })
	slices.SortStableFunc(cands, func(a, b *peerState) int { return a.lastAnnounce.Compare(b.lastAnnounce) })
	for _, ps := range cands[:min(p.cfg.DMD, len(cands))] {
		for _, o := range p.objects {
			if p.stale(ps, o) {
				ps.ann.push(o, false)
			}
		}
		p.markDirty(ps)
	}
}

func (p *Pollinate) stale(ps *peerState, o *object) bool {
	if o.count == 0 || ps.ann.has(o) {
		return false
	}
	po := o.peers[ps.id]
	return po == nil || po.toldVer < o.ver
}

func (p *Pollinate) sendSync() {
	if p.cfg.DSync == 0 || !p.subscribed {
		return
	}
	all := make([]*peerState, 0, len(p.peers))
	for _, ps := range p.peers {
		all = append(all, ps)
	}
	p.rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	for _, ps := range all[:min(p.cfg.DSync, len(all))] {
		ps.syncReq = true
		p.markDirty(ps)
	}
}

func (p *Pollinate) flushDirty() {
	for len(p.dirty) > 0 {
		for ps := range p.dirty {
			delete(p.dirty, ps)
			if p.peers[ps.id] == ps {
				p.flush(ps)
			}
		}
	}
}

func (p *Pollinate) flush(ps *peerState) {
	if !ps.queued() {
		return
	}
	c, err := p.topic.GetPeerCapacity(ps.id)
	if errors.Is(err, waggle.ErrPeerNotFound) {
		p.removePeer(ps)
		return
	}
	for ; err == nil && c > 0; c-- {
		if !p.sendNext(ps) {
			return
		}
	}
}

func (p *Pollinate) sendNext(ps *peerState) bool {
	if ps.syncReq {
		ps.syncReq = false
		p.send(ps, KindSync, &pb.ObjectPieces{ObjectID: syncObjectID, PiecesMetadata: metadata{syncMe: true}.marshal()})
		return true
	}
	if o, l := ps.reqs.take(MaxCommitteeSize, func(o *object, pos int) bool {
		r := o.reqs[pos]
		if r == nil || r.peer != ps.id || r.sent {
			return false
		}
		r.sent = true
		return true
	}); o != nil {
		at := time.Now().Add(p.cfg.RequestTimeout)
		reqs := make([]uint16, len(l))
		for i, pos := range l {
			r := o.reqs[pos]
			r.gen++
			p.pushExpiry(expiry{o: o, pos: pos, r: r, gen: r.gen, at: at})
			reqs[i] = uint16(pos)
		}
		p.stat(func(s *Stats) { s.RequestsSent += int64(len(l)) })
		p.send(ps, KindRequests, &pb.ObjectPieces{ObjectID: o.raw, PiecesMetadata: metadata{requests: reqs}.marshal()})
		return true
	}
	for len(ps.ann.order) > 0 {
		o, force := ps.ann.pop()
		if o.count == 0 {
			continue
		}
		po := o.peer(ps.id)
		if !force && po.toldVer >= o.ver {
			continue
		}
		po.toldVer = o.ver
		ps.lastAnnounce = time.Now()
		p.send(ps, KindAvailable, &pb.ObjectPieces{ObjectID: o.raw, PiecesMetadata: metadata{available: o.have}.marshal()})
		return true
	}
	if o, l := ps.pieces.take(p.cfg.BatchSize, func(o *object, pos int) bool {
		po := o.peers[ps.id]
		if po == nil {
			return false
		}
		po.queued.clear(pos)
		return !po.has.get(pos)
	}); o != nil {
		po := o.peers[ps.id]
		batch := make([]Piece, len(l))
		for i, pos := range l {
			po.has.set(pos)
			batch[i] = o.pieces[pos]
		}
		p.stat(func(s *Stats) { s.PiecesSent += int64(len(l)) })
		p.send(ps, KindPieces, &pb.ObjectPieces{ObjectID: o.raw, Pieces: marshalPieces(batch, p.cfg.SignatureSize)})
		return true
	}
	return false
}

func (p *Pollinate) send(ps *peerState, kind Kind, msg *pb.ObjectPieces) {
	p.count(true, ps.id, kind, proto.Size(msg))
	p.topic.SendMessage(ps.id, msg)
}

// posQueue holds positions per object. It serves the objects in turn.
type posQueue struct {
	order []*object
	pos   map[*object][]int
}

func (q *posQueue) push(o *object, pos int) {
	if q.pos == nil {
		q.pos = make(map[*object][]int)
	}
	l, ok := q.pos[o]
	if !ok {
		q.order = append(q.order, o)
	}
	q.pos[o] = append(l, pos)
}

func (q *posQueue) remove(o *object) {
	if _, ok := q.pos[o]; !ok {
		return
	}
	delete(q.pos, o)
	q.order = slices.DeleteFunc(q.order, func(x *object) bool { return x == o })
}

func (q *posQueue) take(limit int, keep func(*object, int) bool) (*object, []int) {
	for len(q.order) > 0 {
		o := q.order[0]
		q.order = q.order[1:]
		l := q.pos[o]
		var out []int
		i := 0
		for ; i < len(l) && len(out) < limit; i++ {
			if keep(o, l[i]) {
				out = append(out, l[i])
			}
		}
		if i < len(l) {
			q.pos[o] = l[i:]
			q.order = append(q.order, o)
		} else {
			delete(q.pos, o)
		}
		if len(out) > 0 {
			return o, out
		}
	}
	return nil, nil
}

// annQueue holds the objects to announce. A forced entry is a sync reply.
type annQueue struct {
	order []*object
	force map[*object]bool
}

func (q *annQueue) has(o *object) bool {
	_, ok := q.force[o]
	return ok
}

func (q *annQueue) push(o *object, force bool) {
	if q.force == nil {
		q.force = make(map[*object]bool)
	}
	f, ok := q.force[o]
	if !ok {
		q.order = append(q.order, o)
	}
	q.force[o] = f || force
}

func (q *annQueue) pop() (*object, bool) {
	o := q.order[0]
	q.order = q.order[1:]
	f := q.force[o]
	delete(q.force, o)
	return o, f
}

func (q *annQueue) remove(o *object) {
	if !q.has(o) {
		return
	}
	delete(q.force, o)
	q.order = slices.DeleteFunc(q.order, func(x *object) bool { return x == o })
}
