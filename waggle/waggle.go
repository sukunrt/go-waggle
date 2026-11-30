package waggle

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sukunrt/go-waggle/conn"
	"github.com/sukunrt/go-waggle/pb"
	"google.golang.org/protobuf/proto"
)

const (
	maxMessageLength = 10 * 1 << 20
)

type topicState struct {
	Topic *Topic
	Wg    sync.WaitGroup
}

// Waggle is the object to handle waggle streams and create topics, initiate topic streams.
type Waggle struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mx               sync.RWMutex
	topics           map[string]*topicState
	subscribedTopics map[string]*Topic
	pendingStreams   map[string]map[conn.PeerID]conn.Stream
	peers            map[conn.PeerID]conn.Conn

	outboundSend bool
}

// Option configures a Waggle.
type Option func(*Waggle)

// WithOutboundSendStreams makes the node send on the streams it opens for its subscriptions,
// and read the streams that peers open.
func WithOutboundSendStreams() Option {
	return func(w *Waggle) { w.outboundSend = true }
}

// NewWaggle returns the waggle object
func NewWaggle(opts ...Option) *Waggle {
	ctx, cancel := context.WithCancel(context.Background())
	w := &Waggle{
		ctx:              ctx,
		cancel:           cancel,
		topics:           make(map[string]*topicState),
		subscribedTopics: make(map[string]*Topic),
		pendingStreams:   make(map[string]map[conn.PeerID]conn.Stream),
		peers:            make(map[conn.PeerID]conn.Conn),
	}
	for _, o := range opts {
		o(w)
	}
	return w
}

func (w *Waggle) Start() {
}

func (w *Waggle) Close() {
	w.cancel()
	w.wg.Wait()
	// TODO: close all topics here as well.
}

func (w *Waggle) readTopicHeader(s conn.Stream) (*pb.TopicSubscription, error) {
	s.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := byteReader{r: s}
	length, err := binary.ReadUvarint(br)
	if err != nil {
		return nil, err
	}
	if length > 1024 {
		return nil, errors.New("topic length too large")
	}

	buf := make([]byte, length)
	n, err := io.ReadFull(s, buf)
	if n != int(length) {
		return nil, errors.New("length mismatch")
	}

	if err := s.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}

	topicSub := &pb.TopicSubscription{}
	if err := proto.Unmarshal(buf, topicSub); err != nil {
		return nil, err
	}

	return topicSub, nil
}

// HandleInboundStream handles an inbound waggle stream from the peer.
// If a topic exists, it hands the stream to the topic, otherwise it parks the stream
// in case we interact with the peer on that topic.
//
// If using with go-libp2p push the stream to the handler after multistream select.
func (w *Waggle) HandleInboundStream(p conn.PeerID, s conn.Stream) (topicID string, _ error) {
	topicSub, err := w.readTopicHeader(s)
	if err != nil {
		s.ResetWithError(conn.StreamErrorCodeUndecided)
		return "", err
	}

	topicID = string(topicSub.TopicID)
	w.mx.Lock()
	defer w.mx.Unlock()

	if w.outboundSend {
		if t, ok := w.subscribedTopics[topicID]; ok {
			t.handleReceiveStream(p, s)
		} else if _, ok := w.topics[topicID]; ok {
			s.ResetWithError(conn.StreamErrorCodeUndecided)
		} else {
			w.parkStream(topicID, p, s)
		}
		return topicID, nil
	}

	t, ok := w.topics[topicID]
	if !ok {
		w.parkStream(topicID, p, s)
	} else {
		t.Topic.handleSendStream(p, s)
	}

	return topicID, nil
}

func (w *Waggle) parkStream(topicID string, p conn.PeerID, s conn.Stream) {
	// TODO: Limit the sizes of these maps
	tm, ok := w.pendingStreams[topicID]
	if !ok {
		tm = make(map[conn.PeerID]conn.Stream)
		w.pendingStreams[topicID] = tm
	}
	ss := tm[p]
	if ss != nil {
		// multiple streams. reset the earlier stream
		// note it's not necessary that this is the correct stream to reset
		// streams may be delivered to us out of order.
		ss.ResetWithError(conn.StreamErrorCodeUndecided)
	}
	tm[p] = s
}

func (w *Waggle) openTopicStream(c conn.Conn, topicID string) (_ conn.Stream, errorVal error) {
	s, err := c.NewStream()
	if err != nil {
		return nil, err
	}
	defer func() {
		if errorVal != nil {
			s.ResetWithError(conn.StreamErrorCodeUndecided)
		}
	}()

	topicSub := pb.TopicSubscription{
		TopicID: []byte(topicID),
	}
	now := time.Now()
	if err := s.SetWriteDeadline(now.Add(5 * time.Second)); err != nil {
		return nil, err
	}

	buf, err := proto.Marshal(&topicSub)
	if err != nil {
		return nil, err
	}
	msgLen := make([]byte, 2)
	n := binary.PutUvarint(msgLen, uint64(len(buf)))
	msgLen = msgLen[:n]

	if _, err := s.Write(msgLen); err != nil {
		return nil, err
	}

	if _, err := s.Write(buf); err != nil {
		return nil, err
	}
	return s, nil
}

// AddPeer adds a peer to our waggle peer set. It opens a stream
// for each subscribed topic.
func (w *Waggle) AddPeer(p conn.PeerID, c conn.Conn) {
	// TODO: bound these goroutines
	w.mx.Lock()
	w.peers[p] = c
	var wg sync.WaitGroup
	for topicID, t := range w.subscribedTopics {
		if w.outboundSend {
			done := t.requestOpen(p, c)
			wg.Go(func() {
				select {
				case <-done:
				case <-t.ctx.Done():
				}
			})
			continue
		}
		wg.Add(1)
		t.wg.Add(1)
		go func() {
			defer wg.Done()
			defer t.wg.Done()
			s, err := w.openTopicStream(c, topicID)
			if err != nil {
				// TODO: handle this
				return
			}
			t.handleReceiveStream(p, s)
		}()
	}
	w.mx.Unlock()

	wg.Wait()
	return
}

// DisconnectPeer removes a peer from our waggle peer set and closes all
// receive and send streams.
func (w *Waggle) DisconnectPeer(p conn.PeerID, c conn.Conn) {
	w.mx.Lock()
	defer w.mx.Unlock()

	cc, ok := w.peers[p]
	if ok && cc == c {
		delete(w.peers, p)
	}

	for topicID, m := range w.pendingStreams {
		s, ok := m[p]
		if ok && s.Conn() == c {
			s.ResetWithError(conn.StreamErrorCodeUndecided)
			delete(m, p)
		}
		if len(m) == 0 {
			delete(w.pendingStreams, topicID)
		}
	}

	for _, t := range w.topics {
		t.Topic.DisconnectPeer(p, c)
	}
}

// NewTopic creates a waggle topic. sendQueueSize is the free send slots per peer, 0 sets the default.
// onSendComplete is called on the peer's sender goroutine after each sent message. It can be nil.
func (w *Waggle) NewTopic(topicID string, sendQueueSize int, onSendComplete func(ctx context.Context, p conn.PeerID)) (*Topic, error) {
	if len(topicID) >= 1024 {
		return nil, errors.New("topic id too long")
	}
	if sendQueueSize < 0 {
		return nil, errors.New("send queue size is negative")
	}
	if sendQueueSize == 0 {
		sendQueueSize = defaultSendQueueSize
	}

	w.mx.Lock()
	defer w.mx.Unlock()
	if _, ok := w.topics[topicID]; ok {
		return nil, errors.New("topic already exists")
	}
	t := newTopic(w.ctx, w, topicID, sendQueueSize, onSendComplete)
	w.topics[topicID] = &topicState{Topic: t}
	t.Start()

	if !w.outboundSend {
		for p, s := range w.pendingStreams[topicID] {
			t.handleSendStream(p, s)
		}
		delete(w.pendingStreams, topicID)
	}

	return t, nil
}

func (w *Waggle) subscribe(t *Topic) error {
	w.mx.Lock()
	defer w.mx.Unlock()

	if _, ok := w.subscribedTopics[t.TopicID]; ok {
		return errors.New("topic already subscribed")
	}
	ts, ok := w.topics[t.TopicID]
	if !ok {
		return errors.New("topic closed")
	}
	w.subscribedTopics[t.TopicID] = t
	if w.outboundSend {
		for p, s := range w.pendingStreams[t.TopicID] {
			t.handleReceiveStream(p, s)
		}
		delete(w.pendingStreams, t.TopicID)
	}
	for p, c := range w.peers {
		if w.outboundSend {
			t.requestOpen(p, c)
			continue
		}
		ts.Wg.Go(func() {
			s, err := w.openTopicStream(c, t.TopicID)
			if err != nil {
				// TODO: handle this
				return
			}
			t.handleReceiveStream(p, s)
		})
	}
	return nil
}

func (w *Waggle) unsubscribe(t *Topic) error {
	w.mx.Lock()
	defer w.mx.Unlock()
	delete(w.subscribedTopics, t.TopicID)
	return nil
}

func (w *Waggle) unregister(t *Topic) error {
	w.mx.Lock()
	delete(w.subscribedTopics, t.TopicID)
	var ts *topicState
	if tt, ok := w.topics[t.TopicID]; ok {
		delete(w.topics, t.TopicID)
		ts = tt
	}
	w.mx.Unlock()
	if ts != nil {
		ts.Wg.Wait()
	}
	return nil
}

type incomingMessage struct {
	P       conn.PeerID
	Message *pb.ObjectPieces
}

type receiveStream struct {
	P      conn.PeerID
	Stream conn.Stream
}

type sendMessageRequest struct {
	P       conn.PeerID
	Message *pb.ObjectPieces
}

type unsubscribeRequest struct {
	Done chan struct{}
}

type subscribeRequest struct {
	Done chan struct{}
}

type peerDisconnected struct {
	P    conn.PeerID
	Conn conn.Conn
	Done chan struct{}
}

type peerCapacityRequest struct {
	P    conn.PeerID
	Resp chan peerCapacityResponse
}

type peerCapacityResponse struct {
	Capacity int
	Found    bool
}

type openStreamRequest struct {
	P    conn.PeerID
	Conn conn.Conn
	Done chan struct{}
}

type openedStream struct {
	P      conn.PeerID
	Open   *pendingOpen
	Stream conn.Stream
	Done   chan struct{}
}

type pendingOpen struct {
	conn  conn.Conn
	retry bool // a stream from the peer arrived during the open
}

// receiver is a stream that the node reads, and the cancel func of its reader.
type receiver struct {
	conn.Stream
	cancel context.CancelFunc
}

func (r receiver) close() {
	r.cancel()
	r.ResetWithError(conn.StreamErrorCodeUndecided)
}

var (
	ErrTopicClosed  = errors.New("topic closed")
	ErrPeerNotFound = errors.New("peer not found")
)

// Topic is a waggle topic to exchange objects of a specific type. For ethereum,
// this can be used for Attestations, Blocks, etc. The semantics of the objects are
// left to the application. A waggle topic allows exchanging arbitrary objects and
// their metadata.
type Topic struct {
	TopicID string

	w          *Waggle
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
	subscribed atomic.Bool

	unsubscribeCh chan unsubscribeRequest
	subscribeCh   chan subscribeRequest

	peerDisconnectCh chan peerDisconnected

	incomingMessages chan incomingMessage
	receiveStreamsCh chan receiveStream
	receiveStreams   map[conn.PeerID]receiver
	senderComplete   chan *streamSender
	onSendComplete   func(ctx context.Context, p conn.PeerID)
	sendQueueSize    int

	peersWithCapacityCh chan chan []conn.PeerID
	peerCapacityCh      chan peerCapacityRequest
	sendMessageReq      chan sendMessageRequest

	streamSenderCh chan *streamSender
	streamSenders  map[conn.PeerID]*streamSender

	openStreamCh   chan openStreamRequest
	openedStreamCh chan openedStream
	opening        map[conn.PeerID]*pendingOpen
	receiveDoneCh  chan receiveStream
}

func newTopic(ctx context.Context, w *Waggle, topicID string, sendQueueSize int, onSendComplete func(ctx context.Context, p conn.PeerID)) *Topic {
	cctx, cancel := context.WithCancel(ctx)
	return &Topic{
		TopicID:             topicID,
		w:                   w,
		ctx:                 cctx,
		cancel:              cancel,
		unsubscribeCh:       make(chan unsubscribeRequest, 0),
		subscribeCh:         make(chan subscribeRequest, 0),
		peerDisconnectCh:    make(chan peerDisconnected, 1),
		incomingMessages:    make(chan incomingMessage, 32),
		receiveStreamsCh:    make(chan receiveStream, 16),
		receiveStreams:      map[conn.PeerID]receiver{},
		senderComplete:      make(chan *streamSender, 8),
		onSendComplete:      onSendComplete,
		sendQueueSize:       sendQueueSize,
		peersWithCapacityCh: make(chan chan []conn.PeerID, 4),
		peerCapacityCh:      make(chan peerCapacityRequest, 4),
		sendMessageReq:      make(chan sendMessageRequest, 4),
		streamSenderCh:      make(chan *streamSender, 8),
		streamSenders:       map[conn.PeerID]*streamSender{},
		openStreamCh:        make(chan openStreamRequest),
		openedStreamCh:      make(chan openedStream),
		opening:             map[conn.PeerID]*pendingOpen{},
		receiveDoneCh:       make(chan receiveStream, 4),
	}

}

func (t *Topic) Start() {
	t.wg.Go(t.loop)
}

func (t *Topic) Close() {
	t.w.unregister(t)
	t.cancel()
	t.wg.Wait()
}

// Subscribe subscribes to receiving messages from peers.
func (t *Topic) Subscribe() {
	if t.subscribed.Load() {
		return
	}
	t.subscribed.Store(true)
	t.w.subscribe(t)
	// inform the loop here
	return
}

func (t *Topic) Unsubscribe() {
	t.w.unsubscribe(t)
	t.subscribed.Store(false)

	req := unsubscribeRequest{
		Done: make(chan struct{}),
	}
	select {
	case t.unsubscribeCh <- req:
	case <-t.ctx.Done():
		return
	}
	select {
	case <-req.Done:
	case <-t.ctx.Done():
		return
	}
	return
}

const defaultSendQueueSize = 4

func (t *Topic) handleSendStream(p conn.PeerID, s conn.Stream) {
	if t.ctx.Err() != nil {
		s.ResetWithError(conn.StreamErrorCodeUndecided)
		return
	}

	select {
	case t.streamSenderCh <- t.newStreamSender(p, s):
	case <-t.ctx.Done():
		s.ResetWithError(conn.StreamErrorCodeUndecided)
	}
}

func (t *Topic) newStreamSender(p conn.PeerID, s conn.Stream) *streamSender {
	return &streamSender{
		P:              p,
		Stream:         s,
		CompleteCh:     t.senderComplete,
		OnSendComplete: t.onSendComplete,
		msgs:           make(chan *pb.ObjectPieces, t.sendQueueSize+4),
	}
}

// requestOpen asks the loop to open a send stream to p on c. The caller holds Waggle.mx, so requests keep the
// order of registrations. The returned channel closes when the loop is done with the request.
func (t *Topic) requestOpen(p conn.PeerID, c conn.Conn) chan struct{} {
	req := openStreamRequest{P: p, Conn: c, Done: make(chan struct{})}
	select {
	case t.openStreamCh <- req:
	case <-t.ctx.Done():
		close(req.Done)
	}
	return req.Done
}

func (t *Topic) handleReceiveStream(p conn.PeerID, s conn.Stream) {
	if t.ctx.Err() != nil {
		s.ResetWithError(conn.StreamErrorCodeUndecided)
		return
	}

	select {
	case t.receiveStreamsCh <- receiveStream{
		P:      p,
		Stream: s,
	}:
	case <-t.ctx.Done():
		s.ResetWithError(conn.StreamErrorCodeUndecided)
		return
	}
}

// DisconnectPeer disconnects a peer.
func (t *Topic) DisconnectPeer(p conn.PeerID, c conn.Conn) {
	if t.ctx.Err() != nil {
		return
	}

	pd := peerDisconnected{
		P:    p,
		Conn: c,
	}
	if t.w.outboundSend {
		// A later open request must find the disconnect done.
		pd.Done = make(chan struct{})
	}
	select {
	case t.peerDisconnectCh <- pd:
	case <-t.ctx.Done():
		return
	}
	if pd.Done != nil {
		select {
		case <-pd.Done:
		case <-t.ctx.Done():
		}
	}
}

// PeersWithCapacity returns all free peers to send a message to.
// It must not be used concurrently with `SendMessage`
func (t *Topic) PeersWithCapacity() []conn.PeerID {
	ch := make(chan []conn.PeerID, 1)
	select {
	case t.peersWithCapacityCh <- ch:
	case <-t.ctx.Done():
		return nil
	}
	select {
	case peers := <-ch:
		return peers
	case <-t.ctx.Done():
		return nil
	}
}

// GetPeerCapacity returns the number of free send slots for peer p.
func (t *Topic) GetPeerCapacity(p conn.PeerID) (int, error) {
	req := peerCapacityRequest{P: p, Resp: make(chan peerCapacityResponse, 1)}
	select {
	case t.peerCapacityCh <- req:
	case <-t.ctx.Done():
		return 0, ErrTopicClosed
	}
	select {
	case resp := <-req.Resp:
		if !resp.Found {
			return 0, ErrPeerNotFound
		}
		return max(resp.Capacity, 0), nil
	case <-t.ctx.Done():
		return 0, ErrTopicClosed
	}
}

// SendMessage sends the msg to peer p
func (t *Topic) SendMessage(p conn.PeerID, msg *pb.ObjectPieces) {
	if t.ctx.Err() != nil {
		return
	}
	// We can directly send it to the streamSender
	// But this is good enough for now. I don't expect the compute work here
	// to be too intensive
	select {
	case t.sendMessageReq <- sendMessageRequest{P: p, Message: msg}:
	case <-t.ctx.Done():
	}
}

// ReceiveMessage receives the next message from the incoming message queue.
func (t *Topic) ReceiveMessage() (conn.PeerID, *pb.ObjectPieces) {
	select {
	case msg := <-t.incomingMessages:
		return msg.P, msg.Message
	case <-t.ctx.Done():
		return "", nil
	}
}

func (t *Topic) cancelReceiveStreams() {
	for _, r := range t.receiveStreams {
		r.close()
	}
	clear(t.receiveStreams)
}

func (t *Topic) cancelSendStreams() {
	for _, s := range t.streamSenders {
		s.Cancel()
		s.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
	}
	clear(t.streamSenders)
}

func (t *Topic) loop() {
	var wg sync.WaitGroup

	workerDone := make(chan struct{}, 1)

	for {
		select {
		case <-t.ctx.Done():
			t.cancelReceiveStreams()
			t.cancelSendStreams()
			clear(t.opening)
			go func() {
				wg.Wait()
				workerDone <- struct{}{}
			}()
			t.drainTillComplete(workerDone)
			return
		case ch := <-t.unsubscribeCh:
			t.cancelReceiveStreams()
			if t.w.outboundSend {
				t.cancelSendStreams()
				clear(t.opening)
			}
			close(ch.Done)
		case rs := <-t.receiveStreamsCh:
			t.handleReceiveStreamLoop(rs, &wg)

		case ss := <-t.streamSenderCh:
			t.handleStreamSender(ss, &wg)
		case ss := <-t.senderComplete:
			t.handleSenderComplete(ss, &wg)
		case req := <-t.sendMessageReq:
			ss, ok := t.streamSenders[req.P]
			if !ok {
				continue
			}
			// todo: handle dropped messages better
			ss.sendMessage(req.Message)

		case ch := <-t.peersWithCapacityCh:
			ch <- t.peerWithCapacity()
		case req := <-t.peerCapacityCh:
			var resp peerCapacityResponse
			if ss, ok := t.streamSenders[req.P]; ok {
				resp = peerCapacityResponse{Capacity: int(ss.free.Load()), Found: true}
			}
			req.Resp <- resp

		case pd := <-t.peerDisconnectCh:
			t.disconnectPeer(pd.P, pd.Conn)
			if pd.Done != nil {
				close(pd.Done)
			}

		case req := <-t.openStreamCh:
			t.startOpen(req.P, req.Conn, req.Done, &wg)
		case os := <-t.openedStreamCh:
			t.handleOpenedStream(os, &wg)
		case rs := <-t.receiveDoneCh:
			t.handleReceiveDone(rs)
		}
	}
}

func (t *Topic) startOpen(p conn.PeerID, c conn.Conn, done chan struct{}, wg *sync.WaitGroup) {
	ss, ok := t.streamSenders[p]
	o := t.opening[p]
	if ok && ss.Stream.Conn() == c && o != nil && o.conn != c {
		// Only registrations reach here with a send stream installed. The latest one keeps it.
		delete(t.opening, p)
		o = nil
	}
	if !t.subscribed.Load() || (o != nil && o.conn == c) || (ok && ss.Stream.Conn() == c) {
		if done != nil {
			close(done)
		}
		return
	}
	o = &pendingOpen{conn: c}
	t.opening[p] = o
	wg.Go(func() {
		s, err := t.w.openTopicStream(c, t.TopicID)
		if err != nil {
			s = nil
		}
		select {
		case t.openedStreamCh <- openedStream{P: p, Open: o, Stream: s, Done: done}:
		case <-t.ctx.Done():
			if s != nil {
				s.ResetWithError(conn.StreamErrorCodeUndecided)
			}
		}
	})
}

// reopen marks the open in flight to p for one more try, or opens a send stream to p on c if the node has
// neither an open nor a send stream.
func (t *Topic) reopen(p conn.PeerID, c conn.Conn, wg *sync.WaitGroup) {
	if o := t.opening[p]; o != nil {
		o.retry = true
		return
	}
	if _, ok := t.streamSenders[p]; !ok {
		t.startOpen(p, c, nil, wg)
	}
}

func (t *Topic) handleOpenedStream(os openedStream, wg *sync.WaitGroup) {
	if os.Done != nil {
		defer close(os.Done)
	}
	if t.opening[os.P] != os.Open {
		// A newer open or a disconnect replaced this open.
		if os.Stream != nil {
			os.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
		}
		return
	}
	delete(t.opening, os.P)
	if os.Stream == nil {
		// An installed send stream keeps its renew, so a stream of the peer doesn't move it.
		if _, ok := t.streamSenders[os.P]; ok {
			return
		}
		if r, ok := t.receiveStreams[os.P]; ok && os.Open.retry {
			t.startOpen(os.P, r.Conn(), nil, wg)
		}
		return
	}
	if !t.subscribed.Load() {
		os.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
		return
	}
	ss := t.newStreamSender(os.P, os.Stream)
	ss.renew = os.Open.retry
	t.handleStreamSender(ss, wg)
}

func (t *Topic) handleReceiveDone(rs receiveStream) {
	if t.receiveStreams[rs.P].Stream == rs.Stream {
		delete(t.receiveStreams, rs.P)
	}
}

func (t *Topic) disconnectPeer(p conn.PeerID, c conn.Conn) {
	ss, ok := t.streamSenders[p]
	if ok {
		if ss.Stream.Conn() == c {
			ss.Cancel()
			ss.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
			delete(t.streamSenders, p)
		}
	}
	r, ok := t.receiveStreams[p]
	if ok {
		if r.Conn() == c {
			r.close()
		}
	}
	if o := t.opening[p]; o != nil && o.conn == c {
		delete(t.opening, p)
	}
}

func (t *Topic) peerWithCapacity() []conn.PeerID {
	peers := make([]conn.PeerID, 0, len(t.streamSenders))
	for p, ss := range t.streamSenders {
		if ss.free.Load() <= 0 {
			continue
		}
		peers = append(peers, p)
	}
	return peers
}

func (t *Topic) handleSenderComplete(ss *streamSender, wg *sync.WaitGroup) {
	// only delete if we've not overwritten the map entry and dropped the reference
	if t.streamSenders[ss.P] == ss {
		delete(t.streamSenders, ss.P)
		// A stream that the peer opened while ss was open asks for a new send stream.
		if r, ok := t.receiveStreams[ss.P]; ok && ss.renew {
			t.reopen(ss.P, r.Conn(), wg)
		}
	}
}

func (t *Topic) handleStreamSender(ss *streamSender, wg *sync.WaitGroup) {
	ssold, ok := t.streamSenders[ss.P]
	if ok {
		ssold.Cancel()
		ssold.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
	}
	ss.Ctx, ss.Cancel = context.WithCancel(t.ctx)
	ss.free.Store(int32(t.sendQueueSize))
	t.streamSenders[ss.P] = ss
	wg.Go(ss.sendLoop)
	if t.w.outboundSend {
		// The peer writes nothing on this stream. A read returns when it resets the stream or writes on it.
		wg.Go(func() {
			if _, err := io.ReadFull(ss.Stream, make([]byte, 1)); !errors.Is(err, io.EOF) {
				ss.Cancel()
			}
		})
	}
}

func (t *Topic) handleReceiveStreamLoop(rs receiveStream, wg *sync.WaitGroup) {
	if !t.subscribed.Load() {
		rs.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
	} else {
		r, ok := t.receiveStreams[rs.P]
		if ok {
			r.close()
		}
		ctx, cancel := context.WithCancel(t.ctx)
		t.receiveStreams[rs.P] = receiver{Stream: rs.Stream, cancel: cancel}
		wg.Go(func() {
			defer cancel()
			t.recvLoop(ctx, rs.P, rs.Stream)
		})
		if t.w.outboundSend {
			// The installed send stream and the open in flight both note the stream, since either can be the
			// one that stays.
			if ss, ok := t.streamSenders[rs.P]; ok {
				ss.renew = true
			}
			t.reopen(rs.P, rs.Stream.Conn(), wg)
		}
	}
}

func (t *Topic) drainTillComplete(done chan struct{}) {
	for {
		select {
		case rs := <-t.receiveStreamsCh:
			rs.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
		case ss := <-t.streamSenderCh:
			ss.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
		case <-t.peerDisconnectCh:
		case <-t.senderComplete:
		case <-t.sendMessageReq:
		case req := <-t.openStreamCh:
			close(req.Done)
		case os := <-t.openedStreamCh:
			t.drainOpenedStream(os)
		case <-t.receiveDoneCh:
		case <-done:
			for {
				select {
				case rs := <-t.receiveStreamsCh:
					rs.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
				case ss := <-t.streamSenderCh:
					ss.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
				case <-t.peerDisconnectCh:
				case <-t.senderComplete:
				case <-t.sendMessageReq:
				case req := <-t.openStreamCh:
					close(req.Done)
				case os := <-t.openedStreamCh:
					t.drainOpenedStream(os)
				case <-t.receiveDoneCh:
				default:
					return

				}
			}
		}
	}
}

func (t *Topic) drainOpenedStream(os openedStream) {
	if os.Stream != nil {
		os.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
	}
	if os.Done != nil {
		close(os.Done)
	}
}

type byteReader struct {
	buf [1]byte
	r   io.Reader
}

func (r byteReader) ReadByte() (byte, error) {
	n, err := r.r.Read(r.buf[:])
	if n == 1 {
		return r.buf[0], nil
	}
	return 0, err
}

type streamSender struct {
	P              conn.PeerID
	Stream         conn.Stream
	CompleteCh     chan *streamSender
	OnSendComplete func(ctx context.Context, p conn.PeerID)
	Ctx            context.Context
	Cancel         context.CancelFunc
	msgs           chan *pb.ObjectPieces
	free           atomic.Int32
	renew          bool
}

func (s *streamSender) sendMessage(m *pb.ObjectPieces) {
	s.free.Add(-1)
	select {
	case s.msgs <- m:
	default:
		s.free.Add(1)
		// TODO: use slog here
		fmt.Println("msg sending failed: buffer full", s.P)
	}
}

func (s *streamSender) sendLoop() {
	defer s.Cancel()
	defer func() {
		s.CompleteCh <- s
	}()
	defer s.Stream.ResetWithError(conn.StreamErrorCodeUndecided)
	for {
		var msg *pb.ObjectPieces
		select {
		case msg = <-s.msgs:
		case <-s.Ctx.Done():
			return
		}
		buf, err := proto.Marshal(msg)
		if err != nil {
			return
		}
		msgLen := make([]byte, 8)
		n := binary.PutUvarint(msgLen, uint64(len(buf)))
		msgLen = msgLen[:n]

		s.Stream.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if _, err := s.Stream.Write(msgLen); err != nil {
			return
		}

		if _, err := s.Stream.Write(buf); err != nil {
			return
		}

		s.free.Add(1)
		if s.OnSendComplete != nil {
			s.OnSendComplete(s.Ctx, s.P)
		}
	}
}

func (t *Topic) recvLoop(ctx context.Context, p conn.PeerID, s conn.Stream) {
	defer s.ResetWithError(conn.StreamErrorCodeUndecided)
	if t.w.outboundSend {
		defer func() {
			select {
			case t.receiveDoneCh <- receiveStream{P: p, Stream: s}:
			case <-t.ctx.Done():
			}
		}()
	}

	var buf []byte
	br := &byteReader{r: s}
	for {
		length, err := binary.ReadUvarint(br)
		if err != nil {
			return
		}
		if length > maxMessageLength {
			return // maybe just drop the message?
		}
		if uint64(cap(buf)) < length {
			buf = make([]byte, length)
		}
		buf = buf[:length]
		if _, err := io.ReadFull(s, buf); err != nil {
			return
		}
		msg := &pb.ObjectPieces{}

		if err := proto.Unmarshal(buf, msg); err != nil {
			return
		}
		select {
		case t.incomingMessages <- incomingMessage{
			P:       p,
			Message: msg,
		}:
		case <-ctx.Done():
			return
		}
	}
}
