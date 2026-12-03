package pollinate

import (
	"bytes"
	"encoding/binary"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/sukunrt/go-waggle/pb"
)

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.SyncTick = 0
	return cfg
}

func allBits(n int) bitlist {
	b := newBitlist(n)
	for i := range n {
		b.set(i)
	}
	return b
}

func availableMsg(id ObjectID, av bitlist) *pb.ObjectPieces {
	return &pb.ObjectPieces{ObjectID: id.marshal(), PiecesMetadata: metadata{available: av}.marshal()}
}

func requested(t *testing.T, nd *testNode, id ObjectID) []uint16 {
	var out []uint16
	for _, in := range nd.received() {
		if !bytes.Equal(in.msg.ObjectID, id.marshal()) || len(in.msg.PiecesMetadata) == 0 {
			continue
		}
		md, err := unmarshalMetadata(in.msg.PiecesMetadata)
		require.NoError(t, err)
		out = append(out, md.requests...)
	}
	return out
}

// TestFullDelivery checks delivery, the end of announces and the duplicate count (tests 1, 2, 6).
func TestFullDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const nodes, pubOnly, publishers = 24, 4, 8
		latency := func(a, b int) time.Duration { return time.Duration(5+(a*b+a+b)%36) * time.Millisecond }
		s := newSim(t, simParams{
			nodes:        nodes,
			pubOnly:      pubOnly,
			pubOnlyPeers: 3,
			degree:       8,
			objects:      2,
			committee:    128,
			// Subscribed nodes 0 to 7 and all publish-only nodes publish.
			owner: func(obj, pos int) int {
				k := (obj*128 + pos) % (publishers + pubOnly)
				if k < publishers {
					return k
				}
				return nodes + k - publishers
			},
			valDelay: time.Millisecond,
			cfg:      testConfig(),
			links:    uniformLinks(50),
			latency:  latency,
			seed:     7,
			limit:    30 * time.Second,
		})
		res := s.run()
		res.log(t, nodes)
		require.Equal(t, nodes, res.complete)

		// The duplicates come mostly from the forward rule at the start of the burst.
		needed := int64(len(res.delays))
		t.Logf("duplicates %d for %d needed pieces (%.1f%%)", res.total.Duplicates, needed, 100*float64(res.total.Duplicates)/float64(needed))
		require.Less(t, res.total.Duplicates, needed/2)
		for _, nd := range s.tn.nodes {
			require.Zero(t, nd.app.bad)
		}

		// Test 2: with sync off, the nodes stop sending after all nodes have all attestations.
		time.Sleep(time.Second)
		before := make([]Stats, len(s.tn.nodes))
		for i, nd := range s.tn.nodes {
			before[i] = nd.p.Stats()
		}
		time.Sleep(3 * time.Second)
		for i, nd := range s.tn.nodes {
			after := nd.p.Stats()
			require.Equal(t, before[i].Sent, after.Sent, "node %d", i)
		}
	})
}

// TestRequestExpiry: a peer announces but does not answer. The node gets the pieces from another peer.
func TestRequestExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 16
		tn := newSmallNet(t, 3)
		cfg := testConfig()
		id := testObjectID(0)
		sizes := map[ObjectID]int{id: n}
		node := tn.startPollinate(0, cfg, newTestApp(sizes, cfg.SignatureSize, time.Millisecond, n), true)
		liar := tn.startRaw(1, true)
		hcfg := cfg
		hcfg.DPublish = 0
		honest := tn.startPollinate(2, hcfg, newTestApp(sizes, cfg.SignatureSize, 0, 0), true)
		tn.connect([][2]int{{0, 1}, {0, 2}})

		liar.send(t, node, availableMsg(id, allBits(n)))
		sent := time.Now()
		time.Sleep(50 * time.Millisecond)
		require.Len(t, requested(t, liar, id), n)

		for pos := range n {
			honest.publish(id, pos)
		}
		waitDone(t, node.app, 5*time.Second)
		require.GreaterOrEqual(t, time.Since(sent), cfg.RequestTimeout)
		st := node.p.Stats()
		require.EqualValues(t, n, st.RequestExpiries)
		require.EqualValues(t, 2*n, st.RequestsSent)
		require.Zero(t, st.Duplicates)
		require.Len(t, requested(t, liar, id), n, "the node must not ask the liar again")
		require.EqualValues(t, n, honest.p.Stats().PiecesSent)
	})
}

// TestForwardRule: a node forwards a piece only if no peer other than the sender is known to have it.
func TestForwardRule(t *testing.T) {
	const n, published = 16, 10
	setup := func(t *testing.T, withHolder bool) (a, c, s, b *testNode, id ObjectID) {
		tn := newSmallNet(t, 4)
		cfg := testConfig()
		id = testObjectID(0)
		sizes := map[ObjectID]int{id: n}
		a = tn.startPollinate(0, cfg, newTestApp(sizes, cfg.SignatureSize, time.Millisecond, published), true)
		c = tn.startPollinate(1, cfg, newTestApp(sizes, cfg.SignatureSize, time.Millisecond, published), true)
		s = tn.startPollinate(2, cfg, newTestApp(sizes, cfg.SignatureSize, 0, 0), false)
		edges := [][2]int{{0, 1}, {2, 0}}
		if withHolder {
			b = tn.startRaw(3, true)
			edges = append(edges, [2]int{3, 0})
		}
		tn.connect(edges)
		return a, c, s, b, id
	}

	t.Run("only sender has it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, c, s, _, id := setup(t, false)
			for pos := range published {
				s.publish(id, pos)
			}
			waitDone(t, a.app, 5*time.Second)
			waitDone(t, c.app, 5*time.Second)
			require.EqualValues(t, published, s.p.Stats().PiecesPublished)
			require.EqualValues(t, published, a.p.Stats().PiecesForwarded)
			require.Zero(t, c.p.Stats().RequestsSent)
		})
	})

	t.Run("another peer has it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, c, s, b, id := setup(t, true)
			b.send(t, a, availableMsg(id, allBits(n)))
			time.Sleep(50 * time.Millisecond)
			for pos := range published {
				s.publish(id, pos)
			}
			waitDone(t, a.app, 5*time.Second)
			waitDone(t, c.app, 5*time.Second)
			require.Zero(t, a.p.Stats().PiecesForwarded)
			require.EqualValues(t, published, c.p.Stats().RequestsSent)
		})
	})
}

// TestSyncReply: a node answers sync_me with the available set of each object that has attestations.
func TestSyncReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 16
		tn := newSmallNet(t, 2)
		cfg := testConfig()
		x, y, z := testObjectID(0), testObjectID(1), testObjectID(2)
		sizes := map[ObjectID]int{x: n, y: n, z: n}
		app := newTestApp(sizes, cfg.SignatureSize, 0, 0)
		app.reject = func(id ObjectID, _ int) bool { return id == z }
		node := tn.startPollinate(0, cfg, app, true)
		raw := tn.startRaw(1, true)
		tn.connect([][2]int{{0, 1}})

		for _, pos := range []int{0, 1, 2} {
			node.publish(x, pos)
		}
		node.publish(y, 5)
		// z gets a piece that the app rejects. Then z has no attestations.
		raw.send(t, node, &pb.ObjectPieces{ObjectID: z.marshal(), Pieces: marshalPieces([]Piece{testPiece(z, 3, cfg.SignatureSize)}, cfg.SignatureSize)})
		time.Sleep(500 * time.Millisecond)

		syncReq := &pb.ObjectPieces{ObjectID: []byte{0xDF, 0x80, 0xAD, 0x52}, PiecesMetadata: metadata{syncMe: true}.marshal()}
		require.Len(t, syncReq.PiecesMetadata, 10)
		for round := range 2 {
			raw.resetReceived()
			raw.send(t, node, syncReq)
			time.Sleep(100 * time.Millisecond)
			got := map[string]bitlist{}
			for _, in := range raw.received() {
				md, err := unmarshalMetadata(in.msg.PiecesMetadata)
				require.NoError(t, err)
				require.Empty(t, in.msg.Pieces)
				require.Empty(t, md.requests)
				require.False(t, md.syncMe)
				got[string(in.msg.ObjectID)] = md.available
			}
			wantX, wantY := newBitlist(n), newBitlist(n)
			wantX.set(0)
			wantX.set(1)
			wantX.set(2)
			wantY.set(5)
			require.Equal(t, map[string]bitlist{string(x.marshal()): wantX, string(y.marshal()): wantY}, got, "round %d", round)
		}
		require.EqualValues(t, 2, node.p.Stats().Received[KindSync].Msgs)
	})
}

// TestSyncLateJoiner: the old nodes do not announce. A node that joins late gets all attestations by sync.
func TestSyncLateJoiner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 32
		tn := newSmallNet(t, 5)
		id := testObjectID(0)
		sizes := map[ObjectID]int{id: n}
		quiet := DefaultConfig()
		quiet.DMD = 0
		var old []*testNode
		for i := range 3 {
			old = append(old, tn.startPollinate(i, quiet, newTestApp(sizes, quiet.SignatureSize, time.Millisecond, n), true))
		}
		pub := tn.startPollinate(3, DefaultConfig(), newTestApp(sizes, quiet.SignatureSize, 0, 0), false)
		tn.connect([][2]int{{0, 1}, {1, 2}, {0, 2}, {3, 0}, {3, 1}, {3, 2}})
		for pos := range n {
			pub.publish(id, pos)
		}
		for _, nd := range old {
			waitDone(t, nd.app, 5*time.Second)
		}

		late := tn.startPollinate(4, DefaultConfig(), newTestApp(sizes, quiet.SignatureSize, time.Millisecond, n), true)
		tn.connect([][2]int{{4, 0}, {4, 1}})
		waitDone(t, late.app, 5*time.Second)
		st := late.p.Stats()
		require.Positive(t, st.Sent[KindSync].Msgs)
		require.Positive(t, st.Received[KindAvailable].Msgs)
		// With DMD 0, the old nodes send available only as sync replies.
		for _, nd := range old {
			if st := nd.p.Stats(); st.Sent[KindAvailable].Msgs > 0 {
				require.Positive(t, st.Received[KindSync].Msgs)
			}
		}
	})
}

// TestPublishOnly: a node that is not subscribed sends no available and no sync request. Its attestations arrive.
func TestPublishOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 16
		tn := newSmallNet(t, 2)
		cfg := DefaultConfig()
		id := testObjectID(0)
		sizes := map[ObjectID]int{id: n}
		pub := tn.startPollinate(0, cfg, newTestApp(sizes, cfg.SignatureSize, 0, 0), false)
		sub := tn.startPollinate(1, cfg, newTestApp(sizes, cfg.SignatureSize, time.Millisecond, n), true)
		tn.connect([][2]int{{0, 1}})

		for pos := range n {
			pub.publish(id, pos)
		}
		waitDone(t, sub.app, 5*time.Second)
		time.Sleep(2 * cfg.SyncTick)
		st := pub.p.Stats()
		require.EqualValues(t, n, st.PiecesPublished)
		require.Zero(t, st.Sent[KindAvailable].Msgs)
		require.Zero(t, st.Sent[KindSync].Msgs)
		require.Zero(t, st.Sent[KindRequests].Msgs)
	})
}

// TestUnsubscribe: Unsubscribe drops the open requests. After Subscribe the node requests and gets attestations again.
func TestUnsubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 16
		tn := newSmallNet(t, 4)
		cfg := testConfig()
		id := testObjectID(0)
		sizes := map[ObjectID]int{id: n}
		node := tn.startPollinate(0, cfg, newTestApp(sizes, cfg.SignatureSize, time.Millisecond, n), true)
		a, b := tn.startRaw(1, true), tn.startRaw(2, true)
		pub := tn.startPollinate(3, cfg, newTestApp(sizes, cfg.SignatureSize, 0, 0), false)
		tn.connect([][2]int{{0, 1}, {0, 2}, {3, 0}})

		a.send(t, node, availableMsg(id, allBits(n)))
		time.Sleep(50 * time.Millisecond)
		require.Len(t, requested(t, a, id), n)
		b.send(t, node, availableMsg(id, allBits(n)))
		time.Sleep(50 * time.Millisecond)
		require.Empty(t, requested(t, b, id))

		node.p.Unsubscribe()
		node.p.Unsubscribe()
		time.Sleep(3 * cfg.RequestTimeout)
		st := node.p.Stats()
		require.Zero(t, st.RequestExpiries)
		require.EqualValues(t, n, st.RequestsSent)
		require.Empty(t, requested(t, b, id))

		require.NoError(t, node.p.Subscribe())
		require.NoError(t, node.p.Subscribe())
		time.Sleep(time.Second)
		b.send(t, node, availableMsg(id, allBits(n)))
		time.Sleep(50 * time.Millisecond)
		require.Len(t, requested(t, b, id), n)
		for pos := range n {
			pub.publish(id, pos)
		}
		waitDone(t, node.app, 5*time.Second)

		node.p.Close()
		node.p.Unsubscribe()
		require.Error(t, node.p.Subscribe())
	})
}

// TestMalformedMessages: bad messages from a peer do not stop the node.
func TestMalformedMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 16
		tn := newSmallNet(t, 2)
		cfg := testConfig()
		id, unknown := testObjectID(0), testObjectID(9)
		node := tn.startPollinate(0, cfg, newTestApp(map[ObjectID]int{id: n}, cfg.SignatureSize, 0, 0), true)
		raw := tn.startRaw(1, true)
		tn.connect([][2]int{{0, 1}})

		oid := id.marshal()
		md := func(off0, off1 uint32, sync byte, rest ...byte) []byte {
			b := binary.LittleEndian.AppendUint32(nil, off0)
			b = binary.LittleEndian.AppendUint32(b, off1)
			return append(append(b, sync), rest...)
		}
		piece := testPiece(id, 1, cfg.SignatureSize)
		pieces := func(ps ...Piece) []byte { return marshalPieces(ps, cfg.SignatureSize) }
		many := make([]Piece, MaxCommitteeSize+1)
		for i := range many {
			many[i] = piece
		}
		syncID := []byte{0xDF, 0x80, 0xAD, 0x52}
		bad := []*pb.ObjectPieces{
			{},
			{ObjectID: []byte{1, 2, 3}},
			{ObjectID: oid[:135], PiecesMetadata: metadata{syncMe: true}.marshal()},
			{ObjectID: append(oid, 0), PiecesMetadata: metadata{syncMe: true}.marshal()},
			{ObjectID: oid, PiecesMetadata: []byte{1}},
			{ObjectID: oid, PiecesMetadata: md(8, 10, 0, 1, 1)},
			{ObjectID: oid, PiecesMetadata: md(9, 0xffffffff, 0, 1)},
			{ObjectID: oid, PiecesMetadata: md(9, 8, 0, 1)},
			{ObjectID: oid, PiecesMetadata: md(9, 10, 7, 1)},
			{ObjectID: oid, PiecesMetadata: md(9, 10, 0, 0)},
			{ObjectID: oid, PiecesMetadata: md(9, 9, 0)},
			{ObjectID: oid, PiecesMetadata: md(9, 10, 0, 1, 1)},
			{ObjectID: oid, PiecesMetadata: md(9, 9+258, 0, append(bytes.Repeat([]byte{0xff}, 257), 1)...)},
			{ObjectID: oid, PiecesMetadata: metadata{available: allBits(n + 1)}.marshal()},
			{ObjectID: oid, PiecesMetadata: metadata{available: allBits(1)}.marshal()},
			{ObjectID: oid, PiecesMetadata: metadata{requests: []uint16{n, 0xffff}}.marshal()},
			{ObjectID: oid, Pieces: pieces(piece)[:100]},
			{ObjectID: oid, Pieces: pieces(Piece{AttesterIndex: 5, Signature: piece.Signature})},
			{ObjectID: oid, Pieces: pieces(Piece{AttesterIndex: attesterBase + 1, Signature: piece.Signature})},
			{ObjectID: oid, Pieces: pieces(Piece{AttesterIndex: n, Signature: piece.Signature})},
			{ObjectID: oid, Pieces: pieces(many...)},
			{ObjectID: unknown.marshal(), PiecesMetadata: metadata{available: allBits(n)}.marshal()},
			{ObjectID: unknown.marshal(), Pieces: pieces(testPiece(unknown, 0, cfg.SignatureSize))},
			{ObjectID: syncID},
			{ObjectID: syncID, PiecesMetadata: []byte{0xff}},
			{ObjectID: syncID, PiecesMetadata: metadata{}.marshal()},
			{ObjectID: syncID, Pieces: pieces(piece)},
		}
		for _, m := range bad {
			raw.send(t, node, m)
		}
		time.Sleep(time.Second)
		require.GreaterOrEqual(t, node.p.Stats().Invalid, int64(24))

		raw.resetReceived()
		raw.send(t, node, availableMsg(id, allBits(n)))
		time.Sleep(100 * time.Millisecond)
		reqs := requested(t, raw, id)
		require.Len(t, reqs, n)
	})
}
