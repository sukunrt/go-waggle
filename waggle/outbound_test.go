package waggle

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
	"github.com/sukunrt/go-waggle/conn"
	"github.com/sukunrt/go-waggle/pb"
	"google.golang.org/protobuf/proto"
)

func writeProtoBuf(w io.Writer, m proto.Message) error {
	buf, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	_, err = w.Write(append(binary.AppendUvarint(nil, uint64(len(buf))), buf...))
	return err
}

func acceptStreams(t *testing.T, n *node, p conn.PeerID, c conn.Conn) *atomic.Int32 {
	var count atomic.Int32
	go func() {
		for {
			s, err := c.AcceptStream(t.Context())
			if err != nil {
				return
			}
			count.Add(1)
			n.Waggle.HandleInboundStream(p, s)
		}
	}()
	return &count
}

func dial(t *testing.T, a, b *node) (conn.Conn, conn.Conn) {
	t.Helper()
	ca, err := a.DialPeer(t.Context(), b.P)
	require.NoError(t, err)
	t.Cleanup(func() { ca.CloseWithError(0, "") })
	cb, err := b.Accept(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { cb.CloseWithError(0, "") })
	return ca, cb
}

func subscribedTopic(t *testing.T, n *node, topicID string) *Topic {
	t.Helper()
	tp, err := n.Waggle.NewTopic(topicID, 0, nil)
	require.NoError(t, err)
	t.Cleanup(tp.Close)
	require.NoError(t, tp.Subscribe())
	return tp
}

// settle advances the fake clock to deliver the packets in transit.
func settle() {
	time.Sleep(time.Second)
	synctest.Wait()
}

func requireNoStream(t *testing.T, c conn.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := c.AcceptStream(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func requireMessage(t *testing.T, tp *Topic, from conn.PeerID, objectID string) {
	t.Helper()
	p, msg := tp.ReceiveMessage()
	require.Equal(t, from, p)
	require.NotNil(t, msg)
	require.Equal(t, objectID, string(msg.ObjectID))
}

func objectPieces(objectID string) *pb.ObjectPieces {
	return &pb.ObjectPieces{ObjectID: []byte(objectID)}
}

func openRawStream(t *testing.T, c conn.Conn, topicID string) conn.Stream {
	t.Helper()
	s, err := c.NewStream()
	require.NoError(t, err)
	require.NoError(t, writeProtoBuf(s, &pb.TopicSubscription{TopicID: []byte(topicID)}))
	return s
}

func acceptRawStream(t *testing.T, c conn.Conn, topicID string) conn.Stream {
	t.Helper()
	s, err := c.AcceptStream(t.Context())
	require.NoError(t, err)
	sub := &pb.TopicSubscription{}
	require.NoError(t, readProtoBuf(s, sub))
	require.Equal(t, topicID, string(sub.TopicID))
	return s
}

// requireReset checks that the other end reset s. Under the fake clock any read ends with an error once
// the connection idles out, so this checks the error itself.
func requireReset(t *testing.T, s conn.Stream) {
	t.Helper()
	_, err := io.ReadAll(s)
	var serr *quic.StreamError
	require.ErrorAs(t, err, &serr)
	require.True(t, serr.Remote)
	require.EqualValues(t, conn.StreamErrorCodeUndecided, serr.ErrorCode)
}

// heldConn holds each NewStream on a channel it sends on opens, if set: nil opens the stream, an error
// fails it. If headers is set, it also holds each new stream after its TopicSubscription is written.
// If resets is set, each reset of its streams waits until resets is closed.
type heldConn struct {
	conn.Conn
	opens   chan chan error
	headers chan chan struct{}
	resets  chan struct{}
}

func (c *heldConn) NewStream() (conn.Stream, error) {
	if c.opens != nil {
		release := make(chan error)
		c.opens <- release
		if err := <-release; err != nil {
			return nil, err
		}
	}
	s, err := c.Conn.NewStream()
	if err != nil {
		return nil, err
	}
	return &heldStream{Stream: s, c: c}, nil
}

func (c *heldConn) AcceptStream(ctx context.Context) (conn.Stream, error) {
	s, err := c.Conn.AcceptStream(ctx)
	if err != nil {
		return nil, err
	}
	return &heldStream{Stream: s, c: c}, nil
}

type heldStream struct {
	conn.Stream
	c      *heldConn
	writes int
}

func (s *heldStream) Conn() conn.Conn { return s.c }

func (s *heldStream) ResetWithError(code uint64) {
	if s.c.resets != nil {
		<-s.c.resets
	}
	s.Stream.ResetWithError(code)
}

// Write holds after the second write, which ends the TopicSubscription.
func (s *heldStream) Write(p []byte) (int, error) {
	n, err := s.Stream.Write(p)
	if s.writes++; s.writes == 2 && s.c.headers != nil {
		release := make(chan struct{})
		s.c.headers <- release
		<-release
	}
	return n, err
}

func TestOutboundSendStreamsDirection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		n, raw := tn.Nodes[0], tn.Nodes[1]
		tp := subscribedTopic(t, n, "t")
		c, rc := dial(t, n, raw)
		n.Waggle.AddPeer(raw.P, c)
		acceptStreams(t, n, raw.P, c)

		out := acceptRawStream(t, rc, "t")
		synctest.Wait()
		require.Equal(t, []conn.PeerID{raw.P}, tp.PeersWithCapacity())
		tp.SendMessage(raw.P, objectPieces("a1"))
		got := &pb.ObjectPieces{}
		require.NoError(t, readProtoBuf(out, got))
		require.Equal(t, "a1", string(got.ObjectID))

		in := openRawStream(t, rc, "t")
		require.NoError(t, writeProtoBuf(in, objectPieces("r1")))
		requireMessage(t, tp, raw.P, "r1")

		requireNoStream(t, rc)
	})
}

func TestOutboundSendStreamsBothWays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		a, b := tn.Nodes[0], tn.Nodes[1]
		ta := subscribedTopic(t, a, "t")
		tb := subscribedTopic(t, b, "t")
		ca, cb := connectNodes(t, a, b)
		na := acceptStreams(t, a, b.P, ca)
		nb := acceptStreams(t, b, a.P, cb)

		synctest.Wait()
		ta.SendMessage(b.P, objectPieces("a1"))
		requireMessage(t, tb, a.P, "a1")
		tb.SendMessage(a.P, objectPieces("b1"))
		requireMessage(t, ta, b.P, "b1")

		synctest.Wait()
		require.EqualValues(t, 1, na.Load())
		require.EqualValues(t, 1, nb.Load())
	})
}

func TestOutboundSendStreamsLateTopic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		a, b := tn.Nodes[0], tn.Nodes[1]
		ta := subscribedTopic(t, a, "t")
		ca, cb := connectNodes(t, a, b)
		acceptStreams(t, a, b.P, ca)
		acceptStreams(t, b, a.P, cb)

		settle()
		ta.SendMessage(b.P, objectPieces("a1"))
		tb := subscribedTopic(t, b, "t")
		requireMessage(t, tb, a.P, "a1")

		settle()
		tb.SendMessage(a.P, objectPieces("b1"))
		requireMessage(t, ta, b.P, "b1")
	})
}

func TestOutboundSendStreamsUnsubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		a, b := tn.Nodes[0], tn.Nodes[1]
		ta := subscribedTopic(t, a, "t")
		tb := subscribedTopic(t, b, "t")
		ca, cb := connectNodes(t, a, b)
		acceptStreams(t, a, b.P, ca)
		acceptStreams(t, b, a.P, cb)
		settle()

		ta.Unsubscribe()
		settle()
		require.Empty(t, ta.PeersWithCapacity())
		require.Empty(t, tb.PeersWithCapacity())

		require.NoError(t, ta.Subscribe())
		settle()
		ta.SendMessage(b.P, objectPieces("a1"))
		requireMessage(t, tb, a.P, "a1")
		tb.SendMessage(a.P, objectPieces("b1"))
		requireMessage(t, ta, b.P, "b1")

		ta.Unsubscribe()
		require.NoError(t, ta.Subscribe())
		settle()
		ta.SendMessage(b.P, objectPieces("a2"))
		requireMessage(t, tb, a.P, "a2")
		tb.SendMessage(a.P, objectPieces("b2"))
		requireMessage(t, ta, b.P, "b2")
	})
}

func TestOutboundSendStreamsNotSubscribed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		n, raw := tn.Nodes[0], tn.Nodes[1]
		tp, err := n.Waggle.NewTopic("t", 0, nil)
		require.NoError(t, err)
		defer tp.Close()
		c, rc := dial(t, n, raw)
		n.Waggle.AddPeer(raw.P, c)
		acceptStreams(t, n, raw.P, c)

		in := openRawStream(t, rc, "t")
		settle()
		_, err = in.Read(make([]byte, 1))
		require.Error(t, err)
		require.Empty(t, tp.PeersWithCapacity())
		requireNoStream(t, rc)

		require.NoError(t, tp.Subscribe())
		acceptRawStream(t, rc, "t")
	})
}

func TestOutboundSendStreamsPeerResetsSendStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		n, raw := tn.Nodes[0], tn.Nodes[1]
		tp := subscribedTopic(t, n, "t")
		c, rc := dial(t, n, raw)
		n.Waggle.AddPeer(raw.P, c)
		acceptStreams(t, n, raw.P, c)
		out := acceptRawStream(t, rc, "t")
		in := openRawStream(t, rc, "t")
		settle()

		in.ResetWithError(0)
		settle()
		require.Equal(t, []conn.PeerID{raw.P}, tp.PeersWithCapacity())
		tp.SendMessage(raw.P, objectPieces("a1"))
		got := &pb.ObjectPieces{}
		require.NoError(t, readProtoBuf(out, got))
		require.Equal(t, "a1", string(got.ObjectID))

		openRawStream(t, rc, "t")
		settle()
		out.ResetWithError(0)
		out = acceptRawStream(t, rc, "t")
		settle()
		require.Equal(t, []conn.PeerID{raw.P}, tp.PeersWithCapacity())

		_, err := out.Write([]byte{0})
		require.NoError(t, err)
		settle()
		require.Empty(t, tp.PeersWithCapacity())
		requireNoStream(t, rc)

		openRawStream(t, rc, "t")
		out = acceptRawStream(t, rc, "t")
		settle()
		out.ResetWithError(0)
		openRawStream(t, rc, "t")
		out = acceptRawStream(t, rc, "t")
		settle()
		require.Equal(t, []conn.PeerID{raw.P}, tp.PeersWithCapacity())
		requireNoStream(t, rc)

		in = openRawStream(t, rc, "t")
		settle()
		in.ResetWithError(0)
		settle()
		out.ResetWithError(0)
		settle()
		require.Empty(t, tp.PeersWithCapacity())
		requireNoStream(t, rc)
	})
}

func TestOutboundSendStreamsReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		a, b := tn.Nodes[0], tn.Nodes[1]
		ta := subscribedTopic(t, a, "t")
		tb := subscribedTopic(t, b, "t")
		ca, cb := connectNodes(t, a, b)
		acceptStreams(t, a, b.P, ca)
		acceptStreams(t, b, a.P, cb)
		settle()

		ca2, cb2 := dial(t, a, b)
		na := acceptStreams(t, a, b.P, ca2)
		nb := acceptStreams(t, b, a.P, cb2)
		a.Waggle.AddPeer(b.P, ca2)
		b.Waggle.AddPeer(a.P, cb2)
		a.Waggle.DisconnectPeer(b.P, ca)
		b.Waggle.DisconnectPeer(a.P, cb)

		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, na.Load())
		require.EqualValues(t, 1, nb.Load())

		ta.SendMessage(b.P, objectPieces("a1"))
		requireMessage(t, tb, a.P, "a1")
		tb.SendMessage(a.P, objectPieces("b1"))
		requireMessage(t, ta, b.P, "b1")
	})
}

func TestOutboundSendStreamsCrossedConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		a, b := tn.Nodes[0], tn.Nodes[1]
		ta := subscribedTopic(t, a, "t")
		tb := subscribedTopic(t, b, "t")
		ca1, cb1 := dial(t, a, b)
		ca2, cb2 := dial(t, a, b)
		na1 := acceptStreams(t, a, b.P, ca1)
		na2 := acceptStreams(t, a, b.P, ca2)
		nb1 := acceptStreams(t, b, a.P, cb1)
		nb2 := acceptStreams(t, b, a.P, cb2)
		a.Waggle.AddPeer(b.P, ca1)
		b.Waggle.AddPeer(a.P, cb2)

		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.EqualValues(t, []int32{0, 1, 1, 0}, []int32{na1.Load(), na2.Load(), nb1.Load(), nb2.Load()})
		ta.SendMessage(b.P, objectPieces("a1"))
		requireMessage(t, tb, a.P, "a1")
		tb.SendMessage(a.P, objectPieces("b1"))
		requireMessage(t, ta, b.P, "b1")
	})
}

func TestOutboundSendStreamsOpenInFlight(t *testing.T) {
	setup := func(t *testing.T, held *heldConn) (*Topic, *node, *node, conn.Conn) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		n, raw := tn.Nodes[0], tn.Nodes[1]
		tp := subscribedTopic(t, n, "t")
		c, rc := dial(t, n, raw)
		held.Conn = c
		acceptStreams(t, n, raw.P, held)
		go n.Waggle.AddPeer(raw.P, held)
		return tp, n, raw, rc
	}
	t.Run("replaced", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			held := &heldConn{opens: make(chan chan error)}
			tp, n, raw, rc1 := setup(t, held)
			first := <-held.opens
			c2, rc2 := dial(t, n, raw)
			n.Waggle.AddPeer(raw.P, c2)
			out := acceptRawStream(t, rc2, "t")

			first <- nil
			settle()
			tp.SendMessage(raw.P, objectPieces("a1"))
			got := &pb.ObjectPieces{}
			require.NoError(t, readProtoBuf(out, got))
			require.Equal(t, "a1", string(got.ObjectID))
			old, err := rc1.AcceptStream(t.Context())
			require.NoError(t, err)
			requireReset(t, old)
		})
	})
	t.Run("registration keeps its sender", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			first := &heldConn{}
			tp, n, raw, rc1 := setup(t, first)
			out := acceptRawStream(t, rc1, "t")
			settle()
			c2, rc2 := dial(t, n, raw)
			held := &heldConn{Conn: c2, opens: make(chan chan error)}
			go n.Waggle.AddPeer(raw.P, held)
			second := <-held.opens
			n.Waggle.AddPeer(raw.P, first)

			second <- nil
			replaced, err := rc2.AcceptStream(t.Context())
			require.NoError(t, err)
			requireReset(t, replaced)
			tp.SendMessage(raw.P, objectPieces("a1"))
			got := &pb.ObjectPieces{}
			require.NoError(t, readProtoBuf(out, got))
			require.Equal(t, "a1", string(got.ObjectID))
		})
	})
	t.Run("failed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			held := &heldConn{opens: make(chan chan error)}
			_, _, _, rc := setup(t, held)
			first := <-held.opens
			openRawStream(t, rc, "t")
			settle()
			first <- errors.New("open failed")
			(<-held.opens) <- nil
			acceptRawStream(t, rc, "t")
		})
	})
	t.Run("disconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			held := &heldConn{opens: make(chan chan error)}
			_, n, raw, rc := setup(t, held)
			first := <-held.opens
			n.Waggle.DisconnectPeer(raw.P, held)
			go n.Waggle.AddPeer(raw.P, held)
			second := <-held.opens
			first <- errors.New("connection closed")
			second <- nil
			acceptRawStream(t, rc, "t")
		})
	})
	t.Run("readd", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			held := &heldConn{}
			_, n, raw, rc := setup(t, held)
			acceptRawStream(t, rc, "t")
			n.Waggle.DisconnectPeer(raw.P, held)
			n.Waggle.AddPeer(raw.P, held)
			acceptRawStream(t, rc, "t")
		})
	})
	t.Run("reset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			held := &heldConn{headers: make(chan chan struct{})}
			_, _, _, rc := setup(t, held)
			first := <-held.headers
			out := acceptRawStream(t, rc, "t")
			out.ResetWithError(0)
			openRawStream(t, rc, "t")
			settle()
			close(first)
			close(<-held.headers)
			acceptRawStream(t, rc, "t")
		})
	})
	t.Run("reset replacement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, n, raw, rc1 := setup(t, &heldConn{})
			acceptRawStream(t, rc1, "t")
			settle()
			c2, rc2 := dial(t, n, raw)
			held := &heldConn{Conn: c2, headers: make(chan chan struct{})}
			acceptStreams(t, n, raw.P, held)
			go n.Waggle.AddPeer(raw.P, held)
			first := <-held.headers
			out := acceptRawStream(t, rc2, "t")
			out.ResetWithError(0)
			openRawStream(t, rc2, "t")
			settle()
			close(first)
			close(<-held.headers)
			acceptRawStream(t, rc2, "t")
		})
	})
	t.Run("failed replacement", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tp, n, raw, rc1 := setup(t, &heldConn{})
			out := acceptRawStream(t, rc1, "t")
			settle()
			c2, rc2 := dial(t, n, raw)
			held := &heldConn{Conn: c2, opens: make(chan chan error)}
			acceptStreams(t, n, raw.P, held)
			go n.Waggle.AddPeer(raw.P, held)
			second := <-held.opens
			openRawStream(t, rc2, "t")
			settle()
			second <- errors.New("open failed")
			synctest.Wait()
			select {
			case release := <-held.opens:
				release <- errors.New("no second open")
				t.Fatal("a stream of the peer replaced the installed send stream")
			default:
			}
			tp.SendMessage(raw.P, objectPieces("a1"))
			got := &pb.ObjectPieces{}
			require.NoError(t, readProtoBuf(out, got))
			require.Equal(t, "a1", string(got.ObjectID))
		})
	})
	t.Run("disconnect waits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			held := &heldConn{resets: make(chan struct{})}
			_, n, raw, rc := setup(t, held)
			acceptRawStream(t, rc, "t")
			var done atomic.Bool
			go func() {
				n.Waggle.DisconnectPeer(raw.P, held)
				done.Store(true)
			}()
			synctest.Wait()
			require.False(t, done.Load())
			close(held.resets)
			synctest.Wait()
			require.True(t, done.Load())
		})
	})
	t.Run("unsubscribe", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			held := &heldConn{headers: make(chan chan struct{})}
			tp, _, _, rc := setup(t, held)
			first := <-held.headers
			old := acceptRawStream(t, rc, "t")
			tp.Unsubscribe()
			require.NoError(t, tp.Subscribe())
			close(<-held.headers)
			acceptRawStream(t, rc, "t")
			close(first)
			requireReset(t, old)
		})
	})
}

func TestOutboundSendStreamsReplacedReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tn := newTestNet(t, 2, WithOutboundSendStreams())
		n, raw := tn.Nodes[0], tn.Nodes[1]
		tp := subscribedTopic(t, n, "t")
		c, rc := dial(t, n, raw)
		n.Waggle.AddPeer(raw.P, c)
		acceptStreams(t, n, raw.P, c)

		in := openRawStream(t, rc, "t")
		for i := range 33 {
			require.NoError(t, writeProtoBuf(in, objectPieces(fmt.Sprint("i", i))))
		}
		settle()
		in2 := openRawStream(t, rc, "t")
		require.NoError(t, writeProtoBuf(in2, objectPieces("j0")))
		settle()
		for i := range 32 {
			requireMessage(t, tp, raw.P, fmt.Sprint("i", i))
		}
		requireMessage(t, tp, raw.P, "j0")
	})
}
