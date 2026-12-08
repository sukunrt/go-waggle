package libp2p

import (
	"slices"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	blankhost "github.com/libp2p/go-libp2p/p2p/host/blank"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	swarmt "github.com/libp2p/go-libp2p/p2p/net/swarm/testing"
	"github.com/stretchr/testify/require"

	"github.com/sukunrt/go-waggle/waggle"
)

// newBlankHost returns a host without identify.
func newBlankHost(t *testing.T) host.Host {
	bus := eventbus.NewBus()
	h := blankhost.NewBlankHost(swarmt.GenSwarm(t, swarmt.EventBus(bus)), blankhost.WithEventBus(bus))
	t.Cleanup(func() { h.Close() })
	return h
}

func newTopic(t *testing.T, h host.Host) *waggle.Topic {
	w := waggle.NewWaggle()
	stop, err := ConfigureHost(w, h)
	require.NoError(t, err)
	tp, err := w.NewTopic("topic", 0, nil)
	require.NoError(t, err)
	require.NoError(t, tp.Subscribe())
	t.Cleanup(func() {
		stop()
		tp.Close()
		w.Close()
	})
	return tp
}

func TestAddPeerWithoutIdentify(t *testing.T) {
	ha, hb := newBlankHost(t), newBlankHost(t)
	ta, tb := newTopic(t, ha), newTopic(t, hb)

	require.NoError(t, ha.Connect(t.Context(), peer.AddrInfo{ID: hb.ID(), Addrs: hb.Addrs()}))

	require.Eventually(t, func() bool {
		return slices.Contains(ta.PeersWithCapacity(), hb.ID()) &&
			slices.Contains(tb.PeersWithCapacity(), ha.ID())
	}, 5*time.Second, 10*time.Millisecond)
}
