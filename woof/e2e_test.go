//go:build woof_e2e

package woof

import (
	"fmt"
	"testing"
	"time"
)

// TestE2E runs the full network for each home bandwidth. The WOOF_* env vars below change the defaults.
// MAX_COMMITTEES_PER_SLOT_PQ is WOOF_COMMITTEES, AGGREGATORS_PER_COMMITTEE is WOOF_AGGREGATORS.
func TestE2E(t *testing.T) {
	e2eGC(t)
	cfg := DefaultConfig()
	cfg.PushPeers = envInt(t, "WOOF_PUSH_PEERS", cfg.PushPeers)
	cfg.PushPhase = envDur(t, "WOOF_PUSH_PHASE", cfg.PushPhase)
	cfg.AnnounceInterval = envDur(t, "WOOF_ANNOUNCE", cfg.AnnounceInterval)
	cfg.MaxRequestsPerPeer = envInt(t, "WOOF_MAX_REQ", cfg.MaxRequestsPerPeer)
	cfg.RequestDelay = envDur(t, "WOOF_REQ_DELAY", cfg.RequestDelay)
	cfg.RequestTimeout = envDur(t, "WOOF_REQ_TIMEOUT", cfg.RequestTimeout)
	cfg.ServeLimit = envInt(t, "WOOF_SERVE_LIMIT", cfg.ServeLimit)
	for _, bw := range []struct{ up, down int }{{25, 50}, {50, 100}} {
		t.Run(fmt.Sprintf("home-%d-%d", bw.up, bw.down), func(t *testing.T) {
			runE2E(t, e2eParams{
				nodes:       envInt(t, "WOOF_NODES", 100),
				degree:      envInt(t, "WOOF_DEGREE", 30),
				slots:       envInt(t, "WOOF_SLOTS", 4),
				warmup:      envInt(t, "WOOF_WARMUP", 2),
				committees:  envInt(t, "WOOF_COMMITTEES", 16),
				aggregators: envInt(t, "WOOF_AGGREGATORS", 4),
				proofSize:   envInt(t, "WOOF_PROOF_SIZE", 360*1024),
				headerSize:  envInt(t, "WOOF_HEADER_SIZE", headerSize),
				superPct:    envInt(t, "WOOF_SUPER_PCT", 20),
				homeUp:      bw.up,
				homeDown:    bw.down,
				seed:        uint64(envInt(t, "WOOF_SEED", 1)),
				hdrDelay:    envDur(t, "WOOF_HEADER_DELAY", time.Millisecond),
				proofDelay:  envDur(t, "WOOF_PROOF_DELAY", 5*time.Millisecond),
				pubJitter:   envDur(t, "WOOF_PUB_JITTER", 200*time.Millisecond),
				wall:        envDur(t, "WOOF_WALL", 30*time.Minute),
				cfg:         cfg,
			})
		})
	}
}
