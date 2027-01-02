package replication

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"

	"github.com/stretchr/testify/require"
)

func TestHAStandbyRefusesUnverifiedPromotionBeforeFencing(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Mode = ModeHAStandby
	cfg.NodeID = "proof-standby"
	cfg.HAStandby.Role = "standby"
	cfg.HAStandby.PeerAddr = "127.0.0.1:1"
	primary := setupTestAdapter(t).adapter
	_, err := primary.Engine().CreateNode(t.Context(), &storage.Node{
		ID: "existing", Labels: []string{"Account"}, Properties: map[string]any{"id": "existing"},
	})
	require.NoError(t, err)
	require.NoError(t, primary.Engine().GetSchema().AddUniqueConstraint("account_id", "Account", "id"))
	store := setupTestAdapter(t).adapter
	primaryPos, err := primary.GetWALPosition()
	require.NoError(t, err)
	standbyPos, err := store.GetWALPosition()
	require.NoError(t, err)
	require.Equal(t, primaryPos, standbyPos, "pre-existing graph and schema do not advance the replication WAL")
	_, err = store.Engine().GetNode(t.Context(), "existing")
	require.ErrorIs(t, err, storage.ErrNotFound)
	r, err := NewHAStandbyReplicator(cfg, store)
	require.NoError(t, err)
	r.SetTransport(NewMockTransport())
	require.NoError(t, r.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown()) })

	peer := &MockPeerConn{addr: "primary", connected: true}
	r.mu.Lock()
	r.primaryConn = peer
	r.mu.Unlock()
	_, err = r.HandleHeartbeat(&HeartbeatRequest{NodeID: "primary", Role: "primary", WALPosition: primaryPos})
	require.NoError(t, err)

	require.ErrorContains(t, r.Promote(t.Context()), "data and schema")
	require.ErrorContains(t, r.triggerAutoFailover(t.Context()), "data and schema")
	require.False(t, r.IsLeader())
	peer.mu.RLock()
	fences := peer.fenceCalls
	peer.mu.RUnlock()
	require.Zero(t, fences)
	response, err := r.HandlePromote(&PromoteRequest{Reason: "test readiness"})
	require.NoError(t, err)
	require.False(t, response.Ready)
}

type fenceReplyConn struct {
	*MockPeerConn
	response *FenceResponse
}

func (c fenceReplyConn) SendFence(context.Context, *FenceRequest) (*FenceResponse, error) {
	return c.response, nil
}

func TestHAStandbyRequiresPositivePeerFenceResponse(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Mode = ModeHAStandby
	cfg.NodeID = "fence-standby"
	cfg.HAStandby.Role = "standby"
	cfg.HAStandby.PeerAddr = "primary:7000"
	standby, err := NewHAStandbyReplicator(cfg, NewMockStorage())
	require.NoError(t, err)
	require.ErrorContains(t, standby.fenceOldPrimary(t.Context()), "no confirmation")

	peer := &MockPeerConn{connected: true}
	for _, response := range []*FenceResponse{nil, {Fenced: false}} {
		standby.primaryConn = fenceReplyConn{MockPeerConn: peer, response: response}
		require.ErrorContains(t, standby.fenceOldPrimary(t.Context()), "no confirmation")
	}
	standby.primaryConn = fenceReplyConn{MockPeerConn: peer, response: &FenceResponse{Fenced: true}}
	require.NoError(t, standby.fenceOldPrimary(t.Context()))
}
