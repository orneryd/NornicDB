package replication

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type verifiedRoleFixture struct{ *MockStorage }

func (verifiedRoleFixture) verifyStandbyPromotionAuthority(context.Context) error { return nil }

func TestHARecordedPromotionOverridesOldStartupRole(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Mode = ModeHAStandby
	cfg.NodeID = "standby-at-provisioning"
	cfg.HAStandby.Role = "standby"
	cfg.HAStandby.PeerAddr = "former-primary:7000"
	cfg.HAStandby.RoleStateDir = t.TempDir()

	// A data-and-schema proof alone cannot authorize a durable role change.
	withoutFence, err := NewHAStandbyReplicator(cfg, NewMockStorage())
	require.NoError(t, err)
	require.ErrorContains(t, withoutFence.Promote(t.Context()), "fenced independently")
	require.NoError(t, withoutFence.Shutdown())
	_, err = os.Stat(filepath.Join(cfg.HAStandby.RoleStateDir, haRoleFile))
	require.ErrorIs(t, err, os.ErrNotExist)

	// The production adapter has neither proof. This fixture supplies both
	// so the role publication and reopen paths can be exercised separately.
	replicator, err := NewHAStandbyReplicator(cfg, verifiedRoleFixture{NewMockStorage()})
	require.NoError(t, err)
	replicator.SetTransport(NewMockTransport())
	t.Cleanup(func() { require.NoError(t, replicator.Shutdown()) })
	require.NoError(t, replicator.Promote(t.Context()))

	role, err := ResolveLocalHARole(cfg.HAStandby.RoleStateDir, cfg)
	require.NoError(t, err)
	require.Equal(t, "primary", role)
	reopened, err := NewHAStandbyReplicator(cfg, NewMockStorage())
	require.NoError(t, err)
	require.NoError(t, reopened.Shutdown())
	require.Equal(t, "primary", reopened.currentRole())

	mismatch := *cfg
	mismatch.NodeID = "different-node"
	_, err = NewHAStandbyReplicator(&mismatch, NewMockStorage())
	require.ErrorContains(t, err, "does not match")
	_, err = ResolveLocalHARole(cfg.HAStandby.RoleStateDir, nil)
	require.ErrorContains(t, err, "does not match")
}

func TestHAInvalidLocalRoleRefusesStartup(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, haRoleFile), []byte("{"), 0600))
	_, err := ResolveLocalHARole(dir, nil)
	require.ErrorContains(t, err, "HA role state")
}

func TestHARecordedRoleRecoversDefaultNodeID(t *testing.T) {
	t.Setenv("NORNICDB_CLUSTER_MODE", string(ModeHAStandby))
	t.Setenv("NORNICDB_CLUSTER_NODE_ID", "")
	t.Setenv("NORNICDB_CLUSTER_HA_ROLE", "standby")
	t.Setenv("NORNICDB_CLUSTER_HA_PEER_ADDR", "former-primary:7000")
	cfg := LoadFromEnv()
	cfg.HAStandby.RoleStateDir = t.TempDir()
	previous := *cfg
	previous.NodeID = "persisted-node-id"
	require.NoError(t, persistLocalHARole(&previous, "primary"))

	explicit := *cfg
	explicit.NodeID = "another-explicit-node-id"
	_, err := ResolveLocalHARole(explicit.HAStandby.RoleStateDir, &explicit)
	require.ErrorContains(t, err, "does not match")

	role, err := ResolveLocalHARole(cfg.HAStandby.RoleStateDir, cfg)
	require.NoError(t, err)
	require.Equal(t, "primary", role)
	require.Equal(t, previous.NodeID, cfg.NodeID)
}

type promotionContextTransport struct {
	*MockTransport
	connected chan context.Context
}

func (t promotionContextTransport) Connect(ctx context.Context, addr string) (PeerConnection, error) {
	conn, err := t.MockTransport.Connect(ctx, addr)
	t.connected <- ctx
	return conn, err
}

func TestHAPromotionKeepsReplicationRunningAfterRequestReturns(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Mode = ModeHAStandby
	cfg.NodeID = "standby"
	cfg.HAStandby.Role = "standby"
	cfg.HAStandby.PeerAddr = "old-primary:7000"
	cfg.HAStandby.HeartbeatInterval = 10 * time.Millisecond
	r, err := NewHAStandbyReplicator(cfg, NewMockStorage())
	require.NoError(t, err)
	transport := promotionContextTransport{MockTransport: NewMockTransport(), connected: make(chan context.Context, 1)}
	r.SetTransport(transport)
	t.Cleanup(func() { require.NoError(t, r.Shutdown()) })

	request, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, r.Promote(request))
	select {
	case runtime := <-transport.connected:
		cancel()
		require.NoError(t, runtime.Err())
	case <-time.After(time.Second):
		t.Fatal("promoted primary did not connect to its standby")
	}
}
