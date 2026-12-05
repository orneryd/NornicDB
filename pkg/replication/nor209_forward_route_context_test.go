package replication

import (
	"context"
	"fmt"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N145-12 / NOR-209 fail-first control: the forwarded leaf and homogeneous bulk
// replication commands must reach leader preparation carrying the caller's
// cancellation and deadline on every supported route (standalone, HA standby
// primary, Raft leader), through the serialized follower forward, and through
// the follower's own ReplicatedEngine leaf/bulk API over real TCP. When a
// forwarded caller supplies no budget, the owner lifetime that actually carried
// the inbound request bounds preparation instead. Cancellation may stop only
// unaccepted preparation; an accepted write keeps its durable outcome.
// Author: N145-12 worker lane, 2026-12-01.

// bulkNodeCommand builds the real homogeneous bulk create command, the second
// input shape the leader route normalizes (leaf create is the first).
func bulkNodeCommand(t *testing.T, ids ...string) *Command {
	t.Helper()
	data, err := encodeEntityCommandPayload(CmdBulkCreateNodes, bulkNodes(ids...))
	require.NoError(t, err)
	return &Command{Type: CmdBulkCreateNodes, Data: data, Timestamp: time.Now()}
}

// bulkNodes is the product-API input for the follower ReplicatedEngine path.
func bulkNodes(ids ...string) []*storage.Node {
	nodes := make([]*storage.Node, len(ids))
	for i, id := range ids {
		nodes[i] = &storage.Node{ID: storage.NodeID(id), Labels: []string{"Publication"}, Properties: map[string]any{"id": id}}
	}
	return nodes
}

// forwardShapes are the two input shapes the leader route normalizes.
func forwardShapes() []struct {
	name    string
	command func(*testing.T, string) *Command
} {
	return []struct {
		name    string
		command func(*testing.T, string) *Command
	}{
		{"leaf", publicationNodeCommand},
		{"bulk", func(t *testing.T, id string) *Command { return bulkNodeCommand(t, id, id+"-b") }},
	}
}

// requireLeaderAcceptedNothing asserts canceled or owner-bounded preparation
// never crossed the leader's accepted boundary.
func requireLeaderAcceptedNothing(t *testing.T, adapter *StorageAdapter) {
	t.Helper()
	require.NoError(t, adapter.FlushWAL())
	position, err := adapter.GetWALPosition()
	require.NoError(t, err)
	require.Zero(t, position, "stopped preparation must not cross the accepted boundary")
	count, err := adapter.engine.NodeCount(t.Context())
	require.NoError(t, err)
	require.Zero(t, count)
}

// requirePreparationCarriesCallerCancel cancels the originating caller while
// the leader's preparation is parked and asserts that the preparation context
// itself ended: a follower-only observation is the reported gap.
func requirePreparationCarriesCallerCancel(t *testing.T, gate *forwardPreparationGate, adapter *StorageAdapter, apply func(context.Context) error) {
	t.Helper()
	caller, cancelCaller := context.WithCancel(t.Context())
	defer cancelCaller()
	outcome := make(chan error, 1)
	go func() { outcome <- apply(caller) }()
	preparation := awaitReplicationValue(t, gate.entered)
	cancelCaller()
	require.ErrorIs(t, awaitReplicationValue(t, outcome), context.Canceled)
	requirePreparationStops(t, preparation, context.Canceled)
	requireLeaderAcceptedNothing(t, adapter)
}

// requirePreparationCarriesCallerDeadline asserts the leader's preparation is
// bounded by the originating caller's absolute deadline, never a fresh budget.
func requirePreparationCarriesCallerDeadline(t *testing.T, gate *forwardPreparationGate, adapter *StorageAdapter, apply func(context.Context) error) {
	t.Helper()
	caller, cancelCaller := context.WithTimeout(t.Context(), time.Second)
	defer cancelCaller()
	callerDeadline, bounded := caller.Deadline()
	require.True(t, bounded)
	outcome := make(chan error, 1)
	go func() { outcome <- apply(caller) }()
	preparation := awaitReplicationValue(t, gate.entered)
	preparationDeadline, preparationBounded := preparation.Deadline()
	require.True(t, preparationBounded, "leader preparation was not bounded by the forwarded caller's deadline")
	require.False(t, preparationDeadline.After(callerDeadline),
		"leader preparation must not outlive the forwarded caller's deadline")
	require.ErrorIs(t, awaitReplicationValue(t, outcome), context.DeadlineExceeded)
	requirePreparationStops(t, preparation, context.DeadlineExceeded)
	requireLeaderAcceptedNothing(t, adapter)
}

// TestForwardedLeafAndBulkRouteKeepsCallerCancellation is the route matrix: both
// normalized input shapes over each supported public owner.
func TestForwardedLeafAndBulkRouteKeepsCallerCancellation(t *testing.T) {
	routes := []struct {
		name  string
		owner func(*testing.T, *forwardPreparationGate) Replicator
	}{
		{"standalone", func(t *testing.T, gate *forwardPreparationGate) Replicator {
			owner := NewStandaloneReplicator(DefaultConfig(), gate)
			require.NoError(t, owner.Start(t.Context()))
			t.Cleanup(func() { require.NoError(t, owner.Shutdown()) })
			return owner
		}},
		{"ha standby primary", func(t *testing.T, gate *forwardPreparationGate) Replicator {
			return startOwnPositionPrimary(t, gate, SyncAsync)
		}},
		{"ha standby primary quorum", func(t *testing.T, gate *forwardPreparationGate) Replicator {
			return startOwnPositionPrimary(t, gate, SyncQuorum)
		}},
		{"raft leader", func(t *testing.T, gate *forwardPreparationGate) Replicator {
			cfg := DefaultConfig()
			cfg.Mode = ModeRaft
			cfg.NodeID = "n145-12-raft"
			cfg.AdvertiseAddr = "127.0.0.1:0"
			cfg.Raft.Bootstrap = true
			raft, err := NewRaftReplicator(cfg, gate)
			require.NoError(t, err)
			raft.SetTransport(NewMockTransport())
			require.NoError(t, raft.Start(t.Context()))
			t.Cleanup(func() { _ = raft.Shutdown() })
			return raft
		}},
	}
	for _, route := range routes {
		for _, shape := range forwardShapes() {
			t.Run(fmt.Sprintf("%s/%s/cancel", route.name, shape.name), func(t *testing.T) {
				fixture := setupTestAdapter(t)
				gate := newForwardPreparationGate(fixture.adapter)
				t.Cleanup(gate.releasePreparation)
				owner := route.owner(t, gate)
				requirePreparationCarriesCallerCancel(t, gate, fixture.adapter, func(ctx context.Context) error {
					return owner.Apply(ctx, shape.command(t, "test:n145-12-route"), 0)
				})
			})
			t.Run(fmt.Sprintf("%s/%s/deadline", route.name, shape.name), func(t *testing.T) {
				fixture := setupTestAdapter(t)
				gate := newForwardPreparationGate(fixture.adapter)
				t.Cleanup(gate.releasePreparation)
				owner := route.owner(t, gate)
				requirePreparationCarriesCallerDeadline(t, gate, fixture.adapter, func(ctx context.Context) error {
					return owner.Apply(ctx, shape.command(t, "test:n145-12-deadline"), 0)
				})
			})
		}
	}
}

// TestForwardedSerializedLeafAndBulkKeepsCallerCancellation drives the follower
// role's serialized forward into the real standalone leader owner, which is the
// in-process forwarding contract for leaf and bulk input.
func TestForwardedSerializedLeafAndBulkKeepsCallerCancellation(t *testing.T) {
	for _, shape := range forwardShapes() {
		t.Run(shape.name, func(t *testing.T) {
			fixture := setupTestAdapter(t)
			gate := newForwardPreparationGate(fixture.adapter)
			t.Cleanup(gate.releasePreparation)
			leader := NewStandaloneReplicator(DefaultConfig(), gate)
			require.NoError(t, leader.Start(t.Context()))
			t.Cleanup(func() { require.NoError(t, leader.Shutdown()) })
			forwarder := &residualForwardingReplicator{StandaloneReplicator: leader}
			requirePreparationCarriesCallerCancel(t, gate, fixture.adapter, func(ctx context.Context) error {
				return forwarder.Apply(ctx, shape.command(t, "test:n145-12-forward"), 0)
			})
		})
	}
}

// TestFollowerEngineLeafAndBulkForwardKeepsCallerCancellation drives the
// follower's own ReplicatedEngine leaf/bulk API over the production TCP
// forward. The originating cancellation must end the leader's parked
// preparation, and nothing may be accepted on the leader.
func TestFollowerEngineLeafAndBulkForwardKeepsCallerCancellation(t *testing.T) {
	shapes := []struct {
		name string
		call func(context.Context, *ReplicatedEngine, string) error
	}{
		{"leaf", func(ctx context.Context, engine *ReplicatedEngine, id string) error {
			_, err := engine.CreateNode(ctx, bulkNodes(id)[0])
			return err
		}},
		{"bulk", func(ctx context.Context, engine *ReplicatedEngine, id string) error {
			return engine.BulkCreateNodes(ctx, bulkNodes(id, id+"-b"))
		}},
	}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			fixture := setupTestAdapter(t)
			gate := newForwardPreparationGate(fixture.adapter)
			t.Cleanup(gate.releasePreparation)
			leader := startForwardLeader(t, gate)
			follower := startForwardFollower(t, leader.addr)
			local := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			t.Cleanup(func() { require.NoError(t, local.Close()) })
			engine := NewReplicatedEngine(local, follower, 30*time.Second)

			caller, cancelCaller := context.WithCancel(t.Context())
			defer cancelCaller()
			outcome := make(chan error, 1)
			go func() {
				outcome <- shape.call(caller, engine, "test:n145-12-tcp-"+shape.name)
			}()

			preparation := awaitReplicationValue(t, gate.entered)
			cancelCaller()
			followerErr := awaitReplicationValue(t, outcome)
			require.Error(t, followerErr, "the canceled leaf/bulk forward cannot report success")
			requirePreparationStops(t, preparation, context.Canceled)
			requireLeaderAcceptedNothing(t, fixture.adapter)
		})
	}
}

// TestForwardedLeafAndBulkPreparationUsesInboundOwnerLifetime is the control for
// a forwarded caller that supplies no budget: the preparation context belongs to
// the leader's inbound connection/listener owner, so stopping that owner stops
// parked preparation for both shapes and accepts nothing.
func TestForwardedLeafAndBulkPreparationUsesInboundOwnerLifetime(t *testing.T) {
	for _, shape := range forwardShapes() {
		t.Run(shape.name, func(t *testing.T) {
			fixture := setupTestAdapter(t)
			gate := newForwardPreparationGate(fixture.adapter)
			t.Cleanup(gate.releasePreparation)
			leader := startForwardLeader(t, gate)
			follower := startForwardFollower(t, leader.addr)

			outcome := make(chan error, 1)
			go func() {
				outcome <- follower.Apply(t.Context(), shape.command(t, "test:n145-12-owner"), 30*time.Second)
			}()
			preparation := awaitReplicationValue(t, gate.entered)

			shutdown := make(chan error, 1)
			go func() { shutdown <- leader.raft.Shutdown() }()
			requirePreparationStops(t, preparation, context.Canceled)
			gate.releasePreparation()
			awaitReplicationValue(t, shutdown)
			require.Error(t, awaitReplicationValue(t, outcome), "the forwarded caller cannot be told the command succeeded")
			requireLeaderAcceptedNothing(t, fixture.adapter)
		})
	}
}
