package replication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func newLoopMultiRegionReplicator(t *testing.T, leader bool) (*MultiRegionReplicator, *MockStorage, *MockPeerConn) {
	t.Helper()
	local, _ := newCoverageRaftReplicator(t)
	local.started.Store(true)
	if leader {
		local.state = StateLeader
	}

	cfg := DefaultConfig()
	cfg.Mode = ModeMultiRegion
	cfg.NodeID = "region-node-1"
	cfg.MultiRegion.RegionID = "us-east"

	store := NewMockStorage()
	remote := &MockPeerConn{connected: true}
	r := &MultiRegionReplicator{
		config:      cfg,
		storage:     store,
		localRaft:   local,
		remoteConns: map[string]PeerConnection{"eu-west": remote},
	}
	r.started.Store(true)
	return r, store, remote
}

// While the local node leads, each tick of the cross-region loop streams the
// new WAL entries to the remote regions; shutdown stops the loop.
func TestMultiRegionReplicator_CrossRegionLoopStreamsWhileLeader(t *testing.T) {
	t.Parallel()

	r, store, remote := newLoopMultiRegionReplicator(t, true)
	_ = store
	r.localRaft.log = append(r.localRaft.log, &RaftLogEntry{Index: 1, Command: &Command{Type: CmdCommitTransaction}})
	r.localRaft.lastApplied = 1

	loopDone := make(chan struct{})
	go func() { defer close(loopDone); r.runCrossRegionReplication(context.Background()) }()
	require.Eventually(t, func() bool { return remote.GetWALBatchCalls() >= 1 }, 5*time.Second, 10*time.Millisecond)
	r.work.Cancel()
	<-loopDone
}

// The cross-region loop stops when its context ends.
func TestMultiRegionReplicator_CrossRegionLoopStopsOnContext(t *testing.T) {
	t.Parallel()

	r, _, remote := newLoopMultiRegionReplicator(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.runCrossRegionReplication(ctx)
	require.Zero(t, remote.GetWALBatchCalls())
}

// Pending local work is invisible to the regional sender. Entries imported
// into this region are retired without creating a replication loop.
func TestMultiRegionReplicator_StreamOnlyAppliedLocalEntries(t *testing.T) {
	r, _, remote := newLoopMultiRegionReplicator(t, true)
	r.localRaft.log = append(r.localRaft.log,
		&RaftLogEntry{Index: 1, RegionalReplay: true, Command: &Command{RequestID: "imported"}},
		&RaftLogEntry{Index: 2, Command: &Command{RequestID: "local"}},
	)
	r.localRaft.lastApplied = 1
	r.streamWALToRemoteRegions(t.Context())
	require.Zero(t, remote.GetWALBatchCalls())
	require.EqualValues(t, 1, r.remoteAck["eu-west"])

	r.localRaft.lastApplied = 2
	remote.walBatchErr = errors.New("send failed")
	r.streamWALToRemoteRegions(t.Context())
	require.EqualValues(t, 1, r.remoteAck["eu-west"])
	remote.walBatchErr = nil
	r.remoteConns["eu-west"] = remote
	r.streamWALToRemoteRegions(t.Context())
	require.EqualValues(t, 2, r.remoteAck["eu-west"])
	require.Len(t, remote.lastWALBatch, 1)
	require.Equal(t, "local", remote.lastWALBatch[0].Command.RequestID)
}

func TestMultiRegionRegistersLocalRaftRPCs(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Mode = ModeMultiRegion
	cfg.NodeID = "regional-raft-rpc"
	cfg.MultiRegion.LocalCluster.Bootstrap = true
	cfg.MultiRegion.RegionID = "east"
	store := NewMockStorage()
	region, err := NewMultiRegionReplicator(cfg, store)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, region.Shutdown()) })

	transport := NewClusterTransport(nil)
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	RegisterClusterHandlers(transport, region)
	for _, request := range []ClusterMessageType{ClusterMsgVoteRequest, ClusterMsgAppendEntries, ClusterMsgForwardApply} {
		require.NotNil(t, transport.handlers[request], "registration must reach local Raft for RPC %d", request)
	}
}

func TestMultiRegionRejectsInvalidBatchBeforeApply(t *testing.T) {
	region, _, _ := newLoopMultiRegionReplicator(t, true)
	payload, err := storage.EncodeEntityTransaction(storage.EntityTransactionRequest{
		Namespace: "test", LogicalID: "remote", Operations: []storage.Operation{{
			Type: storage.OpCreateNode, Node: &storage.Node{ID: "test:remote"},
		}},
	})
	require.NoError(t, err)
	_, err = region.HandleWALBatch([]*WALEntry{
		{Position: 1, Command: &Command{Type: CmdCommitTransaction, Data: payload}},
		{Position: 2, Command: &Command{Type: CmdDeleteByPrefix}},
	})
	require.ErrorContains(t, err, "accepted entity transactions")
	require.Len(t, region.localRaft.applyCh, 0)
}

func TestMultiRegionFollowerRepliesWithoutAcknowledging(t *testing.T) {
	region, _, _ := newLoopMultiRegionReplicator(t, false)
	reply, err := region.HandleWALBatch([]*WALEntry{
		{Position: 1, Command: &Command{Type: CmdCommitTransaction}},
	})
	require.NoError(t, err)
	require.Zero(t, reply.AckedPosition)
	require.Zero(t, reply.ReceivedPosition)
	require.Len(t, region.localRaft.applyCh, 0)
}
