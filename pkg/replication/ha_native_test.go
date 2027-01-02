package replication

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func nativeHAWireStore(t *testing.T) (*storage.WALEngine, *storage.BadgerEngine, string) {
	t.Helper()
	dir := t.TempDir()
	engine, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(
		storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: dir, WriteBehind: true}))
	require.NoError(t, err)
	wal, err := storage.NewWAL(t.TempDir(), nil)
	require.NoError(t, err)
	testfixture.OwnChecked(t, wal)
	native := testfixture.OwnChecked(t, storage.NewWALEngine(engine, wal))
	return native, engine, dir
}

func TestHANativeWireTransfersCheckpointAndPostCheckpointSchema(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	ctx := t.Context()
	key := bytes.Repeat([]byte{94}, storage.SnapshotEncryptionKeySize)
	standby, standbyBadger, standbyDir := nativeHAWireStore(t)
	primary, primaryBadger, primaryDir := nativeHAWireStore(t)
	large := strings.Repeat("initial-property", haNativeChunkBytes/4)
	_, err := primary.CreateNode(ctx, &storage.Node{ID: "test:baseline", Labels: []string{"Document"}, Properties: map[string]any{"body": large}})
	require.NoError(t, err)

	standbyConfig := DefaultConfig()
	standbyConfig.Mode = ModeHAStandby
	standbyConfig.NodeID = "native-test-standby"
	standbyConfig.ReplicationSecret = strings.Repeat("n", 32)
	standbyConfig.DataDir = t.TempDir()
	standbyConfig.BindAddr = "127.0.0.1:0"
	standbyConfig.HAStandby.Role = "standby"
	standbyConfig.HAStandby.RoleStateDir = standbyDir
	standbyConfig.HAStandby.PeerAddr = "127.0.0.1:0"
	standbyConfig.HAStandby.AutoFailover = false
	standbyConfig.HAStandby.HeartbeatInterval = 20 * time.Millisecond
	standbyRuntime, err := StartRuntimeWithWALKey(context.Background(), standby, standbyConfig, key)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, standbyRuntime.Replicator.Shutdown())
		require.NoError(t, standbyRuntime.Adapter.Close())
	})

	transport := standbyRuntime.Transport.(*ClusterTransport)
	var standbyAddr string
	require.Eventually(t, func() bool {
		transport.resources.mu.RLock()
		defer transport.resources.mu.RUnlock()
		if transport.resources.listener == nil {
			return false
		}
		standbyAddr = transport.bindAddr
		return true
	}, 5*time.Second, 5*time.Millisecond)

	primaryConfig := *standbyConfig
	primaryConfig.NodeID = "native-test-primary"
	primaryConfig.DataDir = t.TempDir()
	primaryConfig.HAStandby.Role = "primary"
	primaryConfig.HAStandby.SyncMode = SyncQuorum
	primaryConfig.HAStandby.HeartbeatInterval = time.Second
	primaryConfig.HAStandby.WALBatchTimeout = 10 * time.Millisecond
	primaryConfig.HAStandby.RoleStateDir = primaryDir
	primaryConfig.HAStandby.PeerAddr = standbyAddr
	primaryRuntime, err := StartRuntimeWithWALKey(context.Background(), primary, &primaryConfig, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, primaryRuntime.Replicator.Shutdown())
		require.NoError(t, primaryRuntime.Adapter.Close())
	})

	receiver := standbyRuntime.Replicator.(*HAStandbyReplicator).native
	var baseline uint64
	require.Eventually(t, func() bool {
		receiver.mu.Lock()
		defer receiver.mu.Unlock()
		if receiver.stage == nil {
			return false
		}
		baseline = receiver.stage.ReceivedCursor()
		return baseline != 0
	}, 10*time.Second, 10*time.Millisecond)
	// Keep the native receipt pending. The independent graph projection
	// reaches the standby, but the quorum call must still be waiting.
	waiting := make(chan error, 1)
	func() {
		receiver.mu.Lock()
		defer receiver.mu.Unlock()
		go func() {
			_, err := primaryRuntime.Engine.CreateNode(ctx, &storage.Node{ID: "test:later", Labels: []string{"Document"}, Properties: map[string]any{"name": "unique"}})
			waiting <- err
		}()
		require.Eventually(t, func() bool {
			_, err := standbyBadger.GetNode(ctx, "test:later")
			return err == nil
		}, 5*time.Second, 5*time.Millisecond)
		progress := primaryRuntime.Replicator.Health().NativeRecovery
		require.NotNil(t, progress)
		require.True(t, progress.Ready)
		require.Greater(t, progress.LocalTarget, progress.StandbyDurable)
		select {
		case err := <-waiting:
			t.Fatalf("quorum returned before the native receipt: %v", err)
		default:
		}
	}()
	select {
	case err := <-waiting:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("quorum graph write never acknowledged")
	}

	progress := primaryRuntime.Replicator.Health().NativeRecovery
	require.NotNil(t, progress)
	require.True(t, progress.Ready)
	require.GreaterOrEqual(t, progress.StandbyDurable, progress.LocalTarget)

	liveSchema := primaryBadger.GetSchemaForNamespace("test")
	tx, err := liveSchema.BeginSchemaTransaction(ctx, primary.BeginTransaction)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	view, err := tx.Schema(storage.OrdinarySchemaChanges)
	require.NoError(t, err)
	require.NoError(t, view.AddUniqueConstraint("unique_document", "Document", "name"))
	require.NoError(t, tx.StageSchemaChanges())
	require.NoError(t, tx.PrepareOnlineSchemaCommit(ctx))
	schemaWait := make(chan error, 1)
	func() {
		receiver.mu.Lock()
		defer receiver.mu.Unlock()
		go func() { schemaWait <- primary.CommitTransaction(ctx, tx) }()
		require.Eventually(t, func() bool {
			constraints := liveSchema.GetAllConstraints()
			return len(constraints) == 1 && constraints[0].Name == "unique_document"
		}, time.Second, 5*time.Millisecond)
		select {
		case err := <-schemaWait:
			t.Fatalf("quorum schema commit returned before the native receipt: %v", err)
		default:
		}
	}()
	select {
	case err := <-schemaWait:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("quorum schema write never acknowledged")
	}
	target := primary.ReplicationJournalSequence()
	require.Greater(t, target, baseline)
	require.Eventually(t, func() bool {
		receiver.mu.Lock()
		defer receiver.mu.Unlock()
		return receiver.stage != nil && receiver.stage.ReceivedCursor() >= target
	}, 10*time.Second, 10*time.Millisecond)

	require.NoError(t, primaryRuntime.Replicator.Shutdown())
	require.NoError(t, primary.Close())
	require.NoError(t, os.Rename(primaryDir, filepath.Join(t.TempDir(), "unavailable-primary")))
	require.NoError(t, standbyRuntime.Replicator.Shutdown())

	state, err := receiver.loadState()
	require.NoError(t, err)
	archive, err := storage.OpenReplicationStaging(filepath.Join(receiver.root, state.Stage), state.Source, key)
	require.NoError(t, err)
	recovered, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	cursor, err := archive.Recover(ctx, recovered)
	require.NoError(t, err)
	require.GreaterOrEqual(t, cursor, target)
	node, err := recovered.GetNode(ctx, "test:baseline")
	require.NoError(t, err)
	require.Equal(t, large, node.Properties["body"])
	_, err = recovered.GetNode(ctx, "test:later")
	require.NoError(t, err)
	constraints := recovered.GetSchemaForNamespace("test").GetAllConstraints()
	require.Len(t, constraints, 1)
	require.Equal(t, "unique_document", constraints[0].Name)
	_, err = recovered.CreateNode(ctx, &storage.Node{ID: "test:duplicate", Labels: []string{"Document"}, Properties: map[string]any{"name": "unique"}})
	var violation *storage.ConstraintViolationError
	require.ErrorAs(t, err, &violation)
}
