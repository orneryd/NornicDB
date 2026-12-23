package cypher

import (
	"context"
	"strconv"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A commit to another label must not make each row of a later writer rescan
// the entire target label. The writer still has to consider peer-created
// targets when the retained change scope contains one.
func TestN152888PeerTargetPreparationUsesChangedNodes(t *testing.T) {
	ctx := context.Background()
	base, err := testfixture.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	ns := storage.NewNamespacedEngine(base, "peer_scan")
	for i := 0; i < 30; i++ {
		_, err := ns.CreateNode(ctx, &storage.Node{ID: storage.NodeID("node-" + strconv.Itoa(i)), Labels: []string{"Target"}, Properties: map[string]any{"key": i}})
		require.NoError(t, err)
	}
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("peer_scan"))
	_, err = tx.GetNode(ctx, "peer_scan:node-0")
	require.NoError(t, err)
	_, err = ns.CreateNode(ctx, &storage.Node{ID: "other", Labels: []string{"Other"}, Properties: map[string]any{"key": "other"}})
	require.NoError(t, err)
	probe := &nor214ScanProbe{NamespacedEngine: ns}
	wrapper := &transactionStorageWrapper{tx: tx, underlying: probe, owner: &TransactionContext{}, namespace: "peer_scan", separator: ":"}
	exec := NewStorageExecutor(probe)
	for i := 0; i < 10; i++ {
		require.NoError(t, exec.prepareNewPropertyTargets(ctx, wrapper, []string{"Target"}, map[string]any{"key": i}))
	}
	_, scans, reads := probe.take()
	require.Zero(t, scans, "unrelated peer changes must not rescan the target label")
	require.Zero(t, reads, "unrelated peer nodes must not require point reads")
	_, err = ns.CreateNode(ctx, &storage.Node{ID: "peer", Labels: []string{"Target"}, Properties: map[string]any{"key": 99}})
	require.NoError(t, err)
	require.NoError(t, exec.prepareNewPropertyTargets(ctx, wrapper, []string{"Target"}, map[string]any{"key": 99}))
	_, scans, _ = probe.take()
	require.Zero(t, scans, "a retained peer creation should use its node ID")
	peer, err := wrapper.GetNode(ctx, "peer")
	require.NoError(t, err)
	require.Equal(t, int64(99), peer.Properties["key"])
}

func TestN152888ExplicitWriterDoesNotRescanAfterUnrelatedCommit(t *testing.T) {
	ctx := context.Background()
	base, err := testfixture.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	ns := storage.NewNamespacedEngine(base, "peer_stmt")
	probe := &nor214ScanProbe{NamespacedEngine: ns}
	writer := NewStorageExecutor(probe)
	peer := NewStorageExecutor(ns)
	for i := 0; i < 30; i++ {
		_, err := ns.CreateNode(ctx, &storage.Node{ID: storage.NodeID("node-" + strconv.Itoa(i)), Labels: []string{"Target"}, Properties: map[string]any{"key": i}})
		require.NoError(t, err)
	}
	_, err = writer.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	_, err = writer.Execute(ctx, "MATCH (n:Target {key: 0}) RETURN n.key", nil)
	require.NoError(t, err)
	_, err = peer.Execute(ctx, "CREATE (:Other {key: -1})", nil)
	require.NoError(t, err)
	probe.take()
	rows := make([]map[string]any, 10)
	for i := range rows {
		rows[i] = map[string]any{"key": i, "props": map[string]any{"seen": true}}
	}
	_, err = writer.Execute(ctx, "UNWIND $rows AS r MERGE (n:Target {key: r.key}) SET n += r.props", map[string]any{"rows": rows})
	require.NoError(t, err)
	_, scans, _ := probe.take()
	require.LessOrEqual(t, scans, 2, "the batch may scan once for its ordinary lookup, not once per row")
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	result, err := peer.Execute(ctx, "MATCH (n:Target) WHERE n.seen = true RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(10)}}, result.Rows)
}

func BenchmarkN152888PrepareAfterUnrelatedPeerCommit(b *testing.B) {
	ctx := context.Background()
	base, err := testfixture.TrackResult[*storage.BadgerEngine](b, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = base.Close() })
	ns := storage.NewNamespacedEngine(base, "peer_bench")
	for i := 0; i < 500; i++ {
		_, err := ns.CreateNode(ctx, &storage.Node{ID: storage.NodeID("node-" + strconv.Itoa(i)), Labels: []string{"Target"}, Properties: map[string]any{"key": i}})
		if err != nil {
			b.Fatal(err)
		}
	}
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = tx.Rollback() })
	if err := tx.SetNamespace("peer_bench"); err != nil {
		b.Fatal(err)
	}
	if _, err := tx.GetNode(ctx, "peer_bench:node-0"); err != nil {
		b.Fatal(err)
	}
	if _, err := ns.CreateNode(ctx, &storage.Node{ID: "unrelated", Labels: []string{"Other"}, Properties: map[string]any{"key": -1}}); err != nil {
		b.Fatal(err)
	}
	wrapper := &transactionStorageWrapper{tx: tx, underlying: ns, owner: &TransactionContext{}, namespace: "peer_bench", separator: ":"}
	exec := NewStorageExecutor(ns)
	labels := []string{"Target"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := exec.prepareNewPropertyTargets(ctx, wrapper, labels, map[string]any{"key": 1000 + i}); err != nil {
			b.Fatal(err)
		}
	}
}
