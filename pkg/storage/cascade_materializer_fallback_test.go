package storage

import (
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// AppendEdgeVersion legitimately stores only a native MVCC body/head. This is
// a component test of the real materializer, not a claim that public cascade
// enumeration discovers append-only edges without ordinary incidence records.
func TestCascadeMaterializerMissingPrimaryUsesMVCCFallback(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
	oldVersion := MVCCVersion{CommitTimestamp: time.Now().UTC(), CommitSequence: 1}
	nextVersion := MVCCVersion{CommitTimestamp: oldVersion.CommitTimestamp.Add(time.Second), CommitSequence: 2}
	edge := &Edge{ID: "test:append-only", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "payload": "full native predecessor"}}
	require.NoError(t, b.AppendEdgeVersion(edge, oldVersion))
	head, err := b.GetEdgeCurrentHead(ctx, edge.ID)
	require.NoError(t, err)
	require.Equal(t, oldVersion, head.Version)
	require.False(t, head.Tombstoned)
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		_, err := txn.Get(edgeKey(edge.ID))
		require.ErrorIs(t, err, badger.ErrKeyNotFound, "append contract must not create a primary record")
		record, err := b.loadEdgeMVCCRecordExactInTxn(txn, edge.ID, oldVersion)
		require.NoError(t, err)
		require.NotNil(t, record.Edge)
		require.Equal(t, edge.Properties, record.Edge.Properties)
		return nil
	}))
	projectionTx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = projectionTx.Rollback() })
	require.NoError(t, projectionTx.SetNamespace("test"))
	frame := mustCommitFrame(t, []Operation{{Type: OpDeleteNode, NodeID: "test:a", DeletedEdgeIDs: []EdgeID{edge.ID}}})
	projection, release, err := projectionTx.prepareCascadeIndexProjection(ctx, frame.ops, true)
	require.NoError(t, err)
	defer release()
	require.NotNil(t, projection)
	require.Contains(t, projection.images, edge.ID, "missing primary is a completed projection read")
	require.Nil(t, projection.indexImage(edge.ID))
	require.Nil(t, projection.validatedPrimary(edge.ID), "absence cannot suppress MVCC fallback")
	require.NoError(t, projectionTx.Rollback())
	require.False(t, b.mustArchiveForHistory(), "the test must exercise the eligible no-history reuse branch")
	frame.states.cascadeIndexBefore = projection
	require.NoError(t, b.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
		return b.materializeMVCCCommit(ctx, mvccCommitMaterialization{writer: singleBatchWriter(txn), version: nextVersion, frame: frame})
	}))
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		for _, side := range []struct {
			direction mvccAdjacencyKeyDirection
			node      NodeID
		}{
			{mvccAdjacencyOutgoing, edge.StartNode}, {mvccAdjacencyIncoming, edge.EndNode},
		} {
			key, err := b.mvccAdjacencyKeyString(side.direction, txn, side.node, edge.ID, nextVersion)
			require.NoError(t, err)
			item, err := txn.Get(key)
			require.NoError(t, err, "fallback must supply both endpoint tombstones, not silently treat the edge as absent")
			data, err := item.ValueCopy(nil)
			require.NoError(t, err)
			record, err := decodeMVCCAdjacencyRecord(data)
			require.NoError(t, err)
			require.True(t, record.Tombstoned)
		}
		old, err := b.loadEdgeMVCCRecordExactInTxn(txn, edge.ID, oldVersion)
		require.NoError(t, err)
		require.NotNil(t, old.Edge)
		require.Equal(t, edge.Properties, old.Edge.Properties, "component deletion must preserve the original native body")
		_, err = txn.Get(edgeKey(edge.ID))
		require.ErrorIs(t, err, badger.ErrKeyNotFound)
		return nil
	}))
	head, err = b.GetEdgeCurrentHead(ctx, edge.ID)
	require.NoError(t, err)
	require.Equal(t, nextVersion, head.Version)
	require.True(t, head.Tombstoned)
	require.Nil(t, projection.indexImage(edge.ID), "historical fallback must not become a raw-primary index image")
}
