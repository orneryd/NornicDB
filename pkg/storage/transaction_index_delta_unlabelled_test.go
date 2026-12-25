package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// No index covers nodes of every label, so a lookup without a label is left to
// a scan. It never claims that the nodes it knows of are all.
func TestIndexRepairKeyDeltaPreservesUnlabelledCandidateContract(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:target", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "new"
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	for i := 0; i < 2; i++ {
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "", []string{"id"}, []interface{}{"old"})
		require.NoError(t, err)
		require.False(t, complete, "an empty label means no label restriction, not a node carrying an empty label")
		require.Empty(t, ids)
	}
	nodes, err := tx.AllNodes(ctx)
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.Equal(t, "old", nodes[0].Properties["id"], "the scan finds it")
}
