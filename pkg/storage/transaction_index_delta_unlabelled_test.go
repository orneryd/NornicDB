package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:target"}, ids, "an empty label means no label restriction, not a node carrying an empty label")
	}
}
