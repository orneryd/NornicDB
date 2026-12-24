package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Reusing decoded body matches is insufficient if each lookup first collects
// and sorts every unrelated changed identity. A stable semantic label proof
// must retain the complete scope that built the keyed delta before that work.
func TestIndexRepairRelevantDeltaSurvivesUnrelatedIdentityCollectionChurn(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	for i := 0; i < 80; i++ {
		_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("pd:target-%d", i)), Labels: []string{"Target"}, Properties: map[string]interface{}{"id": fmt.Sprintf("key-%d", i)}})
		require.NoError(t, err)
	}
	for i := 0; i < 40; i++ {
		_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("pd:other-%d", i)), Labels: []string{"Other"}, Properties: map[string]interface{}{"flag": int64(0)}})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	update := func(id NodeID, property string, value interface{}) {
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties[property] = value
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	update("pd:target-0", "id", "after")
	require.Equal(t, []NodeID{"pd:target-0"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "key-0"))
	initialGeneration := tx.indexDeltaNodeGeneration
	require.NotNil(t, tx.indexRepairDelta, "warm lookup must retain its key-specific scope")
	for i := 0; i < 20; i++ {
		update(NodeID(fmt.Sprintf("pd:other-%d", i)), "flag", int64(1))
		key := fmt.Sprintf("key-%d", i)
		require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%d", i))}, reconcileKey(t, ctx, schema, tx, "Target", "id", key))
		require.Equal(t, initialGeneration, tx.indexDeltaNodeGeneration,
			"unrelated writes must not recollect the global identity scope before reusing a label delta")
	}
	update("pd:target-1", "id", "after-1")
	require.Equal(t, []NodeID{"pd:target-1"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "key-1"))
	require.Greater(t, tx.indexDeltaNodeGeneration, initialGeneration,
		"a relevant publication must revoke the retained completeness proof")
}
