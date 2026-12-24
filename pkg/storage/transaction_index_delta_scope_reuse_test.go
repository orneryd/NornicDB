package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Commits to other nodes between the lookups do not make a lookup collect every
// changed node, and a commit to one of the label's nodes is taken into account.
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
	for i := 0; i < 20; i++ {
		update(NodeID(fmt.Sprintf("pd:other-%d", i)), "flag", int64(1))
		key := fmt.Sprintf("key-%d", i)
		work := indexLookupWork(ctx, func(ctx context.Context) {
			require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%d", i))}, reconcileKey(t, ctx, schema, tx, "Target", "id", key))
		})
		require.Less(t, work, maxLookupWork, "after %d commits to other nodes", i+1)
	}
	update("pd:target-1", "id", "after-1")
	require.Equal(t, []NodeID{"pd:target-1"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "key-1"))
	require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "after-1"))
}
