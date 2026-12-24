package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// General cache-floor coarsening cannot turn a known unrelated label write
// into a mandatory full repair for each subsequent equality key.
func TestIndexRepairLiveUnrelatedChurnDoesNotRebuildEveryKey(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	engine.nodeCacheMaxEntries = 8
	engine.edgeCacheMaxItems = 8
	engine.adjCacheMaxNodes = 8
	engine.edgeTypeCacheMaxTypes = 8
	engine.labelFirstCacheMax = 8
	for i := 0; i < 80; i++ {
		_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("pd:target-%d", i)), Labels: []string{"Target"}, Properties: map[string]interface{}{"id": fmt.Sprintf("key-%d", i)}})
		require.NoError(t, err)
	}
	for i := 0; i < 60; i++ {
		_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("pd:other-%d", i)), Labels: []string{"Other"}, Properties: map[string]interface{}{"flag": int64(0)}})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	change := func(id NodeID, value int64) {
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = value
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	for i := 0; i < 60; i++ {
		change(NodeID(fmt.Sprintf("pd:other-%d", i)), 1)
	}
	candidates, reads := countIndexRepairWork(func() {
		for i := 0; i < 20; i++ {
			change("pd:other-0", int64(i+2))
			ids := reconcileKey(t, ctx, schema, tx, "Target", "id", fmt.Sprintf("key-%d", i))
			require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%d", i))}, ids)
		}
	})
	require.LessOrEqual(t, candidates, 120, "unrelated publications must not invalidate a key delta on every lookup")
	require.LessOrEqual(t, reads, 120, "cache-floor coarsening must not force unrelated bodies to be re-read for each key")
	t.Logf("lookups=20 unrelated=60 candidates=%d reads=%d", candidates, reads)
}
