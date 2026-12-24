package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Losing bounded per-label knowledge must not move the same unbounded history
// into one retained tombstone per tenant while an older transaction is open.
func TestIndexRepairSemanticLabelRetirementRemainsBoundedAcrossNamespaces(t *testing.T) {
	ctx := t.Context()
	engine, _ := newIndexDeltaEngine(t)
	engine.nodeCacheMaxEntries = 8
	engine.edgeCacheMaxItems = 8
	engine.adjCacheMaxNodes = 8
	engine.edgeTypeCacheMaxTypes = 8
	engine.labelFirstCacheMax = 8
	const limit = 5 * 8
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	for i := 0; i < 256; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("tenant-%d:node", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": int64(i)},
		})
		require.NoError(t, err)
	}
	state := &engine.durableCaches
	state.mu.Lock()
	retained := len(state.indexLabels) + len(state.indexLabelNamespaceUnknown)
	forgotten := state.semanticLabelVersion("tenant-0", "Target")
	state.mu.Unlock()
	require.LessOrEqual(t, retained, 2*limit,
		"retiring label entries must retain a bounded completeness proof, not unbounded per-tenant tombstones")
	require.Greater(t, forgotten.floor, tx.badgerReadTs,
		"forgotten publication knowledge must remain unknown to the older reader")
}
