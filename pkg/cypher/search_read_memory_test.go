package cypher

import (
	"context"
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// What a storage read keeps for itself counts as memory of the statement as long as the read lasts, and
// a statement that may not have it fails with the error of its limit.
func TestReadMemoryIsThatOfItsStatement(t *testing.T) {
	resetTransactionMemory(t)
	base, err := fixtureowner.TrackResult[*storage.MemoryEngine](t, storage.ErrStorageClosed)(storage.NewMemoryEngineWithOptions(storage.BadgerOptions{NodeCacheMaxEntries: 100}))
	require.NoError(t, err)
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, base), "nornic")
	require.NoError(t, engine.GetSchema().AddPropertyIndex("doc_item", "Doc", []string{"item"}))
	nodes, ids := make([]*storage.Node, 2000), make([]storage.NodeID, 2000)
	for index := range nodes {
		ids[index] = storage.NodeID(fmt.Sprint("n", index))
		nodes[index] = &storage.Node{ID: ids[index], Labels: []string{"Doc"}, Properties: map[string]any{"item": fmt.Sprint("item ", index)}}
	}
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	for _, limit := range []int64{1 << 20, 32 << 10} {
		SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: &limit})
		tracker := newTestMemoryTracker("nornic")
		t.Cleanup(tracker.end)
		require.NoError(t, tracker.root.grow(1000)) // of the statement
		before, during := tracker.used.Load(), int64(0)
		err := engine.ReadNodeSelection(withReadMemory(context.WithValue(t.Context(), memoryScopeKey{}, &tracker.root)),
			storage.NodeSelection{IDs: ids, Properties: []string{"item"}, ValuesOnly: true}, func(int, *storage.Node) error {
				during = max(during, tracker.used.Load())
				return nil
			})
		require.Equal(t, before, tracker.used.Load())
		if limit < 1<<20 {
			requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
			require.Zero(t, during, "no node was visited")
			continue
		}
		require.NoError(t, err)
		require.Greater(t, during, before+2000*64)
	}
}
