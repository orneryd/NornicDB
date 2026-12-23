package cypher

import (
	"context"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A query node read moves an unseen posting between the collector's first
// and second windows. This exercises the public query path without a timing
// race or a storage lock held across callbacks.
type orderedPageMutationEngine struct {
	*storage.MemoryEngine
	mutate      sync.Once
	mutationErr error
	reads       int
}

func (e *orderedPageMutationEngine) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	e.reads++
	node, err := e.MemoryEngine.GetNode(ctx, id)
	if id == "nornic:a" {
		e.mutate.Do(func() {
			e.mutationErr = e.GetSchema().PropertyIndexDelete("Row", "rank", "nornic:c", int64(30))
			if e.mutationErr == nil {
				e.mutationErr = e.GetSchema().PropertyIndexInsert("Row", "rank", "nornic:c", int64(0))
			}
		})
	}
	return node, err
}

func (e *orderedPageMutationEngine) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return e.GetNode(ctx, id)
}

func TestIndexedOrderPageRestartsAfterPostingMovesBehindCursor(t *testing.T) {
	store := newTestMemoryEngine(t)
	for _, node := range []*storage.Node{
		{ID: "nornic:a", Labels: []string{"Row"}, Properties: map[string]interface{}{"rank": int64(1), "keep": true, "name": "a"}},
		{ID: "nornic:b", Labels: []string{"Row"}, Properties: map[string]interface{}{"rank": int64(20), "keep": false, "name": "b"}},
		{ID: "nornic:c", Labels: []string{"Row"}, Properties: map[string]interface{}{"rank": int64(30), "keep": true, "name": "c"}},
	} {
		_, err := store.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	_, err := exec.Execute(t.Context(), "CREATE INDEX row_rank FOR (n:Row) ON (n.rank)", nil)
	require.NoError(t, err)
	_, err = exec.Execute(t.Context(), "MATCH (n:Row) WHERE n.rank >= 0 AND n.keep = true RETURN n.name ORDER BY n.rank LIMIT 2", nil)
	require.NoError(t, err)

	wrapped := &orderedPageMutationEngine{MemoryEngine: store}
	exec = NewStorageExecutor(wrapped, QueryCachePolicy{MaxEntries: 0})
	result, err := exec.Execute(t.Context(), "MATCH (n:Row) WHERE n.rank >= 0 AND n.keep = true RETURN n.name ORDER BY n.rank LIMIT 2", nil)
	require.NoError(t, err)
	require.Positive(t, wrapped.reads, "the public query must use the wrapped indexed read")
	require.NoError(t, wrapped.mutationErr)
	require.Equal(t, [][]interface{}{{"a"}, {"c"}}, result.Rows)
}
