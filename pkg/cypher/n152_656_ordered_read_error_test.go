package cypher

import (
	"errors"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type indexedOrderDecodeFailure struct {
	*indexedDecodeFailure
	schema storage.NamespaceSchemaProvider
}

func (s *indexedOrderDecodeFailure) GetSchemaForNamespace(namespace string) *storage.SchemaManager {
	return s.schema.GetSchemaForNamespace(namespace)
}

func TestIndexedOrderPageReportsUnreadableNode(t *testing.T) {
	base := newTestMemoryEngine(t)
	namespace := storage.NewNamespacedEngine(base, "test")
	for i := 0; i < 512; i++ {
		node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%03d", i)), Labels: []string{"Row"}, Properties: map[string]any{"seq": int64(i), "payload": fmt.Sprintf("row-%03d", i)}}
		_, err := namespace.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	exec := NewStorageExecutor(namespace, QueryCachePolicy{MaxEntries: 0})
	_, err := exec.Execute(t.Context(), "CREATE INDEX row_seq FOR (n:Row) ON (n.seq)", nil)
	require.NoError(t, err)
	_, err = exec.Execute(t.Context(), "MATCH (n:Row) WHERE n.seq > $after RETURN n.seq ORDER BY n.seq LIMIT 1", map[string]any{"after": int64(-1)})
	require.NoError(t, err)
	failure := errors.New("node body decode failed")
	store := &indexedOrderDecodeFailure{indexedDecodeFailure: &indexedDecodeFailure{Engine: base, id: "test:n000", err: failure}, schema: base}
	_, directErr := store.GetNode(t.Context(), "test:n000")
	require.ErrorIs(t, directErr, failure)
	exec = NewStorageExecutor(storage.NewNamespacedEngine(store, "test"), QueryCachePolicy{MaxEntries: 0})
	result, err := exec.Execute(t.Context(), "MATCH (n:Row) WHERE n.seq > $after RETURN n.payload ORDER BY n.seq LIMIT 10", map[string]any{"after": int64(-1)})
	require.ErrorIs(t, err, failure)
	require.Nil(t, result, "an unreadable indexed row must not produce a partial page")
}
