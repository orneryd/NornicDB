package cypher

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestEmbeddedDatabaseScopeSeparator(t *testing.T) {
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, "tenant")
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "child:one", Labels: []string{"T"}})
	require.NoError(t, err)
	exec := NewStorageExecutor(store)
	_, _, err = exec.scopedExecutorForUse("tenant:child", "")
	require.ErrorIs(t, err, storage.ErrInvalidDatabaseName)
	result, err := exec.Execute(t.Context(), "MATCH (n:T) RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, result.Rows)
}
