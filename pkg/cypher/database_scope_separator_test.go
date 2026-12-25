package cypher

import (
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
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

// A trusted prefix is a subset of its physical database, not another database.
// Its counts must agree with the actual rows on the very first query.
func TestNestedPrefixFirstCount(t *testing.T) {
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	for _, prefix := range []string{"a:b", "a:bc", "a"} {
		v := storage.NewNamespacedEngine(base, prefix)
		_, err = v.CreateNode(t.Context(), &storage.Node{ID: "local:id", Labels: []string{"T"}})
		require.NoError(t, err)
	}
	view := storage.NewNamespacedEngine(base, "a:b")
	for _, q := range []string{"MATCH (n:T) RETURN count(n)", "MATCH (n) RETURN count(n)"} {
		result, err := NewStorageExecutor(view).Execute(t.Context(), q, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(1)}}, result.Rows, q)
	}
	count, err := view.NodeCountByLabel(t.Context(), "T")
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
}
