package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestV152P26ReturnedListInTransaction(t *testing.T) {
	ctx := t.Context()
	ns := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	_, err := ns.CreateNode(ctx, &storage.Node{ID: "one", Labels: []string{"Doc"}, Properties: map[string]any{"numbers": []int64{1, 2, 3}}})
	require.NoError(t, err)
	e := NewStorageExecutor(ns)
	read := func() {
		t.Helper()
		result, err := e.Execute(ctx, "MATCH (n:Doc) RETURN n.numbers", nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, 1)
		require.Equal(t, []int64{1, 2, 3}, result.Rows[0][0])
		result.Rows[0][0].([]int64)[0] = 99
	}
	read()
	read()
	_, err = e.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	defer e.Execute(ctx, "ROLLBACK", nil)
	read()
	read()
}
