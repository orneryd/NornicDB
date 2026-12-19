package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMetadataShapePropertyNames(t *testing.T) {
	ctx := t.Context()
	base, err := testfixture.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	ns := storage.NewNamespacedEngine(base, "test")
	_, err = ns.CreateNode(ctx, &storage.Node{ID: "sample", Labels: []string{"Sample"}, Properties: map[string]any{"a": int64(4), "b": int64(5)}, NamedEmbeddings: map[string][]float32{"vector": make([]float32, 4096)}})
	require.NoError(t, err)
	exec := NewStorageExecutor(ns, QueryCachePolicy{})
	for _, tc := range []struct {
		query string
		want  []any
	}{
		{"RETURN keys(n)", []any{[]any{"a", "b"}}},
		{"WITH n RETURN size(keys(n))", []any{int64(2)}},
		{"RETURN size(keys(n)),n.b", []any{int64(2), int64(5)}},
		{"RETURN size(keys(n)), properties(n).a", []any{int64(2), int64(4)}},
		{"RETURN CASE WHEN n IS NULL THEN 0 ELSE n.b END", []any{int64(5)}},
	} {
		got, err := exec.Execute(ctx, "MATCH (n:Sample) "+tc.query, nil)
		require.NoError(t, err, tc.query)
		require.Equal(t, [][]any{tc.want}, got.Rows, tc.query)
	}
	n, err := ns.GetNode(ctx, "sample")
	require.NoError(t, err)
	require.Equal(t, int64(4), n.Properties["a"])
	require.Len(t, n.NamedEmbeddings["vector"], 4096)
}
