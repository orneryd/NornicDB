package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestN152664CoalesceDistinctFallbackUsesIndex(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "coalesce_seek")
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	for _, statement := range []string{
		"CREATE INDEX idx_doc_key IF NOT EXISTS FOR (n:Doc) ON (n.key)",
		"CREATE (:Doc {key: 'target'})",
		"CREATE (:Doc {key: 'other'})",
		"CREATE (:Doc {fallback: 'target'})",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	result, err := exec.Execute(t.Context(), "PROFILE MATCH (n:Doc) WHERE coalesce(n.key, 'fallback') = 'target' RETURN n.key", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"target"}}, result.Rows)
	require.NotNil(t, planOperatorOfType(executionPlanFromResult(t, result).Root, "NodeIndexSeek"), "the fallback cannot produce the sought value")
	parameterized, err := exec.Execute(t.Context(), "PROFILE MATCH (n:Doc) WHERE coalesce(n.key, $fallback) = $target RETURN n.key", map[string]any{"fallback": "other", "target": "target"})
	require.NoError(t, err)
	require.Equal(t, result.Rows, parameterized.Rows)
	require.NotNil(t, planOperatorOfType(executionPlanFromResult(t, parameterized).Root, "NodeIndexSeek"))
	reversed, err := exec.Execute(t.Context(), "PROFILE MATCH (n:Doc) WHERE $target = coalesce(n.key, $fallback) RETURN n.key", map[string]any{"fallback": "other", "target": "target"})
	require.NoError(t, err)
	require.Equal(t, result.Rows, reversed.Rows)
	require.NotNil(t, planOperatorOfType(executionPlanFromResult(t, reversed).Root, "NodeIndexSeek"))
	missing, err := exec.Execute(t.Context(), "MATCH (n:Doc) WHERE coalesce(n.key, 'fallback') = 'fallback' RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, missing.Rows, "an index on key cannot exclude missing properties when the fallback equals the target")
	equalParameter, err := exec.Execute(t.Context(), "MATCH (n:Doc) WHERE coalesce(n.key, $fallback) = $target RETURN count(n)", map[string]any{"fallback": "target", "target": "target"})
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2)}}, equalParameter.Rows, "a later parameter binding can make the fallback equal the target")
	numericEqual, err := exec.Execute(t.Context(), "MATCH (n:Doc) WHERE coalesce(n.key, 1) = 1.0 RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, numericEqual.Rows, "integer and floating fallbacks compare equal in Cypher")
	nullTarget, err := exec.Execute(t.Context(), "MATCH (n:Doc) WHERE coalesce(n.key, 'fallback') = null RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(0)}}, nullTarget.Rows)
	dynamic, err := exec.Execute(t.Context(), "MATCH (n:Doc) WHERE coalesce(n.key, n.fallback) = 'target' RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2)}}, dynamic.Rows, "a row-dependent fallback may match a node missing the indexed property")
}

func BenchmarkN152664CoalesceIndexedKey(b *testing.B) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "coalesce_seek_bench")
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	_, err := exec.Execute(b.Context(), "CREATE INDEX idx_doc_key IF NOT EXISTS FOR (n:Doc) ON (n.key)", nil)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 10_000; i++ {
		_, err := store.CreateNode(b.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"key": fmt.Sprintf("key%d", i)}})
		if err != nil {
			b.Fatal(err)
		}
	}
	for _, benchmark := range []struct{ name, query string }{
		{"wrapped", "MATCH (n:Doc) WHERE coalesce(n.key, 'fallback') = $target RETURN n.key"},
		{"bare", "MATCH (n:Doc) WHERE n.key = $target RETURN n.key"},
	} {
		b.Run(benchmark.name, func(b *testing.B) {
			params := map[string]any{"target": "key9999"}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result, err := exec.Execute(b.Context(), benchmark.query, params)
				if err != nil || len(result.Rows) != 1 {
					b.Fatalf("query failed: rows=%v err=%v", result.Rows, err)
				}
			}
		})
	}
}
