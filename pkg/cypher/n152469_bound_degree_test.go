package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestN152469BoundBarePatternUsesAdjacencyWithoutFarNodes(t *testing.T) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "degree")
	for _, id := range []storage.NodeID{"a", "b", "c", "d"} {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"OpenF"}})
		require.NoError(t, err)
	}
	for _, edge := range []*storage.Edge{
		{ID: "ab", Type: "LINK", StartNode: "a", EndNode: "b"},
		{ID: "cb", Type: "LINK", StartNode: "c", EndNode: "b"},
	} {
		require.NoError(t, engine.CreateEdge(t.Context(), edge))
	}
	exec := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	result, err := exec.Execute(t.Context(), "PROFILE MATCH (n:OpenF) WHERE NOT (n)<--() RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(3)}}, result.Rows)
	plan := executionPlanFromResult(t, result)
	farReads := planOperatorOfType(plan.Root, profileKindNodeByIdSeek)
	require.NotNil(t, farReads)
	require.Equal(t, int64(1), farReads.DBHits, "a bare existence predicate stops at its first visible far node")
	for _, check := range []struct {
		query string
		count int64
	}{
		{"MATCH (n:OpenF) WHERE (n)<-[:LINK]-() RETURN count(n)", 1},
		{"MATCH (n:OpenF) WHERE NOT (n)-[:LINK]->() RETURN count(n)", 2},
		{"MATCH (n:OpenF) WHERE NOT (n)-[:OTHER]->() RETURN count(n)", 4},
		{"MATCH (n:OpenF) WHERE NOT (n)-[:LINK]-(:Missing) RETURN count(n)", 4},
	} {
		got, err := exec.Execute(t.Context(), check.query, nil)
		require.NoError(t, err, check.query)
		require.Equal(t, [][]any{{check.count}}, got.Rows, check.query)
	}
	_, err = exec.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	_, err = exec.Execute(t.Context(), "CREATE (:OpenF {id:'e'})-[:LINK]->(:OpenF {id:'f'})", nil)
	require.NoError(t, err)
	inside, err := exec.Execute(t.Context(), "MATCH (n:OpenF) WHERE NOT (n)<--() RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(4)}}, inside.Rows, "staged relationships must be visible to the predicate")
	_, err = exec.Execute(t.Context(), "ROLLBACK", nil)
	require.NoError(t, err)
	after, err := exec.Execute(t.Context(), "MATCH (n:OpenF) WHERE NOT (n)<--() RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, result.Rows, after.Rows)
}

func TestN152469HiddenFarNodeDoesNotSatisfyBarePattern(t *testing.T) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "degree_hidden")
	for _, node := range []*storage.Node{
		{ID: "visible", Labels: []string{"OpenF"}},
		{ID: "hidden", Labels: []string{"_Internal"}},
	} {
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{
		ID: "hidden-link", Type: "LINK", StartNode: "hidden", EndNode: "visible",
	}))
	exec := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	result, err := exec.Execute(t.Context(), "MATCH (n:OpenF) WHERE NOT (n)<--() RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, result.Rows)
}

func BenchmarkN152469BoundBareExistence(b *testing.B) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(b), "degree_bench")
	for i := 0; i < 1000; i++ {
		_, err := engine.CreateNode(b.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%d", i)), Labels: []string{"OpenF"}})
		if err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < 2000; i++ {
		if err := engine.CreateEdge(b.Context(), &storage.Edge{
			ID: storage.EdgeID(fmt.Sprintf("e%d", i)), Type: "LINK",
			StartNode: storage.NodeID(fmt.Sprintf("n%d", i%500)),
			EndNode:   storage.NodeID(fmt.Sprintf("n%d", 500+i%500)),
		}); err != nil {
			b.Fatal(err)
		}
	}
	exec := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	const query = "MATCH (n:OpenF) WHERE NOT (n)<--() RETURN count(n)"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := exec.Execute(b.Context(), query, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 1 || result.Rows[0][0] != int64(500) {
			b.Fatalf("query failed: rows=%v err=%v", result.Rows, err)
		}
	}
}
