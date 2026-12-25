package cypher

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedCallPlansOptionalBindingsOnce(t *testing.T) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "call_bindings_plan"), QueryCachePolicy{MaxEntries: 0})
	_, err := e.Execute(t.Context(), "CREATE (:FactCheck {id: 1})", nil)
	require.NoError(t, err)
	const optional = "OPTIONAL MATCH (f:FactCheck) WHERE f.id = i"
	query := "UNWIND range(0, 7) AS i CALL (i) { " + optional + " RETURN count(f) AS c } RETURN i, c ORDER BY i"
	var builds atomic.Int64
	hook := func(kind pipelineClauseAnalysis, text string) {
		if kind == clauseAnalysisPatternBindingsOptionalMatch && text == optional {
			builds.Add(1)
		}
	}
	old := pipelineClausePlanBuildHook.Swap(&hook)
	t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
	result, err := e.Execute(t.Context(), query, nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 8)
	for i, row := range result.Rows {
		require.Equal(t, int64(i), row[0])
		want := int64(0)
		if i == 1 {
			want = 1
		}
		require.Equal(t, want, row[1])
	}
	require.Equal(t, int64(1), builds.Load(), "binding names should be read once for all correlated rows")
}

func TestCanceledOptionalBindingScanDoesNotPopulateStatementPlan(t *testing.T) {
	e := NewStorageExecutor(newTestMemoryEngine(t))
	const clause = "OPTIONAL MATCH (n)-[r]->(m)"
	ctx := withPipelineClausePlans(t.Context())
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	scope := make(map[string]struct{})
	addPipelinePatternBindings(canceled, e, scope, clause, "OPTIONAL MATCH")
	var builds atomic.Int64
	hook := func(kind pipelineClauseAnalysis, text string) {
		if kind == clauseAnalysisPatternBindingsOptionalMatch && text == clause {
			builds.Add(1)
		}
	}
	old := pipelineClausePlanBuildHook.Swap(&hook)
	t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
	scope = make(map[string]struct{})
	addPipelinePatternBindings(ctx, e, scope, clause, "OPTIONAL MATCH")
	require.Equal(t, int64(1), builds.Load())
	require.Equal(t, map[string]struct{}{"n": {}, "r": {}, "m": {}}, scope)
}

func BenchmarkCorrelatedCallOptionalBindingPlan(b *testing.B) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(b), "call_bindings_bench"), QueryCachePolicy{MaxEntries: 0})
	if _, err := e.Execute(b.Context(), "CREATE (:FactCheck {id: 1})", nil); err != nil {
		b.Fatal(err)
	}
	const query = "UNWIND range(0, 63) AS i CALL (i) { OPTIONAL MATCH (f:FactCheck) WHERE f.id = i RETURN count(f) AS c } RETURN sum(c) AS total"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := e.Execute(b.Context(), query, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 1 || len(result.Rows[0]) != 1 || result.Rows[0][0] != int64(1) {
			b.Fatalf("unexpected correlated count: %#v", result.Rows)
		}
	}
}
