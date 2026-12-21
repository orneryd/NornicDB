package cypher

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedCallPlansOptionalPatternStructureOnce(t *testing.T) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "call_pattern_plan"), QueryCachePolicy{MaxEntries: 0})
	_, err := e.Execute(t.Context(), "CREATE (:FactCheck {id: 1})", nil)
	require.NoError(t, err)
	const optional = "OPTIONAL MATCH (n:FactCheck {id: i})"
	query := "UNWIND range(0, 7) AS i CALL (i) { " + optional + " RETURN count(n) AS c } RETURN i, c ORDER BY i"
	var builds atomic.Int64
	hook := func(kind pipelineClauseAnalysis, text string) {
		if kind == clauseAnalysisPatternStructure && text == optional {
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
	require.Equal(t, int64(1), builds.Load(), "each correlated row must reuse the same immutable pattern analysis")
}

func TestCanceledPatternScanCannotPoisonStatementPlan(t *testing.T) {
	const body = "(n WHERE n.k IN (x))-->(m)"
	plans := &pipelineClausePlans{plans: make(map[string]*pipelineClausePlan)}
	ctx := context.WithValue(t.Context(), pipelineClausePlansKey{}, plans)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_ = matchPatternStructure(canceled, body)

	var builds atomic.Int64
	hook := func(kind pipelineClauseAnalysis, text string) {
		if kind == clauseAnalysisPatternStructure && text == body {
			builds.Add(1)
		}
	}
	old := pipelineClausePlanBuildHook.Swap(&hook)
	t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
	want := matchPatternStructure(t.Context(), body)
	require.Equal(t, want, matchPatternStructure(ctx, body))
	require.Equal(t, want, matchPatternStructure(ctx, body))
	require.Equal(t, int64(1), builds.Load())
}

func BenchmarkCorrelatedCallOptionalMatchPlanning(b *testing.B) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(b), "call_pattern_bench"), QueryCachePolicy{MaxEntries: 0})
	if _, err := e.Execute(b.Context(), "CREATE (:FactCheck {id: 1})", nil); err != nil {
		b.Fatal(err)
	}
	const query = "UNWIND range(0, 63) AS i CALL (i) { OPTIONAL MATCH (n:FactCheck {id: i}) RETURN count(n) AS c } RETURN sum(c) AS total"
	if _, err := e.Execute(b.Context(), query, nil); err != nil {
		b.Fatal(err)
	}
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
