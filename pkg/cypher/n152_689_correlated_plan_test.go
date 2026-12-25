package cypher

import (
	"strings"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedCollectPlansConjunctsOncePerStatement(t *testing.T) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "correlated_plan"))
	_, err := e.Execute(t.Context(), "CREATE (:FactCheck {id: 1})", nil)
	require.NoError(t, err)
	long := strings.Repeat("z", 8000)
	where := "f.id = i AND f.id <> '" + long + "'"
	query := "UNWIND range(0, 15) AS i RETURN COLLECT { MATCH (f:FactCheck) WHERE " + where + " RETURN f.id } AS found"
	var builds atomic.Int64
	hook := func(kind pipelineClauseAnalysis, text string) {
		if kind == clauseAnalysisTopLevelAnd && text == where {
			builds.Add(1)
		}
	}
	old := pipelineClausePlanBuildHook.Swap(&hook)
	t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
	result, err := e.Execute(t.Context(), query, nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 16)
	for i, row := range result.Rows {
		if i == 1 {
			require.Equal(t, []interface{}{int64(1)}, row[0])
		} else {
			require.Equal(t, []interface{}{}, row[0])
		}
	}
	require.Equal(t, int64(1), builds.Load(), "the same WHERE structure is parsed once for all correlated rows")
}

func TestCorrelatedCountAndExistsPlanConjunctsOncePerStatement(t *testing.T) {
	for _, kind := range []string{"COUNT", "EXISTS"} {
		t.Run(kind, func(t *testing.T) {
			e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "correlated_plan"))
			_, err := e.Execute(t.Context(), "CREATE (:FactCheck {id: 1})", nil)
			require.NoError(t, err)
			where := "f.id = i AND f.id <> '" + strings.Repeat("z", 8000) + "'"
			query := "UNWIND range(0, 15) AS i RETURN " + kind + " { MATCH (f:FactCheck) WHERE " + where + " RETURN f.id } AS found"
			var builds atomic.Int64
			hook := func(analysis pipelineClauseAnalysis, text string) {
				if analysis == clauseAnalysisTopLevelAnd && text == where {
					builds.Add(1)
				}
			}
			old := pipelineClausePlanBuildHook.Swap(&hook)
			t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
			result, err := e.Execute(t.Context(), query, nil)
			require.NoError(t, err)
			require.Len(t, result.Rows, 16)
			for i, row := range result.Rows {
				if kind == "COUNT" {
					want := int64(0)
					if i == 1 {
						want = 1
					}
					require.Equal(t, want, row[0])
				} else {
					require.Equal(t, i == 1, row[0])
				}
			}
			require.Equal(t, int64(1), builds.Load(), "the same WHERE structure is parsed once for all correlated rows")
		})
	}
}

func BenchmarkCorrelatedCollectLongWhere(b *testing.B) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(b), "correlated_plan_bench"))
	_, err := e.Execute(b.Context(), "CREATE (:FactCheck {id: 1})", nil)
	if err != nil {
		b.Fatal(err)
	}
	long := strings.Repeat("z", 8000)
	query := "UNWIND range(0, 63) AS i RETURN COLLECT { MATCH (f:FactCheck) WHERE f.id = i AND f.id <> '" + long + "' RETURN f.id } AS found"
	if _, err := e.Execute(b.Context(), query, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := e.Execute(b.Context(), query, nil); err != nil {
			b.Fatal(err)
		}
	}
}
