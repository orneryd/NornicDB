package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestRepeatedStatementPublishesPlannerFrontEndCacheMetrics(t *testing.T) {
	exec, _ := newTestExecutor(t)
	metrics, _ := newCypherMetricsForTest(t)
	exec.SetCypherMetrics(metrics, "")
	for i := 0; i < 10; i++ {
		_, err := exec.Execute(t.Context(), "RETURN $value AS value", map[string]any{"value": i})
		require.NoError(t, err)
	}
	require.Equal(t, float64(10), testutil.ToFloat64(metrics.Queries.WithLabelValues("read")))
	require.Positive(t, testutil.ToFloat64(metrics.PlannerCacheMisses.WithLabelValues()))
	require.GreaterOrEqual(t, testutil.ToFloat64(metrics.PlannerCacheHits.WithLabelValues()), float64(9))
	require.Positive(t, testutil.ToFloat64(metrics.PlannerCacheSize))
	exec.analyzer.ClearCache()
	require.Zero(t, testutil.ToFloat64(metrics.PlannerCacheSize), "clear must remove the observed entries")
}

func BenchmarkPlannerFrontEndCacheHit(b *testing.B) {
	exec, _ := newTestExecutor(b)
	metrics := observability.NewCypherMetrics(prometheus.NewRegistry(), false, func() float64 { return 1 })
	exec.SetCypherMetrics(metrics, "")
	ctx := context.Background()
	const query = "RETURN $value AS value"
	if _, err := exec.analyzer.Analyze(ctx, query); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := exec.analyzer.Analyze(ctx, query); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlannerFrontEndExecute(b *testing.B) {
	exec, _ := newTestExecutor(b)
	metrics := observability.NewCypherMetrics(prometheus.NewRegistry(), false, func() float64 { return 1 })
	exec.SetCypherMetrics(metrics, "")
	ctx := context.Background()
	const query = "RETURN $value AS value"
	params := map[string]any{"value": 1}
	if _, err := exec.Execute(ctx, query, params); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := exec.Execute(ctx, query, params); err != nil {
			b.Fatal(err)
		}
	}
}
