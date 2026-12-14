package cypher

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRetrievalWhereReusesChainSyntaxWithFreshStatementBindings(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "chain_plan")
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(t.Context(), `CREATE (:Document)-[:HAS_VERSION]->(:Version {id:'v1'})-[:HAS_SOURCE]->(:SearchSource {id:'s1',content:'shared source text'}), (:Document)-[:HAS_VERSION]->(:Version {id:'v2'})-[:HAS_SOURCE]->(:SearchSource {id:'s2',content:'shared source text'})`, nil)
	require.NoError(t, err)
	service := search.NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec.SetSearchService(service)
	var builds atomic.Int64
	hook := func(kind pipelineClauseAnalysis, text string) {
		if kind == clauseAnalysisBoundChain && strings.Contains(text, "HAS_SOURCE") {
			builds.Add(1)
		}
	}
	old := pipelineClausePlanBuildHook.Swap(&hook)
	t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
	for index, version := range []string{"v1", "v2"} {
		result, err := exec.Execute(t.Context(), "CALL db.retrieve($request) YIELD node RETURN node.id AS id", map[string]any{
			"version": version,
			"request": map[string]any{"query": "shared source text", "limit": int64(10), "where": `EXISTS { (node)<-[:HAS_SOURCE]-(v:Version)<-[:HAS_VERSION]-(:Document) WHERE v.id = $version }`},
		})
		require.NoError(t, err)
		require.Equal(t, [][]any{{"s" + version[1:]}}, result.Rows)
		require.Equal(t, int64(index+1), builds.Load(), "one immutable chain parse per public request, not per candidate")
	}
}

func TestBoundChainSyntaxPlanDoesNotRetainParameterValues(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "chain_parameters")
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(t.Context(), `CREATE (:Start {id:'seed'})-[:R {kind:'a'}]->(:End)`, nil)
	require.NoError(t, err)
	result, err := exec.Execute(t.Context(), "MATCH (n:Start) RETURN n", nil)
	require.NoError(t, err)
	seed := result.Rows[0][0].(*storage.Node)
	planned := withPipelineClausePlans(context.Background())
	for _, test := range []struct {
		kind  string
		count int64
	}{{"a", 1}, {"b", 0}, {"a", 1}} {
		ctx := withParams(planned, map[string]any{"kind": test.kind})
		count, handled := exec.boundChainCount(ctx, `(n)-[:R {kind:$kind}]->(:End)`, map[string]any{"n": seed}, false)
		require.True(t, handled)
		require.Equal(t, test.count, count)
	}
	t.Run("concurrent_value_free_readers", func(t *testing.T) {
		ctx := withPipelineClausePlans(t.Context())
		body := `(n)-[:R]->(:End)`
		var builds atomic.Int64
		hook := func(kind pipelineClauseAnalysis, text string) {
			if kind == clauseAnalysisBoundChain && text == body {
				builds.Add(1)
			}
		}
		old := pipelineClausePlanBuildHook.Swap(&hook)
		t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
		type outcome struct {
			count   int64
			handled bool
		}
		completed := make(chan outcome, 16)
		for range 16 {
			go func() {
				count, handled := exec.boundChainCount(ctx, body, map[string]any{"n": seed}, false)
				completed <- outcome{count, handled}
			}()
		}
		for range 16 {
			result := <-completed
			require.True(t, result.handled)
			require.Equal(t, int64(1), result.count)
		}
		require.Equal(t, int64(1), builds.Load())
	})

}

// A correlated property lookup followed by one hop must read the current
// row's key each time, including after a missing or null key.
func TestBoundChainFromRowProperty(t *testing.T) {
	exec, _, nodes := boundChainPrefixFixture(t)
	const body = "MATCH (m:PrefixMid {id: span.key})<-[:R]-(n:PrefixStart) WHERE n.id <> span.exclude"
	ctx := withPipelineClausePlans(t.Context())
	for _, indexed := range []bool{false, true} {
		if indexed {
			_, err := exec.Execute(t.Context(), "CREATE INDEX prefix_id FOR (m:PrefixMid) ON (m.id)", nil)
			require.NoError(t, err)
		}
		for _, tc := range []struct {
			key     any
			exclude string
			want    int64
		}{{"ma", "other", 1}, {"ma", "a", 0}, {"missing", "other", 0}, {nil, "a", 0}, {"mb", "other", 1}} {
			row := map[string]any{"span": map[string]any{"key": tc.key, "exclude": tc.exclude}}
			count, handled := exec.boundChainCount(ctx, body, row, false)
			require.True(t, handled, "a correlated lookup must reuse the chain plan")
			require.Equal(t, tc.want, count)
		}
		const query = "UNWIND [{key:'ma',exclude:'other'}, {key:'ma',exclude:'a'}, {key:'missing',exclude:'a'}, {key:'mb',exclude:'other'}] AS span RETURN EXISTS { " + body + " }, COUNT { " + body + " }, EXISTS { " + body + " RETURN 1 AS v }, COUNT { " + body + " RETURN 1 AS v }"
		got, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{true, int64(1), true, int64(1)}, {false, int64(0), false, int64(0)}, {false, int64(0), false, int64(0)}, {true, int64(1), true, int64(1)}}, got.Rows)
	}
	_, handled := exec.boundChainCount(ctx, body, map[string]any{"m": nodes["ma"], "span": map[string]any{"key": "mb"}}, true)
	require.False(t, handled, "a pre-bound start is a join")
}
