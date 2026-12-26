package cypher

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// preparationFixture is a store with n :Check nodes under a unique id and one
// :Part for each, whose code is indexed.
func preparationFixture(t testing.TB, n int) *StorageExecutor {
	t.Helper()
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "preparation"))
	for _, statement := range []string{
		"CREATE CONSTRAINT check_id FOR (n:Check) REQUIRE n.id IS UNIQUE",
		"CREATE INDEX part_code FOR (n:Part) ON (n.code)",
		"CREATE INDEX mark_id FOR (n:Mark) ON (n.id)",
		fmt.Sprintf("UNWIND range(0, %d) AS i CREATE (c:Check {id: 'c' + toString(i), n: i, verdict: CASE WHEN i %% 2 = 0 THEN 'yes' ELSE 'no' END})-[:HAS {n: i}]->(:Part {code: 'p' + toString(i), n: i})", n-1),
	} {
		_, err := e.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return e
}

// countPreparations counts what the statement's plans read of texts containing
// part, by analysis.
func countPreparations(t *testing.T, part string) func(pipelineClauseAnalysis) int64 {
	t.Helper()
	var counts [clauseAnalysisCount]atomic.Int64
	hook := func(kind pipelineClauseAnalysis, text string) {
		if strings.Contains(text, part) {
			counts[kind].Add(1)
		}
	}
	old := pipelineClausePlanBuildHook.Swap(&hook)
	t.Cleanup(func() { pipelineClausePlanBuildHook.Store(old) })
	return func(kind pipelineClauseAnalysis) int64 { return counts[kind].Load() }
}

// requireTextLengthIsPaidOnce runs a statement whose text holds a value of 8,000
// characters against the same statement with one character: the rows bring only
// their values, so the long text may cost the statement a little and the row
// nothing. v1.5.6 took 8 to 13 times as long.
func requireTextLengthIsPaidOnce(t *testing.T, e *StorageExecutor, statement string) {
	t.Helper()
	run := func(value string) (time.Duration, interface{}) {
		best, answer := time.Duration(0), interface{}(nil)
		for attempt := 0; attempt < 3; attempt++ {
			e.cache.Invalidate() // no run is served the answer of the one before
			query := strings.ReplaceAll(statement, "§", value)
			start := time.Now()
			result, err := e.Execute(t.Context(), query, nil)
			taken := time.Since(start)
			require.NoError(t, err)
			require.Len(t, result.Rows, 1)
			if answer = result.Rows[0][0]; best == 0 || taken < best {
				best = taken
			}
		}
		return best, answer
	}
	short, shortAnswer := run("z")
	long, longAnswer := run(strings.Repeat("z", 8000))
	require.Equal(t, shortAnswer, longAnswer)
	t.Logf("%s: one character %v, 8,000 characters %v (%.1f times)", t.Name(), short, long, float64(long)/float64(short))
	require.Less(t, float64(long), 4*float64(short), "the text of the condition is read again for each row")
}

const preparationRows = "UNWIND range(0, 1999) AS i WITH i, 'c' + toString(i) AS k, 'p' + toString(i) AS p "

func TestIndexChoiceReadsConditionOncePerStatement(t *testing.T) {
	e := preparationFixture(t, 2000)
	for name, statement := range map[string]string{
		"match":             preparationRows + "MATCH (f:Check {id: k}) WHERE i >= 0 AND f.id <> '§' RETURN count(f.verdict) AS n",
		"key in the where":  preparationRows + "MATCH (f:Check) WHERE f.id = k AND f.id <> '§' RETURN count(f.verdict) AS n",
		"or of two indexes": preparationRows + "MATCH (f:Part) WHERE (f.code = p OR f.code = k) AND f.code <> '§' RETURN count(f.n) AS n",
		"list":              preparationRows + "MATCH (f:Check) WHERE f.id IN ['c1', 'c2'] AND i < 500 AND f.id <> '§' RETURN count(f.verdict) AS n",
	} {
		t.Run(name, func(t *testing.T) {
			requireTextLengthIsPaidOnce(t, e, statement)
			count := countPreparations(t, "marker")
			_, err := e.Execute(t.Context(), strings.ReplaceAll(statement, "§", "marker "+name), nil)
			require.NoError(t, err)
			require.Equal(t, int64(1), count(clauseAnalysisNodeSeek), "the condition is read once for 2,000 lookups")
			require.LessOrEqual(t, count(clauseAnalysisNodeDemand), int64(1))
		})
	}
}

// The plan keeps what the text says and nothing that a row, a parameter or the
// store decides.
func TestPreparedIndexChoiceBindsEachRow(t *testing.T) {
	e := preparationFixture(t, 40)
	run := func(statement string, params map[string]interface{}) [][]interface{} {
		result, err := e.Execute(t.Context(), statement, params)
		require.NoError(t, err, statement)
		return result.Rows
	}
	statement := "UNWIND $keys AS k MATCH (f:Check) WHERE f.id = k AND f.n < $limit RETURN k, f.n ORDER BY f.n"
	require.Equal(t, [][]interface{}{{"c1", int64(1)}, {"c3", int64(3)}}, run(statement, map[string]interface{}{"keys": []interface{}{"c3", nil, "none", "c1", int64(1), "c30"}, "limit": int64(10)}))
	require.Equal(t, [][]interface{}{{"c30", int64(30)}}, run(statement, map[string]interface{}{"keys": []interface{}{"c30"}, "limit": int64(31)}))
	// Two variables looked up under one condition each keep their own reading.
	require.Equal(t, [][]interface{}{{int64(5), int64(5)}},
		run("UNWIND ['c5'] AS k MATCH (a:Check) WHERE a.id = k MATCH (b:Part) WHERE b.code = 'p' + toString(a.n) RETURN a.n, b.n", nil))
	// An id that is a value of the row.
	require.Equal(t, [][]interface{}{{int64(20)}},
		run("MATCH (a:Check) WHERE a.n < 20 WITH elementId(a) AS id MATCH (b:Check) WHERE elementId(b) = id RETURN count(b)", nil))
	// A value that fails for one row fails there, and not where no row asks for it.
	require.Empty(t, run("UNWIND [] AS k MATCH (f:Check) WHERE f.id = 1 / 0 RETURN f", nil))
	_, err := e.Execute(t.Context(), "UNWIND [1, 0] AS k MATCH (f:Check) WHERE f.n = 1 / k RETURN f.n", nil)
	require.ErrorContains(t, err, "zero")
}

// An index that another client creates while the statement runs serves its next
// lookup: the plan holds the text, not the schema.
func TestPreparedIndexChoiceSeesNewIndex(t *testing.T) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "new_index"))
	_, err := e.Execute(t.Context(), "UNWIND range(0, 9) AS i CREATE (:Late {k: i})", nil)
	require.NoError(t, err)
	ctx := withPipelineClausePlans(context.Background())
	pattern := nodePatternInfo{variable: "n", labels: []string{"Late"}}
	_, _, indexed, err := e.collectPipelineIndexedNodeCandidates(ctx, pattern, "n.k = 3", pipelineMatchPhysicalHint{})
	require.NoError(t, err)
	require.False(t, indexed)
	_, err = e.Execute(t.Context(), "CREATE INDEX late_k FOR (n:Late) ON (n.k)", nil)
	require.NoError(t, err)
	nodes, _, indexed, err := e.collectPipelineIndexedNodeCandidates(ctx, pattern, "n.k = 3", pipelineMatchPhysicalHint{})
	require.NoError(t, err)
	require.True(t, indexed)
	require.Len(t, nodes, 1)
	_, err = e.Execute(t.Context(), "DROP INDEX late_k", nil)
	require.NoError(t, err)
	_, _, indexed, err = e.collectPipelineIndexedNodeCandidates(ctx, pattern, "n.k = 3", pipelineMatchPhysicalHint{})
	require.NoError(t, err)
	require.False(t, indexed)
}

// What a cancelled call began to read is not kept: the calls after it read it whole,
// once.
func TestCancelledCallLeavesNoPartSeekPlan(t *testing.T) {
	statement := withPipelineClausePlans(context.Background())
	cancelled, cancel := context.WithCancel(statement)
	where := "n.id = 'a' AND n.k IN [1, 2] AND n.t > 5"
	cancel()
	plan := nodeSeekPlanFor(statement, where, "n")
	require.Same(t, plan, nodeSeekPlanFor(cancelled, where, "n"))
	plan.points(cancelled)
	plan.ranges(cancelled)
	require.False(t, plan.pointParts.done.Load())
	require.False(t, plan.rangeParts.done.Load())
	require.Len(t, plan.points(statement).equalityConjuncts, 1)
	require.Len(t, plan.points(statement).inConjuncts, 1)
	require.Len(t, plan.ranges(statement), 2, "id = and t >")
	require.Same(t, plan.points(statement), plan.points(cancelled))
	require.NotSame(t, plan, nodeSeekPlanFor(statement, where, "m"))
}
