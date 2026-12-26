package cypher

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"weak"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// keptRunStatement is a statement's context for bodies that a test runs itself.
func keptRunStatement(t *testing.T) context.Context {
	t.Helper()
	return withPipelineClausePlans(withExpressionFailureSlot(t.Context()))
}

func bodyValue(t *testing.T, e *StorageExecutor, ctx context.Context, body string, values map[string]interface{}) interface{} {
	t.Helper()
	value, resolved, err := e.rowSubqueryValue(ctx, "COLLECT", body, values)
	require.NoError(t, err, body)
	require.True(t, resolved, body)
	return value
}

// The rows of a statement run a body in one run, which costs a row less than
// setting the body up.
func TestBodyIsSetUpOncePerStatement(t *testing.T) {
	e := preparationFixture(t, 100)
	ctx := keptRunStatement(t)
	for _, body := range []string{
		"MATCH (f:Check {id: k}) RETURN f.n AS n",
		"MATCH (f:Check {id: k}) WHERE f.n >= 0 RETURN f.n AS n ORDER BY n LIMIT 1",
		"MATCH (f:Check {id: k})-[:HAS]->(p:Part) RETURN p.n AS n",
		"MATCH (f:Check {id: k}) WITH f.n AS n RETURN n",
		"MATCH (f:Check {id: k}) MATCH (p:Part {code: 'p' + toString(f.n)}) RETURN p.n AS n",
	} {
		var kept *pipelineRun
		for i := 0; i < 100; i++ {
			require.Equal(t, []interface{}{int64(i)}, bodyValue(t, e, ctx, body, map[string]interface{}{"k": fmt.Sprintf("c%d", i)}), body)
			free := pipelineRunsFor(ctx, body).free
			require.Len(t, free, 1, body)
			if kept == nil {
				kept = free[0]
			}
			require.Same(t, kept, free[0], "row %d set up %s again", i, body)
		}
		values := map[string]interface{}{"k": "c7"}
		later := testing.AllocsPerRun(100, func() { bodyValue(t, e, ctx, body, values) })
		each := testing.AllocsPerRun(100, func() {
			pipelineRunsFor(ctx, body).free = nil
			bodyValue(t, e, ctx, body, values)
		})
		t.Logf("%.0f allocations for a row, %.0f with the set-up: %s", later, each, body)
		require.Less(t, later, each-10, body)
	}
}

// Nothing of a row reaches the one after it: no value where the next has null, no
// element of a longer list, no names, no error.
func TestKeptRunForgetsItsRow(t *testing.T) {
	e := preparationFixture(t, 20)
	run := func(statement string) []interface{} {
		result, err := e.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		column := make([]interface{}, 0, len(result.Rows))
		for _, row := range result.Rows {
			column = append(column, row[0])
		}
		return column
	}
	list := func(values ...interface{}) []interface{} { return append([]interface{}{}, values...) }
	require.Equal(t, list(list("c3"), list(), list("c4"), list()),
		run("UNWIND ['c3', null, 'c4', 'none'] AS k RETURN COLLECT { MATCH (f:Check {id: k}) RETURN f.id AS id } AS l"))
	require.Equal(t, list(list(int64(0), int64(1), int64(2)), list(int64(5)), list(), list(int64(6), int64(7))),
		run("UNWIND [[0, 1, 2], [5], [], [6, 7]] AS l RETURN COLLECT { MATCH (f:Check) WHERE f.n IN l RETURN f.n AS n ORDER BY n } AS found"))
	require.Equal(t, list(list(int64(0), int64(1), int64(2)), list(int64(5)), list(), list(int64(6), int64(7))),
		run("UNWIND [[0, 1, 2], [5], [], [6, 7]] AS l RETURN COLLECT { MATCH (f:Check)-[:HAS]->(p:Part) WHERE f.n IN l AND p.n IN l RETURN p.n AS n ORDER BY n } AS found"))
	require.Equal(t, list(list("a", nil), list(nil, "b"), list(nil, nil)),
		run("UNWIND [{x: 'a'}, {y: 'b'}, {}] AS m RETURN head(COLLECT { MATCH (f:Check {id: 'c1'}) RETURN [m.x, m.y] AS v }) AS v"))
	// The body of a CALL, one with an OPTIONAL MATCH, a nested one.
	require.Equal(t, list(list("c3", int64(3)), list(nil, nil), list("c4", int64(4))),
		run("UNWIND ['c3', null, 'c4'] AS k CALL (k) { OPTIONAL MATCH (f:Check {id: k}) OPTIONAL MATCH (f)-[:HAS]->(p:Part) RETURN [f.id, p.n] AS v } RETURN v"))
	require.Equal(t, list(int64(1), int64(0), int64(2), int64(0)),
		run("UNWIND [['c1'], [], ['c2', 'c3'], [null]] AS keys CALL (keys) { UNWIND keys AS k CALL (k) { MATCH (f:Check {id: k}) RETURN f.n AS n } RETURN count(n) AS c } RETURN c"))
	require.Equal(t, list(list(list("c1"), list()), list(list(), list("c2"))),
		run("UNWIND [['c1', 'x'], ['y', 'c2']] AS keys RETURN [k IN keys | COLLECT { MATCH (f:Check {id: k}) WHERE EXISTS { MATCH (g:Check {id: k}) WHERE g.n = f.n } RETURN f.id AS id }] AS v"))
	// UNION sets up a run for each branch.
	require.Equal(t, list(list("c1", "p1"), list(), list("c2", "p2")),
		run("UNWIND [1, null, 2] AS n RETURN COLLECT { MATCH (f:Check {id: 'c' + toString(n)}) RETURN f.id AS v UNION ALL MATCH (p:Part {code: 'p' + toString(n)}) RETURN p.code AS v } AS l"))
}

// A row that fails ends its own run of the body. What runs the same body after it
// gets its own answer.
func TestKeptRunAfterAnErrorAndACancelledRow(t *testing.T) {
	e := preparationFixture(t, 20)
	ctx := keptRunStatement(t)
	body := "MATCH (f:Check) WHERE f.n = 6 / d RETURN f.n AS n"
	require.Equal(t, []interface{}{int64(6)}, bodyValue(t, e, ctx, body, map[string]interface{}{"d": int64(1)}))
	_, _, err := e.rowSubqueryValue(ctx, "COLLECT", body, map[string]interface{}{"d": int64(0)})
	require.ErrorContains(t, err, "zero")
	clearExpressionFailure(ctx)
	require.Equal(t, []interface{}{int64(3)}, bodyValue(t, e, ctx, body, map[string]interface{}{"d": int64(2)}))

	cancelled, cancel := context.WithCancel(ctx)
	require.Equal(t, []interface{}{int64(6)}, bodyValue(t, e, cancelled, body, map[string]interface{}{"d": int64(1)}))
	cancel()
	_, _, err = e.rowSubqueryValue(cancelled, "COLLECT", body, map[string]interface{}{"d": int64(1)})
	require.ErrorIs(t, err, context.Canceled)
	clearExpressionFailure(ctx)
	require.Equal(t, []interface{}{int64(2)}, bodyValue(t, e, ctx, body, map[string]interface{}{"d": int64(3)}))
}

func clearExpressionFailure(ctx context.Context) {
	if failure, ok := ctx.Value(expressionFailureKey{}).(*expressionFailure); ok {
		failure.mu.Lock()
		failure.err = nil
		failure.mu.Unlock()
	}
}

// A run serves one row: a body reached again while it runs, rows in parallel and
// two runs of one statement each have their own.
func TestKeptRunServesOneRowAtATime(t *testing.T) {
	e := preparationFixture(t, 40)
	ctx := keptRunStatement(t)

	const again = "testing.kept_run_again"
	body := "MATCH (f:Check {n: depth}) RETURN [f.n, " + again + "(f.n)] AS v"
	depth := 0
	cypherfn.Register(again, func(context.Context, cypherfn.Context, []string) (interface{}, error) {
		if depth == 3 {
			return nil, nil
		}
		depth++
		value, _, err := e.rowSubqueryValue(ctx, "COLLECT", body, map[string]interface{}{"depth": int64(depth)})
		return value, err
	}, cypherfn.OpaqueReads, cypherfn.ArgumentInputImage)
	builtInCypherFunctions[again] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, again) })
	for row := 0; row < 3; row++ {
		depth = 0
		got := bodyValue(t, e, ctx, body, map[string]interface{}{"depth": int64(0)})
		require.Equal(t, "[[0 [[1 [[2 [[3 <nil>]]]]]]]]", fmt.Sprint(got), "row %d", row)
	}

	statement := "UNWIND range(0, 39) AS i RETURN collect(head(COLLECT { MATCH (f:Check {id: 'c' + toString(i)}) CALL (f) { MATCH (f)-[:HAS]->(p) RETURN p.n AS n } RETURN n })) AS l"
	want := make([]interface{}, 40)
	for i := range want {
		want[i] = int64(i)
	}
	var wait sync.WaitGroup
	failures := make(chan string, 64)
	parallel := "MATCH (f:Check {id: k}) MATCH (p:Part {code: 'p' + toString(f.n)}) RETURN p.n AS n"
	for reader := 0; reader < 8; reader++ {
		wait.Add(2)
		go func() {
			defer wait.Done()
			for i := 0; i < 40; i++ {
				got, _, err := e.rowSubqueryValue(ctx, "COLLECT", parallel, map[string]interface{}{"k": fmt.Sprintf("c%d", (i+reader)%40)})
				if err != nil || fmt.Sprint(got) != fmt.Sprintf("[%d]", (i+reader)%40) {
					failures <- fmt.Sprint(reader, i, got, err)
					return
				}
			}
		}()
		go func() {
			defer wait.Done()
			result, err := e.Execute(t.Context(), statement, map[string]interface{}{"reader": reader})
			if err != nil || fmt.Sprint(result.Rows[0][0]) != fmt.Sprint(want) {
				failures <- fmt.Sprint(reader, result, err)
			}
		}()
	}
	wait.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
	require.LessOrEqual(t, len(pipelineRunsFor(ctx, parallel).free), pipelineRunLimit)
}

// A kept run holds no value of a row that has ended, however large.
func TestKeptRunReleasesALargeRow(t *testing.T) {
	e := preparationFixture(t, 20)
	ctx := keptRunStatement(t)
	for _, body := range []string{
		"MATCH (f:Check {id: k}) WHERE size(large.name) > 0 RETURN f.n AS n",
		"MATCH (f:Check {id: k}) MATCH (g:Check {id: f.id}) WHERE size(large.name) > 0 RETURN g.n AS n",
		"MATCH (f:Check {id: k}) WITH f, large WHERE size(large.name) > 0 RETURN f.n AS n",
		"MATCH (f:Check {id: k}) OPTIONAL MATCH (f)-[:HAS]->(p) WHERE size(large.name) > 0 MATCH (g:Check {id: f.id}) RETURN g.n AS n",
	} {
		large := func() weak.Pointer[storage.Node] {
			node := &storage.Node{ID: "large", Labels: []string{"Large"}, Properties: map[string]interface{}{"name": strings.Repeat("x", 10<<20)}}
			require.Equal(t, []interface{}{int64(1)}, bodyValue(t, e, ctx, body, map[string]interface{}{"k": "c1", "large": node}), body)
			return weak.Make(node)
		}()
		require.Len(t, pipelineRunsFor(ctx, body).free, 1, body)
		runtime.GC()
		runtime.GC()
		require.Nil(t, large.Value(), "%s keeps the row", body)
	}
	runtime.KeepAlive(ctx)
}

// An index that appears or goes between two rows is found or missed by the next.
func TestKeptRunSeesASchemaChange(t *testing.T) {
	e := preparationFixture(t, 200)
	ctx := keptRunStatement(t)
	body := "MATCH (f:Check {n: i}) RETURN f.id AS id"
	run := func(i int) {
		require.Equal(t, []interface{}{fmt.Sprintf("c%d", i)}, bodyValue(t, e, ctx, body, map[string]interface{}{"i": int64(i)}))
	}
	scans := func(i int) bool {
		e.resetHotPathTrace()
		run(i)
		return e.LastHotPathTrace().MergeScanFallbackUsed
	}
	require.True(t, scans(1))
	for _, change := range []struct {
		statement string
		scan      bool
	}{{"CREATE INDEX check_n FOR (n:Check) ON (n.n)", false}, {"DROP INDEX check_n", true}, {"CREATE INDEX check_n FOR (n:Check) ON (n.n)", false}} {
		_, err := e.Execute(t.Context(), change.statement, nil)
		require.NoError(t, err)
		require.Equal(t, change.scan, scans(2), change.statement)
	}
	_, err := e.Execute(t.Context(), "CREATE (:Check {id: 'new', n: 900})", nil)
	require.NoError(t, err)
	require.Equal(t, []interface{}{"new"}, bodyValue(t, e, ctx, body, map[string]interface{}{"i": int64(900)}))
}

// A statement that writes sets a body up for each row, whose reads its context
// records; the answers are those of the statement that only reads.
func TestWritingStatementKeepsNoRun(t *testing.T) {
	e := preparationFixture(t, 30)
	result, err := e.Execute(t.Context(), "MATCH (c:Check) SET c.found = head(COLLECT { MATCH (p:Part {code: 'p' + toString(c.n)}) RETURN p.n }) RETURN c.n AS n, c.found AS f ORDER BY n", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 30)
	for _, row := range result.Rows {
		require.Equal(t, row[0], row[1])
	}
	require.Nil(t, pipelineRunsFor(withPipelineMutationSources(keptRunStatement(t)), "RETURN 1"))
	require.False(t, pipelineClausesKeepable([]pipelineClause{{kind: pipelineClauseMatch}, {kind: pipelineClauseCall}}))
	require.False(t, pipelineClausesKeepable([]pipelineClause{{kind: pipelineClauseMatch}, {kind: pipelineClauseSet}}))
}
