package cypher

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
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
		"MATCH (f:Stock {id: k}) RETURN f.n AS n",
		"MATCH (f:Stock {id: k}) WHERE f.n >= 0 RETURN f.n AS n ORDER BY n LIMIT 1",
		"MATCH (f:Stock {id: k})-[:HAS]->(p:Part) RETURN p.n AS n",
		"MATCH (f:Stock {id: k}) WITH f.n AS n RETURN n",
		"MATCH (f:Stock {id: k}) MATCH (p:Part {code: 'p' + toString(f.n)}) RETURN p.n AS n",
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
		run("UNWIND ['c3', null, 'c4', 'none'] AS k RETURN COLLECT { MATCH (f:Stock {id: k}) RETURN f.id AS id } AS l"))
	require.Equal(t, list(list(int64(0), int64(1), int64(2)), list(int64(5)), list(), list(int64(6), int64(7))),
		run("UNWIND [[0, 1, 2], [5], [], [6, 7]] AS l RETURN COLLECT { MATCH (f:Stock) WHERE f.n IN l RETURN f.n AS n ORDER BY n } AS found"))
	require.Equal(t, list(list(int64(0), int64(1), int64(2)), list(int64(5)), list(), list(int64(6), int64(7))),
		run("UNWIND [[0, 1, 2], [5], [], [6, 7]] AS l RETURN COLLECT { MATCH (f:Stock)-[:HAS]->(p:Part) WHERE f.n IN l AND p.n IN l RETURN p.n AS n ORDER BY n } AS found"))
	require.Equal(t, list(list("a", nil), list(nil, "b"), list(nil, nil)),
		run("UNWIND [{x: 'a'}, {y: 'b'}, {}] AS m RETURN head(COLLECT { MATCH (f:Stock {id: 'c1'}) RETURN [m.x, m.y] AS v }) AS v"))
	// The body of a CALL, one with an OPTIONAL MATCH, a nested one.
	require.Equal(t, list(list("c3", int64(3)), list(nil, nil), list("c4", int64(4))),
		run("UNWIND ['c3', null, 'c4'] AS k CALL (k) { OPTIONAL MATCH (f:Stock {id: k}) OPTIONAL MATCH (f)-[:HAS]->(p:Part) RETURN [f.id, p.n] AS v } RETURN v"))
	require.Equal(t, list(int64(1), int64(0), int64(2), int64(0)),
		run("UNWIND [['c1'], [], ['c2', 'c3'], [null]] AS keys CALL (keys) { UNWIND keys AS k CALL (k) { MATCH (f:Stock {id: k}) RETURN f.n AS n } RETURN count(n) AS c } RETURN c"))
	require.Equal(t, list(list(list("c1"), list()), list(list(), list("c2"))),
		run("UNWIND [['c1', 'x'], ['y', 'c2']] AS keys RETURN [k IN keys | COLLECT { MATCH (f:Stock {id: k}) WHERE EXISTS { MATCH (g:Stock {id: k}) WHERE g.n = f.n } RETURN f.id AS id }] AS v"))
	// UNION sets up a run for each branch.
	require.Equal(t, list(list("c1", "p1"), list(), list("c2", "p2")),
		run("UNWIND [1, null, 2] AS n RETURN COLLECT { MATCH (f:Stock {id: 'c' + toString(n)}) RETURN f.id AS v UNION ALL MATCH (p:Part {code: 'p' + toString(n)}) RETURN p.code AS v } AS l"))
}

// Consecutive rows bring different values, null among them, to a COLLECT, COUNT, EXISTS
// and CALL, and to each of them inside each other: no row's answer has anything of the
// row before. The first value finds a node of the outer body, the second one decides
// inside the inner body.
func TestConsecutiveRowsWithDifferentBindings(t *testing.T) {
	e := preparationFixture(t, 10)
	const start = "UNWIND [['c1', 1], [null, 1], ['c2', 2], ['c2', null], ['c1', 2], ['c3', 3], ['none', 3], [null, null], ['c1', 1], ['c4', 4], ['c4', 1], ['c1', 1]] AS row WITH row[0] AS k, row[1] AS m "
	exists := []bool{true, false, true, true, true, true, false, false, true, true, true, true}
	number := []int64{1, 0, 2, 2, 1, 3, 0, 0, 1, 4, 4, 1}
	hits := []int64{1, 0, 1, 0, 0, 1, 0, 0, 1, 1, 0, 1}
	check := func(name, statement string, nested bool, want func(row int) interface{}) {
		t.Run(name, func(t *testing.T) {
			ctx := keptRunStatement(t)
			result, err := e.executeInternal(ctx, statement, nil)
			require.NoError(t, err, statement)
			require.Len(t, result.Rows, len(hits), statement)
			for row := range hits {
				require.Equal(t, want(row), result.Rows[row][0], "row %d of %s", row, statement)
			}
			kept := 0
			for _, runs := range statementRuns(ctx) {
				kept += len(runs.free)
			}
			require.True(t, kept > 0 || !nested, "the rows shared no body: %s", statement)
		})
	}
	one := func(row int) int64 {
		if exists[row] {
			return 1
		}
		return 0
	}
	const lookup = "MATCH (f:Stock {id: k}) "
	check("collect", start+"RETURN COLLECT { "+lookup+"RETURN f.n } AS v", false, func(row int) interface{} {
		if exists[row] {
			return []interface{}{number[row]}
		}
		return []interface{}{}
	})
	check("count", start+"RETURN COUNT { "+lookup+"RETURN f } AS v", false, func(row int) interface{} { return one(row) })
	check("exists", start+"RETURN EXISTS { "+lookup+"RETURN f } AS v", false, func(row int) interface{} { return exists[row] })
	check("call", start+"CALL (k) { "+lookup+"RETURN count(f) AS v } RETURN v", false, func(row int) interface{} { return one(row) })

	const inner = "MATCH (p:Part {n: a.n}) WHERE p.code = 'p' + toString(m) "
	for name, value := range map[string][2]string{ // the clauses before the value, and the value
		"collect": {"", "size(COLLECT { " + inner + "RETURN p.n })"},
		"count":   {"", "COUNT { " + inner + "RETURN p }"},
		"exists":  {"", "CASE WHEN EXISTS { " + inner + "RETURN p } THEN 1 ELSE 0 END"},
		"call":    {"CALL (a, m) { " + inner + "RETURN count(p) AS c } ", "c"},
	} {
		body := "MATCH (a:Stock {id: k}) " + value[0]
		found := body + "WITH " + value[1] + " AS v WHERE v = 1 "
		check(name+" in collect", start+"RETURN COLLECT { "+body+"RETURN "+value[1]+" AS v } AS r", true, func(row int) interface{} {
			if exists[row] {
				return []interface{}{hits[row]}
			}
			return []interface{}{}
		})
		check(name+" in count", start+"RETURN COUNT { "+found+"RETURN v } AS r", true, func(row int) interface{} { return hits[row] })
		check(name+" in exists", start+"RETURN EXISTS { "+found+"RETURN v } AS r", true, func(row int) interface{} { return hits[row] == 1 })
		check(name+" in call", start+"CALL (k, m) { "+found+"RETURN count(v) AS r } RETURN r", true, func(row int) interface{} { return hits[row] })
	}
}

// A row that fails ends its own run of the body. What runs the same body after it
// gets its own answer.
func TestKeptRunAfterAnErrorAndACancelledRow(t *testing.T) {
	e := preparationFixture(t, 20)
	ctx := keptRunStatement(t)
	body := "MATCH (f:Stock) WHERE f.n = 6 / d RETURN f.n AS n"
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
	body := "MATCH (f:Stock {n: depth}) RETURN [f.n, " + again + "(f.n)] AS v"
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

	statement := "UNWIND range(0, 39) AS i RETURN collect(head(COLLECT { MATCH (f:Stock {id: 'c' + toString(i)}) CALL (f) { MATCH (f)-[:HAS]->(p) RETURN p.n AS n } RETURN n })) AS l"
	want := make([]interface{}, 40)
	for i := range want {
		want[i] = int64(i)
	}
	var wait sync.WaitGroup
	failures := make(chan string, 64)
	parallel := "MATCH (f:Stock {id: k}) MATCH (p:Part {code: 'p' + toString(f.n)}) RETURN p.n AS n"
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
		"MATCH (f:Stock {id: k}) WHERE size(large.name) > 0 RETURN f.n AS n",
		"MATCH (f:Stock {id: k}) MATCH (g:Stock {id: f.id}) WHERE size(large.name) > 0 RETURN g.n AS n",
		"MATCH (f:Stock {id: k}) WITH f, large WHERE size(large.name) > 0 RETURN f.n AS n",
		"MATCH (f:Stock {id: k}) OPTIONAL MATCH (f)-[:HAS]->(p) WHERE size(large.name) > 0 MATCH (g:Stock {id: f.id}) RETURN g.n AS n",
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
	body := "MATCH (f:Stock {n: i}) RETURN f.id AS id"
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
	}{{"CREATE INDEX stock_n FOR (n:Stock) ON (n.n)", false}, {"DROP INDEX stock_n", true}, {"CREATE INDEX stock_n FOR (n:Stock) ON (n.n)", false}} {
		_, err := e.Execute(t.Context(), change.statement, nil)
		require.NoError(t, err)
		require.Equal(t, change.scan, scans(2), change.statement)
	}
	_, err := e.Execute(t.Context(), "CREATE (:Stock {id: 'new', n: 900})", nil)
	require.NoError(t, err)
	require.Equal(t, []interface{}{"new"}, bodyValue(t, e, ctx, body, map[string]interface{}{"i": int64(900)}))
}

// A statement that writes sets a body up for each row, whose reads its context
// records; the answers are those of the statement that only reads.
func TestWritingStatementKeepsNoRun(t *testing.T) {
	e := preparationFixture(t, 30)
	result, err := e.Execute(t.Context(), "MATCH (c:Stock) SET c.found = head(COLLECT { MATCH (p:Part {code: 'p' + toString(c.n)}) RETURN p.n }) RETURN c.n AS n, c.found AS f ORDER BY n", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 30)
	for _, row := range result.Rows {
		require.Equal(t, row[0], row[1])
	}
	require.Nil(t, pipelineRunsFor(withPipelineMutationSources(keptRunStatement(t)), "RETURN 1"))
	require.False(t, pipelineClausesKeepable([]pipelineClause{{kind: pipelineClauseMatch}, {kind: pipelineClauseCall}}))
	require.False(t, pipelineClausesKeepable([]pipelineClause{{kind: pipelineClauseMatch}, {kind: pipelineClauseSet}}))
}

// An operand of an OR is evaluated in a context of its own for every row. The rows
// still share one run of its body, and a statement that needs little memory stays
// small however many rows it has.
func TestKeptRunMemoryDoesNotGrowWithTheRows(t *testing.T) {
	resetTransactionMemory(t)
	e := newTransactionMemoryExecutor(t)
	for _, statement := range []string{
		"CREATE CONSTRAINT stock_id FOR (n:Stock) REQUIRE n.id IS UNIQUE",
		"UNWIND range(0, 9) AS i CREATE (:Stock {id: 'c' + toString(i), n: i})",
	} {
		_, err := e.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	const body = "MATCH (c:Stock {id: 'c' + toString(i % 20)}) MATCH (d:Stock {id: c.id}) RETURN d.n AS n"
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 8 << 20})
	for name, statement := range map[string]string{
		"where or":      "UNWIND range(0, 19999) AS i WITH i WHERE i < 0 OR EXISTS { " + body + " } RETURN count(i) AS n",
		"projected or":  "UNWIND range(0, 19999) AS i RETURN sum(CASE WHEN i < 0 OR EXISTS { " + body + " } THEN 1 ELSE 0 END) AS n",
		"or in an or":   "UNWIND range(0, 19999) AS i RETURN sum(CASE WHEN i < 0 OR (i < -1 OR EXISTS { " + body + " }) THEN 1 ELSE 0 END) AS n",
		"comprehension": "UNWIND range(0, 199) AS j RETURN sum(size([i IN range(0, 99) WHERE i < 0 OR EXISTS { " + body + " } | i])) AS n",
		"call":          "UNWIND range(0, 19999) AS i CALL (i) { " + body + " } RETURN count(n) AS n",
		"or in a call":  "UNWIND range(0, 19999) AS i CALL (i) { WITH i WHERE i < 0 OR EXISTS { " + body + " } RETURN i AS n } RETURN count(n) AS n",
	} {
		t.Run(name, func(t *testing.T) {
			result, err := e.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(10000)}}, result.Rows)
			requirePoolsEmpty(t, "nornic")
		})
	}
}

// A run is charged from when the statement keeps it until it is let go. A nested
// execution that ends in between gives back what it took itself.
func TestKeptRunIsChargedAsLongAsItLives(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	e := preparationFixture(t, 10)
	tracker := newTestMemoryTracker("preparation")
	t.Cleanup(tracker.end)
	tracker.root.tracker = tracker
	ctx := context.WithValue(keptRunStatement(t), memoryScopeKey{}, &tracker.root)
	charged := func(runs int) {
		t.Helper()
		require.Equal(t, int64(runs*pipelineRunBytes), tracker.held.Load())
	}
	body := "MATCH (f:Stock {id: k}) RETURN f.n AS n"
	before := tracker.root.mark()
	for row := 0; row < 3; row++ {
		nested := tracker.root.mark()
		require.NoError(t, tracker.root.grow(1000))
		require.Equal(t, []interface{}{int64(1)}, bodyValue(t, e, ctx, body, map[string]interface{}{"k": "c1"}))
		tracker.root.releaseSince(nested)
		charged(1)
		require.Equal(t, before, tracker.root.mark(), "row %d", row)
		require.Equal(t, before+pipelineRunBytes, tracker.total())
	}
	// Rows with other names need another run; the one that does not fit is let go.
	bodyValue(t, e, ctx, body, map[string]interface{}{"k": "c1", "other": 1})
	charged(1)
	// So is the oldest of too many, and one whose row failed.
	for reader := 0; reader < 2*pipelineRunLimit; reader++ {
		bodyValue(t, e, context.WithValue(ctx, cypherVersionKey{}, "5"), body, map[string]interface{}{"k": "c1"})
	}
	charged(pipelineRunLimit)
	failing := "MATCH (f:Stock) WHERE f.n = 6 / d RETURN f.n AS n"
	bodyValue(t, e, ctx, failing, map[string]interface{}{"d": int64(1)})
	charged(pipelineRunLimit + 1)
	_, _, err := e.rowSubqueryValue(ctx, "COLLECT", failing, map[string]interface{}{"d": int64(0)})
	require.Error(t, err)
	charged(pipelineRunLimit)
	tracker.end()
	charged(0)
	require.Zero(t, tracker.used.Load())
}

// A body that called a procedure, at any depth, is set up again for the next row: the
// procedure may keep the context it got.
func TestBodyWithAProcedureInsideIsNotKept(t *testing.T) {
	e := preparationFixture(t, 3)
	for body, want := range map[string]int{
		"CALL db.labels() YIELD label RETURN label":                                                                             2,
		"CALL (k) { CALL db.labels() YIELD label RETURN label } RETURN label":                                                   2,
		"MATCH (f:Stock {id: k}) CALL (f) { CALL (f) { CALL db.labels() YIELD label RETURN label } RETURN label } RETURN label": 2,
		"MATCH (f:Stock {id: k}) RETURN COUNT { CALL db.labels() YIELD label RETURN label } AS n":                               1,
	} {
		ctx := keptRunStatement(t)
		for range 3 {
			require.Len(t, bodyValue(t, e, ctx, body, map[string]interface{}{"k": "c1"}), want, body)
			for _, runs := range statementRuns(ctx) {
				require.Empty(t, runs.free, body)
			}
		}
	}
}

// The run that rows share passes each row's error to the operand of that row: the
// other operand of the OR decides, and the next row starts without it.
func TestKeptRunReportsErrorsToItsOperand(t *testing.T) {
	e := preparationFixture(t, 10)
	const exists = "EXISTS { MATCH (f:Stock) WHERE f.n = 6 / d MATCH (g:Stock {id: f.id}) RETURN g }"
	result, err := e.Execute(t.Context(), "UNWIND [1, 0, 2, 0, 9] AS d RETURN "+exists+" OR d = 0 AS v", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{true}, {true}, {true}, {true}, {true}}, result.Rows)
	result, err = e.Execute(t.Context(), "UNWIND [1, 9, 2] AS d RETURN "+exists+" OR d < 0 AS v", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{true}, {true}, {true}}, result.Rows)
	_, err = e.Execute(t.Context(), "UNWIND [1, 0, 2] AS d RETURN "+exists+" OR d < 0 AS v", nil)
	require.ErrorContains(t, err, "zero")
}

// endedRowContext stands for the context of a row that has ended: it notes who still
// asks it for anything.
type endedRowContext struct {
	context.Context
	mu    sync.Mutex
	asked []string
}

func (c *endedRowContext) note() {
	stack := make([]byte, 4096)
	stack = stack[:runtime.Stack(stack, false)]
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, string(stack))
}

func (c *endedRowContext) Value(key any) any { c.note(); return c.Context.Value(key) }
func (c *endedRowContext) Err() error        { c.note(); return c.Context.Err() }
func (c *endedRowContext) Done() <-chan struct{} {
	c.note()
	return c.Context.Done()
}

// letFreeRunsGo empties the statement's lists of free runs. The runs of a body inside
// another belong to a run of the outer one, so that both go.
func letFreeRunsGo(ctx context.Context) {
	for _, runs := range statementRuns(ctx) {
		runs.free = nil
	}
}

// statementRuns are the lists of free runs of every body of the statement.
func statementRuns(ctx context.Context) (lists []*pipelineRuns) {
	plans := pipelineClausePlansOf(ctx)
	add := func(plan *pipelineClausePlan) {
		if plan == nil {
			return
		}
		for _, slot := range append([]*pipelineClauseAnalysisSlot{&plan.first}, plan.more...) {
			if runs, ok := slot.value.(*pipelineRuns); ok {
				lists = append(lists, runs)
			}
		}
	}
	for _, known := range plans.texts {
		add(known.plan)
	}
	for _, plan := range plans.plans {
		add(plan)
	}
	lists = append(lists, &plans.tail.runs)
	for _, tail := range plans.tails {
		lists = append(lists, &tail.runs)
	}
	return lists
}

// The clauses after an UNWIND run for all its rows at once, and are set up once too.
func TestClausesAfterAnUnwindAreSetUpOnce(t *testing.T) {
	e := preparationFixture(t, 100)
	ctx, body := keptRunStatement(t), "UNWIND l AS x MATCH (f:Stock {id: x}) RETURN f.n AS n"
	var rest *clauseRuns
	var source *matchRun
	for i := range 40 {
		values := map[string]interface{}{"l": []interface{}{fmt.Sprintf("c%d", i), "none", fmt.Sprintf("c%d", i+1)}}
		require.Equal(t, []interface{}{int64(i), int64(i + 1)}, bodyValue(t, e, ctx, body, values))
		free := pipelineRunsFor(ctx, body).free
		require.Len(t, free, 1)
		if rest == nil {
			rest = free[0].setUp.clauses[0].rest
			require.NotNil(t, rest)
			source = rest.setUp.clauses[0].match
			require.NotNil(t, source)
		}
		require.Same(t, rest, free[0].setUp.clauses[0].rest)
		require.Same(t, source, rest.setUp.clauses[0].match)
		require.Equal(t, matchInput{}, source.input, "the rows are gone")
	}
	for _, values := range [][]interface{}{{}, {"c1"}, {"c2", "c1", "c2"}} { // no row, one row, and more again
		want := make([]interface{}, 0, 3)
		for _, id := range values {
			want = append(want, int64(id.(string)[1]-'0'))
		}
		require.Equal(t, want, bodyValue(t, e, ctx, body, map[string]interface{}{"l": values}))
	}
	result, err := e.Execute(t.Context(), "UNWIND range(0, 49) AS i WITH ['c' + toString(i), 'c' + toString(i + 1)] AS l CALL (l) { UNWIND l AS x MATCH (f:Stock {id: x}) WITH f WHERE f.n > 3 RETURN sum(f.n) AS s } RETURN sum(s) AS n", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(2500 - 3 - 3 - 0 - 6)}}, result.Rows)
}

// Beyond the bodies that a statement keeps track of, each row sets the body up, and
// nothing is charged for it.
func TestBodiesBeyondTheLimitAreSetUpForEachRow(t *testing.T) {
	resetTransactionMemory(t)
	e := preparationFixture(t, 3)
	statement := "UNWIND range(1, 40) AS i "
	for index := range clauseTailLimit + 40 {
		statement += fmt.Sprintf("CALL (i) { WITH i AS a%d RETURN a%d + 0 AS v%d } ", index, index, index)
	}
	statement += fmt.Sprintf("RETURN sum(v0 + v%d) AS n", clauseTailLimit+39)
	ctx := keptRunStatement(t)
	result, err := e.executeInternal(ctx, statement, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(2 * 820)}}, result.Rows)
	beyond, ok := canExecuteAsPipeline(ctx, "MATCH (beyond:Stock) RETURN beyond")
	require.True(t, ok)
	plans := pipelineClausePlansOf(ctx)
	require.Len(t, plans.tails, clauseTailLimit)
	require.Nil(t, pipelineRunsOfClauses(ctx, beyond))
}

// Nothing that a row started asks its context after the row has ended: no reading of a
// source, no goroutine of a parallel scan or traversal, no value of the answer.
func TestNothingUsesTheContextOfAnEndedRow(t *testing.T) {
	e := preparationFixture(t, 3000)
	_, err := e.Execute(t.Context(), "MATCH (a:Stock), (b:Stock) WHERE a.n < 40 AND b.n < 40 CREATE (a)-[:NEAR {n: b.n}]->(b)", nil)
	require.NoError(t, err)
	ctx := keptRunStatement(t)
	for _, body := range []string{
		"MATCH (f:Stock {id: k}) RETURN f",
		"MATCH (f:Stock) WHERE f.id <> k RETURN count(f) AS n",
		"MATCH (f:Stock) WHERE f.id <> k WITH f.quality AS v, count(*) AS n RETURN n ORDER BY n LIMIT 1",
		"MATCH (f:Stock)-[:NEAR]->(g:Stock)-[:NEAR]->(h:Stock) WHERE f.id = k RETURN count(h) AS n",
		"MATCH (f:Stock)-[:NEAR*1..2]->(g) WHERE f.n < 3 AND f.id <> k RETURN count(g) AS n",
		"MATCH p = shortestPath((f:Stock {id: k})-[:NEAR*..3]->(g:Stock {id: 'c5'})) RETURN p",
		"MATCH (f:Stock {id: k}) RETURN [(f)-[:HAS]->(p) | p] AS l",
		"UNWIND range(1, 2000) AS i WITH i WHERE i % 2 = 0 RETURN collect(k + i) AS l",
		"MATCH (f:Stock {id: k}) CALL (f) { MATCH (f)-[:HAS]->(p) RETURN p UNION MATCH (p:Part {code: 'p1'}) RETURN p } RETURN collect(p) AS l",
		"MATCH (f:Stock {id: k}) RETURN {node: f, parts: COLLECT { MATCH (f)-[:HAS]->(p) RETURN p }, more: EXISTS { MATCH (f)-[:HAS]->(p) MATCH (q:Part {code: p.code}) RETURN q }} AS m",
	} {
		for row := 0; row < 3; row++ {
			answer := bodyValue(t, e, ctx, body, map[string]interface{}{"k": fmt.Sprintf("c%d", row)})
			free := pipelineRunsFor(ctx, body).free
			require.Len(t, free, 1, body)
			ended := &endedRowContext{Context: ctx}
			root, base := free[0].root, free[0].base
			root.Context, root.row = ended, ended
			_ = fmt.Sprint(answer) // a value that is worked out late would ask now
			time.Sleep(5 * time.Millisecond)
			ended.mu.Lock()
			require.Empty(t, ended.asked, body)
			ended.mu.Unlock()
			root.Context, root.row = base, base
		}
		// And nothing of the statement, a reading that it keeps or the answer, has a
		// context of the run: without the run it is garbage.
		answer := bodyValue(t, e, ctx, body, map[string]interface{}{"k": "c1"})
		runs := pipelineRunsFor(ctx, body)
		require.Len(t, runs.free, 1, body)
		root := weak.Make(runs.free[0].root)
		letFreeRunsGo(ctx)
		runtime.GC()
		runtime.GC()
		require.Nil(t, root.Value(), body)
		runtime.KeepAlive(answer)
		runtime.KeepAlive(ctx)
	}
}

// A run serves the next row also where each row has a context of its own: its values
// are a layer that the body replaces.
func TestKeptRunServesRowsWithTheirOwnValues(t *testing.T) {
	e := preparationFixture(t, 50)
	for _, statement := range []string{
		"UNWIND range(0, 49) AS i OPTIONAL MATCH (c:Stock {n: i}) WHERE EXISTS { MATCH (q:Part) WHERE q.n = c.n AND q.n >= i WITH q RETURN q } RETURN count(c) AS n",
		"MATCH (c:Stock) RETURN sum(size([(c)-[:HAS]->(p) WHERE EXISTS { MATCH (q:Part) WHERE q.n = p.n AND c.n = q.n WITH q RETURN q } | p.n])) AS n",
	} {
		ctx := keptRunStatement(t)
		result, err := e.executeInternal(ctx, statement, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(50)}}, result.Rows)
		free := 0
		for _, runs := range statementRuns(ctx) {
			free += len(runs.free)
			require.Zero(t, runs.passed)
		}
		require.Equal(t, 1, free, statement)
	}
	// With another kind of context for each row there is nothing to keep, and after a
	// few rows none of them stays.
	ctx, body := keptRunStatement(t), "MATCH (f:Stock {id: k}) RETURN f.n AS n"
	for row := 0; row < 3*pipelineRunsPassed; row++ {
		require.Equal(t, []interface{}{int64(1)}, bodyValue(t, e, context.WithValue(ctx, cypherVersionKey{}, "5"), body, map[string]interface{}{"k": "c1"}))
	}
	require.Empty(t, pipelineRunsFor(ctx, body).free)
}

// A retrieval keeps its where for the pages after its statement: the context of a page
// goes with the page.
func TestRetainedPredicateKeepsNoPage(t *testing.T) {
	e := preparationFixture(t, 10)
	accept, _ := e.compileRetainedWhere(keptRunStatement(t), "EXISTS { MATCH (q:Part) WHERE q.n = node.n AND q.n > 2 WITH q RETURN q } AND COUNT { CALL (node) { MATCH (q:Part {n: node.n}) RETURN q } RETURN q } = 1", false)
	nodes, err := e.storage.GetNodesByLabel(t.Context(), "Stock")
	require.NoError(t, err)
	ask := func() weak.Pointer[endedRowContext] {
		page := &endedRowContext{Context: t.Context()}
		accepted := 0
		for _, node := range nodes {
			holds, err := accept(page, node)
			require.NoError(t, err)
			if holds {
				accepted++
			}
		}
		require.Equal(t, 7, accepted)
		return weak.Make(page)
	}
	page := ask()
	runtime.GC()
	runtime.GC()
	require.Nil(t, page.Value())
	runtime.KeepAlive(accept)
}
