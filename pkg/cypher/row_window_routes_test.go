package cypher

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/internal/queryprofile"
)

// windowRoute is one way on which a statement reaches a SKIP and a LIMIT. Its statement has
// @ITEM, a value that fails for every row but the first, and @LIMIT. A route that has no
// such row, because it makes only one, fails for that one: it is asked with LIMIT 0 alone.
type windowRoute struct {
	name      string
	statement string
	single    bool
	// procedure means that the statement calls one, which reads by itself.
	procedure bool
	// sorted is how many nodes LIMIT 0 may read behind an ORDER BY, whose values are worked
	// out for no row too, as in Neo4j. Every other route reads none.
	sorted int64
	// read is how many nodes LIMIT 1 may read, 0 where the route reads none.
	read int64
	// written is how many nodes :Y the statement leaves, whatever its LIMIT.
	written int64
	// calls are the callers of the projectors and of the window that it runs through.
	calls []string
}

const (
	general  = "runPipelineClauses>pipelineApplyReturnPlan"
	withRow  = "runPipelineClauses>pipelineApplyOpenedWith"
	hintRead = "runPipelineClauses>pipelineMatchHint"
)

// windowRoutes are all of them.
var windowRoutes = []windowRoute{
	// how RETURN and WITH are reached
	{name: "later UNWIND, RETURN", statement: "WITH [1, 0] AS l UNWIND l AS x RETURN 10 / x AS v @BESIDE @LIMIT", calls: []string{general, hintRead}},
	{name: "leading UNWIND, RETURN", statement: "UNWIND [1, 0] AS x RETURN 10 / x AS v @BESIDE @LIMIT", calls: []string{general}},
	{name: "leading UNWIND of a failing list", statement: "UNWIND [10 / 0] AS x RETURN x AS v @BESIDE @LIMIT", single: true, calls: []string{general}},
	{name: "UNWIND of a range", statement: "UNWIND [1, 0] AS s UNWIND range(10, 11, s) AS x RETURN x AS v @BESIDE @LIMIT", calls: []string{general}},
	{name: "UNWIND, WITH and its WHERE", statement: "UNWIND [2, 1, 0] AS x WITH 10 / x AS v WHERE v > 5 RETURN v @BESIDE @LIMIT", calls: []string{general}},
	{name: "WITH with the window", statement: "UNWIND [1, 0] AS x WITH 10 / x AS v @BESIDE @LIMIT RETURN v", calls: []string{withRow}},
	{name: "WITH with the window and a WHERE", statement: "UNWIND [1, 0] AS x WITH 10 / x AS v @BESIDE @LIMIT WHERE v > 5 RETURN v", calls: []string{withRow}},
	{name: "WITH * and an item", statement: "UNWIND [1, 0] AS x WITH *, 10 / x AS v @BESIDE @LIMIT RETURN v", calls: []string{withRow}},
	{name: "RETURN alone", statement: "RETURN 10 / 0 AS v @BESIDE @LIMIT", single: true, calls: []string{"executeReturn>pipelineApplyReturnPlan"}},
	{name: "RETURN *, item", statement: "UNWIND [1, 0] AS x WITH x RETURN 10 / x AS v, x @BESIDE @LIMIT", calls: []string{general}},
	{name: "body of a CALL", statement: "CALL { UNWIND [1, 0] AS x RETURN 10 / x AS v @BESIDE @LIMIT } RETURN v", calls: []string{general}},
	{name: "body of a CALL for each row", statement: "UNWIND [1] AS a CALL (a) { UNWIND [a, 0] AS x RETURN 10 / x AS v @BESIDE @LIMIT } RETURN v", calls: []string{general}},
	{name: "branch of a UNION", statement: "UNWIND [1, 0] AS x RETURN 10 / x AS v @BESIDE @LIMIT UNION ALL UNWIND [] AS x RETURN x AS v @BESIDE", calls: []string{general}},
	{name: "procedure, WITH and RETURN", statement: "CALL db.labels() YIELD label WITH label ORDER BY label WITH CASE label WHEN 'E' THEN 1 ELSE 0 END AS x RETURN 10 / x AS v @BESIDE @LIMIT", procedure: true, calls: []string{"executeCallTailProjectionPlan>pipelineApplyReturn", "executeCallTailProjectionPlan>pipelineApplyWith"}},
	// writes before it
	{name: "leading CREATE", statement: "CREATE (n:Y {x: 0}) RETURN 10 / n.x AS v @BESIDE @LIMIT", single: true, written: 1, calls: []string{"tryExecutePipelineCreatePlan>projectMergeReturn", "projectCreateReturn>projectMergeReturn"}},
	{name: "CREATE and SET", statement: "CREATE (n:Y) SET n.x = 0 RETURN 10 / n.x AS v @BESIDE @LIMIT", single: true, written: 1, calls: []string{"tryExecutePipelineCreatePlan>projectMergeReturn"}},
	{name: "MERGE", statement: "MERGE (n:Y {x: 0}) RETURN 10 / n.x AS v @BESIDE @LIMIT", single: true, written: 1, calls: []string{general}},
	{name: "UNWIND and CREATE", statement: "UNWIND [1, 0] AS x CREATE (n:Y {x: x}) RETURN 10 / x AS v @BESIDE @LIMIT", written: 2, calls: []string{general}},
	{name: "UNWIND and MERGE", statement: "UNWIND [1, 0] AS x MERGE (n:Y {x: x}) RETURN 10 / x AS v @BESIDE @LIMIT", written: 2, calls: []string{general}},
	{name: "CREATE, SET and WITH", statement: "UNWIND [1, 0] AS x CREATE (n:Y {x: x}) SET n.y = 1 WITH 10 / x AS v @BESIDE @LIMIT RETURN v", written: 2, calls: []string{withRow}},
	{name: "FOREACH", statement: "UNWIND [1, 0] AS x FOREACH (i IN [1, 2] | CREATE (:Y {x: i})) RETURN 10 / x AS v @BESIDE @LIMIT", written: 4, calls: []string{general}},
	{name: "CALL that writes", statement: "UNWIND [1, 0] AS x CALL (x) { CREATE (:Y {x: x}) } RETURN 10 / x AS v @BESIDE @LIMIT", written: 2, calls: []string{general}},
	// reads
	{name: "label", statement: "MATCH (n:P) RETURN n.q AS v @BESIDE @LIMIT", read: 1, calls: []string{"tryExecutePipelineSimpleNodeReadPlan>pipelineMatchHint"}},
	{name: "label with a condition", statement: "MATCH (n:P) WHERE 10 / n.q > 0 RETURN n.q AS v @BESIDE @LIMIT", read: 1, calls: []string{hintRead}},
	{name: "no label", statement: "MATCH (n) WHERE n.q > 0 RETURN n.q AS v @BESIDE @LIMIT", read: 450, calls: []string{hintRead}},
	{name: "index", statement: "MATCH (n:V) WHERE n.q > 0 RETURN n.q AS v @BESIDE @LIMIT", read: 1, calls: []string{hintRead}},
	{name: "two lists over an index", statement: "MATCH (n:V) WHERE n.g IN [0] OR n.q IN [1] RETURN n.q AS v @BESIDE @LIMIT", read: 60, calls: []string{"tryExecutePipelineSimpleNodeReadPlan>pipelineApplyReturn"}},
	{name: "ordered index", statement: "MATCH (n:V) WHERE n.q > 0 RETURN n.q AS v @BESIDE ORDER BY n.q @LIMIT", read: 1, sorted: 400, calls: []string{hintRead}},
	{name: "relationship", statement: "MATCH (n:V)-[:S]->(m:Z) RETURN m.v AS v @BESIDE @LIMIT", read: 3, calls: []string{hintRead}},
	{name: "relationship with a condition", statement: "MATCH (n:P)-[:S]->(m:Z) WHERE 10000 / m.v > 0 RETURN m.v AS v @BESIDE @LIMIT", read: 3, calls: []string{hintRead}},
	{name: "OPTIONAL MATCH", statement: "OPTIONAL MATCH (n:P) WHERE 10 / n.q > 0 RETURN n.q AS v @BESIDE @LIMIT", read: 1, calls: []string{hintRead}},
	{name: "MATCH, WITH and its window", statement: "MATCH (n:P) WHERE 10 / n.q > 0 WITH n.q AS v @BESIDE @LIMIT RETURN v", read: 1, calls: []string{hintRead, withRow}},
	{name: "page over lookups", statement: "MATCH (n:V) MATCH (z:Z {v: n.q}) RETURN n.q AS v ORDER BY n.q @LIMIT", read: 4, calls: []string{"pipelineLookupPageFor>clauseWindow"}},
	{name: "page over lookups, WITH", statement: "MATCH (n:V) MATCH (z:Z {v: n.q}) WITH n ORDER BY n.q @LIMIT RETURN n.q AS v", read: 5, calls: []string{"pipelineLookupPageWithSource>pipelineWithWindowSource"}},
	{name: "count of relationships", statement: "MATCH ()-[r:S]->() RETURN count(r) AS v @LIMIT", calls: []string{"executePipelineRun>tryExecutePipelineSimpleRelationshipCountPlan", "tryExecutePipelineSimpleRelationshipCountPlan>newCountReductionOutcome"}},
	{name: "count of nodes", statement: "MATCH (n:P) RETURN count(*) AS v @LIMIT", calls: []string{"executePipelineRun>tryExecutePipelineSimpleNodeReadPlan", "tryExecutePipelineSimpleNodeReadPlan>newCountReductionOutcome"}},
	{name: "count of nodes with a condition", statement: "MATCH (n:V) WHERE n.h >= 0 RETURN count(n) AS v @LIMIT", read: 400, calls: []string{"tryExecutePipelineSimpleNodeReadPlan>tryStreamPipelineFilteredNodeCount", "tryStreamPipelineFilteredNodeCount>newCountReductionOutcome"}},
	{name: "count of a property", statement: "MATCH (n:P) RETURN count(n.q) AS v @LIMIT", read: 40, calls: []string{"tryStreamPipelineFilteredNodeCount>newCountReductionOutcome"}},
	{name: "whole nodes", statement: "MATCH (n:P) RETURN n @LIMIT", read: 1, calls: []string{"tryFastPathSimpleMatchReturnLimit>evaluatePipelinePagination"}},
	{name: "RETURN * of nodes", statement: "MATCH (n:P) RETURN * @LIMIT", read: 1, calls: []string{hintRead}},
}

// windowRouteStore holds :P with q = 1, :V with q = 1 to 400 and g = q % 2, each with a
// relationship to a :Z with the same number.
func windowRouteStore(t *testing.T) *StorageExecutor {
	exec := finalReadStore(t)
	for _, statement := range []string{"UNWIND range(1, 40) AS i CREATE (:P {q: 1})-[:S]->(:Z {v: 1000 + i})"} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return exec
}

// Every route gives its first row, or none, and works out no more than that. A function that
// has nothing to do with the window changes nothing, and what a clause has written stays.
func TestWindowOnEveryRoute(t *testing.T) {
	exec := windowRouteStore(t)
	for _, route := range windowRoutes {
		t.Run(route.name, func(t *testing.T) { checkWindowRoute(t, exec, route) })
	}
}

func checkWindowRoute(t *testing.T, exec *StorageExecutor, route windowRoute) {
	for _, limit := range []string{"LIMIT 0", "LIMIT $zero", "SKIP 0 LIMIT 0", "LIMIT 1", "LIMIT $one", "SKIP 0 LIMIT $one"} {
		none := strings.Contains(limit, "0") && !strings.HasSuffix(limit, "1") && !strings.HasSuffix(limit, "$one") || strings.HasSuffix(limit, "$zero")
		if route.single && !none {
			continue
		}
		for _, beside := range []string{"", ", rand() < 2 AS r"} {
			if beside != "" && !strings.Contains(route.statement, "@BESIDE") {
				continue
			}
			statement := strings.NewReplacer("@BESIDE", beside, "@LIMIT", limit).Replace(route.statement)
			reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
			result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), statement, map[string]interface{}{"zero": int64(0), "one": int64(1)})
			require.NoError(t, err, "%s: %s", route.name, statement)
			read := reads.scanned() + reads.sought()
			if none {
				require.Empty(t, result.Rows, "%s: %s", route.name, statement)
				require.NotEmpty(t, result.Columns, "%s: %s", route.name, statement)
				if route.written == 0 && !route.procedure {
					require.LessOrEqual(t, read, route.sorted, "%s reads for no row: %s", route.name, statement)
				}
			} else {
				require.Len(t, result.Rows, 1, "%s: %s", route.name, statement)
				if route.written == 0 && !route.procedure {
					require.LessOrEqual(t, read, route.read, "%s: %s", route.name, statement)
				}
			}
			left, err := exec.Execute(t.Context(), "MATCH (y:Y) DETACH DELETE y RETURN count(y) AS n", nil)
			require.NoError(t, err)
			require.Equal(t, route.written, left.Rows[0][0], "%s leaves its writes: %s", route.name, statement)
		}
	}
}

// A result without rows has an empty list of them, not none, on every route to a window and
// where an aggregate has no group; for one who asks for the result and for one who takes the
// rows as they are made.
func TestResultWithoutRowsHasAnEmptyList(t *testing.T) {
	exec := windowRouteStore(t)
	statements := []string{
		"MATCH (n:None) RETURN n.q AS q, count(*) AS c", "MATCH (n:None) RETURN *, count(*) AS c", "MATCH (n:None) RETURN n.q AS q, count(*) AS c LIMIT 5", "MATCH (n:None) RETURN DISTINCT n.q AS q, count(*) AS c", "MATCH (n:None) RETURN n.q AS q", "MATCH (n:None) RETURN *",
		"MATCH (n:V) WITH n LIMIT 0 RETURN n.q AS q", "MATCH (n:V) WITH n LIMIT 0 RETURN n.q AS q, count(*) AS c", "CALL { MATCH (n:V) RETURN n.q AS q LIMIT 0 } RETURN q", "CALL { MATCH (n:V) RETURN n.g AS g, count(*) AS c LIMIT 0 } RETURN g, c", "UNWIND [1, 2] AS i CALL (i) { MATCH (n:V) RETURN n.q + i AS q LIMIT 0 } RETURN q",
		"OPTIONAL MATCH (n:P) RETURN n.q AS q, count(*) AS c LIMIT 0", "MATCH (n:V)-[:S]->(m:Z) RETURN m.v AS v, count(*) AS c LIMIT 0", "MATCH (n:V) RETURN n.g AS g, count(*) AS c ORDER BY c LIMIT 0", "MATCH (n:V) RETURN DISTINCT n.g AS g LIMIT 0",
	}
	for _, route := range windowRoutes {
		statements = append(statements, strings.NewReplacer("@BESIDE", "", "@LIMIT", "LIMIT 0").Replace(route.statement))
	}
	for _, statement := range statements {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.NotNil(t, result.Rows, statement)
		require.Empty(t, result.Rows, statement)
		run := executeStreamed(t.Context(), exec, statement, 10)
		<-run.stream.Done()
		require.NoError(t, run.err, statement)
		if !run.stream.streamed() {
			require.NotNil(t, run.result.Rows, "taken as they are made: %s", statement)
			require.Empty(t, run.result.Rows, statement)
		}
	}
}

// windowCallsWithoutRoute are the callers that no LIMIT of a statement reaches, and why.
var windowCallsWithoutRoute = map[string]string{
	"aggregateTraversalOptionalRows>pipelineApplyReturnPlan": "a grouping of its own, without a window",
	"pipelineApplyReturnPlan>pipelineApplyReturnPlan":        "the projector itself, with its * written out",
	"pipelineApplyReturnSource>pipelineApplyReturnPlan":      "hands on to the projector",
	"pipelineApplyReturn>pipelineApplyReturnSource":          "hands on to the projector",
	"projectMergeReturnPlan>pipelineApplyReturnPlan":         "hands on to the projector",
	"projectMergeReturnSource>projectMergeReturnPlan":        "hands on to the projector",
	"projectMergeReturn>projectMergeReturnSource":            "hands on to the projector",
	"resolveReturnExprFromVarMap>projectMergeReturn":         "one expression, without a window",
	"resolveReturnItem>projectMergeReturn":                   "one expression, without a window",
	"projectTransactionReturn>projectMergeReturn":            "a transaction script's own RETURN, without reads behind it",
	"applyYieldFilter>pipelineApplyWith":                     "WITH * over the rows a procedure has given",
	"tryExecuteCallTailProcedurePipeline>pipelineApplyWith":  "WITH between two procedures, over the rows of the first",
	"projectCallTailReturnAll>applyResultModifiers":          "RETURN * over the rows a procedure has given",
	"runPipelineClauses>openReturnWindow":                    "the projector's own window, opened before the rows are checked",
	"runPipelineClauses>openWithWindow":                      "the projector's own window, opened before the rows are checked",
	"runPipelineClauses>pipelineWithWindowSource":            "WITH over a source; covered by the routes with WITH",
	"pipelineApplyReturnPlan>openReturnWindow":               "the projector",
	"pipelineApplyWith>openWithWindow":                       "the projector",
	"pipelineApplyWith>pipelineApplyOpenedWith":              "the projector",
	"openReturnWindow>clauseWindow":                          "the projector's window",
	"openWithWindow>clauseWindow":                            "the projector's window",
	"pipelineApplyOpenedWith>clauseWindow":                   "the window of a WITH that groups, compares or sorts",
	"pipelineWithWindowSource>clauseWindow":                  "the projector over a source",
	"keepsItsOnlyRow>clauseWindow":                           "whether the one row of a count is in the window",
	"executePipelineRun>tryExecutePipelineCreatePlan":        "a leading CREATE, whose RETURN is the projector's",
	"applyResultModifiers>clauseWindow":                      "the window of a result that is there",
	"pipelineMatchHint>clauseWindow":                         "the bound of a read",
	"fulltextProcedureTailLimit>clauseWindow":                "the bound of a search; without one it uses its own",
	"streamableReturn>clauseWindow":                          "whether a result is sent while it is read",
	"bestByCosine>clauseWindow":                              "how many hits a vector index is asked for; the clause itself cuts",
	"clauseWindow>evaluatePipelinePagination":                "the reader of the numbers",
	"pipelineClauseBoundary>evaluatePipelinePagination":      "whether a write behind a window can be reached; no rows",
}

// A new caller of a projector or of the window fails here until it has a route above, or a
// reason why it needs none.
func TestEveryWindowCallerHasARoute(t *testing.T) {
	watched := map[string]bool{"pipelineApplyReturnPlan": true, "pipelineApplyReturnSource": true, "pipelineApplyReturn": true, "projectMergeReturn": true, "projectMergeReturnSource": true, "projectMergeReturnPlan": true,
		"pipelineApplyWith": true, "pipelineApplyOpenedWith": true, "openWithWindow": true, "openReturnWindow": true, "pipelineWithWindowSource": true, "clauseWindow": true, "pipelineMatchHint": true, "evaluatePipelinePagination": true, "applyResultModifiers": true, "newCountReductionOutcome": true}
	known := map[string]bool{}
	for call := range windowCallsWithoutRoute {
		known[call] = true
	}
	for _, route := range windowRoutes {
		for _, call := range route.calls {
			known[call] = true
		}
	}
	packages, err := parser.ParseDir(token.NewFileSet(), ".", func(file fs.FileInfo) bool { return !strings.HasSuffix(file.Name(), "_test.go") }, 0)
	require.NoError(t, err)
	found := map[string]bool{}
	for _, file := range packages["cypher"].Files {
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					called := ""
					switch fun := call.Fun.(type) {
					case *ast.SelectorExpr:
						called = fun.Sel.Name
					case *ast.Ident:
						called = fun.Name
					}
					// A short cut answers a statement by itself, so it need not call the
					// window at all: it is watched by its name and by what it answers with.
					if watched[called] || strings.HasPrefix(called, "tryExecutePipeline") || strings.HasPrefix(called, "tryStreamPipeline") {
						found[function.Name.Name+">"+called] = true
					}
				}
				return true
			})
		}
	}
	require.Equal(t, sortedKeys(known), sortedKeys(found), "a caller of a projector or of the window without a route, or a route whose caller is gone")
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// What Neo4j 5.26.30 does with a LIMIT of 0 beside DISTINCT, an aggregate and an order, with a
// SKIP, and with a statement that is wrong whatever its rows are.
func TestWindowAsNeo4jAppliesIt(t *testing.T) {
	exec := windowRouteStore(t)
	none := [][]interface{}{}
	for _, test := range []struct {
		statement string
		rows      [][]interface{} // nil: an error
	}{
		{"RETURN DISTINCT 10 / 0 AS v LIMIT 0", none}, {"RETURN count(10 / 0) AS v LIMIT 0", none}, {"RETURN 1 / count(10 / 0) AS v LIMIT 0", none}, {"MATCH (n:None) WITH 1 / count(n) AS v LIMIT 0 RETURN v", none}, {"UNWIND [1, 0] AS x RETURN DISTINCT 10 / x AS v LIMIT 0", none}, {"UNWIND [1, 0] AS x WITH count(10 / x) AS v LIMIT 0 RETURN v", none},
		{"RETURN 10 / 0 AS v ORDER BY v LIMIT 0", nil}, {"UNWIND [1, 0] AS x RETURN 10 / x AS v ORDER BY v LIMIT 0", nil}, {"UNWIND [1, 0] AS x WITH 10 / x AS v ORDER BY v LIMIT 0 RETURN v", nil}, {"MATCH (n:V) WHERE 1 / (n.q - 1) > 0 RETURN n.q ORDER BY n.q LIMIT 0", nil},
		{"UNWIND [1, 0] AS x WITH 10 / x AS v LIMIT 0 RETURN count(v) AS n", [][]interface{}{{int64(0)}}}, {"MATCH (n:None) RETURN count(n) AS n LIMIT 1", [][]interface{}{{int64(0)}}}, {"MATCH (n:None) RETURN count(n) AS n LIMIT 0", none},
		{"MATCH (n:V) WHERE 1 / (n.q - 1) > 0 RETURN count(n) AS n LIMIT 0", none}, {"MATCH (n:V) WHERE 1 / (n.q - 1) > 0 RETURN DISTINCT n.q LIMIT 0", none}, {"MATCH (n:V) RETURN count(n) AS n LIMIT 0", none},
		{"UNWIND [1, 0] AS x RETURN 10 / x AS v LIMIT toInteger(rand()) + 1", [][]interface{}{{int64(10)}}},
		{"UNWIND [0, 1] AS x RETURN 10 / x AS v SKIP 1 LIMIT 1", [][]interface{}{{int64(10)}}}, {"UNWIND [0, 1] AS x WITH 10 / x AS v SKIP 1 LIMIT 1 RETURN v", [][]interface{}{{int64(10)}}},
		{"UNWIND [0, 1] AS x RETURN 10 / x AS v SKIP 1", [][]interface{}{{int64(10)}}}, {"UNWIND [0, 1] AS x WITH 10 / x AS v SKIP 1 WHERE v > 0 RETURN v", [][]interface{}{{int64(10)}}}, {"UNWIND [0, 1] AS x RETURN DISTINCT 10 / x AS v SKIP 1", nil}, {"UNWIND [0, 1] AS x RETURN *, 10 / x AS v SKIP 1", [][]interface{}{{int64(1), int64(10)}}}, {"UNWIND [0, 1] AS x RETURN 10 / x AS v SKIP 5", none},
		{"RETURN nosuch LIMIT 0", nil}, {"RETURN nosuch(1) LIMIT 0", nil}, {"RETURN 1 LIMIT -1", nil}, {"RETURN 1 + true LIMIT 0", nil},
	} {
		result, err := exec.Execute(t.Context(), test.statement, nil)
		if test.rows == nil {
			require.Error(t, err, test.statement)
			continue
		}
		require.NoError(t, err, test.statement)
		require.Equal(t, test.rows, result.Rows, test.statement)
	}
	// Behind a write Neo4j fails for DISTINCT and count() and stores nothing. Here they give no
	// row and the write stays, like the plain projection in both.
	for _, statement := range []string{"CREATE (n:Y {x: 0}) RETURN 10 / n.x AS v LIMIT 0", "CREATE (n:Y {x: 0}) RETURN DISTINCT 10 / n.x AS v LIMIT 0", "CREATE (n:Y {x: 0}) RETURN count(10 / n.x) AS v LIMIT 0"} {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Empty(t, result.Rows, statement)
		left, err := exec.Execute(t.Context(), "MATCH (y:Y) DETACH DELETE y RETURN count(y) AS n", nil)
		require.NoError(t, err)
		require.Equal(t, int64(1), left.Rows[0][0], statement)
	}
	// A list that is worked out for each row of a write before it is no part of the window:
	// as in Neo4j the statement fails and nothing of it stays.
	for _, statement := range []string{"UNWIND [1, 0] AS s CREATE (:Y {x: s}) WITH s UNWIND [10 / s] AS x RETURN x LIMIT 1", "UNWIND [1, 0] AS s CREATE (:Y {x: s}) WITH s UNWIND range(1, 2, s) AS x RETURN x LIMIT 1"} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.Error(t, err, statement)
		left, err := exec.Execute(t.Context(), "MATCH (y:Y) RETURN count(y) AS n", nil)
		require.NoError(t, err)
		require.Equal(t, int64(0), left.Rows[0][0], statement)
	}
}

// The values that an ORDER BY compares are worked out with LIMIT 0 too, as in Neo4j. The
// figures are what v1.5.6 reads for it: it may become less, not more.
func TestLimitZeroBehindAnOrderReadsNoMore(t *testing.T) {
	exec := windowRouteStore(t)
	for statement, most := range map[string]int64{
		"MATCH (n:P) RETURN n.q ORDER BY n.q LIMIT 0":                           40,
		"MATCH (n:P) WHERE n.q > 0 RETURN n.q ORDER BY n.q LIMIT 0":             40,
		"MATCH (n:V) WHERE n.q > 0 RETURN n.q ORDER BY n.q LIMIT 0":             400,
		"MATCH (n:V) WHERE n.q > 0 RETURN n.q ORDER BY n.q SKIP 2 LIMIT 0":      400,
		"MATCH (n:V) WHERE n.g = 1 RETURN n.q ORDER BY n.q LIMIT 0":             200,
		"MATCH (n:V)-[:S]->(m:Z) WHERE m.v > 0 RETURN m.v ORDER BY m.v LIMIT 0": 800,
		"MATCH (n:V) WHERE n.q > 0 WITH n ORDER BY n.q LIMIT 0 RETURN n.q":      400,
		"OPTIONAL MATCH (n:P) RETURN n.q ORDER BY n.q LIMIT 0":                  40,
	} {
		reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), statement, nil)
		require.NoError(t, err, statement)
		require.Empty(t, result.Rows, statement)
		require.LessOrEqual(t, reads.scanned()+reads.sought(), most, statement)
	}
}

// A count that is answered without its rows gives its one row only where the window lets it
// through, and it is not made to read them by a window that does.
func TestCountShortCutKeepsTheWindow(t *testing.T) {
	exec := windowRouteStore(t)
	parameters := map[string]interface{}{"zero": int64(0), "one": int64(1)}
	for _, test := range []struct {
		statement string
		count     int64
		counter   bool // answered from the store's counters
	}{
		{"MATCH ()-[r:S]->() RETURN count(r) AS c", 440, true}, {"MATCH ()-[r:S]->() RETURN count(*) AS c", 440, true}, {"MATCH (:V)-[r:S]->() RETURN count(*) AS c", 400, false}, {"MATCH (n:V) RETURN count(*) AS c", 400, true}, {"MATCH (n:V) RETURN count(n) AS c", 400, true},
		{"MATCH (n:V) WHERE n.q > 2 RETURN count(n) AS c", 398, false}, {"MATCH (n:V) WHERE n.h = 1 RETURN count(n.q) AS c", 200, false}, {"MATCH (n:F) RETURN count(n.q) AS c", 8, false},
	} {
		for window, kept := range map[string]bool{
			"": true, "LIMIT 1": true, "LIMIT $one": true, "SKIP 0": true, "SKIP $zero LIMIT 7": true, "ORDER BY c LIMIT 1": true, "LIMIT 1 + toInteger(rand())": true,
			"LIMIT 0": false, "LIMIT $zero": false, "SKIP 1": false, "SKIP $one": false, "SKIP 1 LIMIT 1": false, "ORDER BY c SKIP 1": false, "LIMIT toInteger(rand())": false,
		} {
			statement := test.statement + " " + window
			rows := [][]interface{}{}
			if kept {
				rows = append(rows, []interface{}{test.count})
			}
			reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
			result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), statement, parameters)
			require.NoError(t, err, statement)
			require.Equal(t, rows, result.Rows, statement)
			require.Equal(t, []string{"c"}, result.Columns, statement)
			if test.counter && kept && !strings.Contains(window, "rand") {
				require.Zero(t, reads.scanned()+reads.sought(), "%s is answered from a counter", statement)
			}
			nested, err := exec.Execute(t.Context(), "RETURN COUNT { "+statement+" } AS n", parameters)
			require.NoError(t, err, statement)
			require.Equal(t, [][]interface{}{{int64(len(rows))}}, nested.Rows, "in COUNT: %s", statement)
		}
		_, err := exec.Execute(t.Context(), test.statement+" LIMIT -1", nil)
		require.Error(t, err, test.statement)
	}
}

// A window with LIMIT 0 takes nothing from the clauses before its own. An aggregate there
// gets its rows, and a write there stays.
func TestLimitZeroLeavesEarlierClausesAlone(t *testing.T) {
	exec := windowRouteStore(t)
	for _, statement := range []string{
		"UNWIND range(1, 5) AS i WITH 10 / count(*) AS c RETURN c LIMIT 0", "UNWIND $list AS i WITH 10 / count(i) AS c RETURN c LIMIT 0", "UNWIND range(1, 5) AS i WITH 10 / sum(i) AS c RETURN c SKIP 1 LIMIT 0",
		"MATCH (n:V) WITH 1000 / count(n) AS c RETURN c LIMIT 0", "OPTIONAL MATCH (n:V) WITH count(n) AS c WHERE 1000 / c > 0 RETURN c LIMIT 0", "MATCH (n:V) WITH n.g AS g, 1000 / count(n) AS c WITH 10 / c AS d RETURN d LIMIT 0",
		"MATCH (n:V) WITH n.q AS orderId RETURN orderId LIMIT 0", "MATCH (n:V) WITH n.q AS unlimited WHERE 'order' <> '' RETURN unlimited LIMIT 0",
		"CREATE (:Y {v: 1}) WITH 1 AS x MATCH (n:V) WITH count(n) AS c WHERE 1000 / c > 0 RETURN c LIMIT 0",
	} {
		result, err := exec.Execute(t.Context(), statement, map[string]interface{}{"list": []interface{}{int64(1), int64(2)}})
		require.NoError(t, err, statement)
		require.Empty(t, result.Rows, statement)
	}
	left, err := exec.Execute(t.Context(), "MATCH (y:Y) RETURN count(y) AS n", nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), left.Rows[0][0])
}

// RETURN * with a LIMIT of 0 has the columns that it has with its rows, on every route: the
// names stand for the variables of the statement and not for the rows that are left.
func TestReturnStarKeepsItsColumns(t *testing.T) {
	exec := windowRouteStore(t)
	for _, test := range []struct {
		statement string
		columns   []string
	}{
		{"CREATE (n:Y {x: 1}) RETURN * @LIMIT", []string{"n"}}, {"CREATE (n:Y {x: 1}) RETURN *, 10 / n.x AS v @LIMIT", []string{"n", "v"}}, {"CREATE (n:Y) SET n.x = 1 RETURN *, 10 / n.x AS v @LIMIT", []string{"n", "v"}}, {"CREATE (n:Y {x: 1})-[r:YS]->(m:Y) RETURN * @LIMIT", []string{"m", "n", "r"}},
		{"MERGE (n:Y {x: 1}) RETURN *, 10 / n.x AS v @LIMIT", []string{"n", "v"}}, {"UNWIND [1] AS x CREATE (n:Y {x: x}) RETURN *, 10 / n.x AS v @LIMIT", []string{"n", "x", "v"}}, {"UNWIND [1] AS x MERGE (n:Y {x: x}) RETURN * @LIMIT", []string{"n", "x"}},
		{"UNWIND [1] AS x RETURN * @LIMIT", []string{"x"}}, {"UNWIND [1] AS x RETURN *, 10 / x AS v @LIMIT", []string{"x", "v"}}, {"WITH 1 AS x, 2 AS a RETURN * @LIMIT", []string{"a", "x"}}, {"WITH [1] AS l UNWIND l AS x RETURN *, 10 / x AS v @LIMIT", []string{"l", "x", "v"}}, {"UNWIND [1] AS x WITH *, 10 / x AS v RETURN * @LIMIT", []string{"v", "x"}},
		{"MATCH (n:P) RETURN * @LIMIT", []string{"n"}}, {"MATCH (n:P) WHERE n.q > 0 RETURN *, n.q AS v @LIMIT", []string{"n", "v"}}, {"MATCH (n:V) WHERE n.q > 0 RETURN *, n.q AS v @LIMIT", []string{"n", "v"}}, {"MATCH (n:V) WHERE n.g IN [0] OR n.q IN [1] RETURN *, n.q AS v @LIMIT", []string{"n", "v"}},
		{"MATCH (n:V)-[r:S]->(m:Z) RETURN * @LIMIT", []string{"m", "n", "r"}}, {"MATCH p = (n:V)-[r:S]->(m:Z) WHERE m.v > 0 RETURN *, m.v AS v @LIMIT", []string{"m", "n", "p", "r", "v"}}, {"OPTIONAL MATCH (n:P) RETURN *, n.q AS v @LIMIT", []string{"n", "v"}}, {"MATCH (n:V) MATCH (z:Z {v: n.q}) RETURN * @LIMIT", []string{"n", "z"}},
		{"CALL { UNWIND [1] AS x RETURN x } RETURN *, 10 / x AS v @LIMIT", []string{"x", "v"}}, {"UNWIND [1] AS a CALL (a) { RETURN 10 / a AS b } RETURN * @LIMIT", []string{"a", "b"}}, {"CALL db.labels() YIELD label RETURN * @LIMIT", []string{"label"}}, {"MATCH (n:P) RETURN DISTINCT * @LIMIT", []string{"n"}}, {"MATCH (n:V) RETURN *, n.q AS v ORDER BY v @LIMIT", []string{"n", "v"}},
	} {
		for limit, rows := range map[string]int{"LIMIT 0": 0, "LIMIT 1": 1, "SKIP 5000 LIMIT 1": 0} {
			statement := strings.Replace(test.statement, "@LIMIT", limit, 1)
			t.Run(statement, func(t *testing.T) {
				result, err := exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
				require.Equal(t, test.columns, result.Columns)
				require.Len(t, result.Rows, rows)
			})
			_, err := exec.Execute(t.Context(), "MATCH (y:Y) DETACH DELETE y", nil)
			require.NoError(t, err)
		}
	}
}
