package cypher

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/stretchr/testify/require"
)

// notesHeld registers a function that notes in most what the account of its statement
// holds, if that is more, and returns its argument.
func notesHeld(t *testing.T, most *int64) (name string) {
	t.Helper()
	name = "testing.notes_held"
	builtInCypherFunctions[name] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, name) })
	cypherfn.Register(name, func(ctx context.Context, call cypherfn.Context, args []string) (interface{}, error) {
		if scope := memoryScopeFromContext(ctx); scope != nil {
			*most = max(*most, scope.tracker.held.Load())
		}
		return call.Eval(args[0])
	}, cypherfn.CanonicalReads, cypherfn.ArgumentInputImage)
	return name
}

// A statement that a procedure runs is one of its own, whatever procedure runs it: when
// it ends, the account of the statement around it holds what it held before, and what
// the outer statement does next does not pay for it.
func TestEveryStatementGivesItsSetUpsBack(t *testing.T) {
	// PROFILE counts each row's reads. The others are procedures that may write: their
	// caller records what it read, and so does all that runs in it.
	keepsNothing := map[string]bool{"a nested PROFILE": true, "apoc.cypher.doIt": true, "apoc.cypher.runMany": true,
		"apoc.periodic.iterate": true, "apoc.periodic.rock_n_roll": true, "apoc.periodic.commit": true}
	for name, call := range map[string]string{
		"apoc.cypher.run":           "CALL apoc.cypher.run($body, {}) YIELD value WITH value.n AS n",
		"apoc.cypher.doIt":          "CALL apoc.cypher.doIt($body, {}) YIELD value WITH value.n AS n",
		"apoc.cypher.doitall":       "CALL apoc.cypher.doitall($body, {}) YIELD value WITH value.n AS n",
		"apoc.cypher.runMany":       "CALL apoc.cypher.runMany($body + '; ' + $body, {}, {statistics: false}) YIELD result WITH max(result.n) AS n",
		"apoc.periodic.iterate":     "CALL apoc.periodic.iterate($body, $body, {batchSize: 1}) YIELD total, failedBatches WITH 5 * total - failedBatches AS n",
		"apoc.periodic.rock_n_roll": "CALL apoc.periodic.rock_n_roll($body, $body, {batchSize: 1}) YIELD total, failedBatches WITH 5 * total - failedBatches AS n",
		"apoc.periodic.commit":      "CALL apoc.periodic.commit($body, {}) YIELD failedBatches WITH 5 - failedBatches AS n",
		"apoc.export.json.query":    "CALL apoc.export.json.query($body, null, {stream: true}) YIELD data WITH CASE WHEN data CONTAINS '5' THEN 5 ELSE 0 END AS n",
		"db.temporal.asOf":          "CALL db.temporal.asOf($at, $body, {}) YIELD row WITH row.n AS n",
		"a stored procedure":        "CALL boundary.stored() YIELD n WITH n",
		"a nested Execute":          "CALL boundary.nested($body) YIELD n WITH n",
		"a nested PROFILE":          "CALL boundary.nested('PROFILE ' + $body) YIELD n WITH n",
		"a call in a call":          "CALL boundary.nested($around) YIELD n WITH n",
	} {
		t.Run(name, func(t *testing.T) {
			resetTransactionMemory(t)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
			e := preparationFixture(t, 10)
			t.Cleanup(ClearUserProcedures)
			most := int64(0)
			body := "UNWIND range(1, 5) AS i RETURN sum(COUNT { MATCH (f:Stock {id: 'c' + toString(i)}) MATCH (g:Stock {n: " + notesHeld(t, &most) + "(f.n)}) RETURN g }) AS n"
			_, err := e.Execute(t.Context(), "CREATE OR REPLACE PROCEDURE boundary.stored() MODE READ AS "+body, nil)
			require.NoError(t, err)
			integer := []ProcedureColumn{{Name: "n", Type: "INTEGER"}}
			require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "boundary.nested", Signature: "boundary.nested(query :: STRING) :: (n :: INTEGER)", Mode: ProcedureModeRead, MinArgs: 1, MaxArgs: 1, Returns: integer},
				func(ctx context.Context, e *StorageExecutor, _ string, args []interface{}) (*ExecuteResult, error) {
					return e.Execute(ctx, args[0].(string), nil)
				}))
			var held []int64
			require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "boundary.held", Signature: "boundary.held(k :: INTEGER) :: (n :: INTEGER)", Mode: ProcedureModeRead, MinArgs: 1, MaxArgs: 1, Returns: integer},
				func(ctx context.Context, _ *StorageExecutor, _ string, args []interface{}) (*ExecuteResult, error) {
					held = append(held, memoryScopeFromContext(ctx).tracker.held.Load())
					return &ExecuteResult{Columns: []string{"n"}, Rows: [][]interface{}{{args[0]}}}, nil
				}))
			result, err := e.Execute(t.Context(), "CALL boundary.held(0) YIELD n AS start "+call+" CALL boundary.held(n) YIELD n AS last RETURN last",
				map[string]interface{}{"body": body, "at": time.Now().UTC(), "around": "CALL apoc.cypher.run(\"" + body + "\", {}) YIELD value RETURN value.n AS n"})
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(5)}}, result.Rows)
			want := int64(pipelineRunBytes)
			if keepsNothing[name] {
				want = 0
			}
			require.Equal(t, want, most, "the statement keeps its body while it runs")
			require.Equal(t, []int64{0, 0}, held, "and gives it back when it ends")
			requirePoolsEmpty(t, "preparation")
		})
	}
}

// Who runs a statement's text, and as what. Code that runs a text of the user's, an
// argument or a stored body, runs a statement of its own: executeUserStatement and the
// public Execute give it plans of its own and end them. executeInternal runs a part of the
// statement that is running, which shares its plans. A new caller belongs to one of the
// two, and in the first case also to TestEveryStatementGivesItsSetUpsBack.
func TestWhoRunsAStatement(t *testing.T) {
	want := map[string][]string{
		"executeUserStatement": {
			"callApocCypherRun", "callApocCypherRunMany", "callApocPeriodicCommit", "callApocPeriodicIterate",
			"callHistoricalQuery", "compilePersistedProcedure", "readExportSource",
		},
		"executeInternal": {
			"evaluateParamMapExpression",                  // the value of a parameter
			"executeCallTail", "executeCallTailSingleRow", // the clauses after a CALL
			"executeFragmentQuery",         // a part of the statement for one database of a composite
			"executeInternal",              // the same text on the executor of its database
			"executeOnDatabase",            // the part after a USE
			"executeUnion",                 // a branch
			"executeUserStatement",         // within the plans it has just made
			"resolveCorrelatedImportValue", // the clauses before a subquery
			"runCorrelatedSubquery",        // the body of an EXISTS, COUNT or COLLECT
			"seedNodesFromOuterMatch",
		},
		"withPipelineClausePlans":  {"compileRetainedWhere", "withStatementClausePlans", "executeUserStatement"},
		"withStatementClausePlans": {"execute"},
		"endPipelineClausePlans":   {"execute", "executeUserStatement"},
		"outsideStatementPlans":    {"execute"},
	}
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	got := map[string][]string{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		require.NoError(t, err)
		parsed, err := parser.ParseFile(token.NewFileSet(), file, source, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, declaration := range parsed.Decls {
			caller := "a variable of " + file
			if function, ok := declaration.(*ast.FuncDecl); ok {
				caller = function.Name.Name
			}
			ast.Inspect(declaration, func(node ast.Node) bool {
				// A use without a call hands the function on, and is a way too.
				name, ok := node.(*ast.Ident)
				if !ok {
					return true
				}
				if _, watched := want[name.Name]; watched && !slices.Contains(got[name.Name], caller) {
					got[name.Name] = append(got[name.Name], caller)
				}
				return true
			})
		}
	}
	for name := range want {
		// The declaration names itself; executeInternal also calls itself.
		callers := slices.DeleteFunc(got[name], func(caller string) bool { return caller == name && name != "executeInternal" })
		require.ElementsMatch(t, want[name], callers, name)
	}
}

// A function may be registered anew while a statement runs. The next row of a body is
// read for the one that is registered then: if that one reads more of the row than the
// one before, it finds it, in whatever part of the body its call stands.
func TestReplacedFunctionFindsItsRow(t *testing.T) {
	const name = "testing.replaced"
	builtInCypherFunctions[name] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, name) })
	graph := newScalarNodeDemandGraph(t, true)
	graph.run(t, "MATCH (n:EIBig) CREATE (n)-[:HAS]->(:Small {k: 1})")
	// The first one says that it reads its arguments only, and does look at n, to show
	// what of it is there. Its first call replaces it by one that may.
	size := readVisibleBindingFunction(1)
	begin := func() {
		cypherfn.Register(name, func(ctx context.Context, call cypherfn.Context, args []string) (interface{}, error) {
			cypherfn.Register(name, size, cypherfn.CanonicalReads, cypherfn.FullInputImage)
			return size(ctx, call, args)
		}, cypherfn.CanonicalReads, cypherfn.ArgumentInputImage)
	}
	for part, body := range map[string]string{
		"RETURN":            "MATCH (n:EIBig) RETURN testing.replaced(i) AS v",
		"WITH":              "MATCH (n:EIBig) WITH n, testing.replaced(i) AS v RETURN v",
		"WHERE":             "MATCH (n:EIBig) WHERE testing.replaced(i) >= i - 9 RETURN testing.replaced(i) AS v",
		"after an UNWIND":   "UNWIND [i] AS x MATCH (n:EIBig) RETURN testing.replaced(x) AS v",
		"a traversal":       "MATCH (n:EIBig)-[:HAS]->(s:Small) RETURN testing.replaced(s.k + i) AS v",
		"a traversal to it": "MATCH (s:Small)<-[:HAS]-(n:EIBig) RETURN testing.replaced(s.k + i) AS v",
		"a CALL":            "CALL (i) { MATCH (n:EIBig) RETURN testing.replaced(i) AS v } RETURN v",
		"a COLLECT":         "WITH i AS j RETURN head(COLLECT { MATCH (n:EIBig) RETURN testing.replaced(j) AS w }) AS v",
		"an OPTIONAL MATCH": "MATCH (s:Small) OPTIONAL MATCH (n:EIBig) RETURN testing.replaced(s.k + i) AS v",
		"a second MATCH":    "MATCH (s:Small) MATCH (n:EIBig) RETURN testing.replaced(s.k + i) AS v",
		"a UNION":           "MATCH (n:EIBig) RETURN testing.replaced(i) AS v UNION MATCH (n:EIBig) RETURN testing.replaced(i + 1) AS v",
		"an ORDER BY":       "MATCH (n:EIBig) RETURN testing.replaced(i) AS v ORDER BY v LIMIT 1",
		"an aggregation":    "MATCH (n:EIBig) RETURN max(testing.replaced(i)) AS v",
	} {
		for form, statement := range map[string]string{
			"COLLECT": "UNWIND range(1, 4) AS i RETURN COLLECT { " + body + " } AS l",
			"CALL":    "UNWIND range(1, 4) AS i CALL (i) { " + body + " } WITH i, collect(v) AS l ORDER BY i RETURN l",
		} {
			t.Run(part+" in "+form, func(t *testing.T) {
				begin()
				rows := graph.run(t, statement).Rows
				require.Len(t, rows, 4)
				if part == "RETURN" {
					require.Equal(t, []interface{}{int64(0)}, rows[0][0], "a call that reads its arguments has no property of n")
				}
				for row := 1; row < 4; row++ {
					require.Equal(t, []interface{}{int64(scalarNodeUnusedBytes)}, rows[row][0], "row %d", row+1)
				}
			})
		}
	}
}

// What an execution keeps goes with the declarations that it was read under, and only
// with a change of them: every new executor registers the stored procedures of its
// database again as they are.
func TestPlansGoWithTheirDeclarations(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	e := preparationFixture(t, 10)
	tracker := newTestMemoryTracker("preparation")
	t.Cleanup(tracker.end)
	ctx := context.WithValue(keptRunStatement(t), memoryScopeKey{}, &tracker.root)
	t.Cleanup(ClearUserProcedures)
	procedure := func(kind string) {
		t.Helper()
		require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "boundary.declared", Signature: "boundary.declared() :: (n :: " + kind + ")", Mode: ProcedureModeRead, Returns: []ProcedureColumn{{Name: "n", Type: kind}}},
			func(context.Context, *StorageExecutor, string, []interface{}) (*ExecuteResult, error) {
				return &ExecuteResult{Columns: []string{"n"}}, nil
			}))
	}
	procedure("INTEGER")
	body := "MATCH (f:Stock {id: k}) RETURN f.n AS n"
	row := func() *pipelineClausePlans {
		t.Helper()
		require.Equal(t, []interface{}{int64(1)}, bodyValue(t, e, ctx, body, map[string]interface{}{"k": "c1"}))
		require.Len(t, pipelineRunsFor(ctx, body).free, 1)
		require.Equal(t, int64(pipelineRunBytes), tracker.held.Load())
		return pipelineClausePlansOf(ctx)
	}
	plans := row()
	for _, step := range []struct {
		name    string
		change  func()
		renewed bool
	}{
		{"nothing", func() {}, false},
		{"the same procedure again", func() { procedure("INTEGER") }, false},
		{"another declaration of it", func() { procedure("STRING") }, true},
		{"no procedure", ClearUserProcedures, true},
		{"still none", ClearUserProcedures, false},
		{"a new one", func() { procedure("STRING") }, true},
		{"a function", func() { notesHeld(t, new(int64)) }, true},
	} {
		step.change()
		next := row()
		require.Equal(t, step.renewed, next != plans, step.name)
		plans = next
	}
	endPipelineClausePlans(ctx)
	require.Zero(t, tracker.held.Load())
	procedure("INTEGER")
	require.Nil(t, pipelineClausePlansOf(ctx), "an execution that has ended gets no new ones")
}

// Who declares a procedure, changes the lists of that
// declaration and declares it again has changed it, and what the registry lists can be
// changed without changing what it holds.
func TestDeclarationIsTheRegistrysOwn(t *testing.T) {
	t.Cleanup(ClearUserProcedures)
	handler := func(context.Context, *StorageExecutor, string, []interface{}) (*ExecuteResult, error) {
		return &ExecuteResult{Columns: []string{"v"}}, nil
	}
	spec := ProcedureSpec{Name: "boundary.own", Mode: ProcedureModeRead, MaxArgs: 1, Params: []ProcedureParam{{Name: "p", Type: "INTEGER"}}, Returns: []ProcedureColumn{{Name: "v", Type: "INTEGER"}},
		ResultCache: ProcedureResultCache{CypherInputs: []ProcedureCypherInput{{Argument: 0}}}}
	declare := func() uint64 {
		require.NoError(t, RegisterUserProcedure(spec, handler))
		return globalProcedureRegistry.declarations.Load()
	}
	before := declare()
	require.Equal(t, before, declare(), "the same again")
	for name, change := range map[string]func(){
		"a column":    func() { spec.Returns[0].Type = "STRING" },
		"a parameter": func() { spec.Params[0].Type = "STRING" },
		"an input":    func() { spec.ResultCache.CypherInputs[0].Argument++ },
	} {
		change()
		after := declare()
		require.Greater(t, after, before, name)
		before = after
	}
	for _, listed := range ListRegisteredProcedures() {
		if listed.Name == spec.Name {
			listed.Returns[0].Type, listed.Params[0].Type, listed.ResultCache.CypherInputs[0].Argument = "FLOAT", "FLOAT", 99
		}
	}
	held, _ := globalProcedureRegistry.Get(spec.Name)
	require.Equal(t, spec.Returns, held.Spec.Returns)
	require.Equal(t, spec.Params, held.Spec.Params)
	require.Equal(t, before, declare())
}

// A nested execution marks what the statement uses and gives back what it took since,
// while elsewhere set-ups are charged, let go, and have to go: it neither gives back
// what it did not take nor leaves anything.
func TestMarkDoesNotCountWhatIsHeld(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	const bytes = pipelineRunBytes
	for name, other := range map[string]func(tracker *transactionMemoryTracker){
		"charged and let go": func(tracker *transactionMemoryTracker) {
			var held heldMemory
			for range 50 {
				if held.hold(&tracker.root, &pipelineRuns{memory: &held}, bytes) {
					held.letGo(bytes)
				}
			}
			held.end()
		},
		"had to go": func(tracker *transactionMemoryTracker) {
			for range 10 {
				var held heldMemory
				for range 4 {
					held.hold(&tracker.root, &pipelineRuns{memory: &held}, bytes)
				}
				tracker.letHeldGo()
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			for range 200 {
				tracker := newTestMemoryTracker("mark")
				scope := &tracker.root
				require.NoError(t, scope.grow(100))
				var wait sync.WaitGroup
				for range 2 {
					wait.Add(1)
					go func() {
						defer wait.Done()
						other(tracker)
					}()
				}
				for range 100 {
					mark := scope.mark()
					require.Equal(t, int64(100), mark)
					require.NoError(t, scope.grow(48))
					inner := scope.mark()
					require.NoError(t, scope.grow(1000))
					scope.releaseSince(inner)
					require.Equal(t, int64(148), scope.mark())
					scope.releaseSince(mark)
				}
				wait.Wait()
				require.Equal(t, int64(100), scope.mark())
				require.Zero(t, tracker.held.Load())
				tracker.end()
				requirePoolsEmpty(t, "mark")
			}
		})
	}
}
