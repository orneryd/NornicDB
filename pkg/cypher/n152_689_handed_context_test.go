package cypher

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/apoc/registry"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
)

// contextKeeper is code outside the query engine that keeps every context it gets and
// goes on asking for its state and its deadline.
type contextKeeper struct {
	mu    sync.Mutex
	kept  []context.Context
	stop  chan struct{}
	asked atomic.Int64
	wait  sync.WaitGroup
}

func newContextKeeper(t *testing.T) *contextKeeper {
	t.Helper()
	k := &contextKeeper{stop: make(chan struct{})}
	t.Cleanup(func() { close(k.stop); k.wait.Wait() })
	k.wait.Add(1)
	go func() {
		defer k.wait.Done()
		type foreignKey struct{}
		for {
			select {
			case <-k.stop:
				return
			default:
			}
			k.mu.Lock()
			kept := k.kept[max(len(k.kept)-8, 0):]
			k.mu.Unlock()
			for _, ctx := range kept {
				_, _ = ctx.Deadline()
				_, _, _ = ctx.Err(), ctx.Done(), ctx.Value(foreignKey{})
				k.asked.Add(1)
			}
			runtime.Gosched()
		}
	}()
	return k
}

func (k *contextKeeper) keep(ctx context.Context) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.kept = append(k.kept, ctx)
}

// What code outside may still hold is not used for another row: a function of a
// plugin, a registered function and a procedure keep the context of a row and go on
// reading it. Each finds its own row there, whatever ran since.
func TestAHandedOutContextStaysWithItsRow(t *testing.T) {
	e := preparationFixture(t, 40)
	var keeper *contextKeeper
	plugin, err := registry.Compile(func(ctx context.Context, n int64) int64 { keeper.keep(ctx); return n }, registry.OpaqueReads)
	require.NoError(t, err)
	previous := PluginFunctionLookup
	t.Cleanup(func() { PluginFunctionLookup = previous })
	PluginFunctionLookup = func(name string) (*PluginFunctionHandler, bool) { return plugin, name == "handed.plugin" }
	const registered = "testing.handed"
	builtInCypherFunctions[registered] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, registered) })
	cypherfn.Register(registered, func(ctx context.Context, call cypherfn.Context, args []string) (interface{}, error) {
		keeper.keep(ctx)
		return call.Eval(args[0])
	}, cypherfn.OpaqueReads, cypherfn.FullInputImage)
	t.Cleanup(ClearUserProcedures)
	require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "handed.procedure", Signature: "handed.procedure(n :: INTEGER) :: (v :: INTEGER)", Mode: ProcedureModeRead,
		MinArgs: 1, MaxArgs: 1, Returns: []ProcedureColumn{{Name: "v", Type: "INTEGER"}}}, func(ctx context.Context, _ *StorageExecutor, _ string, args []interface{}) (*ExecuteResult, error) {
		keeper.keep(ctx)
		return &ExecuteResult{Columns: []string{"v"}, Rows: [][]interface{}{{args[0]}}}, nil
	}))
	for name, body := range map[string]string{
		"plugin":                  "MATCH (c:Stock {n: x}) WITH c, x RETURN handed.plugin(x) AS v",
		"registered":              "MATCH (c:Stock {n: x}) WITH c, x RETURN " + registered + "(x) AS v",
		"procedure":               "CALL handed.procedure(x) YIELD v RETURN v",
		"plugin in a condition":   "MATCH (c:Stock {n: x}) WHERE handed.plugin(x) = c.n WITH x RETURN x AS v",
		"plugin two bodies down":  "MATCH (c:Stock {n: x}) WITH c, x WHERE COUNT { MATCH (d:Stock) WHERE d.n = c.n WITH d, x RETURN handed.plugin(x) AS w } = 1 RETURN x AS v",
		"plugin after an UNWIND":  "UNWIND [x] AS y MATCH (c:Stock {n: y}) WITH c, x RETURN handed.plugin(x) AS v",
		"plugin for some of them": "MATCH (c:Stock {n: x}) WITH c, x RETURN CASE WHEN x % 3 = 0 THEN handed.plugin(x) ELSE x END AS v",
	} {
		for form, statement := range map[string]string{
			"COUNT":   "UNWIND range(0, 39) AS x RETURN sum(COUNT { " + body + " }) AS n",
			"COLLECT": "UNWIND range(0, 39) AS x WITH x WHERE COLLECT { " + body + " } = [x] RETURN count(x) AS n",
			"CALL":    "UNWIND range(0, 39) AS x CALL (x) { " + body + " } WITH x, v WHERE x = v RETURN count(x) AS n",
		} {
			t.Run(name+" "+form, func(t *testing.T) {
				keeper = newContextKeeper(t)
				result, err := e.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				require.Equal(t, [][]interface{}{{int64(40)}}, result.Rows, statement)
				keeper.mu.Lock()
				kept := append([]context.Context(nil), keeper.kept...)
				keeper.mu.Unlock()
				want := 40
				if name == "plugin for some of them" {
					want = 14
				}
				require.GreaterOrEqual(t, len(kept), want, statement)
				rows := make(map[string]bool, len(kept))
				for _, ctx := range kept {
					if x, bound := valueBindingsFromContext(ctx)["x"]; bound {
						rows[fmt.Sprint(x)] = true
					}
				}
				if len(rows) != 0 { // the place has the row in its context
					require.Len(t, rows, want, "each context has its own row: %s", statement)
				}
			})
		}
	}
}

// The part of the statement answers whoever asks a kept context after its row: for its
// end, its deadline and a value that is none of this package.
func TestKeptContextAnswersForItsStatement(t *testing.T) {
	type foreignKey struct{}
	statement, cancel := context.WithCancel(context.WithValue(t.Context(), foreignKey{}, "statement"))
	first := withValueBindings(&operandContext{Context: statement}, map[string]interface{}{"x": 1})
	var runs *pipelineRuns
	run := runs.newRun(nil, first, true)
	require.Equal(t, map[string]interface{}{"x": 1}, valueBindingsFromContext(run.ctx))
	recordExpressionFailure(run.ctx, errUnsupportedPluginSignature)
	require.Error(t, getExpressionFailure(first), "an error reaches the operand of the row")
	run.root.row = run.base
	require.Nil(t, valueBindingsFromContext(run.ctx))
	require.Equal(t, "statement", run.ctx.Value(foreignKey{}))
	require.NoError(t, run.ctx.Err())
	cancel()
	require.ErrorIs(t, run.ctx.Err(), context.Canceled)
	<-run.ctx.Done()
}
