package cypher

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
)

// Keeping a body never makes a statement go over a memory limit, of its transaction, the
// database or the server: many rows need one set-up, and where a limit is small none is
// kept.
func TestKeptRunsFitIntoTheMemoryLimit(t *testing.T) {
	resetTransactionMemory(t)
	e := newTransactionMemoryExecutor(t)
	_, err := e.Execute(t.Context(), "CREATE (:Stock {n: 1})", nil)
	require.NoError(t, err)
	calls := "WITH 1 AS i "
	for call := range 8 {
		calls += fmt.Sprintf("CALL (i) { RETURN i + %d AS v%d } ", call, call)
	}
	for _, limited := range []struct {
		limit     int64
		statement string
		want      int64
	}{
		{1 << 20, "UNWIND range(1, 512) AS i RETURN count(COUNT { WITH i AS v RETURN v } > 0 OR i = 0) AS n", 512},
		{1 << 20, "UNWIND range(1, 512) AS i RETURN count(EXISTS { MATCH (c:Stock) WHERE c.n = i RETURN c.n } OR i = 0) AS n", 512},
		{7000, calls + "RETURN v7", 8}, {16000, calls + "RETURN v7", 8}, {32000, calls + "RETURN v7", 8},
	} {
		for owner, configure := range limitsOf(limited.limit) {
			t.Run(fmt.Sprintf("%s %d", owner, limited.limit), func(t *testing.T) {
				configure()
				result, err := e.Execute(t.Context(), limited.statement, nil)
				require.NoError(t, err, limited.statement)
				require.Equal(t, [][]interface{}{{limited.want}}, result.Rows, limited.statement)
				requirePoolsEmpty(t, "nornic")
			})
		}
	}
}

// limitsOf are the three ways to give a statement limit bytes.
func limitsOf(limit int64) map[string]func() {
	return map[string]func(){
		"transaction": func() { ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: limit}) },
		"database":    func() { ConfigureTransactionMemory(0, TransactionMemoryLimits{DatabaseTotalMax: limit}) },
		"server":      func() { ConfigureTransactionMemory(limit, TransactionMemoryLimits{}) },
	}
}

// Something that a statement can do without is refused where a limit is half used. When
// the statement needs the room itself, what it holds goes, and the limit is a limit.
func TestHeldMemoryGoesWhenTheStatementNeedsTheRoom(t *testing.T) {
	for owner, configure := range limitsOf(20000) {
		t.Run(owner, func(t *testing.T) {
			resetTransactionMemory(t)
			configure()
			tracker := newTestMemoryTracker("held")
			t.Cleanup(tracker.end)
			scope := &tracker.root
			var outer, inner heldMemory // of two executions, one in the other
			runs, more := &pipelineRuns{memory: &outer}, &pipelineRuns{memory: &inner}
			require.NoError(t, scope.grow(1000))
			require.True(t, outer.hold(scope, runs, 4096))
			require.True(t, inner.hold(scope, more, 4096))
			require.False(t, inner.hold(scope, more, 4096), "more than half would be used")
			require.Equal(t, int64(1000+2*4096), tracker.total(), "a refusal takes nothing")
			require.NoError(t, tracker.err())

			require.NoError(t, scope.grow(10000), "19,192 bytes fit with what is held")
			require.Equal(t, int64(2*4096), tracker.held.Load())
			require.NoError(t, scope.grow(8000), "19,000 fit without")
			require.Zero(t, tracker.held.Load())
			require.Equal(t, int64(19000), tracker.used.Load())
			require.True(t, runs.closed && more.closed)

			outer.letGo(4096) // a set-up that was in use goes after its row
			scope.give(18000)
			var later heldMemory // of an execution that begins now
			require.False(t, outer.hold(scope, runs, 1), "nothing is held again")
			require.False(t, later.hold(scope, &pipelineRuns{memory: &later}, 1), "nor by another execution of the statement")
			require.Equal(t, int64(1000), tracker.used.Load())
			require.NoError(t, scope.grow(19000))
			require.Error(t, scope.grow(1), "the limit is a limit")
			tracker.end()
			requirePoolsEmpty(t, "held")
		})
	}
}

// Whoever reaches the limit while another lets go waits for the room.
func TestHeldMemoryGoesForAllWhoNeedTheRoom(t *testing.T) {
	for owner, configure := range limitsOf(20000) {
		t.Run(owner, func(t *testing.T) {
			for range 50 {
				resetTransactionMemory(t)
				configure()
				tracker := newTestMemoryTracker("held")
				var held [2]heldMemory
				for index := range held {
					require.True(t, held[index].hold(&tracker.root, &pipelineRuns{memory: &held[index]}, 4096))
				}
				var wait sync.WaitGroup
				for range 20 {
					wait.Add(1)
					go func() {
						defer wait.Done()
						_ = tracker.root.grow(1000)
					}()
				}
				wait.Wait()
				require.NoError(t, tracker.err())
				require.Equal(t, int64(20000), tracker.used.Load())
				tracker.end()
				requirePoolsEmpty(t, "held")
			}
		})
	}
}

// A charge is given back once: by the one who let go of the thing, by the end of the
// plans, or by the end of the account, whichever comes first.
func TestHeldMemoryIsGivenBackOnce(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	tracker := newTestMemoryTracker("held")
	t.Cleanup(tracker.end)
	scope := &tracker.root
	require.NoError(t, scope.grow(100))
	var plans heldMemory
	runs := &pipelineRuns{memory: &plans}
	require.True(t, plans.hold(scope, runs, 4096))
	require.True(t, plans.hold(scope, runs, 4096)) // in use, or lost by an operator that failed
	plans.letGo(4096)
	require.Equal(t, int64(4196), tracker.total())
	plans.end()
	require.Equal(t, int64(100), tracker.used.Load())
	require.Zero(t, tracker.held.Load())
	plans.letGo(4096)
	plans.end()
	require.Equal(t, int64(100), tracker.used.Load())
	require.False(t, plans.hold(scope, runs, 4096), "nothing is kept for an execution that has ended")
	for name, end := range map[string]func(){
		"the transaction ends":        tracker.end,
		"the statement's writes stay": func() { require.NoError(t, tracker.settleStaged(500)) },
	} {
		var late heldMemory
		require.True(t, late.hold(scope, &pipelineRuns{memory: &late}, 4096))
		end()
		used := tracker.used.Load()
		require.False(t, late.hold(scope, &pipelineRuns{memory: &late}, 4096), name)
		late.letGo(4096)
		late.end()
		require.Equal(t, used, tracker.used.Load(), name)
		require.Zero(t, tracker.held.Load(), name)
	}
}

// needsRoom registers a function of our own that takes what is left of limit but for
// 3,000 bytes, as a statement does that collects rows, and returns its argument.
func needsRoom(t *testing.T, limit *int64) (name string) {
	t.Helper()
	name = "testing.needs_room"
	builtInCypherFunctions[name] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, name) })
	cypherfn.Register(name, func(ctx context.Context, call cypherfn.Context, args []string) (interface{}, error) {
		if scope := memoryScopeFromContext(ctx); scope != nil && *limit > 0 {
			if err := scope.grow(*limit - scope.mark() - 3000); err != nil {
				return nil, err
			}
		}
		return call.Eval(args[0])
	}, cypherfn.CanonicalReads, cypherfn.ArgumentInputImage)
	return name
}

// The statement needs the room while a row uses a set-up: the row ends as it would
// have, its set-up goes, and no later row keeps one, however much room there is again.
func TestStatementNeedsTheRoomOfASetUpInUse(t *testing.T) {
	const limit = 60000
	for owner, configure := range limitsOf(limit) {
		t.Run(owner, func(t *testing.T) {
			resetTransactionMemory(t)
			e := preparationFixture(t, 10)
			configure()
			tracker := newTestMemoryTracker("preparation")
			t.Cleanup(tracker.end)
			scope := &tracker.root
			ctx := context.WithValue(keptRunStatement(t), memoryScopeKey{}, scope)
			need := int64(0)
			body := "MATCH (f:Stock {id: k}) WITH f RETURN " + needsRoom(t, &need) + "(f.n) AS n"
			row := func(index int) {
				t.Helper()
				require.Equal(t, []interface{}{int64(index)}, bodyValue(t, e, ctx, body, map[string]interface{}{"k": fmt.Sprintf("c%d", index)}))
			}
			mark := scope.mark()
			row(1)
			require.Equal(t, int64(pipelineRunBytes), tracker.held.Load())
			runs := pipelineRunsFor(ctx, body)
			require.Len(t, runs.free, 1)
			need = limit
			row(2)
			require.NoError(t, tracker.err())
			require.Zero(t, tracker.held.Load())
			require.Empty(t, runs.free, "the set-up in use went after its row")
			need = 0
			scope.releaseSince(mark)
			for index := range 10 {
				row(index)
				require.Zero(t, tracker.held.Load())
				require.Empty(t, runs.free, "nothing is kept again")
			}
			endPipelineClausePlans(ctx)
			scope.releaseSince(mark)
			require.Equal(t, mark, tracker.used.Load())
			tracker.end()
			requirePoolsEmpty(t, "preparation")
		})
	}
}

// Of two executions, one in the other, the inner one needs the room and the outer one
// keeps something. The procedure held.room, registered here, runs the inner statement
// with the context it got; that statement has variables of its own names, because it
// would otherwise meet those of the outer one.
func TestInnerExecutionNeedsTheRoomOfTheOuter(t *testing.T) {
	const limit = 60000
	for owner, configure := range limitsOf(limit) {
		t.Run(owner, func(t *testing.T) {
			resetTransactionMemory(t)
			e := preparationFixture(t, 10)
			configure()
			t.Cleanup(ClearUserProcedures)
			need, calls := int64(limit), 0
			inner := "UNWIND [1, 2] AS one CALL (one) { RETURN one AS two } WITH sum(two) AS s RETURN " + needsRoom(t, &need) + "(s) AS n"
			require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "held.room", Signature: "held.room(k :: INTEGER) :: (c :: INTEGER)", Mode: ProcedureModeRead, MinArgs: 1, MaxArgs: 1,
				Returns: []ProcedureColumn{{Name: "c", Type: "INTEGER"}}}, func(ctx context.Context, e *StorageExecutor, _ string, _ []interface{}) (*ExecuteResult, error) {
				tracker := memoryScopeFromContext(ctx).tracker
				if calls == 0 {
					require.Equal(t, int64(pipelineRunBytes), tracker.held.Load(), "the outer statement keeps the body of its CALL")
				} else {
					require.Zero(t, tracker.held.Load(), "nothing is kept again")
				}
				calls++
				result, err := e.Execute(ctx, inner, nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(3)}}, result.Rows)
				require.Zero(t, tracker.held.Load())
				return &ExecuteResult{Columns: []string{"c"}, Rows: [][]interface{}{{int64(1)}}}, nil
			}))
			result, err := e.Execute(t.Context(), "UNWIND range(1, 5) AS i CALL (i) { RETURN i AS k } WITH k CALL held.room(k) YIELD c CALL (k, c) { RETURN k + c AS v } RETURN sum(v) AS n", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(20)}}, result.Rows)
			require.Equal(t, 5, calls)
			requirePoolsEmpty(t, "preparation")
		})
	}
}

// A procedure runs statements of its own on the account of the statement around it.
// Whatever their end, none of their set-ups stays charged there; the answer of one row,
// which the procedure has now, does with 48 bytes, as it did before set-ups were kept.
func TestStatementsOfAProcedureGiveTheirChargesBack(t *testing.T) {
	const answerBytes = 48
	const body = "UNWIND range(1, 5) AS i RETURN sum(COUNT { MATCH (f:Stock {id: 'c' + toString(i)}) MATCH (g:Stock {n: f.n}) RETURN g }) AS n"
	for name, nested := range map[string]func(ctx context.Context, e *StorageExecutor, round int) error{
		"answer": func(ctx context.Context, e *StorageExecutor, _ int) error {
			_, err := e.Execute(ctx, body, nil)
			return err
		},
		"error": func(ctx context.Context, e *StorageExecutor, _ int) error {
			_, _ = e.Execute(ctx, "UNWIND [2, 1, 0] AS i RETURN COUNT { MATCH (f:Stock) MATCH (g:Stock {n: f.n}) WHERE g.n = 2 / i RETURN g } AS n", nil)
			return nil
		},
		"cancellation": func(ctx context.Context, e *StorageExecutor, round int) error {
			child, cancel := context.WithCancel(ctx)
			defer cancel()
			stopping := &stoppingContext{Context: child, cancel: cancel}
			stopping.left.Store(int64(20 * (round + 1)))
			_, _ = e.Execute(stopping, body, nil)
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			resetTransactionMemory(t)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
			e := preparationFixture(t, 10)
			t.Cleanup(ClearUserProcedures)
			rounds := 0
			require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "held.nested", Signature: "held.nested() :: (c :: INTEGER)", Mode: ProcedureModeRead,
				Returns: []ProcedureColumn{{Name: "c", Type: "INTEGER"}}}, func(ctx context.Context, e *StorageExecutor, _ string, _ []interface{}) (*ExecuteResult, error) {
				scope := memoryScopeFromContext(ctx)
				require.NotNil(t, scope)
				held, used, holders := scope.tracker.held.Load(), scope.tracker.used.Load(), len(scope.tracker.holders)
				for round := range 30 {
					if err := nested(ctx, e, round); err != nil {
						return nil, err
					}
					require.Equal(t, held, scope.tracker.held.Load(), "round %d", round)
					require.Len(t, scope.tracker.holders, holders, "round %d: the ended execution is forgotten", round)
					require.LessOrEqual(t, scope.tracker.used.Load(), used+int64(round+1)*answerBytes, "round %d", round)
					rounds++
				}
				return &ExecuteResult{Columns: []string{"c"}, Rows: [][]interface{}{{int64(1)}}}, nil
			}))
			_, err := e.Execute(t.Context(), "CALL held.nested() YIELD c RETURN c", nil)
			if name == "answer" {
				require.NoError(t, err)
			}
			require.Equal(t, 30, rounds)
			requirePoolsEmpty(t, "preparation")
		})
	}
}
