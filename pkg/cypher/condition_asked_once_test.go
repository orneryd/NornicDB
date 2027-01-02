package cypher

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/apoc/registry"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A way of reading may end early, compare itself with another one or refuse a start node
// before its relationships are read. Whatever it does, a condition is asked once for each
// row and for nothing else, unless nobody can tell: its value cannot change, and a failure
// for something that is no row is not reported.

// askedWays are statements that read in every way a MATCH has here. @C is a condition on n,
// the start node, or m, the end; @END is a window. Every number i is one node's alone.
var askedWays = []struct {
	name, statement string
	end             bool // there is an m
	rows            int  // how many rows one node is part of
}{
	{name: "label", statement: "MATCH (n:L) WHERE @C RETURN n.i AS i @END"},
	{name: "no label", statement: "MATCH (n) WHERE n.i > 0 AND n.l = 1 AND @C RETURN n.i AS i @END"},
	{name: "range over an index", statement: "MATCH (n:L) WHERE n.q > 0 AND @C RETURN n.i AS i @END"},
	{name: "one value of an index", statement: "MATCH (n:L) WHERE n.k = 3 AND @C RETURN n.i AS i @END"},
	{name: "two lists over an index", statement: "MATCH (n:L) WHERE (n.k IN [3] OR n.q IN [7]) AND @C RETURN n.i AS i @END"},
	{name: "order of an index", statement: "MATCH (n:L) WHERE n.q > 0 AND @C RETURN n.i AS i ORDER BY n.q @END"},
	{name: "order of an index, with nodes without a key", statement: "MATCH (n:L) WHERE n.l = 1 AND @C RETURN n.i AS i ORDER BY n.q @END"},
	{name: "order of an index, down", statement: "MATCH (n:L) WHERE n.q > 0 AND @C RETURN n.i AS i ORDER BY n.q DESC @END"},
	{name: "order beside another index", statement: "MATCH (n:L) WHERE n.q > 0 AND n.k = 3 AND @C RETURN n.i AS i ORDER BY n.q @END"},
	{name: "order beside another index, keys not null", statement: "MATCH (n:L) WHERE n.q IS NOT NULL AND n.k = 3 AND @C RETURN n.i AS i ORDER BY n.q @END"},
	{name: "for two rows", statement: "UNWIND [1, 2] AS u MATCH (n:L) WHERE n.k = 3 AND @C RETURN n.i AS i, u @END", rows: 2},
	{name: "OPTIONAL MATCH", statement: "OPTIONAL MATCH (n:L) WHERE n.k = 3 AND @C RETURN n.i AS i @END"},
	{name: "window of a WITH", statement: "MATCH (n:L) WHERE @C WITH n @END RETURN n.i AS i"},
	{name: "ordered window of a WITH", statement: "MATCH (n:L) WHERE n.q > 0 AND n.k = 3 AND @C WITH n ORDER BY n.q @END RETURN n.i AS i"},
	{name: "count", statement: "MATCH (n:L) WHERE n.k = 3 AND @C RETURN count(n) AS i @END"},
	{name: "count of a scan", statement: "MATCH (n:L) WHERE n.l = 1 AND @C RETURN count(n) AS i @END"},
	{name: "path from a label", statement: "MATCH (n:L)-[:R]->(m:T) WHERE @C RETURN n.i AS i @END", end: true},
	{name: "path with a condition on the start", statement: "MATCH (n:L)-[:R]->(m:T) WHERE n.l = 1 AND @C RETURN n.i AS i @END", end: true},
	{name: "path from an index", statement: "MATCH (n:L)-[:R]->(m:T) WHERE n.k = 3 AND @C RETURN n.i AS i @END", end: true},
	{name: "path to an index", statement: "MATCH (n:L)-[:R]->(m:T) WHERE m.k = 3 AND @C RETURN n.i AS i @END", end: true},
	{name: "path in the order of its start", statement: "MATCH (n:L)-[:R]->(m:T) WHERE n.q > 0 AND @C RETURN n.i AS i ORDER BY n.q @END", end: true},
	{name: "path in the order of its end", statement: "MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND @C RETURN n.i AS i ORDER BY m.q @END", end: true},
	{name: "path in the order of its start, a few ends", statement: "MATCH (n:L)-[:R]->(m:T) WHERE n.q > 0 AND m.k = 3 AND @C RETURN n.i AS i ORDER BY n.q @END", end: true},
	{name: "path in the order of its end, a few starts", statement: "MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND n.k = 3 AND @C RETURN n.i AS i ORDER BY m.q @END", end: true},
	{name: "path in the order of its end, a range of starts", statement: "MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND n.q > 42 AND n.q < 60 AND @C RETURN n.i AS i ORDER BY m.q @END", end: true},
	{name: "paths for two rows", statement: "UNWIND [1, 2] AS u MATCH (n:L)-[:R]->(m:T) WHERE n.k = 3 AND @C RETURN n.i AS i, u @END", end: true, rows: 2},
	{name: "OPTIONAL MATCH of a path", statement: "OPTIONAL MATCH (n:L)-[:R]->(m:T) WHERE n.k = 3 AND @C RETURN n.i AS i @END", end: true},
	{name: "path and the window of a WITH", statement: "MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND n.k = 3 AND @C WITH n, m ORDER BY m.q @END RETURN n.i AS i", end: true},
}

// askedStore has 320 pairs (:L)-[:R]->(:T) with q = 1 to 320 and k = q % 40, i = q for :L
// and 5000 + q for :T, one pair 500 without q, and nodes that are in no path: :L with i from
// 1001, :T with i from 7001.
func askedStore(t *testing.T) *StorageExecutor {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	fillAskedStore(t, exec)
	return exec
}

func fillAskedStore(t *testing.T, exec *StorageExecutor) {
	for _, statement := range []string{
		"UNWIND range(1, 320) AS i CREATE (:L {i: i, q: i, k: i % 40, l: 1})-[:R]->(:T {i: 5000 + i, q: i, k: i % 40})", "CREATE (:L {i: 500, k: 3, l: 1})-[:R]->(:T {i: 5500, k: 3})",
		"UNWIND range(1, 40) AS i CREATE (:L {i: 1000 + i, q: 0.5 + i, k: 3, l: 1}) CREATE (:T {i: 7000 + i, q: 0.5 + i, k: 3})",
		"CREATE INDEX FOR (n:L) ON (n.q)", "CREATE INDEX FOR (n:L) ON (n.k)", "CREATE INDEX FOR (n:T) ON (n.q)", "CREATE INDEX FOR (n:T) ON (n.k)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
}

var askedWindows = []string{"", "LIMIT 1", "LIMIT 3", "LIMIT 1000", "SKIP 1 LIMIT 3", "SKIP 2 LIMIT 1000"}

func askedStatement(way, condition, window string) string {
	return strings.NewReplacer("@C", condition, "@END", window).Replace(way)
}

// A function that this server does not know may answer differently each time. It counts.
func TestConditionIsAskedOnceForEachRow(t *testing.T) {
	exec := askedStore(t)
	var mu sync.Mutex
	asked := map[int64]int{}
	handler, err := registry.Compile(func(i int64) bool {
		mu.Lock()
		defer mu.Unlock()
		asked[i]++
		return true
	}, registry.OpaqueReads)
	require.NoError(t, err)
	before := PluginFunctionLookup
	t.Cleanup(func() { PluginFunctionLookup = before })
	PluginFunctionLookup = func(name string) (*PluginFunctionHandler, bool) {
		if name == "askedprobe.yes" {
			return handler, true
		}
		if before != nil {
			return before(name)
		}
		return nil, false
	}
	for _, way := range askedWays {
		for _, variable := range []string{"n", "m"} {
			if variable == "m" && !way.end {
				continue
			}
			t.Run(way.name+", on "+variable, func(t *testing.T) {
				for _, window := range askedWindows {
					statement := askedStatement(way.statement, "askedprobe.yes("+variable+".i)", window)
					plain, err := exec.Execute(t.Context(), askedStatement(way.statement, "true", window), nil)
					require.NoError(t, err, statement)
					clear(asked)
					result, err := exec.Execute(t.Context(), statement, nil)
					require.NoError(t, err, statement)
					require.Len(t, result.Rows, len(plain.Rows), statement)
					require.NotEmpty(t, asked, statement)
					once := func(statement string) {
						for i, times := range asked {
							require.LessOrEqual(t, times, max(way.rows, 1), "%s asks %d times for %d", statement, times, i)
							require.False(t, way.end && (i > 1000 && i < 5000 || i > 7000), "%s asks for %d, which is in no path", statement, i)
						}
					}
					once(statement)
					// A row that fails ends the statement; nobody starts over to ask again.
					clear(asked)
					statement = askedStatement(way.statement, "askedprobe.yes("+variable+".i) AND 100 / (n.i - 43) < 200", window)
					_, _ = exec.Execute(t.Context(), statement, nil)
					require.NotEmpty(t, asked, statement)
					once(statement)
				}
			})
		}
	}
}

// Of one candidate rand() < 0.5 lets half the runs through, neither a quarter (asked twice,
// both have to agree) nor three quarters (asked again after a no).
func TestRandomConditionIsDrawnOnce(t *testing.T) {
	exec := askedStore(t)
	const runs = 200
	for _, way := range askedWays {
		if strings.Contains(way.statement, "count(") {
			continue
		}
		t.Run(way.name, func(t *testing.T) {
			// Two rows ask for the one candidate twice, so half of all askings pass there too.
			times := max(way.rows, 1)
			statement, passed := askedStatement(way.statement, "n.i = 43 AND rand() < 0.5", fmt.Sprint("LIMIT ", times)), 0
			for range runs / times {
				result, err := exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				for _, row := range result.Rows {
					if row[0] != nil {
						passed++
					}
				}
			}
			require.InDelta(t, runs/2, passed, 35, "%s: %d of %d", statement, passed, runs)
		})
	}
}

// A condition that fails at random fails half of the runs. Asked again after a failure it
// would fail a quarter.
func TestRandomFailureIsDrawnOnce(t *testing.T) {
	exec := askedStore(t)
	const runs = 200
	for _, way := range askedWays {
		if !strings.Contains(way.statement, "ORDER BY") || way.rows > 1 {
			continue
		}
		statement, failed := askedStatement(way.statement, "n.i = 43 AND 10 / toInteger(rand() * 2) > 0", "LIMIT 1"), 0
		for range runs {
			if _, err := exec.Execute(t.Context(), statement, nil); err != nil {
				failed++
			}
		}
		require.InDelta(t, runs/2, failed, 35, "%s: %d of %d fail", statement, failed, runs)
	}
}

// A condition that fails for a node in no path, or in a path another condition refuses,
// fails nothing. For a row it does.
func TestConditionFailsOnlyForARow(t *testing.T) {
	exec := askedStore(t)
	for _, way := range askedWays {
		if !way.end {
			continue
		}
		t.Run(way.name, func(t *testing.T) {
			for _, window := range askedWindows {
				for _, condition := range []string{"100 / (n.i - 1001) < 200", "100 / (m.i - 7001) < 200", "100 / (n.i - 1001) < 200 AND 100 / (m.i - 7001) < 200"} {
					statement := askedStatement(way.statement, condition, window)
					plain, err := exec.Execute(t.Context(), askedStatement(way.statement, "true", window), nil)
					require.NoError(t, err)
					result, err := exec.Execute(t.Context(), statement, nil)
					require.NoError(t, err, statement)
					require.Len(t, result.Rows, len(plain.Rows), statement)
				}
			}
			statement := askedStatement(way.statement, "100 / (m.i - 5043) < 200", "LIMIT 1000")
			_, err := exec.Execute(t.Context(), statement, nil)
			require.Error(t, err, statement)
		})
	}
	for _, statement := range []string{
		"MATCH (n:L)-[:R]->(m:T) WHERE n.q = 1 AND m.q > 0 AND 100 / (m.q - 2) <> 42 RETURN m.q AS q ORDER BY m.q LIMIT 1", "MATCH (n:L)-[:R]->(m:T) WHERE 100 / (m.q - 2) <> 42 AND n.q = 1 AND m.q > 0 RETURN m.q AS q ORDER BY m.q LIMIT 2",
		"MATCH (n:L)-[:R]->(m:T) WHERE m.q = 1 AND n.q > 0 AND 100 / (n.q - 2) <> 42 RETURN n.q AS q ORDER BY n.q LIMIT 2", "MATCH (n:L)-[:R]->(m:T) WHERE n.q = 1 AND m.q > 0 AND 100 / (m.q - 2) <> 42 RETURN m.q AS q",
	} {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows, statement)
	}
}

// failCondition is a condition that fails with err where an attempt asks it.
func failCondition(ctx context.Context, err error) {
	conditionCtx, asked := askCondition(ctx, "n.q > 0")
	recordExpressionFailure(conditionCtx, err)
	asked.answered(false)
}

// The place that records a failure says whose it is, whatever the error looks like. Only a
// condition's is kept apart. Everything else ends the statement from inside the attempt, and
// an attempt without an answer leaves nothing behind.
func TestAttemptedReadKeepsOnlyTheConditionsFailure(t *testing.T) {
	divided, storeFailure := divisionByZeroError(), errors.New("read failed")
	outOfMemory := memoryLimitExceededError(transactionMemoryLimitCode, 1, 1, 1, transactionMemoryMaxSetting)
	for _, failure := range []error{
		outOfMemory, memoryLimitExceededError(memoryPoolOutOfMemoryCode, 1, 1, 1, "setting"), context.Canceled, context.DeadlineExceeded, fmt.Errorf("read indexed node %q: %w", "x", storeFailure), storage.ErrStorageClosed,
		&storage.StoredNodeReadError{ID: "x", Cause: storeFailure}, argumentOfTheStore{}, localizedError(localization.CypherMatchingStorageFailed(storeFailure), storeFailure),
		// These look like a condition's, and are the store's all the same where it records them.
		divided, newSemanticError("Neo.ClientError.Statement.ArgumentError", "", "injected"), localizedError(localization.CypherCoreCaseWhenRequired(), nil), &cypherfn.TypeMismatchError{Function: "size", Expected: "List"},
	} {
		for _, where := range []string{"recorded", "returned", "recorded behind a condition's", "recorded before a condition's"} {
			statement := withExpressionFailureSlot(t.Context())
			_, used, err := attemptedRead(statement, func(ctx context.Context) (int, bool, error) {
				if where == "returned" {
					return 0, false, failure
				}
				if where == "recorded behind a condition's" {
					failCondition(ctx, divided)
				}
				recordExpressionFailure(ctx, failure)
				if where == "recorded before a condition's" {
					failCondition(ctx, divided)
				}
				return 7, true, nil
			})
			require.Equal(t, failure, err, "%v %s", failure, where)
			require.True(t, used, "%v %s: no other way is tried", failure, where)
			require.Equal(t, failure, getExpressionFailure(statement), "%v %s", failure, where)
		}
		statement := withExpressionFailureSlot(t.Context())
		_, used, err := attemptedRead(statement, func(ctx context.Context) (int, bool, error) {
			failCondition(ctx, failure)
			require.Error(t, getExpressionFailure(ctx), "the read stops for it")
			return 7, true, nil
		})
		require.NoError(t, err, failure)
		require.NoError(t, getExpressionFailure(statement), failure)
		require.False(t, used, "%v: the attempt has no answer", failure)
	}
	// Outside of an attempt, and for a condition that reads the store itself, nothing is set apart.
	for _, where := range []string{"n.q > 0", "EXISTS { (n)-->() }", "(n)-->()", "COUNT { MATCH (n)-->() } > 0"} {
		statement := withExpressionFailureSlot(t.Context())
		conditionCtx, _ := askCondition(statement, where)
		require.Equal(t, statement, conditionCtx, where)
		_, _, err := attemptedRead(statement, func(ctx context.Context) (int, bool, error) {
			_, asked := askCondition(ctx, where)
			require.Equal(t, where != "n.q > 0", asked.own == nil, where)
			return 0, true, nil
		})
		require.NoError(t, err)
	}

	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	tracker := newTestMemoryTracker("nornic")
	t.Cleanup(tracker.end)
	collector := newProfileRuntimeCollector()
	statement := withProfileRuntimeCollector(withExpressionFailureSlot(context.WithValue(t.Context(), memoryScopeKey{}, &tracker.root)), collector)
	queryprofile.Access(statement, "Seek", "").Add(3, 3)
	for _, gives := range []struct {
		failure error
		used    bool
	}{{divided, true}, {nil, false}, {nil, true}} {
		taken := tracker.used.Load()
		_, used, err := attemptedRead(statement, func(ctx context.Context) (int, bool, error) {
			require.NoError(t, memoryScopeFromContext(ctx).grow(1000))
			queryprofile.Access(ctx, "Seek", "").Add(5, 5)
			queryprofile.Access(ctx, "Other", "").Add(5, 5)
			_, nested := profileRuntimeInvocation(ctx, "Nested", "RETURN 1", 0)
			nested.invocationRows(4)
			if gives.failure != nil {
				failCondition(ctx, gives.failure)
			}
			return 0, gives.used, nil
		})
		require.NoError(t, err)
		require.NoError(t, getExpressionFailure(statement))
		require.Equal(t, gives.used && gives.failure == nil, used)
		if used {
			require.Equal(t, taken+1000, tracker.used.Load())
			continue
		}
		require.Equal(t, taken, tracker.used.Load(), "the memory goes back")
		for _, clause := range collector.observation().Clauses {
			require.Zero(t, clause.Rows, clause.Operator)
			require.Zero(t, clause.Executions, clause.Operator)
		}
		for _, access := range collector.accessObservation() {
			require.Equal(t, map[string]int64{"Seek": 3, "Other": 0}[access.Kind], access.Rows, access.Kind)
			require.Positive(t, access.Hits, "what was read stays")
		}
	}
}

// A list that an attempt has made inside of another expression goes back once: the
// expression gives back at its end only what it holds itself.
func TestAttemptGivesBackAListOnce(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	tracker := newTestMemoryTracker("nornic")
	t.Cleanup(tracker.end)
	statement := withExpressionFailureSlot(context.WithValue(t.Context(), memoryScopeKey{}, &tracker.root))
	require.NoError(t, tracker.root.grow(500)) // of the statement
	expression, end := beginListExpression(statement)
	require.NotNil(t, end)
	require.NoError(t, newRangeResultBudget(expression).hold(100, 100))
	_, used, err := attemptedRead(expression, func(ctx context.Context) (int, bool, error) {
		require.NoError(t, newRangeResultBudget(ctx).hold(1000, 1000))
		failCondition(ctx, divisionByZeroError())
		return 0, true, nil
	})
	require.NoError(t, err)
	require.False(t, used)
	require.Equal(t, int64(600), tracker.used.Load(), "the list of the attempt has gone")
	end()
	require.Equal(t, int64(500), tracker.used.Load(), "and is not given back again")
}

// A limit that is refused in an attempt ends the statement there, also where the operator
// that met it has not said so.
func TestRefusedMemoryEndsTheAttempt(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 10})
	tracker := newTestMemoryTracker("nornic")
	t.Cleanup(tracker.end)
	statement := withExpressionFailureSlot(context.WithValue(t.Context(), memoryScopeKey{}, &tracker.root))
	for _, answered := range []bool{false, true} {
		_, used, err := attemptedRead(statement, func(ctx context.Context) (int, bool, error) {
			_ = memoryScopeFromContext(ctx).grow(1 << 20)
			return 0, answered, nil
		})
		require.True(t, used)
		code, _ := nornicerrors.Neo4jStatus(err)
		require.Equal(t, transactionMemoryLimitCode, code)
	}
}

// argumentOfTheStore is an error of the store that has the status of a statement's argument.
type argumentOfTheStore struct{}

func (argumentOfTheStore) Error() string         { return "injected" }
func (argumentOfTheStore) BoltErrorCode() string { return "Neo.ClientError.Statement.ArgumentError" }

type faultyAdjacency struct {
	*storage.NamespacedEngine
	cause error
	first func() // at the first read, without a failure of the store
	reads atomic.Int64
}

func (s *faultyAdjacency) ReadAdjacentEdges(ctx context.Context, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	if s.reads.Add(1) == 1 {
		if s.first == nil {
			return nil, s.cause
		}
		s.first()
	}
	return s.NamespacedEngine.ReadAdjacentEdges(ctx, request)
}

// An error of the store ends the statement with the read of an attempt that meets it, also
// inside of a condition that reads the store itself. Where a condition has failed first for a
// node in no path, the attempt has ended with that, and the plain way meets the error: it is
// reported there, after what that way reads of its own.
func TestStoreFailureEndsTheAttempt(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	fillAskedStore(t, NewStorageExecutor(store))
	for _, statement := range []string{
		"MATCH (n:L)-[:R]->(m:T) WHERE n.k = 3 AND m.q > 0 RETURN m.q ORDER BY m.q LIMIT 5", "MATCH (n:L)-[:R]->(m:T) WHERE n.k = 3 AND m.q > 0 AND 100 / (m.i - 7001) < 200 RETURN m.q ORDER BY m.q LIMIT 5",
		"MATCH (n:L)-[:R]->(m:T) WHERE m.k = 3 AND n.q > 0 RETURN n.q ORDER BY n.q LIMIT 5", "MATCH (n:L)-[:R]->(m:T) WHERE m.k = 3 AND n.q > 0 AND 100 / (n.i - 1001) < 200 RETURN n.q ORDER BY n.q LIMIT 5",
		"MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND n.q = 1 RETURN m.q ORDER BY m.q LIMIT 100",
		// The condition itself reads the store: nothing in it is set apart.
		"MATCH (n:L) WHERE n.q > 0 AND EXISTS { (n)-[:R]->(:T {k: 3}) } RETURN n.q ORDER BY n.q LIMIT 5", "MATCH (n:L) WHERE n.q > 0 AND COUNT { MATCH (n)-[:R]->(x) RETURN x } > 0 RETURN n.q ORDER BY n.q LIMIT 5",
	} {
		for _, cause := range []error{errors.New("adjacency failed"), context.Canceled, context.DeadlineExceeded, storage.ErrStorageClosed, &storage.StoredNodeReadError{ID: "x", Cause: errors.New("damaged")}, argumentOfTheStore{}, newSemanticError("Neo.ClientError.Statement.ArgumentError", "", "injected storage read error"), localizedError(localization.CypherCoreCaseWhenRequired(), nil),
			// The store's own, with a cause or a form that looks like a condition's.
			&storage.StoredNodeReadError{ID: "x", Cause: &cypherfn.ArgumentTypeError{Function: "read"}}, &storage.StoredNodeReadError{ID: "x", Cause: newSemanticError("Neo.ClientError.Statement.ArgumentError", "", "stored cause")},
			localization.NewLocalizedError("storage.composite.constituent_not_found", localization.StorageCompositeConstituentNotFound("missing"), nil),
		} {
			faulty := &faultyAdjacency{NamespacedEngine: store, cause: cause}
			_, err := NewStorageExecutor(faulty).Execute(t.Context(), statement, nil)
			require.ErrorIs(t, err, cause, statement)
			if !strings.Contains(statement, "100 / ") {
				require.Equal(t, int64(1), faulty.reads.Load(), "%s reads on after %v", statement, cause)
			}
		}
	}
}

// A request that is cancelled or out of time ends with that, never with an answer, also
// where a condition has failed before it. The store itself says nothing here.
func TestCancelledRequestEndsTheAttempt(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	fillAskedStore(t, NewStorageExecutor(store))
	for _, condition := range []string{"true", "100 / (m.i - 7001) < 200", "100 / (n.i - 1001) < 200"} {
		for _, statement := range []string{
			"MATCH (n:L)-[:R]->(m:T) WHERE n.k = 3 AND m.q > 0 AND " + condition + " RETURN m.q ORDER BY m.q LIMIT 5",
			"MATCH (n:L)-[:R]->(m:T) WHERE m.k = 3 AND n.q > 0 AND " + condition + " RETURN n.q ORDER BY n.q LIMIT 5",
		} {
			cancelled, cancel := context.WithCancel(t.Context())
			_, err := NewStorageExecutor(&faultyAdjacency{NamespacedEngine: store, first: cancel}).Execute(cancelled, statement, nil)
			require.ErrorIs(t, err, context.Canceled, statement)
			late, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
			_, err = NewStorageExecutor(&faultyAdjacency{NamespacedEngine: store, first: func() { <-late.Done() }}).Execute(late, statement, nil)
			stop()
			require.ErrorIs(t, err, context.DeadlineExceeded, statement)
		}
	}
}

// A function that fails the first time only: nobody asks a second time, and no write
// follows from a row whose condition has failed.
func TestConditionThatFailsOnceIsNotAskedAgain(t *testing.T) {
	exec := askedStore(t)
	asked := 0
	handler, err := registry.Compile(func(int64) (bool, error) {
		if asked++; asked == 1 {
			return false, newSemanticError("Neo.ClientError.Statement.ArithmeticError", "", "the first time")
		}
		return true, nil
	}, registry.OpaqueReads)
	require.NoError(t, err)
	before := PluginFunctionLookup
	t.Cleanup(func() { PluginFunctionLookup = before })
	PluginFunctionLookup = func(name string) (*PluginFunctionHandler, bool) {
		if name == "askedprobe.failsonce" {
			return handler, true
		}
		if before != nil {
			return before(name)
		}
		return nil, false
	}
	for _, way := range askedWays {
		if strings.Contains(way.statement, "count(") {
			continue
		}
		asked = 0
		statement := askedStatement(way.statement, "n.i = 43 AND askedprobe.failsonce(n.i)", "LIMIT 1")
		_, err := exec.Execute(t.Context(), statement, nil)
		require.ErrorContains(t, err, "the first time", statement)
		require.Positive(t, asked, statement)
		require.LessOrEqual(t, asked, max(way.rows, 1), statement) // a second row is asked for itself
	}
	for _, statement := range []string{
		"MATCH (n:L) WHERE n.q > 0 AND n.i = 43 AND askedprobe.failsonce(n.i) WITH n ORDER BY n.q LIMIT 1 CREATE (:Replayed {q: n.q}) RETURN n.q", "MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND n.i = 43 AND askedprobe.failsonce(n.i) WITH m ORDER BY m.q LIMIT 1 CREATE (:Replayed {q: m.q}) RETURN m.q",
	} {
		asked = 0
		_, err := exec.Execute(t.Context(), statement, nil)
		require.Error(t, err, statement)
	}
	left, err := exec.Execute(t.Context(), "MATCH (r:Replayed) RETURN count(r) AS n", nil)
	require.NoError(t, err)
	require.Equal(t, int64(0), left.Rows[0][0])
}

// Another transaction changes the index while an ordered read asks its first condition. The
// read of the index starts over then; a function that says no the first time and yes the
// second is not asked a second time.
func TestIndexChangeDoesNotAskAgain(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec, other := NewStorageExecutor(store), NewStorageExecutor(store)
	fillAskedStore(t, exec)
	asked := map[int64]int{}
	var key int64
	handler, err := registry.Compile(func(i int64) (bool, error) {
		if len(asked) == 0 {
			key++
			if _, err := other.Execute(context.Background(), "CREATE (:L {i: $i, q: $i, k: 1, l: 1})", map[string]interface{}{"i": 900 + key}); err != nil {
				return false, err
			}
		}
		asked[i]++
		return asked[i] > 1, nil
	}, registry.OpaqueReads)
	require.NoError(t, err)
	before := PluginFunctionLookup
	t.Cleanup(func() { PluginFunctionLookup = before })
	PluginFunctionLookup = func(name string) (*PluginFunctionHandler, bool) {
		if name == "askedprobe.later" {
			return handler, true
		}
		if before != nil {
			return before(name)
		}
		return nil, false
	}
	for _, statement := range []string{
		"MATCH (n:L) WHERE n.q > 0 AND askedprobe.later(n.i) RETURN n.i ORDER BY n.q LIMIT 1", "MATCH (n:L) WHERE n.q IS NOT NULL AND askedprobe.later(n.i) RETURN n.i ORDER BY n.q LIMIT 1",
		"MATCH (n:L) WHERE n.q > 0 AND askedprobe.later(n.i) RETURN n.i ORDER BY n.q DESC LIMIT 1", "MATCH (n:L)-[:R]->(m:T) WHERE n.q > 0 AND askedprobe.later(n.i) RETURN n.i ORDER BY n.q LIMIT 1",
	} {
		clear(asked)
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Empty(t, result.Rows, statement)
		for i, times := range asked {
			require.Equal(t, 1, times, "%s asks %d times for %d", statement, times, i)
		}
	}
}

// The clauses nested in a condition run once for each row of a PROFILE, too, where an
// ordered read gives way: here for the pair without a key.
func TestNestedClausesOfAnAttemptAreNotCountedTwice(t *testing.T) {
	exec := askedStore(t)
	for _, condition := range []string{"COUNT { WITH n RETURN n.q AS z } > 0", "EXISTS { MATCH (n)-[:R]->(m) RETURN m.q AS z }"} {
		nested := func(statement string) map[string][2]int64 {
			collector := newProfileRuntimeCollector()
			_, err := exec.Execute(withProfileRuntimeCollector(t.Context(), collector), statement, nil)
			require.NoError(t, err, statement)
			runs := map[string][2]int64{}
			for _, clause := range collector.observation().Clauses {
				if clause.Parent != 0 {
					runs[clause.Source] = [2]int64{clause.Rows, clause.Executions}
				}
			}
			require.NotEmpty(t, runs, statement)
			return runs
		}
		statement := "MATCH (n:L) WHERE " + condition + " RETURN n.q"
		require.Equal(t, nested(statement+" LIMIT 1000"), nested(statement+" ORDER BY n.q LIMIT 1000"), statement)
	}
}

type changingRead struct {
	*storage.NamespacedEngine
	first func()
}

func (s *changingRead) change() {
	if first := s.first; first != nil {
		s.first = nil
		first()
	}
}

func (s *changingRead) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	node, err := s.NamespacedEngine.GetNode(ctx, id)
	s.change()
	return node, err
}

func (s *changingRead) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	node, err := s.NamespacedEngine.GetQueryNode(ctx, id)
	s.change()
	return node, err
}

// When the index changes under an ordered read, the read begins again and still answers. A
// PROFILE counts what it gives, not what it has thrown away, nested clauses included.
func TestRestartedReadIsCountedOnce(t *testing.T) {
	for _, condition := range []string{"COUNT { WITH n WHERE n.q % 2 = 0 RETURN n.q AS z } > 0", "EXISTS { WITH n WHERE n.q % 2 = 0 RETURN n.q AS z }", "n.q % 2 = 0"} {
		var undisturbed []string
		for _, disturbed := range []bool{false, true} {
			store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
			writer := NewStorageExecutor(store)
			for _, statement := range []string{"UNWIND range(1, 8) AS i CREATE (:L {q: i})", "CREATE INDEX FOR (n:L) ON (n.q)"} {
				_, err := writer.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
			}
			read, wrote := &changingRead{NamespacedEngine: store}, false
			if disturbed {
				read.first = func() {
					_, err := writer.Execute(t.Context(), "CREATE (:L {q: 901})", nil)
					require.NoError(t, err)
					wrote = true
				}
			}
			collector := newProfileRuntimeCollector()
			result, err := NewStorageExecutor(read).Execute(withProfileRuntimeCollector(t.Context(), collector), "MATCH (n:L) WHERE "+condition+" RETURN n.q ORDER BY n.q LIMIT 1", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(2)}}, result.Rows)
			require.Equal(t, disturbed, wrote)
			var counted []string
			for _, clause := range collector.observation().Clauses {
				counted = append(counted, fmt.Sprint(clause.Source, " rows ", clause.Rows, " runs ", clause.Executions))
			}
			for _, access := range collector.accessObservation() {
				counted = append(counted, fmt.Sprint(access.Kind, " rows ", access.Rows))
			}
			if !disturbed {
				undisturbed = counted
				continue
			}
			require.Equal(t, undisturbed, counted, condition)
		}
	}
}

// Only an askedCondition says that a failure is the condition's. Each caller
// belongs here with the reason its failure has to be tracked separately.
func TestWhoseFailureItIs(t *testing.T) {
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
				switch part := node.(type) {
				case *ast.CallExpr:
					if called, ok := part.Fun.(*ast.Ident); ok && called.Name == "askCondition" {
						found[function.Name.Name+" asks"] = true
					}
					if called, ok := part.Fun.(*ast.SelectorExpr); ok && called.Sel.Name == "askCompositePageCondition" {
						found[function.Name.Name+" asks through composite page"] = true
					}
				case *ast.AssignStmt:
					for _, target := range part.Lhs {
						if field, ok := target.(*ast.SelectorExpr); ok && (field.Sel.Name == "conditionFailure" || field.Sel.Name == "alone") {
							found[function.Name.Name+" writes "+field.Sel.Name] = true
						}
					}
				}
				return true
			})
		}
	}
	require.Equal(t, []string{
		"answered writes conditionFailure",                          // the one writer
		"askCompositePageCondition asks",                            // the residual WHERE of a speculative composite page
		"collectCachedCompositePage asks through composite page",    // the maintained order
		"collectCompositeProjectedPage asks through composite page", // the bounded sort
		"collectIndexedOrderWindow asks",                            // the ordered read of nodes
		"filterPathsByWhere asks",                                   // the WHERE of a path
		"refuses writes alone",                                      // a start node alone
		"tryExecuteTraversalSeedOrderLimit asks",                    // the ordered walk from the end
	}, sortedKeys(found))
}

// Both kinds of ordered read ask one owner whether they may serve the order.
func TestOrderedReadHasNoChangingCondition(t *testing.T) {
	hint := pipelineMatchPhysicalHint{orderRows: atMost(5), orderExpr: "n.q"}
	for where, serves := range map[string]bool{
		"": true, "n.q > 0": true, "toLower(n.s) = 'x' AND 10 / n.q > 1": true, "datetime() > n.at": true,
		"rand() < 0.5": false, "n.q > 0 AND n.id <> randomUUID()": false, "nosuch.function(n.q)": false, "gds.graph.exists(n.s)": false, "EXISTS { MATCH (n)-->(m) WHERE rand() < 0.5 }": false,
	} {
		require.Equal(t, serves, hint.servesOrder(t.Context(), where), where)
		require.False(t, pipelineMatchPhysicalHint{orderExpr: "n.q"}.servesOrder(t.Context(), where))
	}
}

// The memory limit that a condition meets for a node in no path ends the statement: it is
// refused, not failed. The ceiling of one range() list is another thing: it is asked before
// any memory is taken, so it is the condition's failure, and the plain way decides.
func TestAttemptedReadMeetsTheMemoryLimit(t *testing.T) {
	exec := askedStore(t)
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 16 << 20})
	statement := "MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND n.k = 3 AND size(CASE WHEN m.i = 7001 THEN range(1, $last) + [1] ELSE [1] END) > 0 RETURN m.q ORDER BY m.q LIMIT 5"
	_, err := exec.Execute(t.Context(), statement, map[string]interface{}{"last": int64(1500000)})
	require.Error(t, err)
	code, _ := nornicerrors.Neo4jStatus(err)
	require.Equal(t, transactionMemoryLimitCode, code)
	result, err := exec.Execute(t.Context(), statement, map[string]interface{}{"last": int64(1) << 40}) // above it on every machine
	require.NoError(t, err)
	require.Len(t, result.Rows, 5)
}

// A row that fails fails the statement with the status and the text that it has without a
// window, whichever way met it first. In a PROFILE the way that was given up has no rows.
func TestConditionFailureIsThePlainWays(t *testing.T) {
	exec := askedStore(t)
	for _, way := range askedWays {
		failing := "100 / (n.i - 43) < 200"
		_, plain := exec.Execute(t.Context(), askedStatement(way.statement, failing, ""), nil)
		require.Error(t, plain, way.name)
		_, windowed := exec.Execute(t.Context(), askedStatement(way.statement, failing, "LIMIT 1000"), nil)
		require.Error(t, windowed, way.name)
		require.Equal(t, plain.Error(), windowed.Error(), way.name)
		code, text := nornicerrors.Neo4jStatus(windowed)
		require.Equal(t, "Neo.ClientError.Statement.ArithmeticError", code, way.name)
		require.Equal(t, "/ by zero", text, way.name)
	}
	statement := "MATCH (n:L)-[:R]->(m:T) WHERE m.q > 0 AND n.k = 3 AND 100 / (m.i - 7001) < 200 RETURN n.i AS i"
	expanded := func(statement string) (rows, hits int64) {
		collector := newProfileRuntimeCollector()
		result, err := exec.Execute(withProfileRuntimeCollector(t.Context(), collector), statement, nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, 5)
		for _, access := range collector.accessObservation() {
			if access.Kind == profileKindNodeByIdSeek {
				rows, hits = rows+access.Rows, hits+access.Hits
			}
		}
		return rows, hits
	}
	rows, hits := expanded(statement + " LIMIT 5")
	windowRows, windowHits := expanded(statement + " ORDER BY m.q LIMIT 5")
	require.LessOrEqual(t, windowRows, int64(100), "the plain way reads %d rows with a LIMIT", rows)
	require.Greater(t, windowHits, hits, "the way that was given up has read, too")
}
