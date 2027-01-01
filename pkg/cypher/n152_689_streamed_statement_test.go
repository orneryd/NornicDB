package cypher

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A body whose MATCH hands its rows on one by one, and one that skips or limits its rows,
// is kept like any other, and each row gets what it gets with a set-up of its own: also
// after a row that took only a part of the matches, or none.
func TestKeptBodyHandsItsRowsOnOneByOne(t *testing.T) {
	e := preparationFixture(t, 20)
	ctx := keptRunStatement(t)
	for body, first := range map[string][]interface{}{ // first: the answer for i = 2
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n, f.n + i] AS x RETURN x":                                                 {int64(0), int64(2), int64(1), int64(3)},
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n, f.n + i] AS x UNWIND [x, -x] AS y RETURN y SKIP 2 LIMIT 3":              {int64(2), int64(-2), int64(1)},
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n, f.n + i] AS x WITH x SKIP 1 LIMIT 4 WHERE x > 1 RETURN x":               {int64(2), int64(3)},
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n, f.n] AS x WITH DISTINCT x ORDER BY x DESC SKIP 1 RETURN x":              {int64(0)},
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n, f.n] AS x WITH x, count(*) AS c LIMIT 3 RETURN x + c AS v":              {int64(2), int64(3)},
		"MATCH (f:Stock) WHERE f.n >= i RETURN f.n AS n SKIP 1 LIMIT 2":                                                     {int64(3), int64(4)},
		"MATCH (f:Stock) WHERE f.n >= i RETURN 12 / (12 - f.n) AS n LIMIT 1":                                                {int64(1)},
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n] AS x MATCH (p:Part {n: x}) RETURN p.code AS c SKIP 1":                   {"p1"},
		"MATCH (f:Stock {n: i})-[:HAS]->(p:Part) UNWIND [p.n, i] AS x RETURN x SKIP 1":                                      {int64(2)},
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n] AS x RETURN x LIMIT 0":                                                  {},
		"MATCH (f:Stock) WHERE f.n < i UNWIND [f.n, f.n + i] AS x RETURN x ORDER BY x DESC SKIP toInteger('1') LIMIT 1 + 1": {int64(2), int64(1)},
	} {
		t.Run(body, func(t *testing.T) {
			require.Equal(t, first, bodyValue(t, e, ctx, body, map[string]interface{}{"i": int64(2)}))
			free := pipelineRunsFor(ctx, body).free
			require.Len(t, free, 1, "the body is kept")
			kept := free[0]
			for _, i := range []int64{0, 5, 1, 11, 0, 3, 2} {
				values := map[string]interface{}{"i": i}
				require.Equal(t, bodyValue(t, e, keptRunStatement(t), body, values), bodyValue(t, e, ctx, body, values), "i = %d", i)
				free = pipelineRunsFor(ctx, body).free
				require.Len(t, free, 1, "i = %d", i)
				require.Same(t, kept, free[0], "i = %d", i)
			}
		})
	}
}

// transactionTerminated is the status of a transaction that TERMINATE TRANSACTIONS ended.
const transactionTerminated = "Neo.ClientError.Transaction.Terminated"

// withoutCache is an executor on the store that runs a statement again each time.
func withoutCache(store storage.Engine) *StorageExecutor {
	return NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
}

// streamedBodies are statements that stream and run a body for each row. notes is a
// function of notesHeld.
func streamedBodies(notes string) []string {
	return []string{
		"UNWIND range(0, 1999) AS i RETURN i, COUNT { MATCH (f:Stock) WHERE f.n < i % 7 AND " + notes + "(f.n) >= 0 RETURN f } AS v",
		"UNWIND range(0, 1999) AS i RETURN COLLECT { MATCH (f:Stock) WHERE f.n < i % 7 UNWIND [f.n, " + notes + "(i)] AS x RETURN x SKIP 1 LIMIT 3 } AS v SKIP 5",
		"UNWIND range(0, 1999) AS i CALL (i) { MATCH (f:Stock) WHERE f.n < i % 3 UNWIND [f.n, " + notes + "(i)] AS x RETURN x SKIP 1 } RETURN i, x LIMIT 1500",
		"MATCH (s:Stock) UNWIND range(1, 200) AS i WITH s, i WHERE EXISTS { MATCH (f:Stock {n: i % 9}) WHERE " + notes + "(f.n) <= s.n RETURN f } RETURN s.n AS n, i",
		"MATCH (s:Stock) UNWIND range(1, 200) AS i RETURN COLLECT { MATCH (f:Stock {n: " + notes + "(i) % 9}) RETURN {id: f.id, of: s.n} } AS v",
	}
}

// A statement keeps the set-ups of its bodies also while its rows go out one batch after
// the other, answers a client that takes them slowly as it answers one that takes them
// whole, in and outside an explicit transaction, and holds nothing when it has ended.
func TestStreamedStatementKeepsItsBodies(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	e := withoutCache(preparationFixture(t, 10).storage)
	most := int64(0)
	for _, statement := range streamedBodies(notesHeld(t, &most)) {
		for _, explicit := range []bool{false, true} {
			whole, err := e.Execute(t.Context(), statement, nil)
			require.NoError(t, err, statement)
			if explicit {
				_, err = e.Execute(t.Context(), "BEGIN", nil)
				require.NoError(t, err)
			}
			most = 0
			run := executeStreamed(t.Context(), e, statement, 10)
			require.NoError(t, run.errIfDone(), statement)
			require.True(t, run.stream.streamed(), statement)
			rows, done := [][]interface{}{}, false
			for size := 1; !done; size++ {
				var batch [][]interface{}
				batch, done = run.stream.Next(size)
				rows = append(rows, batch...)
			}
			<-run.stream.Done()
			require.NoError(t, run.err, statement)
			require.Equal(t, whole.Rows, rows, statement)
			require.GreaterOrEqual(t, most, int64(pipelineRunBytes), "the statement keeps its body: %s", statement)
			if explicit {
				_, err = e.Execute(t.Context(), "COMMIT", nil)
				require.NoError(t, err)
			}
			requirePoolsEmpty(t, "preparation")
		}
	}
}

// A statement that waits for its client with set-ups kept ends from outside like one
// without: with the reason, whoever ends it, and nothing stays charged.
func TestWaitingStatementEndsWithItsBodies(t *testing.T) {
	identity := func(name string) context.Context {
		return WithRequestIdentity(t.Context(), &RequestIdentity{
			Connection: ClientConnection{ID: name, Address: "10.0.0.1:5000", Protocol: "bolt"},
			User:       &AuthenticatedUser{Name: "alice"},
		})
	}
	for _, ended := range []struct {
		name     string
		explicit bool
		timeout  time.Duration
		status   string // "": the client gave the statement up
	}{
		{name: "cancelled"},
		{name: "cancelled in a transaction", explicit: true},
		{name: "terminated", explicit: true, status: transactionTerminated},
		{name: "timed out", explicit: true, timeout: 300 * time.Millisecond, status: nornicerrors.TransactionTimedOut},
	} {
		t.Run(ended.name, func(t *testing.T) {
			resetTransactionMemory(t)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
			store := idleEndStore(t, ended.timeout)
			_, err := NewStorageExecutor(store).Execute(t.Context(), "UNWIND range(0, 9) AS i CREATE (:Stock {id: 'c' + toString(i), n: i})", nil)
			require.NoError(t, err)
			most := int64(0)
			for index, statement := range streamedBodies(notesHeld(t, &most)) {
				session := withoutCache(store)
				ctx, cancel := context.WithCancel(identity(fmt.Sprintf("kept-%s-%d", ended.name, index)))
				if ended.explicit {
					_, err = session.Execute(ctx, "BEGIN", nil)
					require.NoError(t, err)
				}
				most = 0
				run := executeStreamed(ctx, session, statement, 10)
				require.NoError(t, run.errIfDone(), statement)
				require.True(t, run.stream.streamed(), statement)
				rows, done := run.stream.NextBatch(5)
				require.False(t, done, statement)
				require.NotEmpty(t, rows, statement)
				switch ended.status {
				case "":
					cancel()
				case transactionTerminated:
					observer := NewStorageExecutor(store)
					listed, listErr := observer.Execute(t.Context(), "SHOW TRANSACTIONS YIELD transactionId, connectionId WHERE connectionId = $id RETURN transactionId",
						map[string]interface{}{"id": fmt.Sprintf("kept-%s-%d", ended.name, index)})
					require.NoError(t, listErr)
					require.Len(t, listed.Rows, 1, statement)
					_, listErr = observer.Execute(t.Context(), "TERMINATE TRANSACTION $id", map[string]interface{}{"id": listed.Rows[0][0]})
					require.NoError(t, listErr)
				}
				<-run.stream.Done()
				require.GreaterOrEqual(t, most, int64(pipelineRunBytes), "the statement keeps its body: %s", statement)
				if ended.status == "" {
					require.ErrorIs(t, run.err, context.Canceled, statement)
				} else {
					requireEndStatus(t, run.err, ended.status, statement)
				}
				if ended.explicit {
					_, _ = session.Execute(t.Context(), "ROLLBACK", nil)
				}
				cancel()
				requirePoolsEmpty(t, "test")
				// The session goes on, with the same text.
				result, err := session.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				require.Greater(t, len(result.Rows), 10, statement)
				requirePoolsEmpty(t, "test")
			}
		})
	}
}

// At any limit a streamed statement with kept bodies gives the rows of the whole one, or
// the first of them and the error of the limit, and nothing stays charged.
func TestStreamedStatementAtAMemoryLimit(t *testing.T) {
	resetTransactionMemory(t)
	e := withoutCache(preparationFixture(t, 10).storage)
	most := int64(0)
	statement := streamedBodies(notesHeld(t, &most))[1]
	whole, err := e.Execute(t.Context(), statement, nil)
	require.NoError(t, err)
	for owner := range limitsOf(0) {
		t.Run(owner, func(t *testing.T) {
			completed := 0
			for limit := int64(1 << 18); limit <= 1<<25; limit *= 2 {
				limitsOf(limit)[owner]()
				run := executeStreamed(t.Context(), e, statement, 10)
				rows := [][]interface{}{}
				if run.stream.streamed() {
					rows, _ = run.stream.Next(-1)
				}
				<-run.stream.Done()
				if run.err == nil {
					completed++
					require.Equal(t, whole.Rows, rows, limit)
				} else {
					require.Contains(t, statusText(run.err), "OutOfMemory", limit)
					require.Equal(t, whole.Rows[:len(rows)], append([][]interface{}{}, rows...), limit)
				}
				requirePoolsEmpty(t, "preparation")
			}
			require.Positive(t, completed)
		})
	}
}

// A window of parameters or expressions over them is worked out for each statement: a kept
// body answers as one that is set up for the row, also for no row and past the last one.
func TestKeptBodyWithAWindowOfParameters(t *testing.T) {
	e := preparationFixture(t, 20)
	for _, window := range []string{"SKIP $skip LIMIT $limit", "SKIP $skip + 0 LIMIT toInteger($limit)"} {
		body := "MATCH (f:Stock) WHERE f.n < i RETURN f.n AS n " + window
		for _, page := range [][2]int64{{0, 0}, {1, 2}, {30, 2}, {0, 7}} {
			params := map[string]interface{}{"skip": page[0], "limit": page[1]}
			ctx := withParams(keptRunStatement(t), params)
			for _, i := range []int64{2, 0, 11, 1, 5, 2} {
				want := []interface{}{}
				for n := page[0]; n < min(i, page[0]+page[1]); n++ {
					want = append(want, n)
				}
				require.Equal(t, want, bodyValue(t, e, ctx, body, map[string]interface{}{"i": i}), "%s %v, i = %d", window, page, i)
			}
			endPipelineClausePlans(ctx)
		}
	}
}

// LIMIT 0 in a streamed statement: the clause gives no row and asks for none, wherever it
// stands, and in a body it gives each row the answer of no rows.
func TestStreamedStatementWithLimitZero(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
	e := withoutCache(preparationFixture(t, 10).storage)
	most := int64(-1) // no call
	count := "COUNT { MATCH (f:Stock {n: " + notesHeld(t, &most) + "(i) % 10}) RETURN f }"
	for _, tc := range []struct {
		statement string
		rows      int
		value     interface{}
	}{
		{"UNWIND range(0, 1999) AS i RETURN " + count + " AS v LIMIT 0", 0, nil},
		{"MATCH (s:Stock) UNWIND range(0, 1999) AS i RETURN " + count + " AS v SKIP 3 LIMIT 0", 0, nil},
		{"UNWIND range(0, 1999) AS i WITH i LIMIT 0 RETURN " + count + " AS v", 0, nil},
		{"UNWIND range(0, 1999) AS i RETURN COLLECT { MATCH (f:Stock) UNWIND [f.n, i] AS x RETURN x LIMIT 0 } AS v", 2000, []interface{}{}},
		{"UNWIND range(0, 1999) AS i RETURN COUNT { MATCH (f:Stock) WITH f, i LIMIT 0 RETURN f.n + i } AS v", 2000, int64(0)},
	} {
		run := executeStreamed(t.Context(), e, tc.statement, 10)
		rows := [][]interface{}{}
		if run.stream.streamed() {
			require.Equal(t, []string{"v"}, run.stream.Columns(), tc.statement)
			rows, _ = run.stream.Next(-1)
		}
		<-run.stream.Done()
		require.NoError(t, run.err, tc.statement)
		require.Equal(t, tc.rows > 0, run.stream.streamed(), tc.statement)
		if !run.stream.streamed() {
			require.Equal(t, []string{"v"}, run.result.Columns, tc.statement)
			rows = run.result.Rows
		}
		require.Len(t, rows, tc.rows, tc.statement)
		for _, row := range rows {
			require.Equal(t, []interface{}{tc.value}, row, tc.statement)
		}
		requirePoolsEmpty(t, "preparation")
	}
	require.Equal(t, int64(-1), most, "a row outside the window ran its body")
}

// A function that is declared anew while the statement waits for its client serves the
// rows that are made afterwards, and those that went out stay as they were.
func TestFunctionReplacedWhileTheStatementWaits(t *testing.T) {
	const name = "testing.paused"
	builtInCypherFunctions[name] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, name) })
	const later = 10000
	register := func(add int64, image cypherfn.InputImage) {
		cypherfn.Register(name, func(_ context.Context, call cypherfn.Context, args []string) (interface{}, error) {
			value, err := call.Eval(args[0])
			if number, ok := value.(int64); ok {
				value = number + add
			}
			return value, err
		}, cypherfn.CanonicalReads, image)
	}
	e := withoutCache(preparationFixture(t, 10).storage)
	for _, statement := range []string{
		"UNWIND range(0, 1999) AS i RETURN head(COLLECT { MATCH (f:Stock {n: 1}) RETURN testing.paused(i) }) AS v",
		"UNWIND range(0, 1999) AS i CALL (i) { MATCH (f:Stock {n: 1}) UNWIND [testing.paused(i)] AS x RETURN x AS v } RETURN v",
	} {
		register(0, cypherfn.ArgumentInputImage)
		run := executeStreamed(t.Context(), e, statement, 10)
		require.NoError(t, run.errIfDone(), statement)
		require.True(t, run.stream.streamed(), statement)
		rows, done := run.stream.NextBatch(5)
		require.False(t, done, statement)
		register(later, cypherfn.FullInputImage)
		rest, _ := run.stream.Next(-1)
		<-run.stream.Done()
		require.NoError(t, run.err, statement)
		early := len(rows)
		rows = append(append([][]interface{}{}, rows...), rest...)
		require.Len(t, rows, 2000, statement)
		replaced := false
		for index, row := range rows {
			value := row[0].(int64)
			replaced = replaced || value >= later
			want := int64(index)
			if replaced {
				want += later
			}
			require.Equal(t, want, value, statement)
			require.False(t, replaced && index < early, statement)
		}
		t.Logf("replaced: %v: %s", replaced, statement)
	}
}

// A volatile SKIP is asked once for each run of its clause: once for each row that runs the
// body, and once for the statement, with a stream and without one.
func TestVolatileWindowOfABodyIsAskedOncePerRow(t *testing.T) {
	const name = "testing.drawn"
	builtInCypherFunctions[name] = struct{}{}
	t.Cleanup(func() { delete(builtInCypherFunctions, name) })
	asked := int64(0)
	cypherfn.Register(name, func(context.Context, cypherfn.Context, []string) (interface{}, error) {
		asked++
		return asked % 3, nil
	}, cypherfn.CanonicalReads, cypherfn.ArgumentInputImage)
	e := withoutCache(preparationFixture(t, 10).storage)
	const window = " SKIP testing.drawn(1) + toInteger(rand() * 0) "
	for _, body := range []string{
		"MATCH (f:Stock) WHERE f.n < i + 9 RETURN f.n AS n" + window + "LIMIT 1",
		"MATCH (f:Stock) WHERE f.n < i + 9 UNWIND [f.n] AS x RETURN x" + window + "LIMIT 1",
		"MATCH (f:Stock) WHERE f.n < i + 9 WITH f.n AS n" + window + "LIMIT 1 RETURN n",
		"MATCH (f:Stock) WHERE f.n < i + 9 WITH f.n AS n ORDER BY n" + window + "LIMIT 1 RETURN n",
	} {
		statement := "UNWIND range(1, 40) AS i RETURN head(COLLECT { " + body + " }) AS v"
		want := make([][]interface{}, 0, 40)
		for row := int64(1); row <= 40; row++ {
			want = append(want, []interface{}{row % 3})
		}
		asked = 0
		result, err := e.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Equal(t, int64(40), asked, statement)
		require.Equal(t, want, result.Rows, statement)
		asked = 0
		run := executeStreamed(t.Context(), e, statement, 10)
		require.True(t, run.stream.streamed(), statement)
		rows, _ := run.stream.Next(-1)
		<-run.stream.Done()
		require.NoError(t, run.err, statement)
		require.Equal(t, int64(40), asked, statement)
		require.Equal(t, want, rows, statement)
	}
	asked = 0
	run := executeStreamed(t.Context(), e, "UNWIND range(0, 99) AS i RETURN COUNT { MATCH (f:Stock) WHERE f.n < i RETURN f } AS v"+window, 10)
	require.True(t, run.stream.streamed())
	rows, _ := run.stream.Next(-1)
	<-run.stream.Done()
	require.NoError(t, run.err)
	require.Equal(t, int64(1), asked)
	require.Len(t, rows, 99)
	require.Equal(t, []interface{}{int64(1)}, rows[0])
}

// A statement with a stream that is stopped at any check, also before its first row, says
// so, and with the result cache on whoever asks next gets the whole answer.
func TestStoppedStreamedStatementIsNotAnsweredFromTheCache(t *testing.T) {
	e := preparationFixture(t, 12)
	for _, threshold := range []int{1000, 5} { // the rows stay with the result, or go out
		before, finished := 0, false
		for at := 1; !finished; at++ {
			require.Less(t, at, 20000)
			statement := fmt.Sprintf("MATCH (s:Stock) RETURN s.n AS n, COUNT { MATCH (f:Stock {id: s.id}) WHERE f.n < %d RETURN f } AS c", 1000*threshold+at)
			ctx, cancel := newCancelAtErrContext(at)
			run := executeStreamed(ctx, e, statement, threshold)
			rows := [][]interface{}{}
			if run.stream.streamed() {
				rows, _ = run.stream.Next(-1)
			}
			<-run.stream.Done()
			cancel()
			if finished = run.err == nil; !finished {
				require.ErrorIs(t, run.err, context.Canceled, "check %d", at)
				if len(rows) == 0 {
					before++
				}
			}
			result, err := e.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			require.Len(t, result.Rows, 12, "check %d", at)
			for _, row := range result.Rows {
				require.Equal(t, int64(1), row[1], "check %d", at)
			}
			require.LessOrEqual(t, len(rows), 12)
			require.Equal(t, result.Rows[:len(rows)], append([][]interface{}{}, rows...), "check %d", at)
		}
		require.Positive(t, before, "stopped before the first row")
	}
}
