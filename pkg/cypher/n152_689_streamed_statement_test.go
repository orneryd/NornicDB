package cypher

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
