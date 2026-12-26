package cypher

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/transportread"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// largeItemExecutor has items nodes (:Item {k, v}), v of size bytes.
func largeItemExecutor(t *testing.T, items, size int) (*StorageExecutor, *countingScanEngine) {
	t.Helper()
	engine := &countingScanEngine{MemoryEngine: newTestMemoryEngine(t)}
	store := storage.NewNamespacedEngine(engine, "test")
	for index := range items {
		_, err := store.CreateNode(context.Background(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%03d", index)), Labels: []string{"Item"},
			Properties: map[string]interface{}{"k": int64(index), "v": strings.Repeat("x", size)}})
		require.NoError(t, err)
	}
	return NewStorageExecutor(store), engine
}

// A statement with few but large rows streams once it has resultFirstBytes, and
// its batches are bounded by resultBatchBytes.
func TestResultStreamBatchesAreBoundedInBytes(t *testing.T) {
	const size = 256 << 10
	exec, _ := largeItemExecutor(t, 100, size)
	for _, query := range []string{"MATCH (n:Item) RETURN n.v", "MATCH (n:Item) RETURN n", "MATCH (n:Item) RETURN *"} {
		t.Run(query, func(t *testing.T) {
			run := executeStreamed(t.Context(), exec, query, 1000)
			require.True(t, run.stream.streamed())
			first, done := run.stream.NextBatch(1000)
			require.False(t, done)
			require.LessOrEqual(t, len(first)*size, resultFirstBytes+size)
			rows := len(first)
			for !done {
				var batch [][]interface{}
				batch, done = run.stream.NextBatch(1000)
				require.LessOrEqual(t, len(batch)*size, resultBatchBytes+size)
				rows += len(batch)
			}
			require.Equal(t, 100, rows)
			require.NoError(t, run.err)
		})
	}
}

// limitedStream runs query with a memory limit and returns the largest total it
// was granted.
func limitedStream(t *testing.T, exec *StorageExecutor, query string, params map[string]interface{}, limit int64) (stream *ResultStream, granted int64, result *ExecuteResult, err error) {
	t.Helper()
	stream = NewResultStream(1000, nil)
	stream.LimitMemory(func(total int64) error {
		if total > limit {
			return errMemoryRefused
		}
		granted = max(granted, total)
		return nil
	})
	result, err = exec.Execute(WithResultStream(transportread.Claim(t.Context()), stream), query, params)
	stream.Finish()
	return stream, granted, result, err
}

var errMemoryRefused = errors.New("no memory")

// The statement asks the limit when a stage keeps a row, with what the row
// really holds, whatever the RETURN makes of it. A refusal is its error, ends its
// transaction, and comes long before the last row.
func TestResultStreamAsksTheMemoryLimitWhileItGrows(t *testing.T) {
	const size, limit = 128 << 10, 2 << 20
	params := map[string]interface{}{"t": strings.Repeat("x", 10_000)}
	exec, _ := largeItemExecutor(t, 80, size)
	for _, query := range []string{
		"MATCH (n:Item) WITH n ORDER BY n.k RETURN n",
		"MATCH (n:Item) WITH n ORDER BY n.k RETURN n.v",
		"MATCH (n:Item) WITH n AS m ORDER BY m.k RETURN m.v AS v",
		"MATCH (n:Item) WITH n ORDER BY n.k RETURN *",
		"MATCH (n:Item) WITH DISTINCT n.v AS v RETURN v",
		"MATCH (n:Item) RETURN n ORDER BY n.k",
		"MATCH (n:Item) RETURN n ORDER BY rand()",
		"MATCH (n:Item) RETURN * ORDER BY n.k",
		"MATCH (n:Item) RETURN [n] AS a ORDER BY n.k",
		"MATCH (n:Item) RETURN {item: n} AS m ORDER BY n.k",
		"MATCH (n:Item) RETURN n.v + '!' AS v ORDER BY n.k",
		"MATCH (n:Item) RETURN DISTINCT n.v AS v",
		"MATCH (n:Item) RETURN n LIMIT 1000",
		"MATCH (n:Item) RETURN n.v AS v, n.k AS k ORDER BY k",
		"MATCH (n:Item) CALL (n) { RETURN n.v + '?' AS v } RETURN v",
		"UNWIND range(1, 2000) AS i RETURN toString(i) + $t AS v ORDER BY v",
		"UNWIND range(1, 2000) AS i RETURN toString(i) + $t AS v LIMIT 1000",
		"UNWIND range(1, 2000) AS i WITH i, toString(i) + $t AS v ORDER BY i RETURN v",
		"UNWIND range(1, 2000) AS i CALL (i) { RETURN toString(i) + $t AS v } RETURN v",
		"UNWIND range(1, 2000) AS i RETURN toString(i) + $t AS v UNION RETURN 'x' AS v",
		"UNWIND range(1, 100) AS i RETURN toString(i) + $t AS v UNION ALL UNWIND range(1, 100) AS i RETURN toString(i) + $t AS v UNION ALL UNWIND range(1, 100) AS i RETURN toString(i) + $t AS v",
	} {
		stream, granted, result, err := limitedStream(t, exec, query, params, limit)
		require.ErrorIs(t, err, errMemoryRefused, query)
		require.True(t, EndsTransaction(err), query)
		require.Nil(t, result, query)
		require.Greater(t, granted, int64(limit-size-2*heldMemoryStep), query)
		require.Less(t, stream.held.values.Bytes(), int64(limit+2*size), "%s: refused before it had grown further", query)
	}
	require.Zero(t, heldStatements.Load())
}

// What a statement no longer holds, or holds more than once, does not count.
func TestMemoryLimitCountsWhatIsHeld(t *testing.T) {
	const size, limit = 128 << 10, 3 << 20
	exec, _ := largeItemExecutor(t, 10, size)
	for _, tc := range []struct {
		query string
		rows  int
		most  int64
	}{
		{"MATCH (n:Item) UNWIND range(1, 50) AS i RETURN n ORDER BY i", 500, 1500 << 10},
		{"MATCH (n:Item) UNWIND range(1, 50) AS i RETURN n, n.v AS v, [n] AS l ORDER BY i", 500, 1700 << 10},
		{"MATCH (n:Item) UNWIND range(1, 4) AS i RETURN n", 40, 1500 << 10},
		{"MATCH (n:Item) WITH n.v + 'a' AS v WITH v + 'b' AS v WITH v + 'c' AS v WITH v + 'd' AS v ORDER BY v RETURN v", 10, 2800 << 10}, // the sort's input and output
		{"UNWIND range(1, 200) AS i CALL (i) { MATCH (n:Item) WITH n ORDER BY n.k LIMIT 1 RETURN n.k AS k } RETURN k", 200, 1500 << 10},
		{"MATCH (n:Item) RETURN count(n.v) AS c", 1, 1500 << 10},
	} {
		stream, granted, result, err := limitedStream(t, exec, tc.query, nil, limit)
		require.NoError(t, err, tc.query)
		require.Len(t, result.Rows, tc.rows, tc.query)
		require.LessOrEqual(t, granted, tc.most, tc.query)
		// In the end exactly the answer is granted.
		require.Equal(t, stream.held.values.Bytes(), stream.held.granted, tc.query)
	}
	_, granted, _, err := limitedStream(t, exec, "UNWIND [1] AS i RETURN i", nil, limit)
	require.NoError(t, err)
	require.LessOrEqual(t, granted, int64(heldMemoryStep))
}

// A large answer is not kept twice, and a refused one not at all.
func TestLargeAnswersAreNotCached(t *testing.T) {
	params := map[string]interface{}{"t": strings.Repeat("x", 10_000)}
	for rows, cached := range map[int]int{10: 1, 1000: 0} {
		for _, limit := range []int64{64 << 20, 1 << 20} {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"), QueryCachePolicy{MaxEntries: 8, TTL: time.Minute})
			_, _, _, err := limitedStream(t, exec, fmt.Sprintf("UNWIND range(1, %d) AS i RETURN toString(i) + $t AS v ORDER BY v", rows), params, limit)
			require.Equal(t, rows == 1000 && limit == 1<<20, err != nil)
			_, _, entries, _, _ := exec.cache.Stats()
			require.Equal(t, cached, entries, "%d rows", rows)
		}
	}
}

// The rows of a stream are sized as the client gets them. The client's copy of a
// row refers to one copy of a node, in a path and in several columns; copies that
// different rows get count each.
func TestStreamedCopiesAreCounted(t *testing.T) {
	node := &storage.Node{ID: "test:a", Properties: map[string]interface{}{"v": make([]float64, 128<<10)}}
	path := PathResult{Nodes: []*storage.Node{node, node}}
	stream := NewResultStream(10, nil)
	exec, _ := newStreamTestExecutor(t, 0)
	row := func() []interface{} { return []interface{}{node, node, []interface{}{node}, path} }
	require.True(t, stream.emit(t.Context(), exec, row()))
	copied := stream.buffered[0]
	require.NotSame(t, node, copied[0])
	require.Same(t, copied[0], copied[1])
	require.Same(t, copied[0], copied[2].([]interface{})[0])
	require.Same(t, copied[0], copied[3].(PathResult).Nodes[1])
	require.InDelta(t, 1<<20, stream.openBytes, 2000)
	require.True(t, stream.emit(t.Context(), exec, row()))
	require.NotSame(t, copied[0], stream.buffered[1][0])
	require.InDelta(t, 2<<20, stream.openBytes, 4000)
}

// A stream to a transport keeps nothing of the rows that have gone out: neither
// the rows nor the order of their maps.
func TestStreamKeepsNothingOfRowsThatWentOut(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 0)
	stream := NewResultStream(1000, nil)
	most := int64(0)
	stream.LimitMemory(func(total int64) error { most = max(most, total); return nil })
	var result *ExecuteResult
	var err error
	go func() {
		defer stream.Finish()
		result, err = exec.Execute(WithResultStream(transportread.Claim(t.Context()), stream), "UNWIND range(1, 100000) AS i RETURN {a: i, b: [i]} AS m", nil)
	}()
	<-stream.Started()
	rows := 0
	for done := false; !done; {
		var batch [][]interface{}
		batch, done = stream.NextBatch(1000)
		rows += len(batch)
	}
	require.NoError(t, err)
	require.Equal(t, 100000, rows)
	require.Empty(t, result.MapKeyOrders)
	require.Less(t, most, int64(2<<20))
}

// streamableReturn is the one decision whether a RETURN streams. It has the
// window of this run.
func TestStreamableReturn(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 0)
	all := rowWindow{limit: -1}
	for _, tc := range []struct {
		clause  string
		window  rowWindow
		streams bool
	}{
		{"RETURN n", all, true},
		{"RETURN *", all, true},
		{"RETURN n.k AS k SKIP 5", rowWindow{skip: 5, limit: -1}, true},
		{"RETURN n SKIP 1 + 1 LIMIT 10 + 1", rowWindow{skip: 2, limit: 11}, true},
		{"RETURN n LIMIT toInteger(rand() * 0) + 20", rowWindow{limit: 20}, true},
		{"RETURN n LIMIT 10", rowWindow{limit: 10}, false},
		{"RETURN n LIMIT 0", rowWindow{}, false},
		{"RETURN n LIMIT -1", all, false},
		{"RETURN n SKIP -1", all, false},
		{"RETURN n ORDER BY n.k", all, false},
		{"RETURN n ORDER BY rand()", all, false},
		{"RETURN DISTINCT n", all, false},
		{"RETURN count(n) AS c", all, false},
	} {
		window, usable, streams := exec.streamableReturn(t.Context(), tc.clause, 10)
		require.Equal(t, tc.window, window, tc.clause)
		require.Equal(t, tc.streams, streams, tc.clause)
		require.Equal(t, !strings.HasSuffix(tc.clause, "-1"), usable, tc.clause)
	}
}

// In an explicit transaction a read streams too, with what the transaction wrote.
func TestResultStreamInAnExplicitTransaction(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 300)
	for _, statement := range []string{"BEGIN", "UNWIND range(300, 399) AS i CREATE (:Item {k: i})", "MATCH (n:Item {k: 0}) SET n.k = -1"} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	run := executeStreamed(t.Context(), exec, "MATCH (n:Item) RETURN n.k AS k", 10)
	require.True(t, run.stream.streamed())
	rows, done := run.stream.Next(-1)
	require.True(t, done)
	require.NoError(t, run.err)
	seen := map[int64]bool{}
	for _, row := range rows {
		seen[row[0].(int64)] = true
	}
	require.Len(t, rows, 400)
	require.Len(t, seen, 400)
	require.True(t, seen[-1] && seen[399] && !seen[0])

	// Giving up a statement does not end its transaction.
	ctx, cancel := context.WithCancel(t.Context())
	run = executeStreamed(ctx, exec, "MATCH (n:Item) RETURN n.k AS k", 10)
	run.stream.Next(20)
	cancel()
	<-run.stream.Done()
	require.ErrorIs(t, run.err, context.Canceled)
	_, err := exec.Execute(t.Context(), "COMMIT", nil)
	require.NoError(t, err)
	result, err := exec.Execute(t.Context(), "MATCH (n:Item) RETURN count(n) AS c", nil)
	require.NoError(t, err)
	require.Equal(t, int64(400), result.Rows[0][0])
}
