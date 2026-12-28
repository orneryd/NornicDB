package cypher

import (
	"context"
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

// A page above the threshold streams for whole nodes as for their properties; a
// shorter one keeps its fast path.
func TestLongPageOfWholeNodesStreams(t *testing.T) {
	exec, _ := largeItemExecutor(t, 1200, 100)
	for query, streams := range map[string]bool{
		"MATCH (n:Item) RETURN n LIMIT 2000":        true,
		"MATCH (n) RETURN n LIMIT 1100":             true,
		"MATCH (n:Item) RETURN n.v AS v LIMIT 2000": true,
		"MATCH (n:Item) RETURN n LIMIT 1000":        false,
	} {
		run := executeStreamed(t.Context(), exec, query, 1000)
		require.Equal(t, streams, run.stream.streamed(), query)
		if !streams {
			require.Len(t, run.result.Rows, 1000)
			continue
		}
		rows, done := run.stream.Next(-1)
		require.True(t, done)
		require.NoError(t, run.err)
		require.Len(t, rows, map[bool]int{true: 1100, false: 1200}[strings.Contains(query, "1100")], query)
	}
}

// Nothing in the client's row is the statement's own, wherever a node stands in it, and
// another row has its own copies.
func TestStreamedRowsOwnTheirValues(t *testing.T) {
	node := &storage.Node{ID: "test:a", Properties: map[string]interface{}{"v": make([]float64, 8)}}
	path := PathResult{Nodes: []*storage.Node{node, node}}
	stream := NewResultStream(10, nil)
	exec, _ := newStreamTestExecutor(t, 0)
	row := func() []interface{} { return []interface{}{node, node, []interface{}{node}, path} }
	require.True(t, stream.emit(t.Context(), exec, row()))
	copied := stream.buffered[0]
	for _, own := range []interface{}{copied[0], copied[1], copied[2].([]interface{})[0], copied[3].(PathResult).Nodes[0], copied[3].(PathResult).Nodes[1]} {
		require.NotSame(t, node, own)
	}
	require.True(t, stream.emit(t.Context(), exec, row()))
	require.NotSame(t, copied[0], stream.buffered[1][0])
}

// A stream to a transport keeps nothing of the rows that have gone out: neither
// the rows nor the order of their maps.
func TestStreamKeepsNothingOfRowsThatWentOut(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 0)
	stream := NewResultStream(1000, nil)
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
	require.Empty(t, stream.buffered)
	require.Empty(t, stream.tail)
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

// Rows that share a large value cost little until each gets its own copy. They get
// it one by one, when they go into a batch, and a batch ends with its bytes, also for the
// rows from before the start.
func TestSharedRowsAreCopiedBatchByBatch(t *testing.T) {
	const size = 800_000 // the store takes values below 1 MiB
	exec, _ := newStreamTestExecutor(t, 0)
	numbers := make([]float64, size/8)
	_, err := exec.Execute(t.Context(), "CREATE (:Shared {v: $v, k: 1})", map[string]interface{}{"v": numbers})
	require.NoError(t, err)
	for _, value := range []string{"n.v", "n", "[n.v]", "{a: n, b: [n]}"} {
		t.Run(value, func(t *testing.T) {
			run := executeStreamed(transportread.Claim(t.Context()), exec, "MATCH (n:Shared) UNWIND range(1, 1500) AS i RETURN "+value+" AS v, i", 1000)
			require.NoError(t, run.errIfDone())
			require.True(t, run.stream.streamed())
			first, done := run.stream.NextBatch(1000)
			require.False(t, done)
			require.LessOrEqual(t, len(first), 2)
			rows := len(first)
			for !done && rows < 20 {
				var batch [][]interface{}
				batch, done = run.stream.NextBatch(1000)
				require.LessOrEqual(t, len(batch), 2)
				rows += len(batch)
			}
			run.stream.Next(-1)
			<-run.stream.Done()
			require.NoError(t, run.err)
		})
	}
}

// Between the rows that came with the start and the consumer's first demand the statement
// makes no other row, however long the consumer takes.
func TestNoRowIsMadeBeforeTheFirstDemand(t *testing.T) {
	exec, engine := newStreamTestExecutor(t, 300)
	engine.visited.Store(0)
	run := executeStreamed(transportread.Claim(t.Context()), exec, "MATCH (n:Item) RETURN n.k AS k", 10)
	require.NoError(t, run.errIfDone())
	require.Never(t, func() bool { return engine.visited.Load() > 11 }, 200*time.Millisecond, 10*time.Millisecond)
	require.Equal(t, int64(11), engine.visited.Load(), "the rows are counted")
	first, done := run.stream.NextBatch(1000)
	require.False(t, done)
	require.Len(t, first, 10)
	require.LessOrEqual(t, engine.visited.Load(), int64(21), "one batch ahead")
	rest, done := run.stream.Next(-1)
	require.True(t, done)
	require.Len(t, rest, 290)
	<-run.stream.Done()
	require.NoError(t, run.err)
}
