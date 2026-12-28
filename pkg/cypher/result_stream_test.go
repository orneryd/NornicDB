package cypher

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// countingScanEngine counts the nodes its label scans hand out, and can
// make them fail.
type countingScanEngine struct {
	*storage.MemoryEngine
	visited atomic.Int64
	// failAfter makes a scan fail after that many nodes (0: never).
	failAfter atomic.Int64
}

// Pin the optional capability: a signature drift must fail compilation.
var _ storage.ScopedLabelNodeReader = (*countingScanEngine)(nil)

func (c *countingScanEngine) StreamNodesByLabelProjectedInScope(ctx context.Context, scope, label string, properties []string, visit func(*storage.Node) error) error {
	seen := int64(0)
	return c.MemoryEngine.StreamNodesByLabelProjectedInScope(ctx, scope, label, properties, func(node *storage.Node) error {
		c.visited.Add(1)
		seen++
		if limit := c.failAfter.Load(); limit > 0 && seen > limit {
			return errors.New("scan failed")
		}
		return visit(node)
	})
}

type streamedExecution struct {
	stream *ResultStream
	result *ExecuteResult
	err    error
}

// errIfDone can be used in diagnostics before the stream has finished. Done
// publishes Execute's outcome; Started only publishes the stream's metadata.
func (run *streamedExecution) errIfDone() error {
	select {
	case <-run.stream.Done():
		return run.err
	default:
		return nil
	}
}

// executeStreamed runs query with a result stream of the given threshold
// on its own goroutine, as Bolt does, and returns once the statement
// started streaming or finished.
func executeStreamed(ctx context.Context, exec *StorageExecutor, query string, threshold int) *streamedExecution {
	run := &streamedExecution{stream: NewResultStream(threshold, nil)}
	go func() {
		defer run.stream.Finish()
		run.result, run.err = exec.Execute(WithResultStream(ctx, run.stream), query, nil)
	}()
	select {
	case <-run.stream.Started():
	case <-run.stream.Done():
	}
	return run
}

func newStreamTestExecutor(t *testing.T, items int) (*StorageExecutor, *countingScanEngine) {
	t.Helper()
	engine := &countingScanEngine{MemoryEngine: newTestMemoryEngine(t)}
	exec := NewStorageExecutor(storage.NewNamespacedEngine(engine, "test"))
	_, err := exec.Execute(context.Background(), fmt.Sprintf("UNWIND range(0, %d) AS i CREATE (:Item {k: i})", items-1), nil)
	require.NoError(t, err)
	return exec, engine
}

func TestExecuteStreamedErrorPublication(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 1)
	for _, tc := range []struct {
		query   string
		wantErr bool
	}{
		{"UNWIND range(1, 100) AS i RETURN i", false},
		{"UNWIND range(1, 100) AS i RETURN 10 / (i - 50) AS x", true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			run := executeStreamed(ctx, exec, tc.query, 1)
			defer func() { cancel(); <-run.stream.Done() }()
			require.True(t, run.stream.streamed())
			require.NoError(t, run.errIfDone(), "reading diagnostics must not wait for stream demand")
			consumed := make(chan struct{})
			go func() {
				run.stream.Next(-1)
				close(consumed)
			}()
			for {
				_ = run.errIfDone()
				select {
				case <-run.stream.Done():
					<-consumed
					if tc.wantErr {
						require.ErrorContains(t, run.errIfDone(), "/ by zero")
					} else {
						require.NoError(t, run.errIfDone())
					}
					return
				default:
					runtime.Gosched()
				}
			}
		})
	}
}

// A streamed read produces rows, and reads the label, only as far as they
// are consumed (#939); every row arrives once, and Execute returns the
// statement's outcome without the rows.
func TestResultStreamReadsOnlyWhatIsConsumed(t *testing.T) {
	exec, engine := newStreamTestExecutor(t, 5000)
	engine.visited.Store(0)
	run := executeStreamed(context.Background(), exec, "MATCH (n:Item) RETURN n.k AS k", 10)
	select {
	case <-run.stream.Started():
	default:
		t.Fatalf("statement did not stream: %v", run.err)
	}
	require.Equal(t, []string{"k"}, run.stream.Columns())
	first, done := run.stream.Next(20)
	require.False(t, done)
	require.Len(t, first, 20)
	require.Less(t, engine.visited.Load(), int64(2500), "the scan ran ahead of the rows consumed")

	rest, done := run.stream.Next(-1)
	require.True(t, done)
	seen := make(map[int64]bool)
	for _, row := range append(first, rest...) {
		k := row[0].(int64)
		require.False(t, seen[k], "row %d twice", k)
		seen[k] = true
	}
	require.Len(t, seen, 5000)
	<-run.stream.Done()
	require.NoError(t, run.err)
	require.Empty(t, run.result.Rows)
	require.True(t, run.stream.streamed())
}

// Statements the stream doesn't take, or that end within the threshold,
// return their whole result; a subquery's or a UNION branch's RETURN is not
// the statement's. Every statement returns all its rows once.
func TestResultStreamLeavesOtherStatementsWhole(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 300)
	for _, tc := range []struct {
		query    string
		rows     int
		streamed bool
	}{
		{"MATCH (n:Item) RETURN n.k AS k", 300, true},
		{"MATCH (n:Item) WITH n RETURN n.k AS k", 300, true},
		{"UNWIND range(1, 1000) AS i RETURN i", 1000, true},
		{"MATCH (n:Item) CALL { WITH n RETURN n.k AS j } RETURN j AS k", 300, true},
		{"MATCH (n:Item) RETURN n.k AS k ORDER BY k", 300, false},
		{"MATCH (n:Item) RETURN count(n) AS c", 1, false},
		{"MATCH (n:Item) WHERE n.k < 5 RETURN n.k AS k", 5, false},
		{"MATCH (n:Item) RETURN DISTINCT n.k % 7 AS k", 7, false},
		{"MATCH (n:Item) RETURN n.k AS k LIMIT 100", 100, false},
		{"MATCH (n:Item) RETURN n.k AS k LIMIT 150", 150, true},
		{"MATCH (n:Item) RETURN n.k AS k SKIP 50", 250, true},
		{"MATCH (n:Item) RETURN n.k AS k SKIP 50 LIMIT 5000", 250, true},
		{"MATCH (n:Item) RETURN n.k AS k SKIP 280 LIMIT 5000", 20, false},
		{"UNWIND range(1, 1000) AS i WITH i ORDER BY i RETURN i LIMIT 400", 400, true},
		{"MATCH (n:Item) RETURN *", 300, true},
		{"MATCH (n:Item) RETURN *, n.k AS k", 300, true},
		{"MATCH (n:Item) RETURN *, count(*) AS c", 300, false},
		{"MATCH (n:Item) RETURN n.k AS k ORDER BY k LIMIT 200", 200, false},
		{"MATCH (n:Item) SET n.seen = true RETURN n.k AS k", 300, false},
		{"MATCH (`odd name`:Item) RETURN `odd name`.k AS k", 300, false},
		{"MATCH (n:Item) RETURN n.k AS k UNION ALL MATCH (n:Item) RETURN n.k AS k", 600, false},
	} {
		run := executeStreamed(context.Background(), exec, tc.query, 100)
		var got int
		select {
		case <-run.stream.Started():
			streamed, done := run.stream.Next(-1)
			require.True(t, done, tc.query)
			got = len(streamed)
			<-run.stream.Done()
			require.Len(t, streamed[0], len(run.stream.Columns()), tc.query)
			require.True(t, tc.streamed, "%s streamed", tc.query)
		default:
			<-run.stream.Done()
			require.False(t, tc.streamed, "%s did not stream", tc.query)
			if run.result != nil {
				got = len(run.result.Rows)
			}
		}
		require.NoError(t, run.err, tc.query)
		require.Equal(t, tc.rows, got, tc.query)
	}
}

// The streamed columns are the ones the client named, as without a
// stream.
func TestResultStreamColumnsAreTheClients(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 50)
	const query = "MATCH (n:Item)   RETURN n.k  +  1, n.k*2 AS doubled"
	// Streamed first: a streamed result is not cached, and a cached one
	// is never streamed.
	run := executeStreamed(context.Background(), exec, query, 10)
	<-run.stream.Started()
	rows, done := run.stream.Next(-1)
	require.True(t, done)
	require.Len(t, rows, 50)
	whole, err := exec.Execute(context.Background(), query, nil)
	require.NoError(t, err)
	require.Equal(t, whole.Columns, run.stream.Columns())
	require.Len(t, whole.Rows, 50)
}

// An error after the stream started is Execute's error, after the rows
// before it; cancelling the context stops the statement.
func TestResultStreamErrorsAndCancellation(t *testing.T) {
	exec, _ := newStreamTestExecutor(t, 1)
	run := executeStreamed(context.Background(), exec, "UNWIND range(1, 100) AS i RETURN 10 / (i - 50) AS x", 10)
	<-run.stream.Started()
	rows, done := run.stream.Next(-1)
	require.True(t, done)
	require.Len(t, rows, 49)
	<-run.stream.Done()
	require.Error(t, run.err)
	require.Contains(t, run.err.Error(), "/ by zero")

	ctx, cancel := context.WithCancel(context.Background())
	run = executeStreamed(ctx, exec, "UNWIND range(1, 100000) AS i RETURN i", 10)
	<-run.stream.Started()
	_, done = run.stream.Next(5)
	require.False(t, done)
	cancel()
	<-run.stream.Done()
	require.True(t, errors.Is(run.err, context.Canceled), "err = %v", run.err)
}

// An error making the row after the first threshold rows is past them: the
// stream starts with those rows and Execute returns the error, for a
// projection and for a scan alike. One row earlier, the statement fails
// before streaming, as before (#939).
func TestResultStreamErrorRightAfterTheThreshold(t *testing.T) {
	exec, engine := newStreamTestExecutor(t, 20)
	run := executeStreamed(context.Background(), exec, "UNWIND range(1, 100) AS i RETURN 10 / (i - 11) AS x", 10)
	<-run.stream.Started()
	rows, done := run.stream.Next(-1)
	require.True(t, done)
	require.Len(t, rows, 10)
	<-run.stream.Done()
	require.ErrorContains(t, run.err, "/ by zero")

	run = executeStreamed(context.Background(), exec, "UNWIND range(1, 100) AS i RETURN 10 / (i - 10) AS x", 10)
	<-run.stream.Done()
	require.False(t, run.stream.streamed())
	require.ErrorContains(t, run.err, "/ by zero")

	engine.failAfter.Store(10)
	run = executeStreamed(context.Background(), exec, "MATCH (n:Item) RETURN n.k AS k", 10)
	<-run.stream.Started()
	rows, done = run.stream.Next(-1)
	require.True(t, done)
	require.Len(t, rows, 10)
	<-run.stream.Done()
	require.ErrorContains(t, run.err, "scan failed")
}

func TestFineGrainedResultStreamLimitsLabelReadsToDemand(t *testing.T) {
	exec, engine := newStreamTestExecutor(t, 1000)
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "database", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, DatabaseID: "test"}},
			{ID: "traverse", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Item"}}},
			{ID: "key", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"k"}}},
		},
		Assignments: map[string][]string{"reader": {"database", "traverse", "key"}},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(auth.WithFineGrainedRequest(t.Context(), &auth.FineGrainedRequest{
		Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(name string) string { return name },
	}))
	engine.visited.Store(0)
	run := executeStreamed(ctx, exec, "MATCH (n:Item) RETURN n.k AS k", 10)
	defer func() { cancel(); <-run.stream.Done() }()
	require.NoError(t, run.errIfDone())
	require.True(t, run.stream.streamed())
	rows, done := run.stream.Next(100)
	require.False(t, done)
	require.Len(t, rows, 100)
	for _, row := range rows {
		require.IsType(t, int64(0), row[0])
	}
	require.GreaterOrEqual(t, engine.visited.Load(), int64(100), "the authorized read must reach the label iterator")
	// The stream buffers threshold+1 rows and produces up to one batch ahead.
	require.LessOrEqual(t, engine.visited.Load(), int64(11+2*100), "the first page must not hydrate the label")
}

// A clause that takes its rows one by one gets them while the scan reads: an
// error in the first row ends the scan there, with a stream and without one, and
// with the list of all matches there would be nothing left to read.
func TestScanFeedsTheNextClause(t *testing.T) {
	exec, engine := newStreamTestExecutor(t, 300)
	for _, query := range []string{
		"MATCH (n:Item) UNWIND [1 / (n.k - n.k)] AS x RETURN count(*) AS c",
		"MATCH (n:Item) UNWIND [1 / (n.k - n.k)] AS x RETURN x, count(*) AS c ORDER BY c",
		"MATCH (n:Item) UNWIND [n.k] AS x UNWIND [1 / (x - x)] AS y RETURN count(*) AS c",
	} {
		engine.visited.Store(0)
		_, err := exec.Execute(t.Context(), query, nil)
		require.ErrorContains(t, err, "/ by zero", query)
		require.LessOrEqual(t, engine.visited.Load(), int64(2), query)
		run := executeStreamed(t.Context(), exec, query, 10)
		<-run.stream.Done()
		require.ErrorContains(t, run.err, "/ by zero", query)
	}
	_, err := exec.Execute(t.Context(), "UNWIND range(0, 9) AS i CREATE (:Two:Labels {k: i, list: [i, i + 1]})", nil)
	require.NoError(t, err)
	for query, want := range map[string][][]interface{}{
		"MATCH (n:Two) UNWIND labels(n) AS l RETURN l, count(*) AS c ORDER BY l":                            {{"Labels", int64(10)}, {"Two", int64(10)}},
		"MATCH (n:Two) UNWIND n.list AS i WITH i WHERE i > 8 RETURN i, count(*) AS c ORDER BY i":            {{int64(9), int64(2)}, {int64(10), int64(1)}},
		"MATCH (n:Two) UNWIND [] AS i RETURN count(*) AS c":                                                 {{int64(0)}},
		"MATCH (n:Two) UNWIND n.list AS i MATCH (m:Two {k: i}) RETURN count(m) AS c":                        {{int64(19)}},
		"MATCH (n:Two) UNWIND n.list AS i RETURN 1 AS one SKIP 19":                                          {{int64(1)}},
		"MATCH (n:Two) RETURN 1 AS one SKIP 9 LIMIT 5":                                                      {{int64(1)}},
		"MATCH (n:Two) RETURN n.k AS k SKIP 10 LIMIT 5":                                                     {},
		"UNWIND [1, 2] AS a CALL (a) { MATCH (n:Two) UNWIND n.list AS i RETURN count(*) AS c } RETURN a, c": {{int64(1), int64(20)}, {int64(2), int64(20)}},
		"MATCH (n:Two {k: 3}) RETURN COUNT { MATCH (n) UNWIND n.list AS i RETURN i } AS c":                  {{int64(2)}},
		"MATCH (n:Two {k: 3}) RETURN COUNT { MATCH (n) RETURN n.k SKIP 1 } AS c":                            {{int64(0)}},
	} {
		result, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err, query)
		require.ElementsMatch(t, want, result.Rows, query)
	}
	// A clause that writes sees none of what it writes.
	result, err := exec.Execute(t.Context(), "MATCH (n:Two) UNWIND n.list AS i CREATE (:Two {k: i, list: [1]}) RETURN count(*) AS c", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(20)}}, result.Rows)
}
