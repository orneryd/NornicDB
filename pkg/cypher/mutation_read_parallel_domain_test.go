package cypher

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// This observer schedules only the initial DFS cancellation check, outside
// storage locks. It delegates cancellation and never substitutes an error.
// A worker blocked here cannot supply the second arrival itself.
type mutationParallelDomainContext struct {
	context.Context
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	arrivals atomic.Int64
	captures atomic.Int64
}

func (probe *mutationParallelDomainContext) unblock() {
	probe.once.Do(func() { close(probe.release) })
}

func (probe *mutationParallelDomainContext) Err() error {
	if err := probe.Context.Err(); err != nil {
		return err
	}
	var pcs [96]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
	worker, capture, native, directDFS := false, false, false, false
	previous := ""
	for {
		frame, more := frames.Next()
		name := frame.Function
		worker = worker || strings.HasSuffix(name, ".(*StorageExecutor).traverseGraphParallel.func1")
		capture = capture || strings.HasSuffix(name, ".(*mutationDerivedDomain).capture")
		native = native || strings.Contains(name, "/pkg/storage.")
		// Adjacency/native Err calls have findPaths as an ancestor too. They
		// MUST NOT enter this blocking gate: require its immediate caller to
		// be traversalCancelled, and reject every storage frame altogether.
		if strings.HasSuffix(name, ".(*StorageExecutor).findPaths") &&
			strings.HasSuffix(previous, ".(*TraversalContext).traversalCancelled") {
			directDFS = true
		}
		previous = name
		if !more {
			break
		}
	}
	if worker && capture {
		// Observation only: this path can hold a Native mutex.
		probe.captures.Add(1)
	}
	if worker && directDFS && !native && probe.arrivals.Add(1) <= 2 {
		probe.entered <- struct{}{}
		select {
		case <-probe.release:
		case <-probe.Context.Done():
		}
	}
	return probe.Context.Err()
}

func TestMutationDerivedDomainActualParallelWorkers(t *testing.T) {
	testMutationDerivedDomainActualParallel(t, false)
}

func TestMutationDerivedDomainActualParallelCancellation(t *testing.T) {
	testMutationDerivedDomainActualParallel(t, true)
}

func testMutationDerivedDomainActualParallel(t *testing.T, cancelWorkers bool) {
	t.Helper()
	restoreParallelConfigAfter(t)
	SetParallelConfig(ParallelConfig{Enabled: true, MaxWorkers: 2, MinBatchSize: 1})
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 2 << 20})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})",
		"CREATE (:Left {id:'l0',k:0})-[:C]->(:Right {id:'old0',k:0}), (:Left {id:'l1',k:0})-[:C]->(:Right {id:'old1',k:0}), (:Right {id:'new0',k:5}), (:Right {id:'new1',k:5})",
	})
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	for _, query := range []string{
		held,
		"MATCH (a:Left {id:'l0'}),(b:Right {id:'new0'}) CREATE (a)-[:C]->(b)",
		"MATCH (a:Left {id:'l1'}),(b:Right {id:'new1'}) CREATE (a)-[:C]->(b)",
		"COMMIT",
	} {
		_, err := peer.Execute(ctx, query, nil)
		require.NoError(t, err, query)
	}
	_, err := writer.Execute(ctx, held, nil)
	require.NoError(t, err)
	wrapper, ok := nativeTransactionView(writer.storage)
	require.True(t, ok)
	require.True(t, wrapper.MutationReadOwner().MutationPopulationNeedsCheck(), "the newer holder must advance the pinned writer cut")

	work, cancelWork := context.WithCancel(ctx)
	probe := &mutationParallelDomainContext{Context: work, entered: make(chan struct{}, 2), release: make(chan struct{})}
	done := make(chan struct{})
	var result *ExecuteResult
	var actionErr error
	defer func() {
		cancelWork()
		probe.unblock()
		// Never close the Native fixture or refund its pools with surviving
		// workers. The enclosing test timeout diagnoses a broken join.
		<-done
	}()
	go func() {
		defer close(done)
		result, actionErr = writer.Execute(probe,
			"MATCH (a:Left)-[r:C*1..2]->(b:Right) WHERE a.k+b.k>10 WITH count(r) AS total MATCH (m:Doc {id:'m'}) SET m.copy=total RETURN m.copy", nil)
	}()
	for arrival := 0; arrival < 2; arrival++ {
		select {
		case <-probe.entered:
		case <-done:
			t.Fatalf("query ended before two actual parallel DFS workers arrived: %v", actionErr)
		case <-ctx.Done():
			t.Fatal("parallel DFS barrier was not reached:", ctx.Err())
		}
	}
	require.Equal(t, int64(2), probe.arrivals.Load(), "both workers are simultaneously held at the lock-free DFS boundary")
	if cancelWorkers {
		cancelWork()
	}
	probe.unblock()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("parallel query did not join:", ctx.Err())
	}
	if cancelWorkers {
		require.ErrorIs(t, actionErr, context.Canceled)
		_, err = writer.Execute(ctx, "COMMIT", nil)
		require.Error(t, err, "ignored cancellation cannot publish the earlier holder write")
	} else {
		require.NoError(t, actionErr)
		require.Equal(t, [][]any{{int64(0)}}, result.Rows)
		require.Positive(t, probe.captures.Load(), "a selected Native population conflict was captured on an actual traversal worker")
		_, err = writer.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err)
	}
	observed, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN m.copy,t.taken", nil)
	require.NoError(t, err)
	if cancelWorkers {
		require.Equal(t, [][]any{{int64(-1), int64(1)}}, observed.Rows)
	} else {
		require.Equal(t, [][]any{{int64(0), int64(2)}}, observed.Rows)
	}
	edges, err := setup.Execute(ctx, "MATCH (:Left)-[r:C]->(:Right) RETURN count(r)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(4)}}, edges.Rows, "both peer insertions remain durable")
	requirePoolsEmpty(t, "test")
}
