package nornicdb

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// testPause stands in for the database's state, which the worker asks.
type testPause struct{ atomic.Bool }

func (p *testPause) set(worker *EmbedWorker, paused bool) {
	p.Store(paused)
	worker.pauseChanged()
}

func pausableIdleWorker(t *testing.T, workers int) (*EmbedWorker, *idleCountingEngine, *testPause) {
	t.Helper()
	worker, store := idleTestWorker(t, workers)
	pause := &testPause{}
	worker.config.Paused = pause.Load
	return worker, store, pause
}

// gatedEmbedder holds each provider request until released, so a test can pause while a
// node is in work.
type gatedEmbedder struct {
	*mockEmbedder
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	last    atomic.Value // the last text asked for
}

func newGatedEmbedder() *gatedEmbedder {
	return &gatedEmbedder{mockEmbedder: newMockEmbedder(), entered: make(chan struct{}, 16), release: make(chan struct{})}
}

func (g *gatedEmbedder) wait(ctx context.Context) {
	select {
	case g.entered <- struct{}{}:
	default:
	}
	select {
	case <-g.release:
	case <-ctx.Done():
	}
}

func (g *gatedEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	g.wait(ctx)
	return g.mockEmbedder.Embed(ctx, text)
}

func (g *gatedEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	g.last.Store(texts[len(texts)-1])
	g.wait(ctx)
	return g.mockEmbedder.EmbedBatch(ctx, texts)
}

func (g *gatedEmbedder) open() { g.once.Do(func() { close(g.release) }) }

func awaitProviderRequest(t *testing.T, gated *gatedEmbedder) {
	t.Helper()
	fixtureowner.WaitForBarrier(t, gated.entered, 3*time.Second, nil, "the worker never sent the provider request")
}

// pausedQuiet asserts that paused workers neither read the queue nor scan the store,
// whatever is written meanwhile.
func pausedQuiet(t *testing.T, store *idleCountingEngine, during func()) {
	t.Helper()
	claims, refreshes := store.claims.Load(), store.refreshes.Load()
	if during != nil {
		during()
	}
	time.Sleep(1500 * time.Millisecond) // longer than the wait under foreground pressure
	require.Equal(t, claims, store.claims.Load(), "a paused worker must not read the queue")
	require.Equal(t, refreshes, store.refreshes.Load(), "a paused worker must not scan the store")
}

// Paused, workers take no node; the nodes queued meanwhile stay pending and are all
// embedded once resumed.
func TestEmbedWorkerPauseHoldsBacklogUntilResume(t *testing.T) {
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers_%d", workers), func(t *testing.T) {
			worker, store, pause := pausableIdleWorker(t, workers)
			waitForIdleStartup(t, worker, store)
			idleTestCreate(t, store, "before")
			worker.Enqueue("before")
			require.Eventually(t, func() bool { return worker.Stats().Processed == 1 }, 3*time.Second, time.Millisecond)
			require.False(t, worker.Stats().Paused)

			pause.set(worker, true)
			pause.set(worker, true)
			require.True(t, worker.Stats().Paused)
			pausedQuiet(t, store, func() {
				for i := range 5 {
					id := fmt.Sprintf("backlog-%d", i)
					idleTestCreate(t, store, id)
					worker.Enqueue(id)
				}
			})
			stats := worker.Stats()
			require.Equal(t, 1, stats.Processed, "no node is embedded while paused")
			require.Equal(t, 5, stats.Pending)
			require.Zero(t, stats.Failed)
			require.Zero(t, stats.Parked)

			pause.set(worker, false)
			require.False(t, worker.Stats().Paused)
			require.Eventually(t, func() bool { return worker.Stats().Processed == 6 }, 5*time.Second, time.Millisecond,
				"the backlog queued during the pause is embedded after the resume")
		})
	}
}

// A node already claimed when the pause comes is embedded and written; the next pending
// node waits for the resume, neither failed nor parked.
func TestEmbedWorkerPauseLetsInFlightNodeFinish(t *testing.T) {
	worker, store, pause := pausableIdleWorker(t, 1)
	gated := newGatedEmbedder()
	t.Cleanup(gated.open)
	worker.SetEmbedder(gated)
	waitForIdleStartup(t, worker, store)

	idleTestCreate(t, store, "inflight")
	worker.Enqueue("inflight")
	awaitProviderRequest(t, gated)
	require.Equal(t, 1, worker.Stats().InFlight)
	idleTestCreate(t, store, "waiting")
	worker.Enqueue("waiting")

	pause.set(worker, true)
	require.Equal(t, 2, worker.Stats().Pending, "the node in work counts as well")
	gated.open()
	require.Eventually(t, func() bool { return worker.Stats().Processed == 1 && worker.Stats().InFlight == 0 }, 3*time.Second, time.Millisecond,
		"the in-flight node is finished, not abandoned")
	pausedQuiet(t, store, nil)
	stats := worker.Stats()
	require.Equal(t, 1, stats.Processed)
	require.Equal(t, 1, stats.Pending)
	require.Zero(t, stats.Failed)
	require.Zero(t, stats.Parked)

	pause.set(worker, false)
	require.Eventually(t, func() bool { return worker.Stats().Processed == 2 }, 5*time.Second, time.Millisecond)
}

// A node that is changed while it is in work or waits for its next attempt is embedded as
// it is after the resume, although the queue keeps no notices of writes while paused.
func TestEmbedWorkerPauseKeepsNoNoticesAndEmbedsTheLatestText(t *testing.T) {
	worker, store, pause := pausableIdleWorker(t, 1)
	worker.config.ProviderRetryBackoff, worker.config.ProviderRetryBackoffMax = time.Millisecond, time.Millisecond
	failing := &failingEmbedder{mockEmbedder: newMockEmbedder()}
	failing.fail.Store(true)
	gated := newGatedEmbedder()
	t.Cleanup(gated.open)
	worker.SetEmbedder(failing)
	idleTestCreate(t, store, "retried")
	waitForIdleStartup(t, worker, store)
	require.Eventually(t, func() bool { return worker.Stats().Failed > 0 }, 3*time.Second, time.Millisecond)
	worker.claimMu.Lock() // no attempt between the failure and the pause
	pause.Store(true)
	worker.claimMu.Unlock()
	worker.pauseChanged()
	require.Eventually(t, func() bool { return worker.Stats().InFlight == 0 }, 3*time.Second, time.Millisecond)
	change := func(id, text string) {
		require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"content": text}}}))
		worker.Enqueue(id)
	}
	change("retried", "new text")
	for i := range 1000 {
		worker.Enqueue(fmt.Sprintf("imported-%d", i))
	}
	worker.mu.Lock()
	require.Empty(t, worker.nodeUpdates)
	worker.mu.Unlock()
	require.Equal(t, 1, worker.Stats().Pending)

	worker.SetEmbedder(gated)
	pause.set(worker, false)
	awaitProviderRequest(t, gated)
	pause.set(worker, true)
	change("retried", "newest text")
	gated.open()
	require.Eventually(t, func() bool { return worker.Stats().InFlight == 0 }, 3*time.Second, time.Millisecond)
	stored, err := store.GetNode(t.Context(), "retried")
	require.NoError(t, err)
	require.Empty(t, stored.ChunkEmbeddings, "the vector of the old text is not stored")
	require.Equal(t, 1, worker.Stats().Pending)

	pause.set(worker, false)
	require.Eventually(t, func() bool {
		stored, err := store.GetNode(t.Context(), "retried")
		return err == nil && len(stored.ChunkEmbeddings) == 1
	}, 5*time.Second, time.Millisecond)
	require.Contains(t, gated.last.Load(), "newest text")
	require.Zero(t, worker.Stats().Parked)
}

// A new queue asks the same state, so one that starts during a pause claims nothing, and
// neither does one that is reset, as a regeneration does.
func TestEmbedWorkerStartsPaused(t *testing.T) {
	worker, store, pause := pausableIdleWorker(t, 2)
	pause.Store(true)
	idleTestCreate(t, store, "queued")
	worker.Enqueue("queued")
	worker.StartWorkers()
	time.Sleep(1500 * time.Millisecond)
	require.Zero(t, store.claims.Load(), "a queue that starts paused claims nothing")
	require.Zero(t, worker.Stats().Processed)

	worker.Reset()
	worker.TriggerImmediate()
	time.Sleep(1500 * time.Millisecond)
	require.Zero(t, store.claims.Load(), "a reset does not resume")

	pause.set(worker, false)
	require.Eventually(t, func() bool { return worker.Stats().Processed == 1 }, 5*time.Second, time.Millisecond)
}

// A failure that waits for its next attempt waits for the resume too. It is neither
// counted again nor given up meanwhile.
func TestEmbedWorkerPauseHoldsRetries(t *testing.T) {
	worker, store, pause := pausableIdleWorker(t, 1)
	worker.config.ProviderRetryBackoff, worker.config.ProviderRetryBackoffMax = 200*time.Millisecond, 200*time.Millisecond
	worker.config.MaxRetries = 1
	failing := &failingEmbedder{mockEmbedder: newMockEmbedder()}
	failing.fail.Store(true)
	worker.SetEmbedder(failing)
	waitForIdleStartup(t, worker, store)
	idleTestCreate(t, store, "retried")
	worker.Enqueue("retried")
	require.Eventually(t, func() bool { return worker.Stats().Failed == 1 && worker.Stats().InFlight == 0 }, 3*time.Second, time.Millisecond)

	pause.set(worker, true)
	time.Sleep(time.Second)
	stats := worker.Stats()
	require.Equal(t, 1, stats.Failed, "the second and last attempt waits for the resume")
	require.Zero(t, stats.Parked)
	require.Equal(t, 1, stats.Pending)

	failing.fail.Store(false)
	pause.set(worker, false)
	require.Eventually(t, func() bool { return worker.Stats().Processed == 1 }, 5*time.Second, time.Millisecond)
	require.Zero(t, worker.Stats().Parked)
}

type failingEmbedder struct {
	*mockEmbedder
	fail atomic.Bool
}

func (e *failingEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if e.fail.Load() {
		return nil, fmt.Errorf("provider is not reachable")
	}
	return e.mockEmbedder.EmbedBatch(ctx, texts)
}

// pausingQueue pauses the worker as the first node is handed out, standing in for an
// administrator who pauses while a batch is being filled.
type pausingQueue struct {
	*sequenceEmbeddingEngine
	worker *EmbedWorker
	pause  *testPause
	paused chan struct{}
}

func (q *pausingQueue) FindNodeNeedingEmbedding(ctx context.Context) (*storage.Node, error) {
	node, err := q.sequenceEmbeddingEngine.FindNodeNeedingEmbedding(ctx)
	select {
	case <-q.paused:
		return node, err
	default:
	}
	if q.next == 1 {
		// The claim holds claimMu, which pauseChanged waits on: pause from another
		// goroutine and continue once the state is set.
		go func() {
			q.pause.set(q.worker, true)
			close(q.paused)
		}()
		for !q.pause.Load() {
			runtime.Gosched()
		}
	}
	return node, err
}

func (q *pausingQueue) RefreshPendingEmbeddingsIndex() int { return 0 }

// A pause issued while a batch is being filled stops the claims, and the node claimed
// before it is handed back unsent. All stay pending, and the resume embeds them. Covers
// both batching paths.
func TestEmbedWorkerPauseStopsBatchFill(t *testing.T) {
	for _, path := range []string{"resolved", "document"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			nodes := []*storage.Node{
				{ID: "docs:first", Properties: map[string]any{"content": "first"}},
				{ID: "docs:second", Properties: map[string]any{"content": "second"}},
				{ID: "docs:third", Properties: map[string]any{"content": "third"}},
			}
			for _, node := range nodes {
				_, err := engine.CreateNode(ctx, node)
				require.NoError(t, err)
			}
			pause := &testPause{}
			queue := &pausingQueue{sequenceEmbeddingEngine: &sequenceEmbeddingEngine{Engine: engine, nodes: nodes}, pause: pause, paused: make(chan struct{})}
			provider := &resolvedDocumentBatchEmbedder{}
			config := &EmbedWorkerConfig{NumWorkers: 0, MaxRetries: 1, ChunkSize: 512, EmbedBatchSize: 8, DeferWorkerStart: true, Paused: pause.Load}
			var worker *EmbedWorker
			if path == "resolved" {
				worker = NewEmbedWorker(newMockEmbedder(), queue, config)
				worker.SetEmbedderResolver(func(storage.NodeID) (embed.Embedder, error) { return provider, nil })
			} else {
				worker = NewEmbedWorker(provider, queue, config)
			}
			t.Cleanup(worker.Close)
			queue.worker = worker

			require.False(t, worker.processNextBatch())
			<-queue.paused
			require.Empty(t, provider.batchSizes, "nothing is sent after the pause")
			require.Equal(t, 1, queue.next, "the queue is not read after the pause")
			require.Zero(t, worker.Stats().InFlight)
			for _, node := range nodes {
				stored, err := engine.GetNode(ctx, node.ID)
				require.NoError(t, err)
				require.Empty(t, stored.ChunkEmbeddings, "%s stays pending", node.ID)
			}
			require.False(t, worker.processNextBatch(), "a paused worker takes nothing")

			queue.next = 0 // this queue has no index into which a node could be put back
			pause.set(worker, false)
			require.True(t, worker.processNextBatch())
			require.Equal(t, []int{3}, provider.batchSizes, "the resume embeds the pending nodes")
			for _, node := range nodes {
				stored, err := engine.GetNode(ctx, node.ID)
				require.NoError(t, err)
				require.NotEmpty(t, stored.ChunkEmbeddings, "%s is embedded", node.ID)
			}
		})
	}
}

// blockingQueue holds the first queue read, inside a claim (claimMu held, past its pause
// check), until released.
type blockingQueue struct {
	*sequenceEmbeddingEngine
	entered chan struct{}
	release chan struct{}
}

func (q *blockingQueue) FindNodeNeedingEmbedding(ctx context.Context) (*storage.Node, error) {
	if q.next == 0 {
		close(q.entered)
		<-q.release
	}
	return q.sequenceEmbeddingEngine.FindNodeNeedingEmbedding(ctx)
}

func (q *blockingQueue) RefreshPendingEmbeddingsIndex() int { return 0 }

// A pause waits for a claim in progress: once it returns, no node is claimed any more. The
// one that was claimed at that moment is not sent either.
func TestEmbedWorkerPauseWaitsForClaim(t *testing.T) {
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	nodes := []*storage.Node{{ID: "docs:first", Properties: map[string]any{"content": "first"}}}
	_, err := engine.CreateNode(t.Context(), nodes[0])
	require.NoError(t, err)
	queue := &blockingQueue{sequenceEmbeddingEngine: &sequenceEmbeddingEngine{Engine: engine, nodes: nodes}, entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(queue.release) })
	t.Cleanup(release)
	provider, pause := &resolvedDocumentBatchEmbedder{}, &testPause{}
	worker := NewEmbedWorker(provider, queue, &EmbedWorkerConfig{NumWorkers: 0, MaxRetries: 1, ChunkSize: 512, EmbedBatchSize: 8, DeferWorkerStart: true, Paused: pause.Load})
	t.Cleanup(worker.Close)

	worked := make(chan bool, 1)
	go func() { worked <- worker.processNextBatch() }()
	<-queue.entered
	paused := make(chan struct{})
	go func() {
		pause.set(worker, true)
		close(paused)
	}()
	select {
	case <-paused:
		t.Fatal("the pause returned while a claim was still in progress")
	case <-time.After(300 * time.Millisecond):
	}
	release()
	fixtureowner.WaitForBarrier(t, paused, 3*time.Second, nil, "the pause never returned after the claim finished")
	require.False(t, <-worked)
	require.Empty(t, provider.batchSizes)
	require.Zero(t, worker.Stats().InFlight)
}

// failingScan is a store whose scan for nodes without an embedding fails at first.
type failingScan struct {
	*storage.MemoryEngine
	fail  atomic.Bool
	scans atomic.Int32
}

func (e *failingScan) RefreshPendingEmbeddings(ctx context.Context) (int, error) {
	e.scans.Add(1)
	if e.fail.Load() {
		return 0, fmt.Errorf("the scan could not be committed")
	}
	return e.MemoryEngine.RefreshPendingEmbeddings(ctx)
}

// A scan that has failed is still asked for. It is repeated after the interval between two
// scans, not at every turn of the worker, and its nodes are embedded then.
func TestEmbedWorkerRepeatsAFailedScan(t *testing.T) {
	store := &failingScan{MemoryEngine: fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))}
	store.SetEmbeddingsEnabled(true)
	store.SetDatabaseEmbeddingsEnabled("docs", false)
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "docs:waits", Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}})
	require.NoError(t, err)
	store.SetDatabaseEmbeddingsEnabled("docs", true)
	store.fail.Store(true)
	worker := NewEmbedWorker(newMockEmbedder(), store, &EmbedWorkerConfig{NumWorkers: 1, MaxRetries: 1, ChunkSize: 512, EmbedBatchSize: 8, DeferWorkerStart: true})
	t.Cleanup(worker.Close)
	worker.StartWorkers()
	require.Eventually(t, func() bool { return store.scans.Load() == 1 }, 5*time.Second, time.Millisecond)
	for range 5 {
		worker.TriggerImmediate()
		time.Sleep(20 * time.Millisecond)
	}
	require.EqualValues(t, 1, store.scans.Load())
	require.True(t, worker.pendingScanRequested.Load())
	require.Zero(t, worker.Stats().Processed)

	store.fail.Store(false)
	worker.refreshMu.Lock()
	worker.lastRefreshAt = time.Now().Add(-minRefreshOnEmptyInterval) // the interval is over
	worker.refreshMu.Unlock()
	worker.TriggerImmediate()
	require.Eventually(t, func() bool { return worker.Stats().Processed == 1 }, 5*time.Second, time.Millisecond)
	require.False(t, worker.pendingScanRequested.Load())
}

// unreadableQueue is a store in which a waiting node can't be read for a while.
type unreadableQueue struct {
	*storage.MemoryEngine
	unreadable atomic.Bool
}

func (q *unreadableQueue) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(storage.NodeID) bool) (*storage.Node, error) {
	if q.unreadable.Load() {
		return nil, storage.ErrPendingNodeUnreadable
	}
	return storage.FindAdmittedEmbeddingCandidate(ctx, q.MemoryEngine, admits)
}

func (q *unreadableQueue) RefreshPendingEmbeddings(ctx context.Context) (int, error) {
	if q.unreadable.Load() {
		return 0, storage.ErrPendingNodeUnreadable
	}
	return q.MemoryEngine.RefreshPendingEmbeddings(ctx)
}

// A node that can't be read does not keep the queue from the nodes that wait for a retry.
// It does not count as a pause either: the scan that follows an empty pass reports it, is
// asked for again, and the node is embedded once it can be read.
func TestEmbedWorkerGoesOnBesideAnUnreadableNode(t *testing.T) {
	queue := &unreadableQueue{MemoryEngine: fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))}
	queue.SetEmbeddingsEnabled(true)
	for _, id := range []storage.NodeID{"docs:failed", "docs:unreadable"} {
		_, err := queue.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"content": string(id)}})
		require.NoError(t, err)
	}
	worker := NewEmbedWorker(newMockEmbedder(), queue, &EmbedWorkerConfig{MaxRetries: 1, ChunkSize: 512, EmbedBatchSize: 1, DeferWorkerStart: true})
	t.Cleanup(worker.Close)
	failed, err := storage.ReadNodeForEmbedding(t.Context(), queue.MemoryEngine, "docs:failed", nil, nil)
	require.NoError(t, err)
	worker.nodeRetries = map[storage.NodeID]*nodeEmbeddingRetry{"docs:failed": {revision: failed.EmbeddingRevision(), failures: 1}}
	queue.MarkNodeEmbedded("docs:failed")
	embedded := func(id storage.NodeID) bool {
		node, err := queue.GetNode(t.Context(), id)
		require.NoError(t, err)
		return node.HasChunkEmbeddings()
	}

	queue.unreadable.Store(true)
	require.Equal(t, embedBatchIdle, worker.processUntilEmpty())
	require.True(t, embedded("docs:failed"))
	require.False(t, embedded("docs:unreadable"))
	require.True(t, worker.scanFailed())
	require.True(t, worker.pendingScanRequested.Load())
	require.Equal(t, 1, worker.PendingEmbeddingsCount())
	queue.unreadable.Store(false)
	require.Equal(t, embedBatchIdle, worker.processUntilEmpty())
	require.True(t, embedded("docs:unreadable"))
}
