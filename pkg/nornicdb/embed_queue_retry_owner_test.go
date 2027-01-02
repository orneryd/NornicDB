package nornicdb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func makeNodeSaveRetriesReady(worker *EmbedWorker) {
	worker.claimMu.Lock()
	defer worker.claimMu.Unlock()
	for _, result := range worker.nodeRetries {
		result.retryAt = time.Time{}
	}
}

func TestEmbedWorkerRetryOwnerAllowsFreshWork(t *testing.T) {
	worker, queue, provider := nodeSaveRetryFixture(t, "whole", 2, 1000)
	queue.attempts["node-001"] = 1000 // Only node-000 is permanently rejected.
	require.True(t, worker.processNextBatch())
	for i := 0; i < 4 && worker.processed.Load() == 0; i++ {
		worker.processNextBatch()
	}
	require.Equal(t, int64(1), worker.processed.Load(), "DLQ rejection cannot starve a fresh node")
	require.Equal(t, 2, provider.GetEmbedCount())
	saved, err := queue.GetNode(t.Context(), "node-001")
	require.NoError(t, err)
	require.NotEmpty(t, saved.ChunkEmbeddings)
}

type unindexedRetryOwnerQueue struct {
	storage.Engine
	queue *rejectingSidecarQueue
}

func (q *unindexedRetryOwnerQueue) FindNodeNeedingEmbedding(ctx context.Context) (*storage.Node, error) {
	node, err := q.Engine.GetNode(ctx, "node-000")
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	return node, err // A generic scan cannot remove a DLQ candidate's marker.
}

func (q *unindexedRetryOwnerQueue) UpdateNodeEmbeddingSidecar(ctx context.Context, node *storage.Node) error {
	return q.queue.UpdateNodeEmbeddingSidecar(ctx, node)
}

func TestEmbedWorkerRetryOwnerAllowsFreshUnindexedWork(t *testing.T) {
	worker, queue, _ := nodeSaveRetryFixture(t, "whole", 2, 1000)
	queue.attempts["node-001"] = 1000
	worker.storage = &unindexedRetryOwnerQueue{Engine: queue.Engine, queue: queue}
	require.True(t, worker.processNextBatch())
	require.True(t, worker.processNextBatch())
	require.Equal(t, int64(1), worker.processed.Load())
	saved, err := queue.GetNode(t.Context(), "node-001")
	require.NoError(t, err)
	require.NotEmpty(t, saved.ChunkEmbeddings)
}

// A sidecar/index outage may prevent deletion of the stale pending marker.
// A mark that could not be taken must not let that failed ID hide another MAIN node.
type stuckIndexedRetryOwnerQueue struct{ *unindexedRetryOwnerQueue }

func (*stuckIndexedRetryOwnerQueue) RefreshPendingEmbeddingsIndex() int          { return 0 }
func (*stuckIndexedRetryOwnerQueue) MarkNodeEmbedded(storage.EmbeddingMark) bool { return false }
func TestEmbedWorkerRetryOwnerAllowsFreshWithStuckIndex(t *testing.T) {
	worker, queue, _ := nodeSaveRetryFixture(t, "whole", 2, 1000)
	queue.attempts["node-001"] = 1000
	worker.storage = &stuckIndexedRetryOwnerQueue{&unindexedRetryOwnerQueue{Engine: queue.Engine, queue: queue}}
	require.True(t, worker.processNextBatch())
	require.True(t, worker.processNextBatch())
	require.Equal(t, int64(1), worker.processed.Load(), "a failed node cannot block MAIN behind an undeletable marker")
	require.False(t, worker.searchEndedEarly, "the general scan has seen all nodes: it is not repeated each second")
}

// stuckSearchedStore is a store with a search whose marks can't be removed for a time.
type stuckSearchedStore struct {
	*storage.BadgerEngine
	stuck   atomic.Bool
	removed func(storage.NodeID)
}

func (s *stuckSearchedStore) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(storage.NodeID) bool) (*storage.Node, error) {
	return storage.FindAdmittedEmbeddingCandidate(ctx, s.BadgerEngine, admits)
}

func (s *stuckSearchedStore) MarkNodeEmbedded(seen storage.EmbeddingMark) bool {
	taken := !s.stuck.Load() && s.BadgerEngine.MarkNodeEmbedded(seen)
	if s.removed != nil {
		s.removed(seen.NodeID())
	}
	return taken
}

// The failed node's mark is back in the index and can't be removed, and a new node stands behind it. The
// failed one has its last attempt and is given up, so the pass brings nothing. The worker looks again soon,
// not at the next scan.
func TestEmbedWorkerRetryOwnerLooksAgainBehindAStuckMark(t *testing.T) {
	disk, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	fixtureowner.Own(t, disk)
	disk.SetEmbeddingsEnabled(true)
	store := &stuckSearchedStore{BadgerEngine: disk}
	config := DefaultEmbedWorkerConfig()
	config.DeferWorkerStart, config.EmbedBatchSize, config.MaxRetries, config.BatchDelay = true, 1, 1, 0
	good, bad := newMockEmbedder(), &refusingEmbedder{newMockEmbedder()}
	worker := NewEmbedWorker(good, store, config)
	t.Cleanup(worker.Close)
	worker.SetEmbedderResolver(func(id storage.NodeID) (embed.Embedder, error) {
		if id == "db:a" {
			return bad, nil
		}
		return good, nil
	})
	add := func(id storage.NodeID) {
		_, err := disk.CreateNode(t.Context(), &storage.Node{ID: id, Properties: map[string]any{"content": string(id)}})
		require.NoError(t, err)
	}
	add("db:a")
	require.True(t, worker.processNextBatch())
	require.EqualValues(t, 1, worker.failed.Load())
	disk.AddToPendingEmbeddings("db:a")
	add("db:b")
	store.stuck.Store(true)
	makeNodeSaveRetriesReady(worker)

	require.False(t, worker.processNextBatch(), "the failed node is given up")
	require.EqualValues(t, 1, worker.parked.Load())
	require.Zero(t, worker.processed.Load())
	require.LessOrEqual(t, worker.nodeEmbeddingRetryDelay(time.Hour), time.Second, "the new node waits for the next scan")
	require.True(t, worker.processNextBatch())
	require.EqualValues(t, 1, worker.processed.Load())
}

// Two failed nodes wait for a long time. A scan puts their marks back while the search removes them, so it
// uses up its bound before it comes to the new node behind them. The worker looks again soon.
func TestEmbedWorkerRetryOwnerLooksAgainAfterAnUnfinishedSearch(t *testing.T) {
	disk, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	fixtureowner.Own(t, disk)
	disk.SetEmbeddingsEnabled(true)
	store := &stuckSearchedStore{BadgerEngine: disk}
	config := DefaultEmbedWorkerConfig()
	config.DeferWorkerStart, config.EmbedBatchSize, config.BatchDelay = true, 1, 0
	config.ProviderRetryBackoff, config.ProviderRetryBackoffMax = time.Hour, time.Hour
	worker := NewEmbedWorker(&refusingEmbedder{newMockEmbedder()}, store, config)
	t.Cleanup(worker.Close)
	add := func(id storage.NodeID) {
		_, err := disk.CreateNode(t.Context(), &storage.Node{ID: id, Properties: map[string]any{"content": string(id)}})
		require.NoError(t, err)
	}
	add("db:a")
	add("db:b")
	require.True(t, worker.processNextBatch())
	require.True(t, worker.processNextBatch())
	require.False(t, worker.processNextBatch())
	require.Len(t, worker.nodeRetries, 2)
	require.Greater(t, worker.nodeEmbeddingRetryDelay(2*time.Hour), 50*time.Minute, "everything was seen")

	disk.AddToPendingEmbeddings("db:a")
	disk.AddToPendingEmbeddings("db:b")
	add("db:c")
	store.removed = func(id storage.NodeID) {
		if id == "db:b" {
			disk.AddToPendingEmbeddings("db:a")
		}
	}
	node, err := worker.claimNextNode()
	require.NoError(t, err)
	require.Nil(t, node)
	require.LessOrEqual(t, worker.nodeEmbeddingRetryDelay(2*time.Hour), time.Second, "the new node waits for the next scan")
	store.removed = nil
	node, err = worker.claimNextNode()
	require.NoError(t, err)
	require.NotNil(t, node)
	require.Equal(t, storage.NodeID("db:c"), node.ID)
	require.False(t, worker.searchEndedEarly)
	worker.releaseNodeClaim(node.ID)
}

type refusingEmbedder struct{ *mockEmbedder }

func (*refusingEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	return nil, errors.New("refused")
}

func TestEmbedWorkerRetryOwnerReportsIdleDuringBackoff(t *testing.T) {
	worker, queue, provider := nodeSaveRetryFixture(t, "whole", 1, 1000)
	require.True(t, worker.processNextBatch())
	for i := 0; i < 20; i++ {
		require.False(t, worker.processNextBatch(), "continuing rejection is not progress")
	}
	require.Equal(t, 1, queue.attempts["node-000"], "backoff must suppress repeated writes, not just provider requests")
	require.Equal(t, 1, provider.GetEmbedCount())
	makeNodeSaveRetriesReady(worker)
	require.False(t, worker.processNextBatch(), "a due retry rejected again must report no progress")
	require.Equal(t, 2, queue.attempts["node-000"])
	worker.claimMu.Lock()
	retry := worker.nodeRetries["node-000"]
	require.Equal(t, 2, retry.failures)
	require.Greater(t, time.Until(retry.retryAt), time.Second)
	worker.claimMu.Unlock()
	for i := 0; i < 10; i++ {
		makeNodeSaveRetriesReady(worker)
		require.False(t, worker.processNextBatch())
	}
	worker.claimMu.Lock()
	require.Equal(t, 12, retry.failures, "retry count keeps advancing while backoff stays bounded")
	require.InDelta(t, 30, time.Until(retry.retryAt).Seconds(), 0.5)
	worker.claimMu.Unlock()
}

func TestEmbedWorkerRetryOwnerRejectsChangedProvider(t *testing.T) {
	for _, mode := range []string{"whole", "chunked", "document-batch", "resolved-document-batch", "property", "property-batch"} {
		for _, change := range []string{"embedder", "resolver", "live-resolver"} {
			t.Run(mode+"/"+change, func(t *testing.T) {
				worker, queue, old := nodeSaveRetryFixture(t, mode, 1, 1)
				var selected embed.Embedder = worker.currentEmbedder()
				if change != "embedder" {
					worker.SetEmbedderResolver(func(storage.NodeID) (embed.Embedder, error) { return selected, nil })
				}
				require.True(t, worker.processNextBatch())
				oldCalls := old.GetEmbedCount()
				require.Positive(t, oldCalls)
				replacement := newMockEmbedder()
				replacement.model = "replacement-model"
				replacement.dims = 3
				switch change {
				case "embedder":
					worker.SetEmbedderResolver(nil)
					worker.SetEmbedder(replacement)
				case "resolver":
					worker.SetEmbedderResolver(func(storage.NodeID) (embed.Embedder, error) { return replacement, nil })
				case "live-resolver":
					selected = replacement
				}
				deadline := time.Now().Add(3 * time.Second)
				for worker.processed.Load() == 0 && time.Now().Before(deadline) {
					makeNodeSaveRetriesReady(worker)
					worker.processNextBatch()
					time.Sleep(time.Millisecond)
				}
				saved, err := queue.GetNode(t.Context(), "node-000")
				require.NoError(t, err)
				require.NotEmpty(t, saved.ChunkEmbeddings)
				require.Equal(t, replacement.Model(), saved.EmbedMeta["embedding_model"])
				require.Len(t, saved.ChunkEmbeddings[0], replacement.Dimensions())
				require.Positive(t, replacement.GetEmbedCount())
				require.Equal(t, oldCalls, old.GetEmbedCount())
			})
		}
	}
}

type retryOwnerBlockingEmbedder struct {
	*mockEmbedder
	started chan struct{}
	release chan struct{}
}

func (e *retryOwnerBlockingEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	close(e.started)
	select {
	case <-e.release:
		return e.mockEmbedder.EmbedBatch(ctx, texts)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestEmbedWorkerRetryOwnerRejectsInFlightOldProvider(t *testing.T) {
	worker, queue, _ := nodeSaveRetryFixture(t, "whole", 1, 1)
	old := &retryOwnerBlockingEmbedder{mockEmbedder: newMockEmbedder(), started: make(chan struct{}), release: make(chan struct{})}
	old.dims = 2
	worker.SetEmbedder(old)
	done := make(chan struct{})
	go func() { worker.processNextBatch(); close(done) }()
	<-old.started
	replacement := newMockEmbedder()
	replacement.model, replacement.dims = "new-space", 3
	worker.SetEmbedder(replacement)
	close(old.release)
	<-done
	worker.claimMu.Lock()
	require.Empty(t, worker.nodeRetries, "an obsolete provider cannot create retry state for the new generation")
	worker.claimMu.Unlock()
	require.Zero(t, queue.attempts["node-000"], "a superseded provider result is now rejected before storage")
	queue.rejections = 0
	require.True(t, worker.processNextBatch())
	saved, err := queue.GetNode(t.Context(), "node-000")
	require.NoError(t, err)
	require.Equal(t, "new-space", saved.EmbedMeta["embedding_model"])
	require.Len(t, saved.ChunkEmbeddings[0], 3)
}

func TestEmbedWorkerRetryOwnerInvalidatesPolicy(t *testing.T) {
	worker, _, provider := nodeSaveRetryFixture(t, "whole", 1, 1)
	require.True(t, worker.processNextBatch())
	worker.config.IncludeLabels = !worker.config.IncludeLabels
	makeNodeSaveRetriesReady(worker)
	require.True(t, worker.processNextBatch())
	require.Equal(t, 2, provider.GetEmbedCount(), "a changed text policy must regenerate even for identical source")
}

type retryOwnerSpaceEmbedder struct {
	*mockEmbedder
	space string
}

func (e *retryOwnerSpaceEmbedder) EmbeddingSpace() string { return e.space }

func TestEmbedWorkerRetryOwnerInvalidatesLiveSpace(t *testing.T) {
	worker, queue, plain := nodeSaveRetryFixture(t, "whole", 1, 1)
	provider := &retryOwnerSpaceEmbedder{mockEmbedder: plain, space: "before"}
	worker.SetEmbedder(provider)
	require.True(t, worker.processNextBatch())
	provider.space = "after"
	makeNodeSaveRetriesReady(worker)
	require.True(t, worker.processNextBatch())
	require.Equal(t, 2, plain.GetEmbedCount())
	saved, err := queue.GetNode(t.Context(), "node-000")
	require.NoError(t, err)
	require.Equal(t, "after", saved.EmbedMeta["embedding_space"])
}

func TestEmbedWorkerRetryOwnerMainBeforeDueRetries(t *testing.T) {
	worker, queue, _ := nodeSaveRetryFixture(t, "whole", 3, 1000)
	queue.attempts["node-001"] = 1000
	queue.attempts["node-002"] = 1000
	require.True(t, worker.processNextBatch()) // Reject node-000.
	makeNodeSaveRetriesReady(worker)
	require.True(t, worker.processNextBatch()) // MAIN node-001 runs before a ready retry.
	require.Equal(t, 1, queue.attempts["node-000"], "MAIN drains before a ready retry")
	require.Equal(t, int64(1), worker.processed.Load())
	makeNodeSaveRetriesReady(worker)
	require.True(t, worker.processNextBatch()) // MAIN node-002 runs before a ready retry.
	require.Equal(t, int64(2), worker.processed.Load())
	require.Equal(t, 1, queue.attempts["node-000"])
}

func TestEmbedWorkerRetryOwnerPublicWorkerBacksOffAndRecovers(t *testing.T) {
	worker, queue, provider := nodeSaveRetryFixture(t, "whole", 1, 1)
	worker.config.ScanInterval = time.Hour
	worker.config.NumWorkers = 1
	var published atomic.Int64
	worker.SetOnEmbedded(func(*storage.Node) { published.Add(1) })
	worker.StartWorkers()
	require.Eventually(t, func() bool {
		queue.writeMu.Lock()
		defer queue.writeMu.Unlock()
		return queue.attempts["node-000"] == 1
	}, 3*time.Second, time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	queue.writeMu.Lock()
	attempts := queue.attempts["node-000"]
	queue.writeMu.Unlock()
	require.Equal(t, 1, attempts, "the active drain must stop instead of writing every 50ms")
	require.Eventually(t, func() bool { return published.Load() == 1 }, 3*time.Second, time.Millisecond)
	worker.Close()
	require.Equal(t, 2, provider.GetEmbedCount(), "the deadline re-requests the provider without waiting for the recovery scan")
}
