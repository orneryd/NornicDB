package nornicdb

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type providerCommitQueue struct {
	*rejectingSidecarQueue
	started, release chan struct{}
}

func (q *providerCommitQueue) UpdateNodeEmbeddingSidecar(ctx context.Context, node *storage.Node) error {
	close(q.started)
	<-q.release
	return q.rejectingSidecarQueue.UpdateNodeEmbeddingSidecar(ctx, node)
}

func TestEmbedWorkerProviderChangeSerializesCommit(t *testing.T) {
	for _, setter := range []string{"single", "resolver"} {
		for _, retry := range []bool{false, true} {
			t.Run(setter+map[bool]string{false: "/first", true: "/retry"}[retry], func(t *testing.T) {
				worker, queue, old := nodeSaveRetryFixture(t, "whole", 1, 0)
				if retry {
					queue.rejections = 1
					require.True(t, worker.processNextBatch())
					makeNodeSaveRetriesReady(worker)
				}
				gate := &providerCommitQueue{queue, make(chan struct{}), make(chan struct{})}
				worker.storage = gate
				published := make(chan bool, 1)
				worker.onEmbedded = func(*storage.Node) { published <- worker.currentEmbedder() == old }
				written := make(chan struct{})
				go func() { worker.processNextBatch(); close(written) }()
				<-gate.started
				locked := worker.providerWriteMu.TryLock()
				if locked {
					worker.providerWriteMu.Unlock()
					t.Error("write/publication boundary did not hold the provider barrier")
				}
				replacement := newMockEmbedder()
				replacement.model = "replacement"
				started, changed := make(chan struct{}), make(chan struct{})
				go func() {
					close(started)
					if setter == "single" {
						worker.SetEmbedder(replacement)
					} else {
						worker.SetEmbedderResolver(func(storage.NodeID) (embed.Embedder, error) { return replacement, nil })
					}
					close(changed)
				}()
				<-started
				select {
				case <-changed:
					t.Error("provider change completed while old sidecar commit was blocked")
				case <-time.After(20 * time.Millisecond):
				}
				close(gate.release)
				<-written
				<-changed
				require.True(t, <-published, "publication belongs before provider transition")
				active, err := worker.resolveEmbedder("node-000")
				require.NoError(t, err)
				require.Same(t, replacement, active)
			})
		}
	}
}

func TestEmbedWorkerProviderChangeRejectsObsoleteRetry(t *testing.T) {
	worker, queue, old := nodeSaveRetryFixture(t, "whole", 1, 1)
	require.True(t, worker.processNextBatch())
	makeNodeSaveRetriesReady(worker)
	node, _, claimErr := worker.claimNextNodeResult()
	require.NoError(t, claimErr)
	require.NotNil(t, node)
	worker.SetEmbedder(newMockEmbedder())
	node.ChunkEmbeddings, node.EmbedMeta = [][]float32{{1, 0}}, map[string]any{"embedding_model": old.Model()}
	require.True(t, worker.writeEmbeddedNode(node))
	worker.releaseNodeClaim(node.ID)
	require.Equal(t, 1, queue.attempts[node.ID], "obsolete validated claim must not reach storage")
	require.True(t, worker.processNextBatch(), "replacement provider must retain pending ownership")
	require.Equal(t, 2, queue.attempts[node.ID])
}

func TestEmbedWorkerProviderChangeDBLockOrder(t *testing.T) {
	worker, queue, _ := nodeSaveRetryFixture(t, "whole", 1, 0)
	db := &DB{baseStorage: queue.Engine, embedQueue: worker, config: DefaultConfig()}
	// A blocked commit owns the provider barrier. DB.SetEmbedder must not
	// hold db.mu while it waits, since publication is allowed to read db.mu.
	worker.providerWriteMu.RLock()
	started, done := make(chan struct{}), make(chan struct{})
	go func() { close(started); db.SetEmbedder(newMockEmbedder()); close(done) }()
	<-started
	select {
	case <-done:
		t.Error("DB provider setter bypassed commit barrier")
	case <-time.After(20 * time.Millisecond):
	}
	available := db.mu.TryRLock()
	if available {
		db.mu.RUnlock()
	}
	worker.providerWriteMu.RUnlock()
	require.True(t, available, "DB lifecycle mutex must be available to blocked publication")
	<-done
}

func TestEmbedWorkerProviderChangeWaitsForPublication(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(map[bool]string{false: "first", true: "retry"}[retry], func(t *testing.T) {
			worker, queue, _ := nodeSaveRetryFixture(t, "whole", 1, 0)
			if retry {
				queue.rejections = 1
				require.True(t, worker.processNextBatch())
				makeNodeSaveRetriesReady(worker)
			}
			// No competing setter can mask a gap between storage and publication.
			published := make(chan bool, 1)
			worker.SetOnEmbedded(func(*storage.Node) {
				free := worker.providerWriteMu.TryLock()
				if free {
					worker.providerWriteMu.Unlock()
				}
				published <- !free
			})
			require.True(t, worker.processNextBatch())
			select {
			case protected := <-published:
				require.True(t, protected, "provider may change before publication completes")
			default:
				t.Fatal("batch returned without publishing the embedding")
			}
			require.True(t, worker.providerWriteMu.TryLock())
			worker.providerWriteMu.Unlock()
		})
	}
}

func TestEmbedWorkerProviderChangeDuringEarlierNotification(t *testing.T) {
	worker, queue, _ := nodeSaveRetryFixture(t, "whole", 1, 0)
	store := queue.Engine.(*storage.NamespacedEngine)
	entered, resume := make(chan struct{}), make(chan struct{})
	require.NoError(t, store.OnNodeCreated(func(*storage.Node) {
		close(entered)
		<-resume
	}))
	created := make(chan error, 1)
	go func() {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: "earlier"})
		created <- err
	}()
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("earlier notification did not start")
	}
	published := make(chan struct{}, 1)
	worker.SetOnEmbedded(func(*storage.Node) { published <- struct{}{} })
	done := make(chan bool, 1)
	go func() { done <- worker.processNextBatch() }()
	require.Eventually(t, func() bool {
		node, err := store.GetNode(t.Context(), "node-000")
		return err == nil && len(node.ChunkEmbeddings) > 0
	}, 5*time.Second, time.Millisecond)

	// An earlier listener must be able to change providers even when a
	// successful sidecar write is queued behind it.
	changed := make(chan struct{})
	go func() { worker.SetEmbedder(newMockEmbedder()); close(changed) }()
	select {
	case <-changed:
	case <-time.After(5 * time.Second):
		t.Error("provider lock held behind an earlier listener")
	}
	unblock()
	require.NoError(t, <-created)
	require.True(t, <-done)
	require.Empty(t, published, "queued result belongs to the old provider")
}
