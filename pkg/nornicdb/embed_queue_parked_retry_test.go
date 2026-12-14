package nornicdb

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A committed terminal marker is visible to the operator before the worker
// releases the attempt. Hold that interval open without depending on timing.
func TestRetryParkedEmbeddingDuringClaimRelease(t *testing.T) {
	for _, action := range []string{"retry", "cancel", "edited", "deleted"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := runtimeFixtureOwner.Own(t, runtimeFixtureOwner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
				queue := storage.NewNamespacedEngine(base, "retry")
				worker := NewEmbedWorker(newMockEmbedder(), queue, &EmbedWorkerConfig{DeferWorkerStart: true})
				t.Cleanup(worker.Close)
				_, err := queue.CreateNode(t.Context(), &storage.Node{ID: "probe", Properties: map[string]any{"text": "retry this"}})
				require.NoError(t, err)
				node, err := worker.readEmbeddingNode(t.Context(), "probe", false)
				require.NoError(t, err)
				selection := worker.selectEmbeddingProvider()
				worker.claimMu.Lock()
				worker.bindNodeAttemptLocked(node, selection)
				worker.claimMu.Unlock()
				worker.markNodeEmbeddingFailed(t.Context(), node.ID, errors.New("provider unavailable"), node)
				failures, err := worker.ParkedEmbeddingFailures(t.Context(), 1)
				require.NoError(t, err)
				require.Len(t, failures, 1)
				require.Equal(t, node.ID, failures[0].NodeID)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var count int
				var retryErr error
				done := make(chan struct{})
				go func() {
					defer close(done)
					count, retryErr = worker.RetryParkedEmbeddingFailures(ctx, []storage.NodeID{node.ID})
				}()
				synctest.Wait()
				select {
				case <-done:
					t.Fatalf("retry returned before handoff: %d, %v", count, retryErr)
				default:
				}
				switch action {
				case "cancel":
					cancel()
					<-done
				case "edited":
					updated, err := queue.GetNode(t.Context(), node.ID)
					require.NoError(t, err)
					updated.Properties["text"] = "edited"
					require.NoError(t, queue.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: updated}))
				case "deleted":
					require.NoError(t, queue.DeleteNode(t.Context(), node.ID))
				}
				worker.releaseNodeClaim(node.ID)
				<-done
				require.Zero(t, worker.Stats().InFlight)
				stored, err := queue.GetNode(t.Context(), node.ID)
				if action == "deleted" {
					require.ErrorIs(t, err, storage.ErrNotFound)
					require.NoError(t, retryErr)
					require.Zero(t, count)
					return
				}
				require.NoError(t, err)
				if action == "edited" {
					require.ErrorIs(t, retryErr, storage.ErrEmbeddingSourceChanged)
					require.Zero(t, count)
					require.Equal(t, "edited", stored.Properties["text"])
					require.Empty(t, stored.EmbedMeta)
					return
				}
				if action == "cancel" {
					require.ErrorIs(t, retryErr, context.Canceled)
					require.Zero(t, count)
					require.Equal(t, true, stored.EmbedMeta["embedding_failed"])
					return
				}
				require.NoError(t, retryErr)
				require.Equal(t, 1, count)
				require.True(t, storage.NodeNeedsEmbedding(stored))
				require.Empty(t, stored.EmbedMeta)
			})
		})
	}
}
