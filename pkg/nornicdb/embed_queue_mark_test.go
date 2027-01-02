package nornicdb

import (
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Another worker's search removes the mark of a node that is in work. It can be of a text that was
// written after the vector had been stored, and of which the queue has not been told yet. The end of the
// claim puts it back then, and wakes a worker. After a mere scan the node has its vector, and is not sent
// again.
func TestMarkTakenFromANodeInWorkGoesBack(t *testing.T) {
	for _, written := range []bool{true, false} {
		t.Run(map[bool]string{true: "written", false: "a scan"}[written], func(t *testing.T) {
			store, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
			require.NoError(t, err)
			fixtureowner.Own(t, store)
			store.SetEmbeddingsEnabled(true)
			config := DefaultEmbedWorkerConfig()
			config.DeferWorkerStart = true
			provider := newMockEmbedder()
			worker := NewEmbedWorker(provider, store, config)
			t.Cleanup(worker.Close)
			_, err = store.CreateNode(t.Context(), &storage.Node{ID: "db:x", Properties: map[string]any{"content": "the first text"}})
			require.NoError(t, err)
			node, err := worker.claimNextNode()
			require.NoError(t, err)
			require.NotNil(t, node)
			finish := func() {
				embeddingutil.ApplyManagedEmbedding(node, [][]float32{make([]float32, provider.dims)}, provider.model, provider.dims, time.Now())
				require.True(t, worker.writeEmbeddedNode(node))
			}
			search := func() {
				other, err := worker.claimNextNode()
				require.NoError(t, err)
				require.Nil(t, other)
				require.Zero(t, store.PendingEmbeddingsCount(), "the mark is removed")
			}
			if written {
				finish()
				stored, err := store.GetNode(t.Context(), "db:x")
				require.NoError(t, err)
				after := *stored
				after.Properties = map[string]any{"content": "the second text"}
				require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{Before: stored, After: &after}))
				require.Equal(t, 1, store.PendingEmbeddingsCount())
				search()
			} else {
				_, err = store.RefreshPendingEmbeddings(t.Context())
				require.NoError(t, err)
				require.Equal(t, 1, store.PendingEmbeddingsCount())
				search()
				finish()
			}
			for len(worker.trigger) > 0 {
				<-worker.trigger
			}
			worker.releaseNodeClaim("db:x")
			again, err := worker.claimNextNode()
			require.NoError(t, err)
			if !written {
				require.Nil(t, again, "it has its vector")
				require.Empty(t, worker.trigger)
				return
			}
			require.NotNil(t, again, "nobody has the second text")
			require.Equal(t, "the second text", again.Properties["content"])
			require.Len(t, worker.trigger, 1, "a worker is woken")
			require.False(t, worker.claimedNodes["db:x"].markTaken, "a new claim begins clean")
			worker.releaseNodeClaim("db:x")
		})
	}
}
