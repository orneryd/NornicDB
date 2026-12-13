package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScopedGraphUpdateChunkOwnership(t *testing.T) {
	for _, sidecar := range []bool{false, true} {
		for _, dims := range []int{4, 2048} {
			t.Run(fmt.Sprintf("sidecar=%t/dims=%d", sidecar, dims), func(t *testing.T) {
				ctx := t.Context()
				b := newSnapshotBadger(t)
				b.SetEmbeddingsEnabled(true)
				b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
				const id NodeID = "test:x"
				want := chunkVectors(8, dims, 0.25)
				n := &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"text": "same"}}
				if !sidecar {
					n.ChunkEmbeddings = want
				}
				_, err := b.CreateNode(ctx, n)
				require.NoError(t, err)
				if sidecar {
					payload := embeddingWriteback(t, b, id, want, map[string]any{"has_embedding": true, "chunk_count": len(want)}, n.UpdatedAt)
					require.NoError(t, b.UpdateNodeEmbeddingSidecar(ctx, payload))
				}
				// A direct update still supplies a detached, mutable result.
				direct := nor160BeginPinned(t, b, "test")
				edit := &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"text": "same", "count": int64(1)}}
				require.NoError(t, direct.UpdateGraphNode(ctx, NodeUpdateRequest{After: edit}))
				require.Equal(t, want, edit.ChunkEmbeddings)
				edit.ChunkEmbeddings[0][0]++
				require.Equal(t, want, direct.pendingNodes[id].ChunkEmbeddings)
				require.NoError(t, direct.Rollback())
				pinned := nor160BeginPinned(t, b, "test")
				tx := nor160BeginPinned(t, b, "test")
				for i, local := range []NodeID{"x", id} {
					input := &Node{ID: local, Labels: []string{"Doc"}, Properties: map[string]any{"text": "same", "count": int64(i + 1)}}
					require.NoError(t, tx.UpdateGraphNodeInScope(ctx, "test:", NodeUpdateRequest{After: input, PreserveStoredNamedEmbeddings: true}))
					require.Equal(t, local, input.ID)
					require.Nil(t, input.ChunkEmbeddings)
					input.Properties["text"] = "mutated"
					got, err := tx.GetNode(ctx, id)
					require.NoError(t, err)
					require.Equal(t, want, got.ChunkEmbeddings)
					got.ChunkEmbeddings[0][0]++
					require.Equal(t, want, tx.pendingNodes[id].ChunkEmbeddings)
				}
				require.NoError(t, tx.Commit())
				old, err := pinned.GetNode(ctx, id)
				require.NoError(t, err)
				require.NotContains(t, old.Properties, "count")
				require.Equal(t, want, old.ChunkEmbeddings)
				now, err := b.GetNode(ctx, id)
				require.NoError(t, err)
				require.Equal(t, int64(2), now.Properties["count"])
				require.Equal(t, "same", now.Properties["text"])
				require.Equal(t, want, now.ChunkEmbeddings)
				invalidate := nor160BeginPinned(t, b, "test")
				require.NoError(t, invalidate.UpdateGraphNodeInScope(ctx, "test:", NodeUpdateRequest{After: &Node{ID: "x", Labels: []string{"Doc"}, Properties: map[string]any{"text": "different"}}}))
				remaining, err := invalidate.GetNode(ctx, id)
				require.NoError(t, err)
				require.Empty(t, remaining.ChunkEmbeddings)
				require.NoError(t, invalidate.Rollback())

				// A replacement is caller data. Never substitute the pinned chunks.
				replace := nor160BeginPinned(t, b, "test")
				supplied := chunkVectors(8, dims, 0.75)
				next := &Node{ID: "x", Labels: []string{"Doc"}, Properties: map[string]any{"text": "same"}, ChunkEmbeddings: supplied}
				require.NoError(t, replace.UpdateGraphNodeInScope(ctx, "test:", NodeUpdateRequest{After: next}))
				supplied[0][0]++
				require.NoError(t, replace.Commit())
				fresh, err := b.GetNode(ctx, id)
				require.NoError(t, err)
				require.Equal(t, chunkVectors(8, dims, 0.75), fresh.ChunkEmbeddings)
				historical, err := pinned.GetNode(ctx, id)
				require.NoError(t, err)
				require.Equal(t, want, historical.ChunkEmbeddings)
			})
		}
	}
}
