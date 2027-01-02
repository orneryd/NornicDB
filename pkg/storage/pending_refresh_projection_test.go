package storage

import (
	"fmt"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestPendingRefreshEligibilityProjection(t *testing.T) {
	for _, projected := range []bool{false, true} {
		t.Run(fmt.Sprintf("projected=%t", projected), func(t *testing.T) {
			open := createTestBadgerEngine
			if projected {
				open = newProjectedBodyCacheTestEngine
			}
			engine := open(t)
			engine.SetEmbeddingsEnabled(true)
			nodes := []*Node{
				{ID: "test:ready"},
				{ID: "test:skipped", Properties: map[string]any{"embedding_skipped": false}},
				{ID: "test:internal", Labels: []string{"_internal"}},
				{ID: "test:managed", ChunkEmbeddings: [][]float32{{1, 2}}},
				{ID: "test:named", NamedEmbeddings: map[string][]float32{"v": {1, 2}}},
				{ID: "test:failed", EmbedMeta: map[string]any{"embedding_failed": true}},
			}
			text := strings.Repeat("unused", 8192)
			for _, node := range nodes {
				if node.Properties == nil {
					node.Properties = map[string]any{}
				}
				node.Properties["text"] = text
				_, err := engine.CreateNode(t.Context(), node)
				require.NoError(t, err)
				plantMark(t, engine, node.ID)
			}
			takeMark(engine, "test:ready")
			require.Equal(t, 1, engine.RefreshPendingEmbeddingsIndex())
			require.Zero(t, engine.RefreshPendingEmbeddingsIndex())
			for _, node := range nodes {
				require.Equal(t, node.ID == "test:ready", sidecarPending(t, engine, node.ID), node.ID)
			}
			candidate, err := FindEmbeddingCandidate(t.Context(), engine)
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.Equal(t, NodeID("test:ready"), candidate.ID)
			require.Empty(t, candidate.Properties)
			full, err := engine.FindNodeNeedingEmbedding(t.Context())
			require.NoError(t, err)
			require.NotNil(t, full)
			require.Equal(t, text, full.Properties["text"])
			writeback := embeddingWriteback(t, engine, full.ID, [][]float32{{1, 2}}, map[string]any{"has_embedding": true, "chunk_count": 1}, time.Time{})
			require.NoError(t, engine.UpdateNodeEmbeddingSidecar(t.Context(), writeback))
			engine.AddToPendingEmbeddings(full.ID)
			require.False(t, sidecarPending(t, engine, full.ID), "it does not wait any more")
			plantMark(t, engine, full.ID)
			require.True(t, sidecarPending(t, engine, full.ID))
			require.Zero(t, engine.RefreshPendingEmbeddingsIndex())
			require.False(t, sidecarPending(t, engine, full.ID))
		})
	}
}

func BenchmarkPendingRefreshProjection(b *testing.B) {
	for _, width := range []int{32, 48 << 10} {
		for _, projected := range []bool{false, true} {
			b.Run(fmt.Sprintf("width=%d/projected=%t", width, projected), func(b *testing.B) {
				engine, err := fixtureowner.TrackResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{InMemory: true, Projected: projected}))
				require.NoError(b, err)
				defer engine.Close()
				engine.SetEmbeddingsEnabled(true)
				text := strings.Repeat("x", width)
				for i := range 64 {
					node := &Node{ID: NodeID(fmt.Sprintf("test:n%d", i)), Properties: map[string]any{"body": text}}
					if i%2 == 0 {
						node.ChunkEmbeddings = [][]float32{{1, 2}}
					}
					_, err := engine.CreateNode(b.Context(), node)
					require.NoError(b, err)
				}
				require.Zero(b, engine.RefreshPendingEmbeddingsIndex())
				b.ReportAllocs()
				for b.Loop() {
					if engine.RefreshPendingEmbeddingsIndex() != 0 {
						b.Fatal("unexpected missing candidate")
					}
				}
			})
		}
	}
}
