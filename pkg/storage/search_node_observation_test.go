package storage

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSearchObservationKeepsOneRevisionAfterSidecarReplacement(t *testing.T) {
	b := newSidecarTestBadger(t)
	now := time.Now().UTC()
	node := sidecarTestNode(t, b, "observation", map[string]any{"text": "one"}, now)
	install := func(v [][]float32) {
		payload := embeddingWriteback(t, b, node.ID, v, map[string]any{"has_embedding": true, "chunk_count": len(v)}, now)
		require.NoError(t, b.UpdateNodeEmbeddingSidecar(t.Context(), payload))
	}
	install([][]float32{{1, 2, 3}})
	engine := NewNamespacedEngine(b, "test")
	for range 2 {
		body, observed, err := engine.ReadSearchNode(t.Context(), "observation")
		require.NoError(t, err)
		require.Equal(t, NodeID("observation"), body.ID)
		require.Empty(t, body.ChunkEmbeddings)
		require.Equal(t, 1, observed.Len())
		require.Equal(t, 3, observed.Dimensions(0))
		require.True(t, observed.EqualRaw(0, []float32{1, 2, 3}))
		body.Properties["text"] = "mutated"
		observed.Copy()[0][0] = 100
		require.True(t, observed.EqualRaw(0, []float32{1, 2, 3}))
	}
	_, old, err := engine.ReadSearchNode(t.Context(), "observation")
	require.NoError(t, err)
	install([][]float32{{3, 2, 1}})
	newBody, current, err := engine.ReadSearchNode(t.Context(), "observation")
	require.NoError(t, err)
	require.Equal(t, "one", newBody.Properties["text"])
	require.True(t, old.EqualRaw(0, []float32{1, 2, 3}))
	require.True(t, current.EqualRaw(0, []float32{3, 2, 1}))
	require.False(t, old.EqualRaw(0, current.Copy()[0]))
	_, _, err = engine.ReadSearchNode(t.Context(), "missing")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestChunkObservationExactCoordinateEquality(t *testing.T) {
	negativeZero := math.Float32frombits(0x80000000)
	nan := math.Float32frombits(0x7fc00001)
	o := ChunkVectorObservation{[][]float32{{negativeZero, nan}}}
	require.True(t, o.EqualRaw(0, []float32{negativeZero, nan}))
	require.False(t, o.EqualRaw(0, []float32{0, nan}))
	require.False(t, o.EqualRaw(0, nil))
}

type hiddenObservationNode struct{ *MemoryEngine }

func (h *hiddenObservationNode) GetNode(context.Context, NodeID) (*Node, error) {
	return nil, ErrNotFound
}

func TestSearchObservationRespectsDecoratorPointRead(t *testing.T) {
	mem := newTestMemoryEngine(t)
	_, err := mem.CreateNode(t.Context(), &Node{ID: "test:hidden"})
	require.NoError(t, err)
	r, ok := SearchNodeReaderFor(mem)
	require.True(t, ok)
	require.NotNil(t, r)
	decorator := &hiddenObservationNode{mem}
	_, ok = SearchNodeReaderFor(decorator)
	require.False(t, ok)
	_, _, err = ReadSearchNodeThrough(t.Context(), decorator, "test:hidden")
	require.ErrorIs(t, err, ErrNotFound)
}

// BenchmarkSearchObservationPayload compares allocation for reading the chunk
// coordinates needed by an unchanged-index check at the S28 dimensionality.
func BenchmarkSearchObservationPayload(b *testing.B) {
	engine := newTestMemoryEngine(b)
	chunks := chunkVectors(24, 2048, 1)
	n := &Node{ID: "test:observe", Labels: []string{"Doc"}, Properties: map[string]any{"text": "index me"}, ChunkEmbeddings: chunks}
	_, err := engine.CreateNode(b.Context(), n)
	require.NoError(b, err)
	_, err = engine.GetNode(b.Context(), n.ID)
	require.NoError(b, err)
	b.Run("mutable", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			node, err := engine.GetNode(b.Context(), n.ID)
			if err != nil || len(node.ChunkEmbeddings) != len(chunks) {
				b.Fatal("incorrect mutable read", err)
			}
			for i, c := range chunks {
				if !slices.Equal(node.ChunkEmbeddings[i], c) {
					b.Fatal("incorrect chunk")
				}
			}
		}
	})
	b.Run("observed", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, o, err := engine.ReadSearchNode(b.Context(), n.ID)
			if err != nil || o.Len() != len(chunks) {
				b.Fatal("incorrect observation", err)
			}
			for i, c := range chunks {
				if !o.EqualRaw(i, c) {
					b.Fatal("incorrect chunk")
				}
			}
		}
	})
}
