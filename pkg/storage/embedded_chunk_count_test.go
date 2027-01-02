package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// onlyEngine hides every ability beyond Engine, so that a wrapper takes the general way.
type onlyEngine struct{ Engine }

// Every read that leaves the vectors out says of a node's chunks what the whole node says,
// whatever the metadata states: their number, whether there are any, and with that whether the
// node still needs an embedding.
func TestNodeWithoutVectorsCountsItsChunks(t *testing.T) {
	numbers := map[string]any{"none": nil, "int": 2, "int8": int8(2), "int16": int16(2), "int32": int32(2), "int64": int64(2),
		"uint": uint(2), "uint8": uint8(2), "uint16": uint16(2), "uint32": uint32(2), "uint64": uint64(2),
		"float64": float64(2), "text": "2", "zero": 0, "negative": -3, "too few": 1, "too many": 99, "wrong text": "two", "wrong type": true, "list": []any{2}}
	big := func(first float32) []float32 { vector := make([]float32, 8000); vector[0] = first; return vector } // 40 KB as stored
	layouts := map[string]struct {
		vectors [][]float32
		want    int
		stored  bool // beside the node: loaded by the number that the metadata states
	}{
		"inline":             {[][]float32{{1, 0}, {0, 1}}, 2, false},
		"separate":           {[][]float32{big(1), big(2)}, 2, true},
		"empty last chunk":   {[][]float32{{1, 0}, {}}, 1, false},
		"empty first chunk":  {[][]float32{{}, {1, 0}}, 0, false},
		"empty middle chunk": {[][]float32{{1, 0}, {}, {0, 1}}, 3, false},
		"one empty chunk":    {[][]float32{{}}, 0, false},
	}
	// More than there are stay stated, fewer are corrected. Vectors beside a node are read back by
	// the number, so there it is the truth for every reader.
	want := func(count int, stored bool, form string) int {
		stated := max(0, chunkCountFromMeta(map[string]any{"chunk_count": numbers[form]}))
		if count == 0 || stored && form != "none" {
			return min(count, 1) * stated
		}
		return max(count, stated)
	}
	for name, buffered := range map[string]bool{"direct": false, "buffered": true} {
		options := BadgerOptions{DataDir: t.TempDir(), WriteBehind: buffered, WriteBehindInterval: time.Hour}
		raw, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
		require.NoError(t, err)
		view := NewNamespacedEngine(raw, "one")
		// Until the store is opened anew it can still have the vectors that a number stated too low
		// hides, so buffered nodes are asked without that form.
		skipped := func(stored bool, form string) bool { return buffered && stored && want(2, true, form) < 2 }
		for layout, chunks := range layouts {
			for form, number := range numbers {
				if skipped(chunks.stored, form) {
					continue
				}
				id := NodeID(fmt.Sprintf("%s, %s", layout, form))
				label := fmt.Sprintf("L%x", string(id))
				node := &Node{ID: id, Labels: []string{label}, Properties: map[string]any{"content": "x"}, ChunkEmbeddings: chunks.vectors, EmbedMeta: map[string]any{"embedding_model": "m"}}
				if number != nil {
					node.EmbedMeta["chunk_count"] = number
				}
				_, err := view.CreateNode(t.Context(), node)
				require.NoError(t, err)
			}
		}
		if !buffered {
			require.NoError(t, raw.Close())
			raw, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
			require.NoError(t, err)
			view = NewNamespacedEngine(raw, "one")
		}
		t.Cleanup(func() { require.NoError(t, raw.Close()) })
		for _, cache := range []string{"cold", "warm"} {
			for layout, chunks := range layouts {
				for form := range numbers {
					if skipped(chunks.stored, form) {
						continue
					}
					id := NodeID(fmt.Sprintf("%s, %s", layout, form))
					t.Run(name+"/"+cache+"/"+string(id), func(t *testing.T) {
						requireSameChunks(t, view, id, fmt.Sprintf("L%x", string(id)), want(chunks.want, chunks.stored && !buffered, form))
					})
				}
			}
		}
	}
}

func requireSameChunks(t *testing.T, view *NamespacedEngine, id NodeID, label string, want int) {
	t.Helper()
	ctx := t.Context()
	streamed := func(options StreamNodesOptions) func(context.Context, NodeID) (*Node, error) {
		return func(ctx context.Context, id NodeID) (found *Node, err error) {
			options.Label = label
			err = view.StreamNodesWithOptions(ctx, options, func(node *Node) error {
				if node.ID == id {
					found = node
				}
				return nil
			})
			return found, err
		}
	}
	metaOf := func(read func(context.Context, NodeID) (map[string]any, error)) func(context.Context, NodeID) (*Node, error) {
		return func(ctx context.Context, id NodeID) (*Node, error) {
			meta, err := read(ctx, id)
			return &Node{ID: id, Labels: []string{label}, Properties: map[string]any{"content": "x"}, EmbedMeta: meta}, err
		}
	}
	general := PassedReads{onlyEngine{view}}
	for name, read := range map[string]func(context.Context, NodeID) (*Node, error){
		"GetNodeWithoutEmbeddings": view.GetNodeWithoutEmbeddings,
		"GetQueryNode":             view.GetQueryNode,
		"BatchGetNodesWithoutEmbeddings": func(ctx context.Context, id NodeID) (*Node, error) {
			nodes, err := view.BatchGetNodesWithoutEmbeddings(ctx, []NodeID{id})
			return nodes[id], err
		},
		"StreamNodesWithOptions, query":    streamed(StreamNodesOptions{QueryNodes: true, StripEmbeddings: true, ApplyDecayFilter: true}),
		"StreamNodesWithOptions, stripped": streamed(StreamNodesOptions{StripEmbeddings: true}),
		"GetNodeEmbeddingMeta":             metaOf(view.GetNodeEmbeddingMeta),
		"PassedReads.GetNodeEmbeddingMeta": metaOf(PassedReads{view}.GetNodeEmbeddingMeta),
		"general GetNodeWithoutEmbeddings": general.GetNodeWithoutEmbeddings,
		"general GetNodeEmbeddingMeta":     metaOf(general.GetNodeEmbeddingMeta),
		"GetNodeProjected with has_embedding": func(ctx context.Context, id NodeID) (*Node, error) {
			return view.GetNodeProjected(ctx, id, []string{"content", hasEmbeddingProperty})
		},
	} {
		node, err := read(ctx, id)
		require.NoError(t, err, name)
		require.NotNil(t, node, name)
		require.Equal(t, want, EmbeddedChunkCount(node.ChunkEmbeddings, node.EmbedMeta), name)
	}
	whole, err := view.GetNode(ctx, id)
	require.NoError(t, err)
	require.Equal(t, want, EmbeddedChunkCount(whole.ChunkEmbeddings, whole.EmbedMeta))
	without, err := view.GetNodeWithoutEmbeddings(ctx, id)
	require.NoError(t, err)
	require.Equal(t, whole.HasChunkEmbeddings(), without.HasChunkEmbeddings())
	require.Equal(t, NodeNeedsEmbedding(whole), NodeNeedsEmbedding(without))
}
