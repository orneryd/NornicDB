package search

import (
	"context"
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A search that fuses several rankings reads the nodes of the hits that are left after
// the fusion, not of all it ranked, and returns what it returned with all of them read.
func TestFusionReadsTheHitsThatAreLeft(t *testing.T) {
	split := func(context.Context, string) ([]string, error) { return []string{"common", "other"}, nil }
	embed := func(_ context.Context, text string) ([]float32, error) {
		return map[string][]float32{"common": {1, 1}, "other": {1, 3}}[text], nil
	}
	for name, change := range map[string]func(*SearchOptions){
		"chunks":             nil,
		"chunks, no matches": func(o *SearchOptions) { o.SkipMatches = true },
		"chunks, one label":  func(o *SearchOptions) { o.Types = []string{"Article"} },
		"chunks, a property": func(o *SearchOptions) {
			o.SkipMatches, o.HitNodes, o.HitProperties = true, HitNodeProperties, []string{"title"}
		},
		"chunks, scores only": func(o *SearchOptions) { o.SkipMatches, o.HitNodes = true, HitNodeIdentity },
		"chunks, a page":      func(o *SearchOptions) { o.HitPage = 3 },
		"graph":               func(o *SearchOptions) { o.Graph = true },
		"graph, no matches":   func(o *SearchOptions) { o.Graph, o.SkipMatches = true, true },
		"graph in chunks":     func(o *SearchOptions) { o.Graph = true },
	} {
		t.Run(name, func(t *testing.T) {
			service, spy := newHitReadService(t)
			for index := range 40 {
				node, err := spy.NamespacedEngine.GetNode(t.Context(), storage.NodeID(fmt.Sprintf("n%02d", index)))
				require.NoError(t, err)
				node.ChunkEmbeddings = [][]float32{{1, float32(index)}}
				require.NoError(t, spy.NamespacedEngine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
				require.NoError(t, service.IndexNode(node))
			}
			ask := func(ctx context.Context, limit int) *SearchResponse {
				spy.reset()
				opts := hitReadOptions(func(o *SearchOptions) {
					o.SkipMatches, o.Limit = false, limit
					if change != nil {
						change(o)
					}
				})
				var response *SearchResponse
				var err error
				if name == "graph" || name == "graph, no matches" {
					response, err = service.Search(ctx, "common", []float32{1, 1}, opts)
				} else {
					response, err = SearchTextChunks(ctx, "common other", opts, split, embed, service.Search)
				}
				require.NoError(t, err)
				return response
			}
			// With the same depth of the search, a longer list begins with the shorter one.
			few, returned := ask(t.Context(), 6), 6
			if name == "chunks, a page" {
				returned = 3
			}
			require.Len(t, few.Results, returned)
			read := spy.whole
			for _, selection := range spy.selections {
				if !selection.Presence {
					read += len(selection.IDs)
				}
			}
			if name == "chunks, scores only" {
				require.Zero(t, read)
			} else {
				require.Equal(t, returned, read)
			}
			for _, result := range few.Results {
				stored, err := spy.NamespacedEngine.GetNode(t.Context(), result.NodeID)
				require.NoError(t, err)
				switch name {
				case "chunks, scores only":
					require.Empty(t, result.Properties)
				case "chunks, a property":
					require.Equal(t, map[string]any{"title": stored.Properties["title"]}, result.Properties)
				default:
					require.Equal(t, stored.Properties, result.Properties)
					require.Equal(t, stored.Labels, result.Labels)
				}
				require.Equal(t, name == "chunks, no matches" || name == "graph, no matches" || name == "chunks, scores only" || name == "chunks, a property", len(result.Matches) == 0)
			}
			unlimited := few
			limited := ask(auth.WithFineGrainedRequest(t.Context(), hitReadUsers(t)["everything"]), 6)
			require.Equal(t, rankedHits(unlimited), rankedHits(limited))
			for index := range unlimited.Results {
				require.Equal(t, unlimited.Results[index].Matches, limited.Results[index].Matches)
			}
		})
	}
}

// Chunks of a node that match equally well are listed in their order in the node, also
// among so many hits that the sort of all their scores would mix them.
func TestEqualChunksKeepTheirOrder(t *testing.T) {
	service, spy := newHitReadService(t)
	for index := range 40 {
		node, err := spy.NamespacedEngine.GetNode(t.Context(), storage.NodeID(fmt.Sprintf("n%02d", index)))
		require.NoError(t, err)
		own := []float32{1, float32(index)}
		node.ChunkEmbeddings = [][]float32{own, own, own}
		require.NoError(t, spy.NamespacedEngine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
		require.NoError(t, service.IndexNode(node))
	}
	for _, limit := range []int{40, 2} {
		response, err := service.Search(t.Context(), "common", []float32{1, 1}, hitReadOptions(func(o *SearchOptions) { o.SkipMatches, o.Limit = false, limit }))
		require.NoError(t, err)
		require.Len(t, response.Results, limit)
		for _, result := range response.Results {
			var chunks []int
			for _, match := range result.Matches {
				if match.Kind == SearchMatchChunk {
					chunks = append(chunks, match.Chunk)
				}
			}
			require.Equal(t, []int{0, 1, 2}, chunks, "%s of %d hits", result.ID, limit)
		}
	}
}

// The matches of a hit belong to the chunk of the question that found it, also when the
// embedder returns every vector in the same buffer.
func TestFusionKeepsTheVectorOfEachChunk(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "docs")
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: "a", Properties: map[string]any{"text": "alpha"}, ChunkEmbeddings: [][]float32{{1, 0}, {0, 1}}})
	require.NoError(t, err)
	service := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	service.SetFulltextProperties([]string{"text"})
	require.NoError(t, service.BuildIndexes(t.Context()))
	buffer := make([]float32, 2)
	embed := func(_ context.Context, text string) ([]float32, error) {
		copy(buffer, map[string][]float32{"alpha": {1, 0}, "beta": {0, 1}}[text])
		return buffer, nil
	}
	split := func(context.Context, string) ([]string, error) { return []string{"alpha", "beta"}, nil }
	response, err := SearchTextChunks(t.Context(), "alpha beta", hitReadOptions(func(o *SearchOptions) { o.SkipMatches = false }), split, embed, service.Search)
	require.NoError(t, err)
	require.Len(t, response.Results, 1)
	require.Equal(t, SearchMatchChunk, response.Results[0].Matches[0].Kind)
	require.Zero(t, response.Results[0].Matches[0].Chunk, "alpha found it, not beta")
}

// A write between the ranking of a chunk and the reading of the hits, here while the next
// chunk is embedded: what the filter no longer admits is not returned.
func TestFusionReturnsNoHitThatTheFilterNoLongerAdmits(t *testing.T) {
	for name, change := range map[string]func(*SearchOptions){
		"filters": func(o *SearchOptions) { o.Filters = map[string][]string{"group": {"0", "1"}} },
		"where": func(o *SearchOptions) {
			o.Where = func(_ context.Context, node *storage.Node) (bool, error) {
				group := node.Properties["group"]
				return group == "0" || group == "1", nil
			}
		},
		"types": func(o *SearchOptions) { o.Types = []string{"Article"} },
	} {
		t.Run(name, func(t *testing.T) {
			service, spy := newHitReadService(t)
			var moved storage.NodeID
			embed := func(_ context.Context, text string) ([]float32, error) {
				if text == "other" {
					node, err := spy.NamespacedEngine.GetNode(t.Context(), moved)
					require.NoError(t, err)
					node.Properties["group"], node.Labels = "3", []string{"Note"}
					require.NoError(t, spy.NamespacedEngine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
					if name == "types" { // decided by the labels the index knows
						require.NoError(t, service.IndexNode(node))
					}
				}
				return []float32{1, 1}, nil
			}
			split := func(context.Context, string) ([]string, error) { return []string{"common", "other"}, nil }
			opts := hitReadOptions(func(o *SearchOptions) { change(o) })
			first, err := service.Search(t.Context(), "common", nil, opts)
			require.NoError(t, err)
			moved = first.Results[0].NodeID
			response, err := SearchTextChunks(t.Context(), "common other", opts, split, embed, service.Search)
			require.NoError(t, err)
			require.Len(t, response.Results, len(first.Results)-1)
			for _, hit := range response.Results {
				require.NotEqual(t, moved, hit.NodeID)
			}
		})
	}
}
