package multidb_test

import (
	"context"
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wholeNodes is a database that can only hand out nodes with their vectors.
type wholeNodes struct {
	storage.Engine
	storage.GraphMutationVersionProvider
	storage.ReadSnapshotter
	storage.IndexSourceStampedView
}

// Whoever derives something from a node that was read without its vectors gets the answer that
// the whole node gives: the hits and their places, with full and with limited rights, a query of
// the vectors, and has_embedding. The metadata states the number of chunks in each form that a
// store can hold, right or wrong, for vectors within the node and beside it, and with an empty
// chunk among them.
func TestNodeWithoutVectorsAnswersAsTheWholeNode(t *testing.T) {
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "work", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "docs", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "vectors", Action: "graph.node.embedding.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "properties", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
		},
		Assignments: map[string][]string{"reader": {"work", "docs", "vectors", "properties"}},
	})
	require.NoError(t, err)
	limited := &auth.FineGrainedRequest{Fingerprint: "reader", Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(string) string { return "id" }}
	type answer struct {
		chunks int  // chunk matches of the hit
		placed bool // their places in the text are known
	}
	numbers := map[string]any{"none": nil, "int": 2, "int8": int8(2), "int16": int16(2), "int32": int32(2), "int64": int64(2),
		"uint": uint(2), "uint8": uint8(2), "uint16": uint16(2), "uint32": uint32(2), "uint64": uint64(2),
		"float64": float64(2), "text": "2", "zero": 0, "too few": 1, "too many": 99, "wrong text": "two", "wrong type": true}
	within := func(form string) answer { return answer{2, form != "too many"} }
	for layout, l := range map[string]struct {
		width int
		has   []bool // which chunks are not empty
		want  func(form string) answer
	}{
		"within the node": {2, []bool{true, true}, within},
		"beside the node": {8000, []bool{true, true}, func(form string) answer { // read back by the stated number
			switch form {
			case "zero", "wrong text", "wrong type":
				return answer{}
			case "too few":
				return answer{1, false}
			}
			return within(form)
		}},
		"first chunk empty":  {2, []bool{false, true}, func(string) answer { return answer{} }},
		"middle chunk empty": {2, []bool{true, false, true}, within},
	} {
		for form, number := range numbers {
			t.Run(layout+"/"+form, func(t *testing.T) {
				folder := t.TempDir()
				written, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(folder))
				require.NoError(t, err)
				node := &storage.Node{ID: "n", Labels: []string{"Doc"}, Properties: map[string]any{"content": ""}, EmbedMeta: map[string]any{}}
				var texts []string
				for chunk, filled := range l.has {
					text := fmt.Sprintf("heron number %d. ", chunk)
					texts = append(texts, text)
					node.Properties["content"] = node.Properties["content"].(string) + text
					vector := []float32{}
					if filled {
						vector = make([]float32, l.width)
						vector[0], vector[1] = 1, float32(chunk)/2
					}
					node.ChunkEmbeddings = append(node.ChunkEmbeddings, vector)
				}
				node.EmbedMeta["chunk_texts"] = texts
				if number != nil {
					node.EmbedMeta["chunk_count"] = number
				}
				_, err = storage.NewNamespacedEngine(written, "work").CreateNode(t.Context(), node)
				require.NoError(t, err)
				_, err = cypher.NewStorageExecutor(storage.NewNamespacedEngine(written, "work"), cypher.QueryCachePolicy{}).Execute(t.Context(), "CREATE FULLTEXT INDEX words FOR (n:Doc) ON EACH [n.content]", nil)
				require.NoError(t, err)
				require.NoError(t, written.Close()) // no answer comes from what the write kept in memory
				raw, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(folder))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, raw.Close()) })
				store := storage.NewNamespacedEngine(raw, "work")
				question := make([]float32, l.width)
				question[0] = 1
				want := l.want(form)
				type answers struct {
					Hits  [][]search.SearchMatch
					Score []float64
					Query any
					Has   [][]any
				}
				ask := func(name string, engine storage.Engine) (a answers) {
					service := search.NewService(engine, l.width, nil)
					t.Cleanup(func() { assert.NoError(t, service.Close()) })
					require.NoError(t, service.BuildIndexes(t.Context()))
					rights := auth.WithFineGrainedRequest(t.Context(), limited)
					for who, ctx := range []context.Context{t.Context(), rights} {
						response, err := service.Search(ctx, "heron", question, search.DefaultSearchOptions())
						require.NoError(t, err)
						require.Len(t, response.Results, 1)
						hit, got := response.Results[0], answer{}
						for _, match := range hit.Matches {
							if match.Kind == search.SearchMatchChunk {
								got.chunks++
								got.placed = match.Property == "content"
							}
						}
						assert.Equal(t, want, got, "%s, limited rights %t", name, who == 1)
						a.Hits, a.Score = append(a.Hits, hit.Matches), append(a.Score, hit.Score)
					}
					hits, err := service.VectorQueryNodes(rights, question, search.VectorQuerySpec{Label: "Doc", Limit: 5})
					require.NoError(t, err)
					assert.Len(t, hits, min(1, want.chunks), "%s, vector query", name)
					a.Query = hits
					executor := cypher.NewStorageExecutor(engine, cypher.QueryCachePolicy{})
					executor.SetSearchService(service)
					for _, statement := range []string{"MATCH (n:Doc) RETURN n.has_embedding", "MATCH (n:Doc) RETURN CASE WHEN n.has_embedding THEN true ELSE false END", "CALL db.retrieve({query:'heron', limit:5}) YIELD node RETURN node.has_embedding",
						// the first search reads the nodes itself, a later one uses what is kept
						"CALL db.index.fulltext.queryNodes('words', 'heron') YIELD node RETURN node.has_embedding",
						"CALL db.index.fulltext.queryNodes('words', 'number') YIELD node RETURN node.has_embedding",
						"CALL db.index.fulltext.queryNodes('words', 'heron number') YIELD node WITH node AS n RETURN n.has_embedding"} {
						result, err := executor.Execute(t.Context(), statement, nil)
						require.NoError(t, err)
						assert.Equal(t, [][]any{{want.chunks > 0}}, result.Rows, "%s, %s", name, statement)
						a.Has = append(a.Has, result.Rows...)
					}
					return a
				}
				assert.Equal(t, ask("whole node", wholeNodes{store, store, store, store}), ask("without vectors", store))
			})
		}
	}
}
