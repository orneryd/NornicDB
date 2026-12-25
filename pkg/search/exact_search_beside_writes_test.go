package search

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A write beside an exact search: the answer has the written node as it was before
// the write or as it is after, never a mixture, and never without it when it is a
// hit in both. This holds wherever the write falls: while the pass runs, between the
// pass and the selection, and during the selection. A write that was committed before
// the search is in its answer, also when the index has not applied it yet.
func TestExactSearchBesideAWriteAnswersOneState(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "100000") // an exact search needs no vector graph
	const property = "vec"
	named := func(vec []float32) *storage.Node {
		return &storage.Node{NamedEmbeddings: map[string][]float32{property: vec}}
	}
	chunked := func(vecs ...[]float32) *storage.Node { return &storage.Node{ChunkEmbeddings: vecs} }
	writes := map[string][2]*storage.Node{ // before and after, nil for no node
		"another vector, lower":            {named(towards(0.9, 1)), named(towards(0.65, 1))},
		"another vector, higher":           {named(towards(0.65, 1)), named(towards(0.9, 1))},
		"from chunks to a named vector":    {chunked(towards(0.9, 1)), named(towards(0.85, 1))},
		"from a named vector to chunks":    {named(towards(0.9, 1)), chunked(towards(0.2, 2), towards(0.85, 1))},
		"from chunks to a property":        {chunked(towards(0.9, 1)), {Properties: map[string]any{property: towards(0.85, 1)}}},
		"the best chunk lost":              {chunked(towards(0.65, 1), towards(0.9, 2)), chunked(towards(0.55, 1))},
		"the chunks replaced by worse":     {chunked(towards(0.9, 1), towards(0.85, 2)), chunked(towards(0.52, 1), towards(0.55, 2))},
		"the chunks replaced by better":    {chunked(towards(0.52, 1), towards(0.55, 2)), chunked(towards(0.85, 1), towards(0.9, 2))},
		"deleted":                          {chunked(towards(0.9, 1), towards(0.85, 2)), nil},
		"created":                          {nil, chunked(towards(0.9, 1), towards(0.85, 2))},
		"the label lost":                   {chunked(towards(0.9, 1), towards(0.85, 2)), {Labels: []string{"Other"}, ChunkEmbeddings: [][]float32{towards(0.9, 1), towards(0.85, 2)}}},
		"a vector of another length":       {named(towards(0.9, 1)), named(scaled(towards(0.85, 1), 3))},
		"chunks of another length, worse":  {chunked(scaled(towards(0.9, 1), 3), towards(0.85, 2)), chunked(towards(0.52, 1), scaled(towards(0.55, 2), 3))},
		"chunks of another length, better": {chunked(scaled(towards(0.52, 1), 3), towards(0.55, 2)), chunked(towards(0.85, 1), scaled(towards(0.9, 2), 3))},
	}
	query, threshold := towards(1, 0), 0.5
	prepared := newCypherVectorQuery("cosine", query)
	prepared.scale = VectorScoreSimilarity
	const id = "target"

	for _, where := range []string{"file", "memory"} {
		for _, when := range []string{"during the pass", "before the selection", "during the selection", "not applied yet"} {
			for name, write := range writes {
				t.Run(where+"/"+when+"/"+name, func(t *testing.T) {
					var nodes []*storage.Node
					var others []VectorQueryHit
					add := func(node *storage.Node, vec []float32) {
						node.Labels = []string{"Point"}
						nodes = append(nodes, node)
						if score := prepared.score(scoredVector(vec)); score >= threshold {
							others = append(others, VectorQueryHit{ID: string(node.ID), Score: score})
						}
					}
					for i, cosine := range []float64{0.95, 0.88, 0.7, 0.6, 0.53} {
						vec := towards(cosine, 3+i)
						node := named(vec)
						node.ID = storage.NodeID(fmt.Sprintf("other%d", i))
						add(node, vec)
					}
					if when == "during the pass" { // so that it takes several steps
						for i := range 2 * exactBlock {
							vec := towards(0.1, i)
							node := named(vec)
							node.ID = storage.NodeID(fmt.Sprintf("far%04d", i))
							add(node, vec)
						}
					}
					var states [2][]VectorQueryHit
					var images [2]*storage.Node
					for i, state := range write {
						states[i] = slices.Clone(others)
						if state == nil {
							continue
						}
						image := *state
						image.ID = id
						if image.Labels == nil {
							image.Labels = []string{"Point"}
						}
						images[i] = &image
						best := math.Inf(-1)
						for _, vec := range slices.Concat(mapValues(image.NamedEmbeddings), image.ChunkEmbeddings) {
							best = max(best, prepared.score(scoredVector(vec)))
						}
						if vec, ok := image.Properties[property].([]float32); ok {
							best = prepared.score(scoredVector(vec))
						}
						if image.Labels[0] == "Point" {
							states[i] = append(states[i], VectorQueryHit{ID: id, Score: best})
						}
						slices.SortFunc(states[i], func(a, b VectorQueryHit) int { return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.ID, b.ID)) })
					}
					if images[0] != nil {
						nodes = slices.Insert(nodes, 0, images[0]) // its row is read first
					}

					for _, limit := range []int{1, 2, 3, 4, 100} {
						var svc *Service
						var engine storage.Engine
						if where == "file" {
							svc, engine = asEngine(newExactFileService(t, nodes...))
						} else {
							_, engine = asEngine(newExactFileService(t, nodes...))
							svc = newExactMemoryService(t, engine)
						}
						applied := 0
						apply := func() {
							if applied++; applied > 1 {
								return
							}
							mutation := svc.ReserveNodeMutation(id)
							switch {
							case images[1] == nil:
								require.NoError(t, engine.DeleteNode(t.Context(), id))
							case images[0] == nil:
								_, err := engine.CreateNode(t.Context(), images[1])
								require.NoError(t, err)
							default:
								require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: images[1]}))
							}
							if when != "not applied yet" {
								require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), mutation))
							}
						}
						opts := &SearchOptions{}
						switch when {
						case "during the pass":
							steps := 0
							hookExactSearch(t, func(stage string) {
								if steps++; stage == "pass" && steps == 2 { // after the first rows, before the last
									apply()
								}
							})
						case "before the selection":
							hookExactSearch(t, func(stage string) {
								if stage == "selection" {
									apply()
								}
							})
						case "during the selection":
							opts.Where = func(context.Context, *storage.Node) (bool, error) { apply(); return true, nil }
						default:
							apply()
						}
						got, err := svc.VectorQueryNodesWithOptions(t.Context(), query, VectorQuerySpec{Label: "Point", Property: property, Limit: limit,
							MinScore: &threshold, Exact: true, ScoreScale: VectorScoreSimilarity}, opts)
						exactSearchHook = nil
						require.NoError(t, err)
						require.Positive(t, applied)
						before, after := states[0][:min(limit, len(states[0]))], states[1][:min(limit, len(states[1]))]
						if when == "not applied yet" {
							before = after // the write was committed before the search
						}
						if !slices.Equal(got, before) && !slices.Equal(got, after) {
							t.Errorf("limit %d\nbefore %v\nafter  %v\ngot    %v", limit, before, after, got)
						}
					}
				})
			}
		}
	}
}

func asEngine(svc *Service, spy *indexedVectorReadSpy) (*Service, storage.Engine) { return svc, spy }

func mapValues(vectors map[string][]float32) (values [][]float32) {
	for _, vec := range vectors {
		values = append(values, vec)
	}
	return values
}
