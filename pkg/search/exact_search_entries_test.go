package search

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// bothSettings runs check on the nodes with their vectors in the file and in memory.
func bothSettings(t *testing.T, nodes []*storage.Node, check func(t *testing.T, svc *Service, engine *indexedVectorReadSpy)) {
	t.Helper()
	for _, where := range []string{"file", "memory"} {
		t.Run(where, func(t *testing.T) {
			svc, engine := newExactFileService(t, nodes...)
			if where == "memory" {
				svc = newExactMemoryService(t, engine)
			}
			check(t, svc, engine)
		})
	}
}

// The filter of a search sees the state of the node that its score is of.
func TestExactSearchFiltersTheStateItScored(t *testing.T) {
	node := func(cosine float64, admitted bool) *storage.Node {
		return pointNode("target", towards(cosine, 1), map[string]any{"ok": admitted})
	}
	first := pointNode("first", towards(1, 0), map[string]any{"ok": true})
	bothSettings(t, []*storage.Node{first, node(0.9, false)}, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
		for _, moment := range []storage.NodeID{"first", "target"} { // the write falls while this node is filtered
			written := false
			hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0),
				VectorQuerySpec{Exact: true, Limit: 2, ScoreScale: VectorScoreSimilarity, MinScore: ptrTo(0.5)},
				&SearchOptions{Where: func(ctx context.Context, n *storage.Node) (bool, error) {
					if n.ID == moment && !written {
						written = true
						require.NoError(t, engine.UpdateNode(ctx, storage.NodeUpdateRequest{After: node(0.1, true)}))
						require.NoError(t, svc.RefreshNode(ctx, "target"))
					}
					return n.Properties["ok"] == true, nil
				}})
			require.NoError(t, err)
			require.True(t, written)
			require.Equal(t, []string{"first"}, propertyVectorQueryIDs(hits), "neither state of the target is a hit")
			require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node(0.9, false)}))
			require.NoError(t, svc.RefreshNode(t.Context(), "target"))
		}
	})
}

// A row that an append left incomplete, as on a full disk, does not lose its node.
func TestExactFileSearchOverARowThatIsCutOff(t *testing.T) {
	for name, vec := range map[string][]float32{"length 1": towards(1, 0), "length 3": scaled(towards(1, 0), 3)} {
		t.Run(name, func(t *testing.T) {
			svc, _ := newExactFileService(t, pointNode("one", vec, nil))
			store := svc.vectorFileStore
			store.mu.Lock()
			require.NoError(t, store.releaseQueryReadMapLocked())
			store.queryReadSlots = store.nextOrdinal // it is not mapped again
			info, err := store.file.Stat()
			require.NoError(t, err)
			require.NoError(t, store.file.Truncate(info.Size()-1))
			store.mu.Unlock()
			for _, similarity := range []string{"cosine", "dot", "euclidean"} {
				hits, err := svc.VectorQueryNodes(t.Context(), towards(1, 0), VectorQuerySpec{Exact: true, Similarity: similarity, Limit: 1})
				require.NoError(t, err)
				require.Equal(t, []string{"one"}, propertyVectorQueryIDs(hits), similarity)
			}
		})
	}
}

// A vector that a client may not see changes neither its hits nor what its search
// reads or reports in a profile.
func TestExactSearchOfARestrictedClientDoesNotShowAHiddenVector(t *testing.T) {
	fixture := newFineGrainedPropertyVectorFixture(t)
	svc := fixture.service
	node := func(hidden map[string]any) *storage.Node {
		properties := map[string]any{"text": "same"}
		for key, value := range hidden {
			properties[key] = value
		}
		return &storage.Node{ID: "sealed-extra", Labels: []string{"Doc"}, Properties: properties}
	}
	_, err := svc.engine.CreateNode(t.Context(), node(nil))
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), "sealed-extra"))
	search := func() ([]VectorQueryHit, []string, int64) {
		fixture.spy.reset()
		observer := &fixtureowner.QueryReadObserver{}
		ctx := queryprofile.WithObserver(auth.WithFineGrainedRequest(t.Context(), &fixture.wide), observer)
		hits, err := svc.VectorQueryNodes(ctx, []float32{1, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Similarity: "dot", Limit: 3})
		require.NoError(t, err)
		rows, _, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
		return hits, fixture.readIDs(), rows
	}
	hits, read, profile := search()
	require.NoError(t, svc.engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node(map[string]any{"vec": []float32{10, 0}})}))
	require.NoError(t, svc.RefreshNode(t.Context(), "sealed-extra"))
	hitsNow, readNow, profileNow := search()
	require.Equal(t, hits, hitsNow)
	require.ElementsMatch(t, read, readNow)
	require.Equal(t, profile, profileNow)
}

// The vectors of a node change their source, and the index has not heard of it. A hit
// that is read is judged by its stored node alone: the source, the score, the filter
// and the returned node are of one state.
func TestExactSearchTakesTheSourceFromTheImage(t *testing.T) {
	good, bad := towards(0.9, 1), towards(0.1, 2)
	property := func(vec []float32) map[string]any { return map[string]any{"vec": vec} }
	named := func(vec []float32) map[string][]float32 { return map[string][]float32{"vec": vec} }
	for name, change := range map[string]struct {
		before, after storage.Node
		score         float64 // after
	}{
		"property to named":  {storage.Node{Properties: property(good)}, storage.Node{Properties: property(good), NamedEmbeddings: named(bad)}, 0.1},
		"named to property":  {storage.Node{Properties: property(bad), NamedEmbeddings: named(good)}, storage.Node{Properties: property(bad)}, 0.1},
		"chunks to property": {storage.Node{ChunkEmbeddings: [][]float32{good}}, storage.Node{Properties: property(bad), ChunkEmbeddings: [][]float32{good}}, 0.1},
		"property to chunks": {storage.Node{Properties: property(good), ChunkEmbeddings: [][]float32{bad}}, storage.Node{ChunkEmbeddings: [][]float32{bad}}, 0.1},
		"chunks to named":    {storage.Node{ChunkEmbeddings: [][]float32{good}}, storage.Node{NamedEmbeddings: named(bad), ChunkEmbeddings: [][]float32{good}}, 0.1},
	} {
		t.Run(name, func(t *testing.T) {
			state := func(node storage.Node, ok bool) *storage.Node {
				node.ID, node.Labels = "target", []string{"Doc"}
				properties := map[string]any{"ok": ok}
				for key, value := range node.Properties {
					properties[key] = value
				}
				node.Properties = properties
				return &node
			}
			bothSettings(t, []*storage.Node{state(change.before, false)}, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
				search := func(minScore float64) []VectorQueryHit {
					hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0),
						VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", ScoreScale: VectorScoreSimilarity, Limit: 1, MinScore: &minScore},
						&SearchOptions{HitImage: true, Where: func(_ context.Context, node *storage.Node) (bool, error) { return node.Properties["ok"] == true, nil }})
					require.NoError(t, err)
					return hits
				}
				require.Empty(t, search(0)) // refused by the filter
				require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: state(change.after, true)}))
				check := func() {
					t.Helper()
					require.Empty(t, search(0.5), "neither state is a hit")
					hits := search(0)
					require.Len(t, hits, 1)
					require.InDelta(t, change.score, hits[0].Score, 1e-6)
					require.Equal(t, true, hits[0].Node.Properties["ok"])
				}
				check()
				require.NoError(t, svc.RefreshNode(t.Context(), "target"))
				check()
			})
		})
	}
}

// Offset leaves out the best hits. They are the hits that the same search returns in
// front of the page, and only the page's nodes are kept and, without a filter, read.
func TestSearchOffset(t *testing.T) {
	for _, length := range []float32{1, 3} {
		var nodes []*storage.Node
		for i := range 30 {
			nodes = append(nodes, pointNode(fmt.Sprintf("p%02d", i), scaled(towards(0.95-0.03*float64(i), 1+i), length), map[string]any{"even": i%2 == 0}))
		}
		bothSettings(t, nodes, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
			for _, kind := range []string{"exact", "exact, filtered", "exact, IDs", "approximate", "approximate, filtered"} {
				exact, filtered, images := strings.HasPrefix(kind, "exact"), strings.HasSuffix(kind, "filtered"), kind == "exact" || kind == "exact, filtered"
				search := func(offset, limit int) []VectorQueryHit {
					opts := &SearchOptions{HitImage: images}
					if filtered {
						opts.Where = func(_ context.Context, node *storage.Node) (bool, error) { return node.Properties["even"] == true, nil }
					}
					hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0),
						VectorQuerySpec{Exact: exact, Label: "Point", Property: "default", ScoreScale: VectorScoreSimilarity, Limit: limit, Offset: offset}, opts)
					require.NoError(t, err)
					return hits
				}
				all := search(0, 100)
				require.Len(t, all, map[bool]int{true: 15, false: 30}[filtered], kind)
				for _, offset := range []int{0, 1, 7, len(all) - 1, len(all), len(all) + 1, math.MaxInt} {
					engine.reset()
					page := search(offset, 3)
					want := all[min(offset, len(all)) : min(offset, len(all))+min(3, len(all)-min(offset, len(all)))]
					require.Equal(t, propertyVectorQueryIDs(want), propertyVectorQueryIDs(page), "%s %d", kind, offset)
					for i, hit := range page {
						require.Equal(t, want[i].Score, hit.Score)
						require.Equal(t, images, hit.Node != nil)
					}
					if read, _ := engine.reads(); images && !filtered && (length == 1 || svc.vectorFileStore == nil) {
						require.Len(t, read, len(page), "%s %d", kind, offset)
					}
				}
			}
		})
	}
}

// The hits hold their vectors only for an answer that shows them. Everything else of a hit is
// the same.
func TestExactHitsHoldTheirVectorsOnlyWhenAsked(t *testing.T) {
	const points = 20
	var nodes []*storage.Node
	for i := range points {
		nodes = append(nodes, pointNode(fmt.Sprintf("p%02d", i), towards(0.95-0.04*float64(i), 1+i), map[string]any{"even": i%2 == 0}))
	}
	bothSettings(t, nodes, func(t *testing.T, svc *Service, _ *indexedVectorReadSpy) {
		for _, filtered := range []bool{false, true} {
			ask := func(opts *SearchOptions) (hits []VectorQueryHit, held int) {
				if filtered {
					opts.Where = func(_ context.Context, node *storage.Node) (bool, error) { return node.Properties["even"] == true, nil }
				}
				hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0),
					VectorQuerySpec{Exact: true, Label: "Point", Property: "default", ScoreScale: VectorScoreSimilarity, Limit: points}, opts)
				require.NoError(t, err)
				require.Len(t, hits, map[bool]int{false: points, true: points / 2}[filtered])
				for _, hit := range hits {
					held += len(hit.Node.NamedEmbeddings) + len(hit.Node.ChunkEmbeddings)
				}
				return hits, held
			}
			whole, held := ask(&SearchOptions{HitImage: true})
			require.Equal(t, len(whole), held)
			_, held = ask(&SearchOptions{HitImage: true, HitPayload: true})
			require.Equal(t, len(whole), held)
			payload, held := ask(&SearchOptions{HitPayload: true})
			require.Zero(t, held)
			for index := range whole {
				whole[index].Node = withoutVectors(whole[index].Node)
			}
			require.Equal(t, whole, payload)
		}
	})
}

// A hit is written while the page is made. One that was given a place keeps it, and
// one that is read for the page and has another score by now takes the place that this
// score has, as at the limit: no hit twice, none without its node, and score and node
// of one state. This pins exactly that: each hit is of one state, while the list as a
// whole may hold hits from before and from after the write. "up, over the edge" gives
// p3 and p2; before the write the page is p2 and p3, after it p1 and p2.
func TestSearchOffsetBesideAWrite(t *testing.T) {
	var nodes []*storage.Node
	for i := range 6 {
		nodes = append(nodes, pointNode(fmt.Sprintf("p%d", i), towards(0.9-0.1*float64(i), 1+i), nil))
	}
	for name, test := range map[string]struct {
		id     string
		cosine float64
		want   []string
	}{
		"up, over the edge":        {"p3", 0.95, []string{"p3", "p2"}},
		"down, out of the page":    {"p2", 0.1, []string{"p3", "p4"}},
		"up from behind, unread":   {"p5", 0.95, []string{"p2", "p3"}},
		"down, before the page":    {"p0", 0.1, []string{"p2", "p3"}},
		"within the page, swapped": {"p2", 0.55, []string{"p3", "p2"}},
	} {
		t.Run(name, func(t *testing.T) {
			bothSettings(t, nodes, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
				hookExactSearch(t, func(stage string) {
					if stage == "selection" { // stored, and not announced
						require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: pointNode(test.id, towards(test.cosine, 7), nil)}))
					}
				})
				hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0),
					VectorQuerySpec{Exact: true, Property: "default", ScoreScale: VectorScoreSimilarity, Limit: 2, Offset: 2}, &SearchOptions{HitImage: true})
				require.NoError(t, err)
				require.Equal(t, test.want, propertyVectorQueryIDs(hits))
				for _, hit := range hits {
					require.NotNil(t, hit.Node)
					require.InDelta(t, hit.Node.NamedEmbeddings["default"][0], hit.Score, 1e-6, hit.ID)
				}
			})
		})
	}
}

// A write is stored and announced at each point of the selection. The page is full, in
// order and without a repeated hit, and score and node of each hit are of one state.
func TestSearchOffsetBesideAnAnnouncedWrite(t *testing.T) {
	var nodes []*storage.Node
	for i := range 8 {
		nodes = append(nodes, pointNode(fmt.Sprintf("p%d", i), towards(0.9-0.1*float64(i), 1+i), nil))
	}
	bothSettings(t, nodes, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
		store := func(node *storage.Node) {
			require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
		}
		for target := range 8 {
			for _, cosine := range []float64{0.95, 0.55, 0.05} {
				for _, offset := range []int{0, 2, 4} {
					for at := 1; at <= offset+2; at++ {
						judged := 0
						hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0),
							VectorQuerySpec{Exact: true, Property: "default", ScoreScale: VectorScoreSimilarity, Limit: 2, Offset: offset},
							&SearchOptions{HitImage: true, Where: func(context.Context, *storage.Node) (bool, error) {
								if judged++; judged == at {
									store(pointNode(fmt.Sprintf("p%d", target), towards(cosine, 1+target), nil))
								}
								return true, nil
							}})
						require.NoError(t, err)
						require.GreaterOrEqual(t, judged, at)
						name := fmt.Sprintf("p%d to %g, offset %d, at hit %d", target, cosine, offset, at)
						require.Len(t, hits, 2, name)
						require.NotEqual(t, hits[0].ID, hits[1].ID, name)
						require.GreaterOrEqual(t, hits[0].Score, hits[1].Score, name)
						for _, hit := range hits {
							require.InDelta(t, hit.Node.NamedEmbeddings["default"][0], hit.Score, 1e-6, name)
						}
						store(nodes[target])
					}
				}
			}
		}
	})
}

// Coordinates that are no numbers, or so small or large that their squares leave
// float32, give the same hits in both settings, and spoil no other vector.
func TestExactSearchOverVectorsOutOfRange(t *testing.T) {
	odd := func(x float32) []float32 { vec := towards(0.1, 2); vec[0] = x; return vec }
	nodes := []*storage.Node{pointNode("other", towards(0.7, 1), nil)}
	for i, vec := range [][]float32{odd(float32(math.NaN())), odd(float32(math.Inf(1))), odd(0), make([]float32, exactFileDims)} {
		nodes = append(nodes, &storage.Node{ID: storage.NodeID(fmt.Sprintf("mixed%d", i)), ChunkEmbeddings: [][]float32{towards(0.9, 1), vec}})
	}
	for _, factor := range []float32{4.7e-23, 1e-30, 1e-20, 1e15, 1e19, 1e30} {
		nodes = append(nodes, pointNode(fmt.Sprintf("scaled%g", factor), scaled(towards(1, 0), factor), nil))
	}
	file, engine := newExactFileService(t, nodes...)
	memory := newExactMemoryService(t, engine)
	for _, kind := range []struct {
		similarity string
		scale      VectorScoreScale
	}{{"cosine", VectorScoreSimilarity}, {"cosine", VectorScoreNeo4j}, {"dot", VectorScoreSimilarity}, {"euclidean", VectorScoreSimilarity}} {
		similarity := kind.similarity
		for _, minScore := range []*float64{nil, ptrTo(0.2), ptrTo(0.99999)} {
			for _, limit := range []int{1, 3, 100} {
				spec := VectorQuerySpec{Exact: true, Limit: limit, Similarity: similarity, ScoreScale: kind.scale, MinScore: minScore}
				want, err := memory.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), spec, nil)
				require.NoError(t, err)
				got, err := file.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), spec, nil)
				require.NoError(t, err)
				require.Equal(t, want, got, "%s %v %d", similarity, kind.scale, limit)
				if similarity == "cosine" && minScore != nil && limit == 100 {
					prepared := newCypherVectorQuery("cosine", towards(1, 0))
					prepared.scale = kind.scale
					expected := 0
					for _, node := range nodes {
						vec := node.NamedEmbeddings["default"]
						if vec == nil {
							vec = node.ChunkEmbeddings[0]
						}
						if prepared.score(scoredVector(vec)) >= *minScore {
							expected++
						}
					}
					require.Len(t, got, expected)
				}
			}
		}
	}
}

// A length is learned once, also when it is that of a zero vector.
func TestLengthOfAZeroVectorIsLearnedOnce(t *testing.T) {
	node := pointNode("zero", make([]float32, exactFileDims), nil)
	svc, _ := newExactFileService(t, node)
	require.False(t, svc.learnRowLengths(node), "a build keeps it")
	clear(svc.vectorFileStore.rowLengths) // as saved by an earlier version
	require.True(t, svc.learnRowLengths(node))
	require.False(t, svc.learnRowLengths(node))
}

// The first source of a node whose vectors have a score represents it. A vector
// without a direction has none on Neo4j's cosine scale, as in Neo4j, and 0 on the raw
// one. One with a coordinate that is no number has none.
func TestExactSearchGoesOnToTheNextSource(t *testing.T) {
	broken := towards(0.9, 1)
	broken[3] = float32(math.NaN())
	for name, test := range map[string]struct {
		named      []float32
		similarity string
		scale      VectorScoreScale
		want       float64
	}{
		"zero, cosine":     {make([]float32, exactFileDims), "cosine", VectorScoreNeo4j, 0.8},
		"zero, raw cosine": {make([]float32, exactFileDims), "cosine", VectorScoreSimilarity, 0},
		"zero, dot":        {make([]float32, exactFileDims), "dot", VectorScoreSimilarity, 0},
		"NaN, cosine":      {broken, "cosine", VectorScoreNeo4j, 0.8},
		"NaN, raw cosine":  {broken, "cosine", VectorScoreSimilarity, 0.6},
		"NaN, dot":         {broken, "dot", VectorScoreSimilarity, 0.6},
		"valid, cosine":    {towards(0.2, 1), "cosine", VectorScoreSimilarity, 0.2},
	} {
		node := pointNode("one", test.named, map[string]any{"default": towards(0.6, 1)})
		bothSettings(t, []*storage.Node{node}, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
			for _, waits := range []bool{false, true} {
				if waits {
					svc.ReserveNodeMutation("one")
				}
				hits, err := svc.VectorQueryNodes(t.Context(), towards(1, 0), VectorQuerySpec{Exact: true, Property: "default", Similarity: test.similarity, ScoreScale: test.scale, Limit: 1})
				require.NoError(t, err)
				require.Len(t, hits, 1, name)
				require.InDelta(t, test.want, hits[0].Score, 1e-6, name)
			}
		})
	}
}

// The first node of an index is found while its write still waits.
func TestExactSearchFindsAWaitingNodeInAnEmptyIndex(t *testing.T) {
	bothSettings(t, []*storage.Node{pointNode("only", towards(0.5, 1), nil)}, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
		require.NoError(t, engine.DeleteNode(t.Context(), "only"))
		require.NoError(t, svc.RefreshNode(t.Context(), "only"))
		require.Zero(t, svc.EmbeddingCount())
		_, err := engine.CreateNode(t.Context(), pointNode("new", towards(1, 0), nil))
		require.NoError(t, err)
		svc.ReserveNodeMutation("new")
		hits, err := svc.VectorQueryNodes(t.Context(), towards(1, 0), VectorQuerySpec{Exact: true, Limit: 5})
		require.NoError(t, err)
		require.Equal(t, []string{"new"}, propertyVectorQueryIDs(hits))
	})
}

// A node is judged by the filter once, however many vectors it has, also when the
// filter refuses it.
func TestExactSearchFiltersANodeOnce(t *testing.T) {
	var nodes []*storage.Node
	for i := range 6 {
		node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("text%d", i)), Properties: map[string]any{"ok": i%2 == 0}}
		for chunk := range 8 {
			node.ChunkEmbeddings = append(node.ChunkEmbeddings, towards(0.9-0.01*float64(6*chunk+i), 1+chunk))
		}
		nodes = append(nodes, node)
	}
	bothSettings(t, nodes, func(t *testing.T, svc *Service, _ *indexedVectorReadSpy) {
		judged := map[storage.NodeID]int{}
		hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), VectorQuerySpec{Exact: true, Limit: 10, ScoreScale: VectorScoreSimilarity},
			&SearchOptions{Where: func(_ context.Context, node *storage.Node) (bool, error) {
				judged[node.ID]++
				return node.Properties["ok"] == true, nil
			}})
		require.NoError(t, err)
		require.Equal(t, []string{"text0", "text2", "text4"}, propertyVectorQueryIDs(hits))
		require.Len(t, judged, 6)
		for id, times := range judged {
			require.Equal(t, 1, times, id)
		}
	})
}

// A cancellation wins over the hits, also when it comes with the last of them.
func TestExactSearchReturnsACancellationDuringItsLastFilter(t *testing.T) {
	bothSettings(t, []*storage.Node{pointNode("one", towards(1, 0), nil)}, func(t *testing.T, svc *Service, _ *indexedVectorReadSpy) {
		ctx, cancel := context.WithCancel(t.Context())
		hits, err := svc.VectorQueryNodesWithOptions(ctx, towards(1, 0), VectorQuerySpec{Exact: true, Limit: 1},
			&SearchOptions{Where: func(context.Context, *storage.Node) (bool, error) { cancel(); return true, nil }})
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, hits)
	})
}

// The vectors move from memory to a file while a search goes over them: their
// lengths stay right.
func TestExactSearchWhileTheVectorsMoveToAFile(t *testing.T) {
	var nodes []*storage.Node
	for i := range 3 * exactBlock {
		nodes = append(nodes, pointNode(fmt.Sprintf("p%04d", i), scaled(towards(0.5, i), 3), nil))
	}
	_, engine := newExactFileService(t, nodes...)
	svc := newExactMemoryService(t, engine)
	steps := 0
	hookExactSearch(t, func(stage string) {
		if steps++; stage == "pass" && steps == 2 {
			svc.mu.Lock()
			defer svc.mu.Unlock()
			index := svc.vectorIndex
			index.mu.Lock()
			defer index.mu.Unlock()
			index.vectors, index.rawVectors = map[string][]float32{}, map[string][]float32{} // as ensureVectorFileStore does
		}
	})
	hits, err := svc.VectorQueryNodes(t.Context(), towards(1, 0), VectorQuerySpec{Exact: true, Similarity: "dot", ScoreScale: VectorScoreSimilarity, Limit: len(nodes)})
	require.NoError(t, err)
	require.Len(t, hits, len(nodes))
	for _, hit := range hits {
		require.InDelta(t, 1.5, hit.Score, 1e-5)
	}
}

// A node is written while a search runs, and nothing tells the search: the write is
// not reserved, or was before the search began and is then followed by another one.
// Score, filter and returned node are of one state all the same.
func TestExactSearchTakesAHitFromOneImage(t *testing.T) {
	node := func(cosine float64, admitted bool) *storage.Node {
		return pointNode("target", towards(cosine, 1), map[string]any{"ok": admitted})
	}
	nodes := []*storage.Node{pointNode("first", towards(1, 0), map[string]any{"ok": true}), node(0.9, false)}
	for _, reserved := range []bool{false, true} {
		for _, minScore := range []float64{0.5, 0.05} {
			bothSettings(t, nodes, func(t *testing.T, svc *Service, engine *indexedVectorReadSpy) {
				if reserved {
					svc.ReserveNodeMutation("target")
				}
				hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0),
					VectorQuerySpec{Exact: true, Limit: 2, ScoreScale: VectorScoreSimilarity, MinScore: &minScore},
					&SearchOptions{HitImage: true, Where: func(ctx context.Context, n *storage.Node) (bool, error) {
						if n.ID == "first" {
							require.NoError(t, engine.UpdateNode(ctx, storage.NodeUpdateRequest{After: node(0.1, true)}))
						}
						return n.Properties["ok"] == true, nil
					}})
				require.NoError(t, err)
				// With the reservation the search has read the target for its score, before
				// the write. It keeps to that state, which the filter refuses.
				if minScore > 0.1 || reserved {
					require.Equal(t, []string{"first"}, propertyVectorQueryIDs(hits))
					return
				}
				require.Equal(t, []string{"first", "target"}, propertyVectorQueryIDs(hits))
				require.InDelta(t, 0.1, hits[1].Score, 1e-6)
				require.Equal(t, true, hits[1].Node.Properties["ok"])
				require.Equal(t, towards(0.1, 1), hits[1].Node.NamedEmbeddings["default"])
			})
		}
	}
}

// A write of a node with another label waits for the index. A client that may not
// see that node gets the same hits, and its search reads and reports the same.
func TestExactSearchOfARestrictedClientDoesNotShowAWriteElsewhere(t *testing.T) {
	fixture := newFineGrainedPropertyVectorFixture(t)
	svc := fixture.service
	_, err := svc.engine.CreateNode(t.Context(), &storage.Node{ID: "elsewhere", Labels: []string{"Other"}, Properties: map[string]any{"vec": []float32{1, 0}}})
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), "elsewhere"))
	search := func() ([]VectorQueryHit, int64) {
		observer := &fixtureowner.QueryReadObserver{}
		ctx := queryprofile.WithObserver(auth.WithFineGrainedRequest(t.Context(), &fixture.wide), observer)
		hits, err := svc.VectorQueryNodesWithOptions(ctx, []float32{1, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Similarity: "dot", Limit: 3}, &SearchOptions{HitImage: true})
		require.NoError(t, err)
		rows, _, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
		return hits, rows
	}
	hits, profile := search()
	svc.ReserveNodeMutation("elsewhere")
	for range 5 { // the order in which the nodes are read is a random one
		hitsNow, profileNow := search()
		require.Equal(t, hits, hitsNow)
		require.Equal(t, profile, profileNow)
	}
}

// unreadableNode is an engine that cannot read one node.
type unreadableNode struct {
	storage.Engine
	id storage.NodeID
}

var errUnreadable = errors.New("unreadable")

func (e unreadableNode) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if id == e.id {
		return nil, errUnreadable
	}
	return e.Engine.GetNode(ctx, id)
}

// A node whose write waits cannot be read. It ends the search of a restricted client
// only when it has the label that the search is about.
func TestExactSearchOfARestrictedClientBesideAnUnreadableNode(t *testing.T) {
	for _, label := range []string{"Other", "Doc"} {
		fixture := newFineGrainedPropertyVectorFixture(t)
		svc := fixture.service
		_, err := svc.engine.CreateNode(t.Context(), &storage.Node{ID: "new", Labels: []string{label}, Properties: map[string]any{"text": "x"}})
		require.NoError(t, err)
		svc.ReserveNodeMutation("new")
		fixture.spy.Engine = unreadableNode{Engine: fixture.spy.Engine, id: "work:new"}
		hits, err := svc.VectorQueryNodes(auth.WithFineGrainedRequest(t.Context(), &fixture.wide), []float32{1, 0},
			VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Similarity: "dot", Limit: 3})
		if label == "Doc" {
			require.ErrorIs(t, err, errUnreadable)
			continue
		}
		require.NoError(t, err)
		require.Len(t, hits, 3)
	}
}
