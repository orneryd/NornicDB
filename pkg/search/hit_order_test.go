package search

import (
	"cmp"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Of nodes with the same vector the lowest IDs are given out, in whatever order they were
// written, with the vectors in memory and in the file. An exact search asks a filter once
// about a node, however many it rejects, and about no more nodes than it needs.
func TestIndexedSearchTakesTheLowestOfEqualNodes(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "100000")
	t.Setenv("NORNICDB_VECTOR_GPU_ENABLED", "false")
	for _, property := range []bool{false, true} {
		var nodes []*storage.Node
		add := func(id string) {
			node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"All"}}
			if property {
				node.Properties = map[string]any{"vec": towards(1, 1)}
			} else {
				node.NamedEmbeddings = map[string][]float32{"vec": towards(1, 1)}
			}
			nodes = append(nodes, node)
		}
		for i := range exactBlock {
			add(fmt.Sprintf("n%04d", exactBlock-i))
		}
		for _, id := range []string{"b", "aa", "a"} { // their keys have another order
			add(id)
		}
		inFile, spy := newExactFileService(t, nodes...)
		inMemory := ownVectorService(t, spy, exactFileDims)
		inMemory.FixVectorDimensions()
		require.NoError(t, inMemory.BuildIndexes(t.Context()))
		require.Nil(t, inMemory.vectorFileStore)
		for _, codes := range []string{"in memory", "none", "all"} {
			svc := inFile
			if codes == "in memory" {
				svc = inMemory
			}
			if codes == "all" {
				if !vectorFileMappingSupported || vectorPageInMemory == nil {
					continue
				}
				makeCodesBySearching(t, svc)
			}
			for _, exact := range []bool{false, true} {
				for limit, want := range [][]string{1: {"a"}, 2: {"a", "aa"}, 3: {"a", "aa", "b"}, 5: {"a", "aa", "b", "n0001", "n0002"}} {
					if limit == 0 || want == nil {
						continue
					}
					asked := map[storage.NodeID]int{}
					hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 1), VectorQuerySpec{Property: "vec", Label: "All", Limit: limit, Exact: exact},
						&SearchOptions{Where: func(_ context.Context, node *storage.Node) (bool, error) { asked[node.ID]++; return true, nil }})
					require.NoError(t, err)
					var got []string
					for _, hit := range hits {
						got = append(got, hit.ID)
					}
					require.Equal(t, want, got, "property %v, codes %s, exact %v", property, codes, exact)
					require.True(t, !exact || len(asked) == limit, "property %v, codes %s, exact %v", property, codes, exact)
				}
				for _, passes := range []int{0, 3} { // of all nodes
					asked, admitted := map[storage.NodeID]int{}, 0
					hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 1), VectorQuerySpec{Property: "vec", Limit: 5, Exact: exact},
						&SearchOptions{Where: func(_ context.Context, node *storage.Node) (bool, error) {
							asked[node.ID]++
							if len(node.ID) > 2 || passes == 0 {
								return false, nil
							}
							admitted++
							return true, nil
						}})
					require.NoError(t, err)
					require.Len(t, hits, passes)
					require.Len(t, asked, len(nodes))
					for id, times := range asked {
						require.True(t, !exact || times == 1, "asked about %s, property %v, codes %s, exact %v", id, property, codes, exact)
					}
				}
			}
		}
	}
}

// An indexed search finds its candidates by the best vector of a node under any name. The
// nodes that come up by another name in the first round do not take the places of those
// that a later round brings, with a filter and without.
func TestLaterRoundsOfCandidatesTakeTheirPlaces(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_GPU_ENABLED", "false")
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "100000")
	var nodes []*storage.Node
	for i := range exactBlock {
		node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%04d", i)), Labels: []string{"All"}, NamedEmbeddings: map[string][]float32{"vec": towards(map[int]float64{0: .1, 3: .9, 4: .8}[i], 1)}}
		if i < 3 {
			node.NamedEmbeddings["other"] = towards(1-.01*float64(i), 2)
		}
		nodes = append(nodes, node)
	}
	svc, spy := newExactFileService(t, nodes...)
	memory := newExactMemoryService(t, spy)
	for name, svc := range map[string]*Service{"file": svc, "memory": memory} {
		hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 1), VectorQuerySpec{Property: "vec", Limit: 2}, &SearchOptions{Where: func(_ context.Context, node *storage.Node) (bool, error) {
			return node.ID != "n0001" && node.ID != "n0002", nil
		}})
		require.NoError(t, err)
		require.Len(t, hits, 2, name)
		require.Equal(t, []string{"n0003", "n0004"}, []string{hits[0].ID, hits[1].ID}, name)
	}
}

// The same for relationships, also when their vectors have the direction of each other but
// not the length, so that the ranking before the exact scores differs in the last bits.
func TestRelationshipQueryTakesTheLowestOfEqualOnes(t *testing.T) {
	random := rand.New(rand.NewSource(14))
	for _, similarity := range []string{"cosine", "dot", "euclidean"} {
		svc := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 3, nil)
		vec, all := []float32{.3, -.64, .09}, []string{}
		for _, i := range random.Perm(300) {
			id, own := fmt.Sprintf("r%03d", i), vec
			if similarity == "cosine" {
				own = scaled(vec, []float32{1, 2, 4, .5}[i%4]) // exact in float32
			}
			all = append(all, id)
			require.NoError(t, svc.IndexEdge(&storage.Edge{ID: storage.EdgeID(id), StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"emb": own}}))
		}
		slices.Sort(all)
		for _, limit := range []int{1, 2, 7, 299, 300, 400} {
			for range 5 {
				hits, err := svc.VectorQueryRelationships(t.Context(), []float32{.3, .7, .2}, RelationshipVectorQuerySpec{Type: "R", Property: "emb", Similarity: similarity, Limit: limit})
				require.NoError(t, err)
				var got []string
				for _, hit := range hits {
					got = append(got, hit.ID)
				}
				require.Equal(t, all[:min(limit, len(all))], got, "%s, best %d", similarity, limit)
			}
		}
	}
}

// With a limit the exact scores decide which relationships are the hits, also between
// those that the ranking before them has in another order.
func TestRelationshipQueryCutsByTheExactScores(t *testing.T) {
	svc := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 3, nil)
	random := rand.New(rand.NewSource(25))
	base := []float32{-.23, -.64, .09}
	for i := range 3000 { // all of nearly one direction
		vec := scaled(base, .5+random.Float32())
		require.NoError(t, svc.IndexEdge(&storage.Edge{ID: storage.EdgeID(fmt.Sprintf("r%04d", i)), StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"emb": vec}}))
	}
	query := func(limit int) []RelationshipVectorQueryHit {
		hits, err := svc.VectorQueryRelationships(t.Context(), []float32{.3, .7, .2}, RelationshipVectorQuerySpec{Type: "R", Property: "emb", Similarity: "cosine", Limit: limit})
		require.NoError(t, err)
		return hits
	}
	all := query(3000)
	require.True(t, slices.IsSortedFunc(all, func(a, b RelationshipVectorQueryHit) int {
		return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.ID, b.ID))
	}))
	for _, limit := range []int{1, 2, 10, 500} {
		require.Equal(t, all[:limit], query(limit))
	}
}

// The heap of the best candidates keeps the same ones whatever the order they come in,
// and those of a sort by score but for equal scores.
func TestCandidateHeapKeepsTheFirstInOrder(t *testing.T) {
	random := rand.New(rand.NewSource(15))
	for round := range 300 {
		all := make([]Candidate, 1+random.Intn(200))
		for i := range all {
			all[i] = Candidate{ID: nodeNamedVectorKey(fmt.Sprintf("n%d", i), "vec"), Score: float64(random.Intn(20))}
		}
		limit := 1 + random.Intn(len(all)+3)
		want := slices.Clone(all)
		slices.SortFunc(want, func(a, b Candidate) int {
			first, _ := vectorEntryOwner(a.ID)
			second, _ := vectorEntryOwner(b.ID)
			return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(first, second))
		})
		random.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
		kept := newCandidateMinHeap(limit)
		for _, candidate := range all {
			kept.push(candidate)
		}
		require.Equal(t, want[:min(limit, len(want))], kept.toSortedDescending(), "round %d", round)
	}
}

// Every vector of an IVF/PQ index has one score, the exact one if it is of the overflow,
// before it is decided which are the best: whatever the order of the lists and the limit.
func TestIVFPQTakesTheBestByTheirFinalScores(t *testing.T) {
	random := rand.New(rand.NewSource(24))
	for round := range 300 {
		codeword := make([][]float32, 16)
		for i := range codeword {
			codeword[i] = []float32{float32(random.NormFloat64()) / 2, float32(random.NormFloat64()) / 2}
		}
		index := &IVFPQIndex{centroids: [][]float32{{.7, 0}, {0, .7}}, codebooks: []ivfpqCodebook{{SubDim: 2, Codeword: codeword}}, lists: make([]ivfpqList, 2)}
		query := vector.Normalize([]float32{float32(random.NormFloat64()), float32(random.NormFloat64())})
		floor := []float64{-10, .3}[round%2]
		var want []Candidate
		for i := range 1 + random.Intn(60) {
			id, code, list := nodeNamedVectorKey(fmt.Sprintf("n%d", random.Intn(1000)*100+i), "vec"), random.Intn(16), random.Intn(2)
			index.lists[list].CodeSize = 1
			index.lists[list].IDs = append(index.lists[list].IDs, id)
			index.lists[list].Codes = append(index.lists[list].Codes, byte(code))
			score := float64(vector.DotProduct(query, index.centroids[list])) + float64(query[0]*codeword[code][0]+query[1]*codeword[code][1])
			if random.Intn(3) == 0 {
				vec := randomVector(random, 2)
				index.overflow = append(index.overflow, ivfpqOverflowVector{ID: id, Vector: vec})
				score = float64(vector.DotProduct(query, vec))
			}
			if score >= floor {
				want = append(want, Candidate{ID: id, Score: score})
			}
		}
		slices.SortFunc(want, compareVectors)
		for _, k := range []int{1, 2, 5, 100} {
			got, err := index.SearchApprox(t.Context(), query, k, floor, 2)
			require.NoError(t, err)
			require.Len(t, got, min(k, len(want)), "round %d, best %d", round, k)
			for i := range got {
				require.InDelta(t, want[i].Score, got[i].Score, 1e-5, "round %d, best %d, place %d", round, k, i)
			}
		}
	}
}
