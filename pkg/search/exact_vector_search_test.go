package search

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const exactFileDims = 24

// newExactFileService is a service with its vectors in the vector file, over an
// engine that counts the reads of whole nodes.
func newExactFileService(t *testing.T, nodes ...*storage.Node) (*Service, *indexedVectorReadSpy) {
	t.Helper()
	dir := t.TempDir() // goes after the service is closed, which can be making codes there
	spy := &indexedVectorReadSpy{Engine: storage.NewNamespacedEngine(
		fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "exact")}
	svc := ownVectorService(t, spy, exactFileDims)
	svc.FixVectorDimensions()
	svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
	svc.SetPersistenceEnabled(true)
	for _, node := range nodes {
		_, err := spy.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NotNil(t, svc.vectorFileStore, "the vectors are not file-backed")
	spy.reset()
	return svc, spy
}

func randomExactVector(random *rand.Rand, length float64) []float32 {
	vec := make([]float32, exactFileDims)
	var square float64
	for i := range vec {
		x := random.NormFloat64()
		vec[i], square = float32(x), square+x*x
	}
	for i := range vec {
		vec[i] = float32(float64(vec[i]) * length / math.Sqrt(square))
	}
	return vec
}

// towards returns a unit vector whose cosine with axis 0 is cosine.
func towards(cosine float64, other int) []float32 {
	vec := make([]float32, exactFileDims)
	vec[0], vec[1+other%(exactFileDims-1)] = float32(cosine), float32(math.Sqrt(1-cosine*cosine))
	return vec
}

func scaled(vec []float32, factor float32) []float32 {
	out := slices.Clone(vec)
	for i := range out {
		out[i] *= factor
	}
	return out
}

func exactFilePopulation(count int) []*storage.Node {
	random := rand.New(rand.NewSource(11))
	nodes := make([]*storage.Node, count)
	for i := range nodes {
		node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%04d", i)), Labels: []string{"All"}, Properties: map[string]any{"i": int64(i)}}
		if i%3 == 0 {
			node.Labels = append(node.Labels, "Third")
		}
		// Unit vectors as an embedder returns them, and other lengths.
		length := []float64{1, 0.01, 3, 250}[i%4]
		switch i % 5 {
		case 0:
			node.NamedEmbeddings = map[string][]float32{"vec": randomExactVector(random, length)}
		case 1:
			node.NamedEmbeddings = map[string][]float32{"default": randomExactVector(random, length), "vec": randomExactVector(random, length)}
		case 2:
			node.Properties["vec"] = randomExactVector(random, length)
		case 3:
			node.ChunkEmbeddings = [][]float32{randomExactVector(random, length), randomExactVector(random, 1), randomExactVector(random, length)}
		case 4:
			if i%2 == 0 {
				node.NamedEmbeddings = map[string][]float32{"vec": make([]float32, exactFileDims)} // no direction
			}
		}
		nodes[i] = node
	}
	return nodes
}

// newExactMemoryService is a service over the same nodes with its vectors in memory.
func newExactMemoryService(t *testing.T, engine storage.Engine) *Service {
	t.Helper()
	svc := ownVectorService(t, engine, exactFileDims)
	svc.FixVectorDimensions()
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.Nil(t, svc.vectorFileStore)
	return svc
}

// An exact search answers the same, to the last bit, with the vectors in the file
// and in memory: whatever the similarity, the scale, the source of the vector,
// its length, the label, the limit and the threshold, and also when the file does
// not know the lengths.
func TestExactFileSearchAnswersAsFromMemory(t *testing.T) {
	nodes := exactFilePopulation(2500) // more than two blocks
	svc, spy := newExactFileService(t, nodes...)
	memory := newExactMemoryService(t, spy)
	random := rand.New(rand.NewSource(5))
	for _, lengths := range []string{"known", "unknown"} {
		for _, similarity := range []string{"cosine", "dot", "euclidean"} {
			for _, scale := range []VectorScoreScale{VectorScoreNeo4j, VectorScoreSimilarity} {
				for _, property := range []string{"vec", ""} {
					for _, label := range []string{"", "Third"} {
						if lengths == "unknown" {
							clear(svc.vectorFileStore.rowLengths)
						}
						query := randomExactVector(random, 2)
						spec := VectorQuerySpec{Label: label, Property: property, Similarity: similarity, ScoreScale: scale, Exact: true, Limit: len(nodes)}
						every, err := memory.VectorQueryNodesWithOptions(t.Context(), query, spec, nil)
						require.NoError(t, err)
						require.Greater(t, len(every), 300)
						// Thresholds on a hit's own score: it stays, the next one goes.
						for _, cut := range []struct {
							limit    int
							minScore *float64
						}{{10, nil}, {len(nodes), nil}, {len(nodes), &every[40].Score}, {7, &every[40].Score}} {
							spec.Limit, spec.MinScore = cut.limit, cut.minScore
							name := fmt.Sprintf("%s/%s/%d/%q/%q/%d/%v", lengths, similarity, scale, property, label, cut.limit, cut.minScore != nil)
							want, err := memory.VectorQueryNodesWithOptions(t.Context(), query, spec, nil)
							require.NoError(t, err, name)
							if cut.minScore == nil {
								require.Len(t, want, min(cut.limit, len(every)), name)
							} else {
								require.Equal(t, min(cut.limit, 41), len(want), name)
							}
							got, err := svc.VectorQueryNodesWithOptions(t.Context(), query, spec, nil)
							require.NoError(t, err, name)
							require.Equal(t, want, got, name)
						}
					}
				}
			}
		}
	}
}

// A row that stands for its vector answers alone. For a vector of another length
// the search reads the nodes that are hits, not the collection.
func TestExactFileSearchReadsAtMostTheHits(t *testing.T) {
	const count, near = 1500, 20
	threshold := 0.5
	for name, test := range map[string]struct {
		length     float32
		similarity string
		query      float64 // length
		reads      map[string]int
	}{
		"unit vectors, cosine":           {1, "cosine", 1, map[string]int{}},
		"unit vectors, dot product":      {1, "dot", 1, map[string]int{}},
		"unit vectors, euclidean":        {1, "euclidean", 1, map[string]int{}},
		"vectors of length 3, cosine":    {3, "cosine", 1, map[string]int{"above": near, "best": 5, "filtered": 1}},
		"vectors of length 3, dot":       {3, "dot", 1, map[string]int{"above": near, "best": 5, "filtered": 1}},
		"vectors of length 3, euclidean": {3, "euclidean", 3, map[string]int{"best": 5, "filtered": 1}},
	} {
		t.Run(name, func(t *testing.T) {
			nodes := make([]*storage.Node, count)
			for i := range nodes {
				cosine := 0.02 + 0.1*float64(i)/count
				if i < near {
					cosine = 0.8 + 0.005*float64(i)
				}
				vec := towards(cosine, i)
				for d := range vec {
					vec[d] *= test.length
				}
				nodes[i] = pointNode(fmt.Sprintf("p%04d", i), vec, map[string]any{"even": i%2 == 0})
			}
			svc, spy := newExactFileService(t, nodes...)
			query := towards(1, 0)
			query[0] = float32(test.query)
			for kind, spec := range map[string]VectorQuerySpec{
				"above":    {Limit: 5_000_000, MinScore: &threshold},
				"best":     {Limit: 5},
				"filtered": {Limit: 5},
				"none":     {Limit: 5, MinScore: ptrTo(4.0)},
			} {
				if kind == "above" && test.similarity == "euclidean" {
					continue // the threshold is one for cosines
				}
				tried := 0
				opts := &SearchOptions{}
				if kind == "filtered" {
					opts.Where = func(_ context.Context, node *storage.Node) (bool, error) {
						tried++
						return node.Properties["even"] == true, nil
					}
				}
				spec.Label, spec.Property, spec.Similarity, spec.Exact, spec.ScoreScale = "Point", "default", test.similarity, true, VectorScoreSimilarity
				spy.reset()
				hits, err := svc.VectorQueryNodesWithOptions(t.Context(), query, spec, opts)
				require.NoError(t, err)
				require.Len(t, hits, map[string]int{"above": near, "best": 5, "filtered": 5, "none": 0}[kind], kind)
				point, batches := spy.reads()
				require.Empty(t, batches)
				// The filter judges the image that gave the score. Two nodes of
				// nearly the same score may both be read for one place.
				require.LessOrEqual(t, len(point)-tried, test.reads[kind]+min(test.reads[kind], 1), kind)
				require.GreaterOrEqual(t, len(point)-tried, test.reads[kind]-min(test.reads[kind], 1), kind)
			}
		})
	}
}

func ptrTo[T any](value T) *T { return &value }

// What the file does not know yet, or no longer has, is decided by the node.
func TestExactFileSearchFollowsTheStoredNode(t *testing.T) {
	nodes := make([]*storage.Node, 50)
	for i := range nodes {
		nodes[i] = pointNode(fmt.Sprintf("p%02d", i), towards(0.2, i), nil)
	}
	nodes[7] = pointNode("p07", towards(0.95, 7), nil)
	nodes[8] = pointNode("p08", towards(0.9, 8), nil)
	nodes[9] = pointNode("p09", towards(0.85, 9), nil)
	svc, spy := newExactFileService(t, nodes...)
	threshold := 0.5
	search := func() []string {
		hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), VectorQuerySpec{
			Property: "default", Limit: 100, MinScore: &threshold, Exact: true, ScoreScale: VectorScoreSimilarity}, nil)
		require.NoError(t, err)
		return propertyVectorQueryIDs(hits)
	}
	require.Equal(t, []string{"p07", "p08", "p09"}, search())

	// Committed, their index entries still waiting: one comes near, one leaves,
	// one is deleted.
	reserved := []NodeMutation{svc.ReserveNodeMutation("p20"), svc.ReserveNodeMutation("p08"), svc.ReserveNodeMutation("p09")}
	require.NoError(t, spy.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: pointNode("p20", towards(0.99, 3), nil)}))
	require.NoError(t, spy.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: pointNode("p08", towards(0.1, 3), nil)}))
	require.NoError(t, spy.DeleteNode(t.Context(), "p09"))
	require.Equal(t, []string{"p20", "p07"}, search())
	for _, mutation := range reserved {
		require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), mutation))
	}
	require.Equal(t, []string{"p20", "p07"}, search())

	// The same direction with another length is another vector.
	require.NoError(t, spy.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: pointNode("p30", scaled(towards(0.2, 30), 7), nil)}))
	require.NoError(t, svc.RefreshNode(t.Context(), "p30"))
	hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), VectorQuerySpec{
		Property: "default", Similarity: "dot", Limit: 1, Exact: true, ScoreScale: VectorScoreSimilarity}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"p30"}, propertyVectorQueryIDs(hits))
	require.InDelta(t, 1.4, hits[0].Score, 1e-5)

	// Half way through a refresh the row is gone and the node still in the index.
	mutation := svc.ReserveNodeMutation("p07")
	require.True(t, svc.vectorFileStore.Remove(nodeNamedVectorKey("p07", "default")))
	require.Equal(t, []string{"p20", "p07"}, search())
	require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), mutation))
	require.Equal(t, []string{"p20", "p07"}, search())
}

// While the index entries of a node with several vectors are replaced one by one, a
// search scores one version of the node, never old and new vectors together.
func TestExactFileSearchNeverMixesTwoVersionsOfANode(t *testing.T) {
	old := &storage.Node{ID: "text", ChunkEmbeddings: [][]float32{towards(0.9, 1), towards(0.1, 2)}}
	svc, spy := newExactFileService(t, old, pointNode("other", towards(0.5, 3), nil))
	search := func() []VectorQueryHit {
		hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), VectorQuerySpec{Limit: 1, Exact: true, ScoreScale: VectorScoreSimilarity}, nil)
		require.NoError(t, err)
		require.Len(t, hits, 1)
		return hits
	}
	require.Equal(t, "text", search()[0].ID)

	// The new version is far away in both chunks. Its first row is in the file,
	// the second not yet, as in the middle of the refresh.
	mutation := svc.ReserveNodeMutation("text")
	changed := &storage.Node{ID: "text", ChunkEmbeddings: [][]float32{towards(0.2, 1), towards(0.3, 2)}}
	require.NoError(t, spy.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: changed}))
	require.NoError(t, svc.vectorFileStore.Add(nodeChunkVectorKey("text", 1), changed.ChunkEmbeddings[1]))
	require.Equal(t, "other", search()[0].ID)
	require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), mutation))
	require.Equal(t, "other", search()[0].ID)
}

// hookExactSearch runs hook at each step of the exact searches of this test; a pass over
// the file has one before each block.
func hookExactSearch(t *testing.T, hook func(stage string)) {
	t.Helper()
	stretch := passStretch
	exactSearchHook, passStretch = hook, 1
	t.Cleanup(func() { exactSearchHook, passStretch = nil, stretch })
}

// Between the steps of a search, over the file, in memory or over all nodes, it
// holds no lock that a COMMIT needs, and a step handles no more than exactBlock.
func TestExactSearchHoldsNoIndexLock(t *testing.T) {
	file, engine := newExactFileService(t, exactFilePopulation(2500)...)
	withCodes(file, false) // their maker takes the lock now and then
	require.Eventually(t, func() bool { return !makerBusy(file.vectorFileStore) }, time.Minute, time.Millisecond)
	memory := newExactMemoryService(t, engine)
	for name, svc := range map[string]*Service{"file": file, "memory": memory} {
		vectors, rows := &memory.vectorIndex.mu, len(memory.vectorIndex.vectors)
		if svc == file {
			vectors, rows = &file.vectorFileStore.mu, len(file.vectorFileStore.rowKeys)
		}
		steps := map[string]int{}
		hookExactSearch(t, func(stage string) {
			steps[stage]++
			for name, lock := range map[string]*sync.RWMutex{"indexMu": &svc.indexMu, "mu": &svc.mu, "the vectors": vectors} {
				if !lock.TryLock() {
					t.Errorf("the search holds %s (%s)", name, stage)
					continue
				}
				lock.Unlock()
			}
		})
		hits, err := svc.VectorQueryNodes(t.Context(), towards(1, 0), VectorQuerySpec{Property: "vec", Limit: 5000, Exact: true})
		require.NoError(t, err)
		require.Greater(t, len(hits), 1000)
		require.GreaterOrEqual(t, steps["pass"], (rows+exactBlock-1)/exactBlock, name)
		require.Equal(t, 1, steps["selection"], name)
		all, err := svc.candidates(t.Context(), "", false, &changedNodes{})
		require.NoError(t, err)
		require.Len(t, all, 2500)
		require.Equal(t, 3, steps["nodes"], name)
	}

	ctx, cancel := context.WithCancel(t.Context())
	hookExactSearch(t, func(string) { cancel() })
	_, err := memory.candidates(ctx, "", false, &changedNodes{})
	require.ErrorIs(t, err, context.Canceled)
}

func TestExactFileSearchEndsOnCancellationAndReadErrors(t *testing.T) {
	svc, spy := newExactFileService(t, exactFilePopulation(2500)...)
	spec := VectorQuerySpec{Property: "vec", Limit: 5, Exact: true}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var visited atomic.Int64 // by several readers
	_, _, err := sweepRows(ctx, svc.vectorFileStore, 5, svc.vectorFileStore.liveRows(), func(found []int, _ int64, _ float32, _ []float32, _ rowCode) []int {
		if visited.Add(1) == 100 {
			cancel()
		}
		return found
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, visited.Load(), int64(100+(mostPassReaders+1)*searchBatchSize))

	// A file that cannot be read is an error, not fewer hits and not a scan of
	// the nodes.
	store := svc.vectorFileStore
	store.mu.Lock()
	require.NoError(t, store.releaseQueryReadMapLocked())
	require.NoError(t, store.file.Close())
	store.mu.Unlock()
	spy.reset()
	hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), spec, nil)
	require.Error(t, err)
	require.Empty(t, hits)
	point, _ := spy.reads()
	require.Empty(t, point)
}

// The bound of a row is never below the exact score of its vector, whatever the
// similarity, the scale, the dimensions and the two lengths.
func TestRowBoundCoversTheExactScore(t *testing.T) {
	random := rand.New(rand.NewSource(3))
	for _, dims := range []int{2, 24, 768, 2048} {
		store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dims)
		require.NoError(t, err)
		query := make([]float32, dims)
		for d := range query {
			query[d] = float32(random.NormFloat64())
		}
		vectors := map[string][]float32{"query": query}
		for i := range 300 {
			vec := make([]float32, dims)
			for d := range vec { // from almost the same direction to a random one
				vec[d] = (query[d]*float32(i%7-3) + float32(random.NormFloat64()*0.02*float64(i))) * []float32{1, 1e-6, 40, 1e6}[i%4]
			}
			vectors[fmt.Sprint(i)] = vec
		}
		var candidates []Candidate
		for id, value := range vectors {
			require.NoError(t, store.Add(id, value))
			candidates = append(candidates, Candidate{ID: id})
		}
		for _, similarity := range []string{"cosine", "dot", "euclidean"} {
			for _, scale := range []VectorScoreScale{VectorScoreNeo4j, VectorScoreSimilarity} {
				prepared := newCypherVectorQuery(similarity, query)
				prepared.scale = scale
				normalized, visited := vector.Normalize(query), 0
				require.NoError(t, store.visitRows(t.Context(), dims, candidates, func(entry vfsCandidateOffset, row []float32) {
					id, length := entry.id, entry.length
					visited++
					exact := prepared.score(vectors[id])
					if math.IsInf(exact, -1) {
						return // a zero vector
					}
					bound := prepared.rowBound(vector.DotProduct(normalized, row), length)
					require.GreaterOrEqual(t, bound, exact, "%s %d %d %s", similarity, scale, dims, id)
					require.False(t, length != 0 && math.IsInf(bound, 0), "%s %d %d %s", similarity, scale, dims, id)
				}))
				require.Equal(t, len(vectors), visited)
			}
		}
		require.NoError(t, store.Close())
	}
	unknown := newCypherVectorQuery("dot", []float32{1, 0})
	require.True(t, math.IsInf(unknown.rowBound(0.5, 0), 1))
	require.True(t, math.IsInf(newCypherVectorQuery("cosine", []float32{1, 0}).rowBound(0, 0), 1))
}

// A client that may not read every vector: what is hidden from it neither shows
// in the hits nor decides how many nodes its search reads.
func TestExactFileSearchOfARestrictedClient(t *testing.T) {
	fixture := newFineGrainedPropertyVectorFixture(t)
	svc := ownVectorService(t, fixture.service.engine, 2)
	svc.FixVectorDimensions()
	svc.SetVectorIndexPath(filepath.Join(t.TempDir(), "vectors"))
	svc.SetPersistenceEnabled(true)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NotNil(t, svc.vectorFileStore)

	population := len(fixture.visible) + len(fixture.hidden) + len(fixture.tail)
	ctx := auth.WithFineGrainedRequest(t.Context(), &fixture.wide)
	for _, query := range [][]float32{{1, 0}, {0, 1}} { // near the hidden vectors, far from them
		fixture.spy.reset()
		hits, err := svc.VectorQueryNodesWithOptions(ctx, query, VectorQuerySpec{Label: "Doc", Property: "vec", Limit: 3, Exact: true}, nil)
		require.NoError(t, err)
		require.Len(t, hits, 3)
		for _, hit := range hits {
			require.Contains(t, fixture.visible, hit.ID)
		}
		require.Len(t, fixture.readIDs(), population)
	}
}

// Hits with equal scores come in the order of their IDs, also when the limit cuts
// between them: from memory, from the file and by the access rules. (After a start:
// TestLearnedVectorLengthsAreSavedWithoutAWrite.)
func TestExactSearchOrdersEqualScoresByID(t *testing.T) {
	var nodes []*storage.Node
	for i := range 900 {
		vec := towards([]float64{0.9, 0.7, 0.5}[i%3], 3) // three scores, 300 nodes each
		if i%2 == 0 {
			vec = scaled(vec, 2) // half of them scored by the node
		}
		nodes = append(nodes, pointNode(fmt.Sprintf("p%04d", (i*367)%900), vec, nil))
	}
	svc, spy := newExactFileService(t, nodes...)
	memory := newExactMemoryService(t, spy)
	var expected []string
	for _, group := range []int{0, 1, 2} {
		var ids []string
		for i := range nodes {
			if i%3 == group {
				ids = append(ids, string(nodes[i].ID))
			}
		}
		slices.Sort(ids)
		expected = append(expected, ids...)
	}
	query := make([]float32, exactFileDims)
	query[0], query[4] = 1, 1e-7 // unequal rounding must not decide
	search := func(svc *Service, ctx context.Context, spec VectorQuerySpec) []VectorQueryHit {
		spec.Property, spec.Exact = "default", true
		hits, err := svc.VectorQueryNodesWithOptions(ctx, query, spec, nil)
		require.NoError(t, err)
		return hits
	}
	for _, scale := range []VectorScoreScale{VectorScoreNeo4j, VectorScoreSimilarity} {
		all := search(memory, t.Context(), VectorQuerySpec{Limit: 900, ScoreScale: scale})
		require.Len(t, all, 900)
		require.True(t, slices.IsSortedFunc(all, func(a, b VectorQueryHit) int {
			return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.ID, b.ID))
		}))
		if scale == VectorScoreNeo4j {
			ids := map[string]int{}
			for i, id := range expected {
				ids[id] = i / 300
			}
			for i, hit := range all {
				require.Equal(t, i/300, ids[hit.ID])
			}
		}
		for _, limit := range []int{1, 10, 299, 300, 301, 450, 900} {
			require.Equal(t, all[:limit], search(memory, t.Context(), VectorQuerySpec{Limit: limit, ScoreScale: scale}), "memory, %d", limit)
			require.Equal(t, all[:limit], search(svc, t.Context(), VectorQuerySpec{Limit: limit, ScoreScale: scale}), "file, %d", limit)
		}
	}

	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "nodes", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Point"}}},
			{ID: "vectors", Action: "graph.node.embedding.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Point"}}},
		},
		Assignments: map[string][]string{"reader": {"access", "nodes", "vectors"}},
	})
	require.NoError(t, err)
	restricted := auth.WithFineGrainedRequest(t.Context(), &auth.FineGrainedRequest{
		Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "reader"})
	want := search(memory, t.Context(), VectorQuerySpec{Limit: 450})
	require.Equal(t, want, search(svc, restricted, VectorQuerySpec{Limit: 450}))
	require.Equal(t, want, search(memory, restricted, VectorQuerySpec{Limit: 450}))
}

// Bounds that are far too high, equal or exact, and every way to know a score: the
// hits are those of a plain sort.
func TestExactSelectionIsThatOfASort(t *testing.T) {
	random := rand.New(rand.NewSource(8))
	for round := range 400 {
		count := 1 + random.Intn(300)
		var nodes []*storage.Node
		for i := range count {
			vec := towards(float64(random.Intn(9))/10, 1+random.Intn(3))
			if random.Intn(3) == 0 {
				vec = scaled(vec, 3)
			}
			node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%03d", i)), ChunkEmbeddings: [][]float32{vec}}
			if random.Intn(4) == 0 {
				node.ChunkEmbeddings = append(node.ChunkEmbeddings, towards(float64(random.Intn(9))/10, 5), scaled(vec, 2))
			}
			nodes = append(nodes, node)
		}
		spec := VectorQuerySpec{Limit: 1 + random.Intn(count+5), Similarity: []string{"cosine", "dot", "euclidean"}[round%3], ScoreScale: VectorScoreSimilarity}
		if round%2 == 0 {
			spec.MinScore = ptrTo(0.3)
		}
		prepared := newCypherVectorQuery(spec.Similarity, towards(0.95, 2))
		prepared.scale = spec.ScoreScale
		var want []VectorQueryHit
		for _, node := range nodes {
			best := math.Inf(-1)
			for _, vec := range node.ChunkEmbeddings {
				best = math.Max(best, prepared.score(scoredVector(vec)))
			}
			if spec.reaches(best) {
				want = append(want, VectorQueryHit{ID: string(node.ID), Score: best})
			}
		}
		slices.SortFunc(want, func(a, b VectorQueryHit) int { return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.ID, b.ID)) })
		want = want[:min(len(want), spec.Limit)]

		// Known scores and bounds without an index behind them.
		search := exactSearch[int]{prepared: prepared, spec: spec, changed: &changedNodes{}}
		vectors := &listedVectors{}
		search.vectors = vectors
		service := &Service{nodeChunkVectors: map[string][]string{}, nodeLabels: map[string][]string{}, engine: listedNodes{nodes: nodes}}
		vectors.byNode = round % 4 // of 7 vectors
		for _, node := range nodes {
			for chunk, vec := range node.ChunkEmbeddings {
				key := nodeChunkVectorKey(string(node.ID), chunk)
				service.nodeChunkVectors[string(node.ID)] = append(service.nodeChunkVectors[string(node.ID)], key)
				vectors.ids, vectors.vecs = append(vectors.ids, key), append(vectors.vecs, scoredVector(vec))
			}
		}
		search.service = service
		require.NoError(t, search.sweep(t.Context()))
		for i := range search.bounds { // looser than needed, some to the same value
			if random.Intn(2) == 0 {
				search.bounds[i].bound = float32(math.Ceil(float64(search.bounds[i].bound)*4) / 4)
			}
		}
		got, err := search.hits(t.Context())
		require.NoError(t, err)
		if len(want) == 0 {
			require.Empty(t, got)
			continue
		}
		require.Equal(t, want, got, "round %d", round)
	}
}

// listedVectors is a plain list of vectors for exactSearch.
type listedVectors struct {
	ids    []string
	vecs   [][]float32
	byNode int // so many of 7 vectors need their node
}

type listedNodes struct {
	storage.Engine
	nodes []*storage.Node
}

func (l listedNodes) GetNode(_ context.Context, id storage.NodeID) (*storage.Node, error) {
	for _, node := range l.nodes {
		if node.ID == id {
			return node, nil
		}
	}
	return nil, storage.ErrNotFound
}

func (l *listedVectors) sweep(_ context.Context, _ int, look exactLook[int]) (found []exactBound[int], _ error) {
	for i, vec := range l.vecs {
		found = look(found, i, vector.Normalize(vec), nil, rowLength(vec))
	}
	return found, nil
}

func (l *listedVectors) keys(keys []vectorEntryID, places []exactBound[int]) ([]vectorEntryID, error) {
	for _, bound := range places {
		keys = append(keys, vectorEntryIdentity(l.ids[bound.place]))
	}
	return keys, nil
}

func (l *listedVectors) score(_ context.Context, places []int, _ bool, score func(int, []float32), _ func(int, []float32, float32)) error {
	for i, place := range places {
		if place%7 >= l.byNode {
			score(i, l.vecs[place])
		}
	}
	return nil
}

// The vector file is compacted while a filter runs: the rows have other numbers
// then, and the search is made again.
func TestExactFileSearchIsRepeatedAfterACompaction(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	var nodes []*storage.Node
	for i := range 400 {
		nodes = append(nodes, pointNode(fmt.Sprintf("p%03d", i), towards(0.9-0.002*float64(i), i), nil))
	}
	svc, _ := newExactFileService(t, nodes...)
	require.NoError(t, svc.RemoveNode("p399")) // something to compact
	compactions, tried := 0, 0
	hits, err := svc.VectorQueryNodesWithOptions(t.Context(), towards(1, 0), VectorQuerySpec{Property: "default", Limit: 200, Exact: true, ScoreScale: VectorScoreSimilarity},
		&SearchOptions{Where: func(_ context.Context, node *storage.Node) (bool, error) {
			if tried++; tried == 10 {
				compacted, err := svc.vectorFileStore.CompactIfNeeded()
				require.NoError(t, err)
				require.True(t, compacted)
				compactions++
			}
			return node.ID[3]%2 == 0, nil // so that further rows have to be resolved
		}})
	require.NoError(t, err)
	require.Equal(t, 1, compactions)
	require.Greater(t, tried, 400) // from the beginning again
	require.Len(t, hits, 200)
	for i, hit := range hits {
		require.Equal(t, fmt.Sprintf("p%03d", 2*i), hit.ID)
	}
}

// A search goes over the rows that were in use when it began: a vector that is replaced
// meanwhile is found by its old row, and not by its new one.
func TestSweepSeesOneStateOfTheFile(t *testing.T) {
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 2)
	require.NoError(t, err)
	defer store.Close()
	for i := range 3 * exactBlock {
		require.NoError(t, store.Add(fmt.Sprint(i), []float32{1, 0}))
	}
	replaced := make(chan error, 1)
	var first sync.Once // of several readers
	rows := store.liveRows()
	seen, _, err := sweepRows(t.Context(), store, 0, rows, func(found [][]float32, _ int64, _ float32, vec []float32, _ rowCode) [][]float32 {
		first.Do(func() {
			go func() { replaced <- store.Add("0", []float32{0, 1}) }()
			for store.mu.TryRLock() { // until the writer waits for this block
				store.mu.RUnlock()
				runtime.Gosched()
			}
		})
		return append(found, slices.Clone(vec))
	})
	require.NoError(t, err)
	require.NoError(t, <-replaced)
	require.Len(t, seen, 3*exactBlock)
	require.Equal(t, []float32{1, 0}, seen[0])
	require.True(t, store.rowDead[0])
	visited := 0
	require.NoError(t, store.visitPlaces(t.Context(), rows, []uint32{0, 1}, func(float32) bool { return true }, func(_ int, vec []float32, _ float32) {
		visited++
		require.Equal(t, []float32{1, 0}, vec)
	}))
	require.Equal(t, 2, visited)
}
