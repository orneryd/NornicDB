package search

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func groupedVectors(count, dimensions, groups int) [][]float32 {
	random := rand.New(rand.NewSource(1))
	center := make([][]float64, groups)
	for g := range center {
		center[g] = make([]float64, dimensions)
		for k := range center[g] {
			center[g][k] = random.NormFloat64()
		}
	}
	vectors := make([][]float32, count)
	for i := range vectors {
		vectors[i] = make([]float32, dimensions)
		group := center[random.Intn(groups)]
		for k := range vectors[i] {
			vectors[i][k] = float32(group[k] + 0.6*random.NormFloat64())
		}
		vectors[i] = normalizeVectorCopy(vectors[i])
	}
	return vectors
}

// writeVectorRecord is what a test's writeRecord calls to append the row of a
// plaintext store.
func writeVectorRecord(f *os.File, _ string, vec []float32) error {
	return vectorRows{dimensions: len(vec)}.append(f, vec, 0)
}

func buildFromVectorFile(tb testing.TB, store *VectorFileStore, config HNSWConfig, count int) *HNSWIndex {
	tb.Helper()
	lease, err := store.beginReadLease()
	require.NoError(tb, err)
	config.rowsSealed = store.opensRows() // As Service.hnswConfig does.
	graph, _, err := buildHNSWWithOptionalGPU(tb.Context(), store.dimensions, config, lease.Lookup, count, hnswVectorReadLeaseIterator(lease, nil), nil)
	require.NoError(tb, err)
	require.NoError(tb, graph.SetQuantization(tb.Context(), config.Quantization))
	graph.mu.Lock()
	graph.vectorLookup = store.GetVector // The lease ends here, as at publication.
	graph.mu.Unlock()
	require.NoError(tb, lease.Close())
	return graph
}

func filledVectorStore(tb testing.TB, cipher *storage.SearchCheckpointCipher, vectors [][]float32) *VectorFileStore {
	tb.Helper()
	store, err := newVectorFileStore(filepath.Join(tb.TempDir(), "vectors"), len(vectors[0]), cipher)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = store.Close() })
	for i, vec := range vectors {
		require.NoError(tb, store.addNormalized(fmt.Sprint(i), vec, 1))
	}
	return store
}

// A build compares each vector with thousands of others. With int8 codes, the
// default, a graph over a sealed file compares the codes: every way to build one
// opens each row once, for the vector it links. A later Add is given its vector and
// opens none; a live write that is linked after it was placed (hnsw_unlinked.go)
// opens its own row.
func TestGraphBuildOpensEachSealedVectorOnce(t *testing.T) {
	const dimensions, count = 32, 1500
	vectors := groupedVectors(count, dimensions, 40)
	// Three vectors for each document. Every fifth has no main one.
	key := func(i int) string {
		document, chunk := fmt.Sprintf("doc-%d", i/3), i%3
		if chunk == 0 && i/3%5 != 0 {
			return nodeMainVectorKey(document)
		}
		return nodeChunkVectorKey(document, chunk+1)
	}
	hints := func(every int) nodeLexicalHints {
		out := nodeLexicalHints{}
		for document := 1; document < count/3; document += every {
			id := vectorNodeID(fmt.Sprintf("doc-%d", document))
			out[id] = nodeLexicalHint{ID: id, Rank: uint32(document), Signature: uint64(document%7 + 1)}
		}
		return out
	}
	var opened atomic.Int64
	vectorRowOpenHook = func() { opened.Add(1) }
	t.Cleanup(func() { vectorRowOpenHook = nil })
	for _, suite := range encryptionSuites {
		store, err := newVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dimensions, storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 1), "db", "vector-metadata"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		for i, vec := range vectors {
			require.NoError(t, store.addNormalized(key(i), vec, 1))
		}
		for name, build := range map[string]struct {
			hints nodeLexicalHints
			accel HNSWBuildAccelerator
		}{
			"processor": {},
			"processor, words of documents with a main":      {hints: hints(5)},
			"processor, words of any documents":              {hints: hints(3)},
			"graphics card":                                  {accel: exactGraphBuildAccelerator{}},
			"graphics card, words of any documents":          {accel: exactGraphBuildAccelerator{}, hints: hints(3)},
			"graphics card that holds the vectors":           {accel: &exactResidentBuildAccelerator{}},
			"graphics card that holds the vectors and words": {accel: &exactResidentBuildAccelerator{}, hints: hints(3)},
		} {
			t.Run(suite+"/"+name, func(t *testing.T) {
				config := DefaultHNSWConfig()
				config.Quantization = HNSWQuantizationConfig{Mode: HNSWQuantizationScalar}
				config.rowsSealed = store.opensRows()
				config.GPUBuildBatchSize = 128
				config.UseGPUBuild = build.accel != nil
				lease, err := store.beginReadLease()
				require.NoError(t, err)
				opened.Store(0)
				graph, stats, err := buildHNSWWithOptionalGPU(t.Context(), dimensions, config, lease.Lookup, count, hnswVectorReadLeaseIterator(lease, build.hints), build.accel)
				require.NoError(t, err)
				require.False(t, stats.Fallback)
				require.NoError(t, graph.SetQuantization(t.Context(), config.Quantization))
				require.Equal(t, count, graph.Size())
				require.Positive(t, graph.maxLevel, "the build must descend through upper layers")
				require.EqualValues(t, count, opened.Load())

				opened.Store(0)
				require.NoError(t, graph.Add("later", vectors[7]))
				require.Zero(t, opened.Load())
				require.NoError(t, lease.Close())
			})
		}
	}
}

// Stores with repeated texts have lists full of equal vectors. Choosing neighbors
// compares with one of each kind and must choose what comparing with all does.
func TestNeighborsAmongRepeatedVectorsAreThoseOfAllComparisons(t *testing.T) {
	const dimensions, count = 32, 600
	distinct := groupedVectors(12, dimensions, 4)
	for _, byCodes := range []bool{false, true} {
		for _, hints := range []bool{false, true} {
			t.Run(fmt.Sprintf("by codes %t, words %t", byCodes, hints), func(t *testing.T) {
				config := DefaultHNSWConfig()
				config.Quantization = HNSWQuantizationConfig{Mode: HNSWQuantizationScalar}
				config.rowsSealed = byCodes
				graph := NewHNSWIndex(dimensions, config)
				rng := rand.New(rand.NewSource(1))
				for i := range count {
					id := fmt.Sprintf("doc-%d", i)
					if hints && i%3 == 0 {
						graph.setBuildLexicalHint(id, nodeLexicalHint{ID: vectorNodeID(id), Rank: uint32(i), Signature: rng.Uint64()})
					}
					require.NoError(t, graph.Add(id, distinct[rng.Intn(len(distinct))]))
				}
				codes, repeated := graph.linkCodesLocked(), 0
				require.Equal(t, byCodes, codes != nil)
				for range 300 {
					self, ok := graph.linkNodeLocked(uint32(rng.Intn(count)))
					require.True(t, ok)
					candidates := make([]uint32, 60)
					for i, id := range rng.Perm(count)[:len(candidates)] {
						candidates[i] = uint32(id)
					}
					got := slices.Clone(graph.selectNeighborsInto(self, candidates, 32, nil))

					// The same choice, comparing with every chosen vector.
					var nodes []hnswDistNode
					for _, id := range candidates {
						node, ok := graph.linkNodeLocked(id)
						require.True(t, ok)
						node.dist = linkDistance(codes, &self, &node)
						nodes = append(nodes, node)
					}
					slices.SortFunc(nodes, func(a, b hnswDistNode) int {
						hintA, okA := graph.buildLexicalHintLocked(a.id)
						hintB, okB := graph.buildLexicalHintLocked(b.id)
						if !okA {
							hintA.Rank = math.MaxUint32
						}
						if !okB {
							hintB.Rank = math.MaxUint32
						}
						return cmp.Or(cmp.Compare(a.dist, b.dist), cmp.Compare(hintA.Rank, hintB.Rank), cmp.Compare(a.id, b.id))
					})
					var want []uint32
					var chosen []hnswDistNode
					for i := range nodes {
						if len(want) == 32 {
							break
						}
						graph.preferLexicallyDiverseTieLocked(nodes, i, want)
						if !slices.ContainsFunc(chosen, func(other hnswDistNode) bool { return linkDistance(codes, &nodes[i], &other) < nodes[i].dist }) {
							if hasEqualVector(codes, chosen, &nodes[i]) {
								repeated++
							}
							want, chosen = append(want, nodes[i].id), append(chosen, nodes[i])
						}
					}
					require.Equal(t, want, got)
				}
				require.Greater(t, repeated, 300, "the lists must hold equal vectors")
			})
		}
	}
}

// A graph links by the originals. Only one with int8 codes over sealed rows links
// by its codes. Nothing else changes the links: not the cipher, not whether the
// originals are in a file or in memory, and not whether a vector comes with the
// build or is written into the graph later.
func TestGraphLinksFollowOneRule(t *testing.T) {
	const dimensions, count, later = 32, 3000, 200
	vectors := groupedVectors(count+later, dimensions, 40)
	pairs, byID := make([]hnswBuildPair, count), make(map[string][]float32, len(vectors))
	for i, vec := range vectors {
		if i < count {
			pairs[i] = hnswBuildPair{id: fmt.Sprint(i), vec: vec}
		}
		byID[fmt.Sprint(i)] = vec
	}
	writeLater := func(t *testing.T, graph *HNSWIndex) *HNSWIndex {
		for i := count; i < len(vectors); i++ {
			require.NoError(t, graph.Add(fmt.Sprint(i), vectors[i]))
		}
		return graph
	}
	for _, mode := range []HNSWQuantization{HNSWQuantizationScalar, HNSWQuantizationNone, HNSWQuantizationProduct, HNSWQuantizationBinary} {
		t.Run(string(mode), func(t *testing.T) {
			config := DefaultHNSWConfig()
			var err error
			config.Quantization, err = normalizeHNSWQuantizationConfig(HNSWQuantizationConfig{Mode: mode})
			require.NoError(t, err)
			inMemory := func(byCodes bool) *HNSWIndex {
				config := config
				config.rowsSealed = byCodes
				lookup := func(id string) ([]float32, bool) { vec, ok := byID[id]; return vec, ok }
				graph, _, err := buildHNSWWithOptionalGPU(t.Context(), dimensions, config, lookup, count, hnswPairSliceIterator(pairs), nil)
				require.NoError(t, err)
				require.NoError(t, graph.SetQuantization(t.Context(), config.Quantization))
				return writeLater(t, graph)
			}
			plain, sealed := inMemory(false), inMemory(true)
			if mode == HNSWQuantizationScalar {
				require.NotEqual(t, plain.neighborsArena, sealed.neighborsArena, "the vectors must tell the two apart")
			} else {
				require.Equal(t, plain.neighborsArena, sealed.neighborsArena)
			}
			for _, suite := range append([]string{"plaintext"}, encryptionSuites...) {
				var cipher *storage.SearchCheckpointCipher
				want := plain
				if suite != "plaintext" {
					cipher = storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 1), "db", "vector-metadata")
					want = sealed
				}
				store := filledVectorStore(t, cipher, vectors[:count])
				graph := buildFromVectorFile(t, store, config, count)
				for i := count; i < len(vectors); i++ {
					require.NoError(t, store.addNormalized(fmt.Sprint(i), vectors[i], 1))
				}
				writeLater(t, graph)
				require.Equal(t, want.nodeLevel, graph.nodeLevel, suite)
				require.Equal(t, want.neighborsArena, graph.neighborsArena, suite)
			}
		})
	}
}

// Every graph of a service is told how its vectors are kept: the built one, the
// one loaded at the next start, and those of the clusters, built and loaded.
func TestServiceGraphsKnowWhetherRowsAreSealed(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "10")
	t.Setenv("NORNICDB_VECTOR_IVF_HNSW_ENABLED", "true")
	for _, test := range []struct {
		name, mode string
		source     func() storage.Engine
		byCodes    bool
	}{
		{"plaintext on disk", "disk", func() storage.Engine { return storage.NewNamespacedEngine(newPlainCheckpointSource(t), "checkpoint") }, false},
		{"encrypted on disk", "disk", func() storage.Engine { return encryptedCheckpointSource(t, storage.BadgerEncryptionAES256, 1) }, true},
		{"encrypted in memory", "memory", func() storage.Engine { return encryptedCheckpointSource(t, storage.BadgerEncryptionAES256, 1) }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			source, dir := test.source(), t.TempDir()
			fillAnswerSource(t, source, 0, encryptedAnswerNodes)
			for _, start := range []string{"first", "second"} {
				svc := vectorCheckpointService(t, source, dir, test.mode)
				svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
				require.NoError(t, svc.BuildIndexes(t.Context()))
				require.Equal(t, test.mode, svc.VectorStorageStatus().Active)
				graph := svc.servingHNSW()
				require.NotNil(t, graph, start)
				require.Equal(t, test.byCodes, graph.config.linksByCodes(), "%s start", start)

				svc.EnableClustering(nil, 4)
				svc.SetMinEmbeddingsForClustering(1)
				require.NoError(t, svc.TriggerClustering(t.Context()))
				require.NotEmpty(t, svc.clusterGen.graphs)
				saved := filepath.Join(t.TempDir(), "hnsw")
				require.NoError(t, saveIVFHNSWSnapshots(t.Context(), saved, &clusterGenerationSave{settings: ivfHNSWGenerationSettings(), graphs: map[int]*hnswIndexSnapshot{0: graph.snapshot()}}, svc.savedFiles))
				manifest, err := readIVFHNSWManifest(ivfHNSWDir(saved), svc.savedFiles)
				require.NoError(t, err)
				loaded, err := manifest.loadCluster(0, svc.getVectorLookup(), svc.hnswConfig().rowsSealed)
				require.NoError(t, err)
				for _, graph := range append(slices.Collect(maps.Values(svc.clusterGen.graphs)), loaded) {
					require.Equal(t, test.byCodes, graph.config.linksByCodes(), "%s start, cluster", start)
				}
				require.NoError(t, svc.Close())
			}
		})
	}
}

// hitPopulations are vectors a graph could link badly by int8 codes, each
// with the queries asked of them: vectors with nothing in common, vectors in
// groups, and families of 20 nearly equal ones, whose distances from each other
// are no larger than the error of the codes.
func hitPopulations(count, asked, dimensions int) map[string]func() (stored, queries [][]float32) {
	split := func(vectors [][]float32) (stored, queries [][]float32) { return vectors[:count], vectors[count:] }
	return map[string]func() (stored, queries [][]float32){
		"random": func() (stored, queries [][]float32) {
			return split(noisyCopies(count+asked, dimensions, count+asked, 0))
		},
		"groups": func() (stored, queries [][]float32) { return split(noisyCopies(count+asked, dimensions, 40, 0.6)) },
		"families": func() (stored, queries [][]float32) {
			return split(noisyCopies(count+asked, dimensions, count/20, 0.02))
		},
	}
}

// noisyCopies returns unit vectors, the i-th a copy of base vector i%bases with
// noise of the given size in every number.
func noisyCopies(count, dimensions, bases int, noise float64) [][]float32 {
	random := rand.New(rand.NewSource(1))
	base := make([][]float32, bases)
	for b := range base {
		base[b] = make([]float32, dimensions)
		for k := range base[b] {
			base[b][k] = float32(random.NormFloat64())
		}
	}
	vectors := make([][]float32, count)
	for i := range vectors {
		vectors[i] = make([]float32, dimensions)
		for k := range vectors[i] {
			vectors[i][k] = base[i%bases][k] + float32(noise*random.NormFloat64())
		}
		vectors[i] = normalizeVectorCopy(vectors[i])
	}
	return vectors
}

// hitShare is how many of the true best hits a store finds, as a share.
type hitShare map[int]float64

var hitDepths = []int{3, 10, 50}

// measureHits asks a store with its vectors on disk for the best hits of every
// query, through the service, and compares them with the exact answer.
func measureHits(t *testing.T, source storage.Engine, stored, queries [][]float32) hitShare {
	t.Helper()
	dimensions := len(stored[0])
	for i, vec := range stored {
		_, err := source.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%06d", i)), Labels: []string{"Doc"}, ChunkEmbeddings: [][]float32{vec}})
		require.NoError(t, err)
	}
	options := DefaultServiceOptions("checkpoint")
	options.VectorStorageMode = "disk"
	svc := NewService(source, dimensions, &options)
	defer func() { require.NoError(t, svc.Close()) }()
	svc.FixVectorDimensions()
	dir := t.TempDir()
	svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
	svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
	svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
	svc.SetPersistenceEnabled(true)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.Equal(t, "disk", svc.VectorStorageStatus().Active)
	require.NotNil(t, svc.servingHNSW(), "the graph answers")

	share, everything := hitShare{}, -1.0
	for _, query := range queries {
		order := make([]Candidate, len(stored))
		for i, vec := range stored {
			order[i] = Candidate{ID: fmt.Sprintf("n%06d", i), Score: float64(vector.DotProductSIMD(query, vec))}
		}
		slices.SortFunc(order, func(a, b Candidate) int { return cmp.Compare(b.Score, a.Score) })
		for _, depth := range hitDepths {
			// A hit counts by its score: of two equal ones either is right.
			worst := order[depth-1].Score - 1e-6
			hits, err := svc.VectorSearchCandidates(t.Context(), query, &SearchOptions{Limit: depth, MinSimilarity: &everything})
			require.NoError(t, err)
			require.Len(t, hits, depth)
			for _, hit := range hits {
				if hit.Score >= worst {
					share[depth] += 1 / float64(depth*len(queries))
				}
			}
		}
	}
	return share
}

// An encrypted store links its graph by int8 codes. It must find what a plaintext
// store finds, whose graph is linked by the originals.
func TestGraphLinkedByCodesFindsTheSameHits(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "10")
	for name, population := range hitPopulations(3000, 200, 128) {
		stored, queries := population()
		plain := measureHits(t, storage.NewNamespacedEngine(newPlainCheckpointSource(t), "checkpoint"), stored, queries)
		sealed := measureHits(t, encryptedCheckpointSource(t, storage.BadgerEncryptionAES256, 1), stored, queries)
		for _, depth := range hitDepths {
			t.Logf("HITS %s, best %d: plaintext %.2f %%, encrypted %.2f %%", name, depth, 100*plain[depth], 100*sealed[depth])
			require.GreaterOrEqual(t, sealed[depth], plain[depth]-0.02, "%s, best %d", name, depth)
		}
	}
}
