package search

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/stretchr/testify/require"
)

func randomVectors(seed int64, count, dimensions int) [][]float32 {
	random := rand.New(rand.NewSource(seed))
	vectors := make([][]float32, count)
	for i := range vectors {
		vectors[i] = make([]float32, dimensions)
		for d := range vectors[i] {
			vectors[i][d] = float32(random.NormFloat64())
		}
	}
	return vectors
}

// The two parts of an insertion give the graph the insertion gives. Until a vector is linked, searches find it with the
// score they give it afterwards, whatever the graph's coordinates are.
func TestPlacedVectorsAreFoundBeforeAndAfterTheyAreLinked(t *testing.T) {
	const dimensions, linked, placed = 16, 600, 300
	for _, mode := range []HNSWQuantization{HNSWQuantizationNone, HNSWQuantizationScalar, HNSWQuantizationBinary, HNSWQuantizationProduct} {
		for _, lookedUp := range []bool{true, false} {
			t.Run(fmt.Sprintf("quantization=%q lookup=%v", mode, lookedUp), func(t *testing.T) {
				vectors := randomVectors(1, linked+placed, dimensions)
				normalized := make(map[string][]float32, len(vectors))
				for i, v := range vectors {
					normalized[fmt.Sprint(i)] = vector.Normalize(v)
				}
				build := func() *HNSWIndex {
					graph := NewHNSWIndex(dimensions, DefaultHNSWConfig())
					if lookedUp {
						graph.SetVectorLookup(func(id string) ([]float32, bool) { v, ok := normalized[id]; return v, ok })
					}
					for i := range linked {
						require.NoError(t, graph.Add(fmt.Sprint(i), vectors[i]))
					}
					require.NoError(t, graph.SetQuantization(t.Context(), HNSWQuantizationConfig{Mode: mode, PQCompression: 4}))
					return graph
				}
				graph, reference := build(), build()
				work := make([]uint32, 0, placed)
				for i := linked; i < linked+placed; i++ {
					internalID, waits := graph.placeUnlinked(fmt.Sprint(i), vectors[i], nil)
					require.True(t, waits)
					work = append(work, internalID)
					require.NoError(t, reference.Add(fmt.Sprint(i), vectors[i]))
				}
				require.Equal(t, reference.Size(), graph.Size())
				require.Equal(t, work, graph.unlinkedIDs())
				require.Nil(t, graph.linkedSnapshot())
				require.ErrorIs(t, graph.Save(filepath.Join(t.TempDir(), "hnsw")), errHNSWUnlinked)

				scores := func() map[string]float32 {
					found := make(map[string]float32)
					for i := linked; i < linked+placed; i++ {
						id := fmt.Sprint(i)
						// The seed is the vector itself: no unlinked vector may appear twice.
						hits, err := graph.SearchWithEfFromEntries(t.Context(), vectors[i], 20, -1, 50, []string{id})
						require.NoError(t, err)
						require.Len(t, hits, 20)
						seen := make(map[string]bool)
						for n, hit := range hits {
							require.False(t, seen[hit.ID], "%s was found twice", hit.ID)
							seen[hit.ID] = true
							require.True(t, n == 0 || hit.Score <= hits[n-1].Score, "hits are ordered by score")
							if hit.ID == id {
								found[id] = hit.Score
							}
						}
					}
					return found
				}
				before := scores()
				require.Len(t, before, placed, "each placed vector is found by itself")
				for n, internalID := range work {
					graph.link(internalID)
					graph.link(internalID) // a second time does nothing
					require.Len(t, graph.unlinkedIDs(), placed-n-1)
				}
				require.Equal(t, before, scores())
				require.Equal(t, reference.linkedSnapshot(), graph.linkedSnapshot(), "the graph is the one insertion builds")
			})
		}
	}
}

// A graph whose live vectors are all unlinked, or that loses them again, stays searchable; an unlinked vector never
// becomes the entry point.
func TestUnlinkedVectorsOfAnEmptyGraph(t *testing.T) {
	const placed = 50
	vectors := randomVectors(2, placed+1, 8)
	graph := NewHNSWIndex(8, DefaultHNSWConfig())
	require.NoError(t, graph.Add("linked", vectors[placed]))
	for i := range placed {
		_, waits := graph.placeUnlinked(fmt.Sprint(i), vectors[i], nil)
		require.True(t, waits)
	}
	graph.Remove("linked")
	require.False(t, graph.hasEntryPoint)
	search := func(i int) []ANNResult {
		hits, exhausted, err := graph.searchWithEfExhaustion(t.Context(), vectors[i], 3, -1, 10)
		require.NoError(t, err)
		require.False(t, exhausted && graph.Size() > 3)
		return hits
	}
	for i := range placed {
		hits := search(i)
		require.Len(t, hits, 3)
		require.Equal(t, fmt.Sprint(i), hits[0].ID)
	}
	graph.Remove("7")
	require.NotEqual(t, "7", search(7)[0].ID)
	for _, internalID := range graph.unlinkedIDs() {
		graph.link(internalID)
	}
	require.True(t, graph.hasEntryPoint)
	require.Equal(t, "8", search(8)[0].ID)
	_, waits := graph.placeUnlinked("again", vectors[7], nil)
	require.True(t, waits)
	graph.Clear()
	require.Empty(t, graph.unlinkedIDs())
	require.Empty(t, search(8))
}

// best is the node a vector search finds first, and its score.
func (f *longNodeFixture) best(t *testing.T, query []float32) VectorQueryHit {
	t.Helper()
	hits, err := f.VectorQueryNodes(t.Context(), query, VectorQuerySpec{Limit: 5, ScoreScale: VectorScoreSimilarity})
	require.NoError(t, err)
	require.NotEmpty(t, hits)
	seen := make(map[string]bool)
	for _, hit := range hits {
		require.False(t, seen[hit.ID], "%s was found twice", hit.ID)
		seen[hit.ID] = true
	}
	return hits[0]
}

// A published node is searchable with all its vectors, and with none of its earlier ones, before its links are made.
// Work that is done late, after a newer change or a deletion, brings nothing back.
func TestPublishedNodeIsCompleteBeforeItsLinks(t *testing.T) {
	f := newLongNodeFixture(t)
	const chunks = 40
	first, second := chunkVectors(0, chunks), chunkVectors(1.2, chunks)
	f.store(t, longNode, "first", first)
	linkFirst, err := f.PublishNode(t.Context(), longNode)
	require.NoError(t, err)
	require.Len(t, f.graph.unlinkedIDs(), chunks)
	for _, chunk := range first {
		hit := f.best(t, chunk)
		require.Equal(t, string(longNode), hit.ID)
		require.InDelta(t, 1, hit.Score, 1e-6)
	}
	f.store(t, longNode, "second", second)
	linkSecond, err := f.PublishNode(t.Context(), longNode)
	require.NoError(t, err)
	require.Len(t, f.graph.unlinkedIDs(), chunks)
	check := func() {
		hit := f.best(t, second[0])
		require.Equal(t, string(longNode), hit.ID)
		require.InDelta(t, 1, hit.Score, 1e-6)
		require.Less(t, f.best(t, first[0]).Score, 0.4, "an earlier vector of the node was found")
		require.Equal(t, 1+chunks, f.graph.Size())
	}
	check()
	linkFirst()
	require.Len(t, f.graph.unlinkedIDs(), chunks, "late work linked nothing of the newer state")
	check()
	linkSecond()
	require.Empty(t, f.graph.unlinkedIDs())
	check()

	f.store(t, longNode, "third", first)
	linkThird, err := f.PublishNode(t.Context(), longNode)
	require.NoError(t, err)
	require.NoError(t, f.engine.DeleteNode(t.Context(), longNode))
	linkDeletion, err := f.PublishNode(t.Context(), longNode)
	require.NoError(t, err)
	require.Equal(t, 1, f.graph.Size())
	linkThird()
	linkDeletion()
	require.Equal(t, 1, f.graph.Size())
	require.Equal(t, "nornic:seed", f.best(t, first[0]).ID)
}

// Links stop with their graph: when the service ends, or when another graph took over.
func TestLinksStopWithTheirGraph(t *testing.T) {
	for _, end := range []string{"close", "replacement"} {
		t.Run(end, func(t *testing.T) {
			f := newLongNodeFixture(t)
			f.store(t, longNode, "long text", chunkVectors(0, 200))
			long := f.refreshLongNode(t)
			switch end {
			case "close":
				f.BeginShutdown()
			case "replacement":
				f.indexMu.Lock()
				f.publishVectorServing(func() {
					f.hnswMu.Lock()
					f.hnswIndex = NewHNSWIndex(2, DefaultHNSWConfig())
					f.hnswMu.Unlock()
				}, false)
				f.indexMu.Unlock()
			}
			f.resume()
			require.NoError(t, awaitEvent(t, "the end of the refresh", long))
			require.Len(t, f.graph.unlinkedIDs(), 199, "only the vector in hand was linked")
		})
	}
}

// The graph file holds the links of every vector it names: a save makes those that are still missing.
func TestSavedGraphHasAllLinks(t *testing.T) {
	const chunks = 300
	f := newLongNodeFixture(t)
	dir := t.TempDir()
	f.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
	f.SetVectorIndexPath(filepath.Join(dir, "vectors"))
	f.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
	f.persistEnabled.Store(true)
	vectors := chunkVectors(0, chunks)
	f.store(t, longNode, "long text", vectors)
	finish, err := f.PublishNode(t.Context(), longNode)
	require.NoError(t, err)
	require.Len(t, f.graph.unlinkedIDs(), chunks)
	f.persistHNSWBackground(filepath.Join(dir, "hnsw"))
	require.NoFileExists(t, filepath.Join(dir, "hnsw"))
	f.PersistIndexesToDisk()
	require.Empty(t, f.graph.unlinkedIDs())
	loaded, err := LoadHNSWIndex(filepath.Join(dir, "hnsw"), f.getVectorLookup())
	require.NoError(t, err)
	require.NotNil(t, loaded)
	require.Equal(t, 1+chunks, loaded.Size())
	hits, err := loaded.SearchWithEf(t.Context(), vectors[0], 1, -1, 50)
	require.NoError(t, err)
	require.Equal(t, nodeMainVectorKey(string(longNode)), hits[0].ID)
	finish()
	require.Equal(t, 1+chunks, f.graph.Size())
}
