package search

import (
	"fmt"
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// What a write computes before it takes the lock is what it would compute under it: the stored vectors, their raw
// copies, the file and the graph's codes are the same bits.
func TestPreparedVectorsAreStoredLikeOthers(t *testing.T) {
	const dimensions, count = 16, 300
	vectors := randomVectors(3, count, dimensions)
	copy(vectors[7], make([]float32, dimensions)) // a zero vector
	unit, _ := ownedVector(vectors[8])
	vectors[8] = unit // one that needs no raw copy
	for _, filed := range []bool{false, true} {
		for _, mode := range []HNSWQuantization{HNSWQuantizationNone, HNSWQuantizationScalar, HNSWQuantizationBinary, HNSWQuantizationProduct} {
			t.Run(fmt.Sprintf("file=%v quantization=%q", filed, mode), func(t *testing.T) {
				open := func() (*Service, *HNSWIndex) {
					engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
					s := NewService(engine, dimensions, nil)
					t.Cleanup(func() { require.NoError(t, s.Close()) })
					if filed {
						dir := t.TempDir()
						s.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
						s.SetVectorIndexPath(filepath.Join(dir, "vectors"))
						s.persistEnabled.Store(true)
						require.NoError(t, s.ensureVectorFileStore())
						require.NotNil(t, s.vectorFileStore)
					}
					graph := NewHNSWIndex(dimensions, DefaultHNSWConfig())
					for i, v := range randomVectors(4, 300, dimensions) {
						require.NoError(t, graph.Add(fmt.Sprint("trained", i), v))
					}
					require.NoError(t, graph.SetQuantization(t.Context(), HNSWQuantizationConfig{Mode: mode, PQCompression: 4}))
					graph.SetVectorLookup(s.getVectorLookup())
					s.hnswIndex = graph
					return s, graph
				}
				s, graph := open()
				node := &storage.Node{ID: "nornic:n", ChunkEmbeddings: vectors}
				prepared := s.prepareNodeVectors(node)
				require.Len(t, prepared, count)
				reference, referenceGraph := open()
				for i, v := range vectors {
					key := nodeChunkVectorKey(string(node.ID), i)
					require.Equal(t, mode != HNSWQuantizationNone, prepared[key].codeOf != nil)
					require.NoError(t, s.addVectorLocked(key, v, prepared[key]))
					require.NoError(t, reference.addVectorLocked(key, v, nil))
					got, ok := s.getVectorLookup()(key)
					require.True(t, ok)
					want, ok := reference.getVectorLookup()(key)
					require.True(t, ok)
					require.Equal(t, want, got)
					_, waits := graph.placeUnlinked(key, v, prepared[key])
					require.True(t, waits)
					_, waits = referenceGraph.placeUnlinked(key, v, nil)
					require.True(t, waits)
				}
				require.Equal(t, reference.vectorIndex.rawVectors, s.vectorIndex.rawVectors)
				require.Equal(t, referenceGraph.snapshot().Quantization, graph.snapshot().Quantization)
			})
		}
	}
}

// A write prepares vectors only when they changed, and one that has to prepare them first has changed nothing yet.
func TestOnlyChangedVectorsArePrepared(t *testing.T) {
	f := newLongNodeFixture(t)
	f.store(t, longNode, "text", chunkVectors(0, 20))
	require.NoError(t, f.RefreshNode(t.Context(), longNode))
	var live liveGraphWrite
	f.indexMu.Lock()
	defer f.indexMu.Unlock()
	node := &storage.Node{ID: longNode, Labels: []string{"Other"}, ChunkEmbeddings: chunkVectors(0, 20)}
	require.NoError(t, f.indexNodeAsLocked(node, false, true, installStored, nil, &live))
	require.Nil(t, live.prepared)
	require.Nil(t, live.graph, "unchanged vectors do not need the graph")
	require.Equal(t, []string{"Other"}, f.nodeLabels[string(longNode)])
	changed := &storage.Node{ID: longNode, Labels: []string{"Third"}, ChunkEmbeddings: chunkVectors(1, 5)}
	require.ErrorIs(t, f.indexNodeAsLocked(changed, false, true, installStored, nil, &live), errVectorsNotPrepared)
	require.Equal(t, []string{"Other"}, f.nodeLabels[string(longNode)])
	require.Equal(t, 21, f.graph.Size())
	live.prepared = f.prepareNodeVectors(changed)
	require.NoError(t, f.indexNodeAsLocked(changed, false, true, installStored, nil, &live))
	require.Equal(t, 6, f.graph.Size())
	require.Len(t, live.placed, 5)
	live.graph.walks.Unlock()
}
