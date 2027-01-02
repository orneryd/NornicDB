package search

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The numbers of CountVectors are those of a count over every entry, whatever has happened
// to the nodes and relationships, after a rebuild and after the saved index is loaded.
func TestVectorCountsAreThoseOfTheEntries(t *testing.T) {
	ctx, random := t.Context(), rand.New(rand.NewSource(1467))
	store := newNamespacedEngine(t)
	dir := t.TempDir()
	service := newSearchPersistenceTestService(t, store, dir, true)
	require.NoError(t, service.BuildIndexes(ctx))
	check := func(when string) {
		t.Helper()
		ids := make([]storage.NodeID, 30)
		for index := range ids {
			ids[index] = storage.NodeID(fmt.Sprint("n", index))
		}
		for _, of := range []VectorIndexTarget{{Label: "A", Property: "v"}, {Label: "B", Property: "v"}, {Label: "A", Property: "w"}, {Label: "C", Property: "w"}} {
			if held, known := service.CountVectors(of); known {
				require.Len(t, service.WithoutVector(of, ids), len(ids)-held, when)
			}
		}
		want := map[VectorIndexTarget]int{}
		service.indexMu.RLock()
		defer service.indexMu.RUnlock() // also when it fails: closing the service waits for it
		for id, properties := range service.nodePropVector {
			for property := range properties {
				for _, label := range service.nodeLabels[id] {
					want[VectorIndexTarget{Label: label, Property: property}]++
				}
			}
		}
		for id, properties := range service.edgePropVector {
			for property := range properties {
				want[VectorIndexTarget{Label: service.edgeTypes[id], Property: property, Relationship: true}]++
			}
		}
		if len(want)+len(service.vectorCounts) > 0 {
			require.Equal(t, want, service.vectorCounts, when)
		}
	}
	properties := func() map[string]any {
		made := map[string]any{"text": fmt.Sprint("words ", random.Intn(5))}
		for _, name := range []string{"v", "w"} {
			switch random.Intn(4) {
			case 0: // none
			case 1:
				made[name] = []float32{1, 2} // of another width
			default:
				made[name] = []float32{1, random.Float32(), random.Float32()}
			}
		}
		return made
	}
	for _, id := range []storage.NodeID{"from", "to"} {
		_, err := store.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"End"}})
		require.NoError(t, err)
	}
	for step := range 600 {
		node := &storage.Node{ID: storage.NodeID(fmt.Sprint("n", random.Intn(30))), Labels: [][]string{{"A"}, {"B"}, {"A", "B"}, nil}[random.Intn(4)], Properties: properties()}
		if random.Intn(4) == 0 {
			node.ChunkEmbeddings = [][]float32{{1, 1, 1}} // beside the properties: not counted
		}
		edge := &storage.Edge{ID: storage.EdgeID(fmt.Sprint("e", random.Intn(20))), Type: []string{"R", "S"}[random.Intn(2)], StartNode: "from", EndNode: "to", Properties: properties()}
		switch random.Intn(5) {
		case 0:
			if store.DeleteNode(ctx, node.ID) == nil {
				require.NoError(t, service.RemoveNode(node.ID))
			}
		case 1:
			if store.DeleteEdge(ctx, edge.ID) == nil {
				require.NoError(t, service.RemoveEdge(edge.ID))
			}
		case 2:
			_ = store.DeleteEdge(ctx, edge.ID)
			require.NoError(t, service.RemoveEdge(edge.ID))
			require.NoError(t, store.CreateEdge(ctx, edge))
			require.NoError(t, service.IndexEdge(edge))
		default:
			if _, err := store.GetNode(ctx, node.ID); err == nil {
				require.NoError(t, store.UpdateNode(ctx, storage.NodeUpdateRequest{After: node}))
			} else {
				_, err := store.CreateNode(ctx, node)
				require.NoError(t, err)
			}
			_ = service.IndexNode(node) // a width that the index refuses is an error
		}
		check(fmt.Sprint("step ", step))
	}
	require.NotEmpty(t, service.vectorCounts)
	service.runPersist()
	saved := filepath.Join(t.TempDir(), "saved")
	require.NoError(t, os.CopyFS(saved, os.DirFS(dir)))
	restarted, did := startFromSaved(t, store, saved)
	service = restarted
	require.Positive(t, service.savedLoads.Load(), "the saved index was not taken: %+v", did)
	check("the saved index")
	require.NotEmpty(t, service.vectorCounts)
	service.RemovePropertyVectorIndex("w")
	check("without a property")
	require.NoError(t, service.ClearVectorIndex())
	check("emptied")
	require.NoError(t, service.BuildIndexes(ctx))
	check("built again")
}
