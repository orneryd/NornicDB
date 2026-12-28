package cypher

import (
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Over a composite database each hit is read as its ID alone is: from the database that holds
// it, while another one does not open.
func TestHitsOverACompositeNeedOnlyTheirOwnDatabase(t *testing.T) {
	parts, databases, modes := map[string]storage.Engine{}, map[string]string{}, map[string]string{}
	for _, name := range []string{"left", "right"} {
		parts[name], databases[name], modes[name] = storage.NewNamespacedEngine(newTestMemoryEngine(t), name), name, "read"
		_, err := parts[name].CreateNode(t.Context(), &storage.Node{ID: "n", Labels: []string{"Doc"}, Properties: map[string]any{"title": name}, ChunkEmbeddings: [][]float32{{1, 2}}})
		require.NoError(t, err)
	}
	composite := storage.NewCompositeEngine(parts, databases, modes)
	closed := errors.New("right does not open")
	leftOnly := composite.WithConstituentAccess(nil, func(alias string, engine storage.Engine, _ bool) (storage.Engine, error) {
		if alias == "right" {
			return nil, closed
		}
		return engine, nil
	})
	_, err := leftOnly.BatchGetNodes(t.Context(), []storage.NodeID{"4:left:n"})
	require.ErrorIs(t, err, closed)

	for _, tc := range []struct {
		name   string
		engine *storage.CompositeEngine
		ids    []storage.NodeID
		want   []string
	}{
		{"both open", composite, []storage.NodeID{"4:right:n", "4:left:absent", "4:left:n"}, []string{"right", "", "left"}},
		{"one open", leftOnly, []storage.NodeID{"4:left:absent", "4:left:n"}, []string{"", "left"}},
	} {
		exec := NewStorageExecutor(tc.engine)
		limited := exec.cloneWithStorage(struct{ storage.Engine }{tc.engine}) // as rights lie around it
		limited.fineGrainedSource = tc.engine
		for name, read := range map[string]func(*testing.T) ([]*storage.Node, error){
			"of a procedure": func(t *testing.T) ([]*storage.Node, error) {
				var gone []storage.NodeID
				nodes, err := exec.readHitNodes(t.Context(), tc.ids, procedureNodeDemand{}, func(id storage.NodeID) { gone = append(gone, id) })
				require.Equal(t, []storage.NodeID{"4:left:absent"}, gone)
				return nodes, err
			},
			"with vectors":  func(t *testing.T) ([]*storage.Node, error) { return exec.readHitImages(t.Context(), tc.ids) },
			"behind rights": func(t *testing.T) ([]*storage.Node, error) { return limited.readHitImages(t.Context(), tc.ids) },
		} {
			t.Run(tc.name+", "+name, func(t *testing.T) {
				nodes, err := read(t)
				require.NoError(t, err)
				require.Len(t, nodes, len(tc.want))
				for index, want := range tc.want {
					if want == "" {
						require.Nil(t, nodes[index])
						continue
					}
					require.Equal(t, want, nodes[index].Properties["title"])
					require.Equal(t, want, nodes[index].RuntimeMetadata().Database)
					require.Equal(t, [][]float32{{1, 2}}, nodes[index].ChunkEmbeddings)
				}
			})
		}
	}
}
