package cypher

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type gdsSmallEdge struct {
	from, to, kind string
	props          map[string]interface{}
}

// newGDSSmallGraph is a stored graph of nodes 0, 1, … with the label N and edges,
// projected as 'rev'.
func newGDSSmallGraph(t *testing.T, props []map[string]interface{}, edges []gdsSmallEdge, nodeProjection, relProjection string) *StorageExecutor {
	t.Helper()
	graphProjections = make(map[string]*GraphProjection)
	t.Cleanup(func() { graphProjections = make(map[string]*GraphProjection) })
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "smallgraph")
	for i, p := range props {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint(i)), Labels: []string{"N"}, Properties: p})
		require.NoError(t, err)
	}
	for i, r := range edges {
		require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("e%03d", i)), StartNode: storage.NodeID(r.from), EndNode: storage.NodeID(r.to), Type: r.kind, Properties: r.props}))
	}
	exec := NewStorageExecutor(engine)
	t.Cleanup(func() {
		for _, graph := range databaseProjections(t.Context(), exec.databaseName()) {
			_, err := exec.Execute(context.Background(), "CALL gds.graph.drop($name)", map[string]interface{}{"name": graph.Name})
			require.NoError(t, err)
		}
	})
	_, err := exec.Execute(context.Background(), "CALL gds.graph.project('rev',"+nodeProjection+","+relProjection+")", nil)
	require.NoError(t, err)
	return exec
}

// noStoredNode answers no to the question whether a stored node can be read.
func noStoredNode(string) bool { return false }
