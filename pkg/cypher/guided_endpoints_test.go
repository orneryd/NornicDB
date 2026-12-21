package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestGuidedEndpointFamily(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	db := storage.NewNamespacedEngine(newTestMemoryEngine(t), "guides")
	ctx := t.Context()
	for _, key := range []storage.NodeID{"root", "via", "target", "other"} {
		_, err := db.CreateNode(ctx, &storage.Node{ID: key, Labels: []string{"Step"}, Properties: map[string]any{"content": "inventory maintenance", "title": string(key)}})
		require.NoError(t, err)
	}
	for _, link := range [][3]string{{"root", "via", "START"}, {"via", "target", "NEXT"}} {
		require.NoError(t, db.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(link[2]), Type: link[2], StartNode: storage.NodeID(link[0]), EndNode: storage.NodeID(link[1]), Properties: map[string]any{"validFrom": "2026-01-01", "validTo": "2027-01-01"}}))
	}
	svc := search.NewService(db, 3, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	require.NoError(t, svc.BuildIndexes(ctx))
	e := NewStorageExecutor(db)
	e.SetSearchService(svc)
	for _, proc := range []string{"db.retrieve", "db.rretrieve", "db.retrieveGraph", "db.rretrieveGraph"} {
		t.Run(proc, func(t *testing.T) {
			req := map[string]any{"query": "inventory", "limit": 2, "minRRFScore": 0.0, "guided": map[string]any{"startId": "root", "firstType": "START", "type": "NEXT", "asOf": "2026-06-01"}}
			r, err := e.Execute(ctx, "CALL "+proc+"($r) YIELD node RETURN node.title", map[string]any{"r": req})
			require.NoError(t, err)
			require.Equal(t, [][]any{{"via"}, {"target"}}, r.Rows)
		})
	}
}
