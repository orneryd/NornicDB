package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestSimilarByElementID(t *testing.T) {
	server, authenticator := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	database := server.dbManager.DefaultDatabaseName()
	engine := getDefaultStorage(t, server)
	create := func(id string, vec []float32) {
		t.Helper()
		_, err := engine.CreateNode(t.Context(), &storage.Node{
			ID: storage.NodeID(id), Labels: []string{"Sim"},
			Properties: map[string]any{"key": id}, ChunkEmbeddings: [][]float32{vec},
		})
		require.NoError(t, err)
	}
	const local = "sim:0"
	create(local, []float32{1, 0})
	create("near", []float32{0.9, 0.1})
	create("far", []float32{0, 1})
	result, err := server.db.ExecuteCypher(t.Context(), "MATCH (n:Sim {key: $id}) RETURN elementId(n)", map[string]any{"id": local})
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	elementID := result.Rows[0][0].(string)
	require.Equal(t, storage.SourceNodeElementID(database, local), elementID)

	callBody := func(body map[string]any, want int) []*nornicdb.SearchResult {
		t.Helper()
		rec := makeRequest(t, server, http.MethodPost, "/nornicdb/similar", body, token)
		require.Equal(t, want, rec.Code, rec.Body.String())
		var hits []*nornicdb.SearchResult
		if want == http.StatusOK {
			require.NoError(t, json.NewDecoder(rec.Body).Decode(&hits))
		}
		return hits
	}
	call := func(id string, want int) []*nornicdb.SearchResult {
		return callBody(map[string]any{"node_id": id}, want)
	}
	byID := call(local, http.StatusOK)
	require.Len(t, byID, 2)
	require.Equal(t, "near", byID[0].Node.ID)
	require.Equal(t, "far", byID[1].Node.ID)
	require.Equal(t, byID, call(elementID, http.StatusOK))

	for _, id := range []string{
		storage.SourceNodeElementID("elsewhere", local),
		storage.SourceRelationshipElementID(database, local),
		storage.SourceNodeElementID("", local),
		storage.SourceNodeElementID(database, "absent"),
	} {
		call(id, http.StatusNotFound)
	}

	// An element ID naming another database must not select that database, nor
	// resolve there when the request names the current database.
	const otherDatabase = "similar_other"
	require.NoError(t, server.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: otherDatabase}))
	otherEngine, err := server.dbManager.GetStorage(otherDatabase)
	require.NoError(t, err)
	for _, node := range []*storage.Node{
		{
			ID: "sim:0", Labels: []string{"Sim"},
			Properties: map[string]any{"key": "sim:0"}, ChunkEmbeddings: [][]float32{{1, 0}},
		},
		{
			ID: "other-near", Labels: []string{"Sim"},
			Properties: map[string]any{"key": "other-near"}, ChunkEmbeddings: [][]float32{{0.9, 0.1}},
		},
	} {
		_, err := otherEngine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	otherElementID := storage.SourceNodeElementID(otherDatabase, local)
	call(otherElementID, http.StatusNotFound)
	callBody(map[string]any{"database": database, "node_id": otherElementID}, http.StatusNotFound)
	callBody(map[string]any{"database": otherDatabase, "node_id": elementID}, http.StatusNotFound)
	otherHits := callBody(map[string]any{"database": otherDatabase, "node_id": otherElementID}, http.StatusOK)
	require.Len(t, otherHits, 1)
	require.Equal(t, "other-near", otherHits[0].Node.ID)

	// The qualified lookup must still go through the caller's graph view.
	databaseID, _ := server.dbManager.DatabaseIdentity(database)
	grants := append(graphArticleGrants(databaseID), graphDatabaseGrant("database.search.execute", databaseID))
	restricted := func(want int) {
		t.Helper()
		reader := fineGrainedGraphPrincipal(t, server, "graph_reader", grants...)
		rec := httptest.NewRecorder()
		server.handleSimilar(rec, fineGrainedGraphRequest(database, reader, fmt.Sprintf(`{"node_id":%q}`, elementID)))
		require.Equal(t, want, rec.Code, rec.Body.String())
	}
	restricted(http.StatusNotFound)
	grants = append(grants, graphElementGrant("graph.node.traverse", auth.FineGrainedNode, databaseID, []string{"Sim"}, nil))
	restricted(http.StatusBadRequest) // Traversal alone does not grant embedding access.

	// A literal stored ID that looks like an element ID retains precedence.
	create(elementID, []float32{0, 1})
	hits := call(elementID, http.StatusOK)
	require.Len(t, hits, 3)
	require.Equal(t, "far", hits[0].Node.ID)
	require.Equal(t, local, hits[2].Node.ID)
}
