package server

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestHTTPStoredOutOfRangeTimeDoesNotReturnEmptySuccess(t *testing.T) {
	server, users := setupTestServer(t)
	database := server.dbManager.DefaultDatabaseName()
	store, err := server.dbManager.GetStorage(database)
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{
		ID: "out-of-range-time", Labels: []string{"TemporalHTTP"},
		Properties: map[string]any{"when": time.Date(12000, 1, 1, 0, 0, 0, 0, time.UTC)},
	})
	require.NoError(t, err)
	token := "Bearer " + getAuthToken(t, users, "admin")
	for _, query := range []string{
		"MATCH (n:TemporalHTTP) RETURN n",
		"MATCH (n:TemporalHTTP) RETURN n.when",
	} {
		response := makeRequest(t, server, http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{
			"statements": []map[string]any{{"statement": query}},
		}, token)
		require.Equal(t, http.StatusInternalServerError, response.Code, query)
		var body map[string]any
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body), query)
		require.Equal(t, "failed to encode JSON response", body["error"], query)
	}
	valid := makeRequest(t, server, http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{
		"statements": []map[string]any{{"statement": "RETURN 1 AS ok"}},
	}, token)
	require.Equal(t, http.StatusOK, valid.Code)
	require.Contains(t, valid.Body.String(), `"ok"`)
}
