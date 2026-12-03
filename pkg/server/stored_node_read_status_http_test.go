package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestHTTPStoredNodeReadFailureUsesDatabaseStatus(t *testing.T) {
	server, authenticator := setupTestServer(t)
	manager, setFailure := serverFaultedDatabaseManager(t, server, &storage.StoredNodeReadError{
		ID: "damaged:n1", Cause: errors.New("stored body cannot be decoded"),
	})
	require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "damaged"}))
	engine, err := manager.GetStorage("damaged")
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "n1", Labels: []string{"Doc"}, Properties: map[string]any{"id": "n1"}})
	require.NoError(t, err)
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	query := map[string]any{"statements": []map[string]any{{"statement": "MATCH (n) RETURN n.id AS id"}}}
	control := makeRequest(t, server, http.MethodPost, "/db/damaged/tx/commit", query, token)
	require.Equal(t, http.StatusOK, control.Code, control.Body.String())
	var healthy TransactionResponse
	require.NoError(t, json.Unmarshal(control.Body.Bytes(), &healthy))
	require.Empty(t, healthy.Errors)
	require.Len(t, healthy.Results, 1)
	require.Len(t, healthy.Results[0].Data, 1)

	setFailure(storagefault.NodeStreamRead)
	failed := makeRequest(t, server, http.MethodPost, "/db/damaged/tx/commit", map[string]any{
		"statements": []map[string]any{{"statement": "MATCH (n) RETURN n.id AS failed"}},
	}, token)
	require.Equal(t, http.StatusOK, failed.Code, failed.Body.String())
	var result TransactionResponse
	require.NoError(t, json.Unmarshal(failed.Body.Bytes(), &result))
	require.Len(t, result.Errors, 1, failed.Body.String())
	require.Equal(t, "Neo.DatabaseError.Statement.ExecutionFailed", result.Errors[0].Code)
	require.Contains(t, result.Errors[0].Message, "damaged:n1")
	require.Len(t, result.Results, 1)
	for _, result := range result.Results {
		require.Empty(t, result.Data, "failed read must not publish partial rows")
	}
}
