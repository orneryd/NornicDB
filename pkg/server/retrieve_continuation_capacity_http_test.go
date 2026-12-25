package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRetrieveContinuationCapacityOverHTTP(t *testing.T) {
	s, authenticator := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	database := s.dbManager.DefaultDatabaseName()
	engine, err := s.dbManager.GetStorage(database)
	require.NoError(t, err)
	for _, id := range []storage.NodeID{"capacity-a", "capacity-b"} {
		_, err = engine.CreateNode(t.Context(), &storage.Node{ID: id})
		require.NoError(t, err)
	}
	for i := 0; i < 65; i++ {
		statement := fmt.Sprintf("CALL db.retrieve({mode: 'id', n: 1, repetition: %d})", i)
		response := makeRequest(t, s, http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{
			"statements": []any{map[string]any{"statement": statement}},
		}, token)
		require.Equal(t, http.StatusOK, response.Code)
		var result TransactionResponse
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &result))
		if i < 64 {
			require.Empty(t, result.Errors, "call %d: %s", i+1, response.Body.String())
			continue
		}
		require.Len(t, result.Errors, 1)
		require.Equal(t, "Neo.TransientError.General.DatabaseUnavailable", result.Errors[0].Code)
		require.Contains(t, result.Errors[0].Message, "result stream capacity exceeded")
	}
}
