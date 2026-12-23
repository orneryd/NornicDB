package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHTTPExplicitIndexedSeekAfterPeerCommit(t *testing.T) {
	server, authenticator := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	post := func(path, statement string) TransactionResponse {
		t.Helper()
		statements := []map[string]any{}
		if statement != "" {
			statements = append(statements, map[string]any{"statement": statement})
		}
		response := makeRequest(t, server, http.MethodPost, path, map[string]any{"statements": statements}, token)
		require.Contains(t, []int{http.StatusOK, http.StatusCreated}, response.Code, response.Body.String())
		var result TransactionResponse
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &result))
		require.Empty(t, result.Errors, response.Body.String())
		return result
	}
	post("/db/nornic/tx/commit", "CREATE INDEX peer_person_id FOR (n:PeerPerson) ON (n.id)")
	post("/db/nornic/tx/commit", "UNWIND range(0, 127) AS i CREATE (:PeerPerson {id: toString(i)})")
	opened := post("/db/nornic/tx", "PROFILE MATCH (n:PeerPerson {id:'127'}) RETURN n.id AS id")
	require.NotEmpty(t, opened.Commit)
	require.Len(t, opened.Results, 1)
	require.Len(t, opened.Results[0].Data, 1)
	path := strings.TrimSuffix(opened.Commit, "/commit")
	post("/db/nornic/tx/commit", "CREATE (:PeerPerson {id:'later'})")
	read := post(path, "PROFILE MATCH (n:PeerPerson {id:'127'}) RETURN n.id AS id")
	require.Len(t, read.Results, 1)
	require.Equal(t, []any{"127"}, read.Results[0].Data[0].Row)
	var countHits func(map[string]any) float64
	countHits = func(plan map[string]any) float64 {
		hits, _ := plan["DbHits"].(float64)
		children, _ := plan["children"].([]any)
		for _, child := range children {
			hits += countHits(child.(map[string]any))
		}
		return hits
	}
	// A label scan would read all 128 bodies. Count every operator, since the
	// root's DbHits alone does not describe a nested seek or scan.
	root, ok := read.Results[0].Plan["root"].(map[string]any)
	require.True(t, ok)
	hits := countHits(root)
	require.Less(t, hits, float64(40), "an unrelated peer commit must preserve the index route")
	missing := post(path, "MATCH (n:PeerPerson {id:'later'}) RETURN n.id AS id")
	require.Empty(t, missing.Results[0].Data, "the peer's node is outside the pinned view")
	rollback := makeRequest(t, server, http.MethodDelete, path, nil, token)
	require.Equal(t, http.StatusOK, rollback.Code)
}
