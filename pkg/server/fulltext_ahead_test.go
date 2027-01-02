package server

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/stretchr/testify/require"
)

// Where search is built on first use, a rebuild over HTTP makes a new service, and it too
// leaves each full-text index to its own first question.
func TestHTTPRebuildPreparesNoFulltextIndexWhereSearchIsLazy(t *testing.T) {
	server, authenticator := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	const database = "fulltext_lazy"
	require.NoError(t, server.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: database}))
	server.db.SetDbSearchFlagsResolver(flagsResolver(database, true, true, "lazy", "lazy"))
	run := func(statement string) []any {
		t.Helper()
		answer := makeRequest(t, server, http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{"statements": []any{map[string]any{"statement": statement}}}, token)
		require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
		var body struct {
			Results []struct {
				Data []struct{ Row []any }
			}
			Errors []any
		}
		require.NoError(t, json.NewDecoder(answer.Body).Decode(&body))
		require.Empty(t, body.Errors, statement)
		require.Len(t, body.Results, 1)
		var rows []any
		for _, row := range body.Results[0].Data {
			rows = append(rows, row.Row...)
		}
		return rows
	}
	copies := func() (names []string) {
		for _, status := range server.db.GetDatabaseSearchStatus(database).FulltextRetention {
			names = append(names, status.Index)
		}
		return names
	}
	run("CREATE (:Doc {text: 'camera', title: 'title'})")
	run("CREATE FULLTEXT INDEX docs FOR (n:Doc) ON EACH [n.text]")
	rebuild := makeRequest(t, server, http.MethodPost, "/nornicdb/search/rebuild", map[string]any{"database": database}, token)
	require.Equal(t, http.StatusOK, rebuild.Code, rebuild.Body.String())
	found := makeRequest(t, server, http.MethodPost, "/nornicdb/search", map[string]any{"database": database, "query": "camera", "limit": 5}, token)
	require.Equal(t, http.StatusOK, found.Code, found.Body.String())
	run("CREATE FULLTEXT INDEX titles FOR (n:Doc) ON EACH [n.title]")
	require.Never(t, func() bool { return len(copies()) > 0 }, 500*time.Millisecond, 10*time.Millisecond, "nobody has asked them")
	require.Equal(t, []any{float64(1)}, run("CALL db.index.fulltext.queryNodes('titles', 'title') YIELD node RETURN count(node)"))
	require.Equal(t, []string{"titles"}, copies())
}
