package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/testing/cypher/nestedstats"
	"github.com/stretchr/testify/require"
)

func TestHTTPNestedCypherBatchFailureStats(t *testing.T) {
	for _, tc := range nestedstats.BatchFailureCases() {
		t.Run(tc.Name, func(t *testing.T) {
			server, authenticator := setupTestServer(t)
			token := "Bearer " + getAuthToken(t, authenticator, "admin")
			post := func(query string) map[string]any {
				rec := makeRequest(t, server, http.MethodPost, "/db/nornic/tx/commit", map[string]any{"statements": []map[string]any{{"statement": query, "parameters": tc.Params, "includeStats": true}}}, token)
				var raw map[string]any
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &raw))
				return raw
			}
			if tc.Setup != "" {
				require.Empty(t, post(tc.Setup)["errors"])
			}
			failed := post(tc.Query)
			// Independent iterate actions report the failed batch as a row.
			// The HTTP summary must contain no writes from that rolled-back batch.
			// An explicit Bolt transaction still owns its errors and rollback.
			if strings.HasSuffix(tc.Name, "iterate") || strings.HasSuffix(tc.Name, "rock_n_roll") {
				require.Empty(t, failed["errors"])
				results := failed["results"].([]any)
				require.Len(t, results, 1)
				result := results[0].(map[string]any)
				data := result["data"].([]any)
				require.Len(t, data, 1)
				row := data[0].(map[string]any)["row"].([]any)
				require.Len(t, row, 1)
				committed := row[0]
				if tc.Params != nil {
					committed = committed.(map[string]any)["committedOperations"]
				}
				require.Equal(t, float64(0), committed)
				stats := result["stats"].(map[string]any)
				require.Equal(t, false, stats["contains_updates"])
				require.Equal(t, float64(0), stats["nodes_created"])
			} else {
				require.NotEmpty(t, failed["errors"])
				for _, result := range failed["results"].([]any) {
					require.NotContains(t, result.(map[string]any), "stats", "a failed statement has no successful summary")
				}
			}
			read := post("MATCH (n:BatchFailureStats) RETURN count(n)")
			require.Empty(t, read["errors"])
			result := read["results"].([]any)[0].(map[string]any)
			require.Equal(t, []any{float64(0)}, result["data"].([]any)[0].(map[string]any)["row"])
			stats := result["stats"].(map[string]any)
			require.Equal(t, false, stats["contains_updates"])
			require.Equal(t, float64(0), stats["nodes_created"])
		})
	}
}
