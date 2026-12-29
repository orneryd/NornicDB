package server

import (
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/pkg/observability"
	watcher "github.com/orneryd/nornicdb/plugins/heimdall"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// liveHeap collects three times, which empties the pools, too.
func liveHeap() int64 {
	for range 3 {
		runtime.GC()
	}
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// The server keeps short texts of a request: a statement, a name, a setting. None of them
// holds the request, with every large parameter in it, after it is answered.
func TestRequestsDoNotStayInMemory(t *testing.T) {
	server, users := setupTestServerWithConfig(t, func(c *Config) { c.RateLimitEnabled = false })
	token := "Bearer " + getAuthToken(t, users, "admin")
	large := strings.Repeat("x", 1<<20)
	// No <, > or & in a text that is kept: json.Marshal escapes them, and a text with an
	// escape was always copied.
	statement := func(i int) map[string]any {
		return map[string]any{"statement": fmt.Sprintf("RETURN rand() * 0 + size($p) + %d AS x", i), "parameters": map[string]any{"p": large}}
	}
	transaction := func(i int) any { return map[string]any{"statements": []any{statement(i)}} }
	for _, tc := range []struct {
		name, method, path string
		body               func(i int) any
	}{
		{"tx/commit", http.MethodPost, "/db/nornic/tx/commit", transaction},
		{"refused statement", http.MethodPost, "/db/nornic/tx/commit", func(i int) any {
			return map[string]any{"statements": []any{map[string]any{"statement": fmt.Sprintf("RETURN size($p) + %d)", i), "parameters": map[string]any{"p": large}}}}
		}},
		{"stored property", http.MethodPost, "/db/nornic/tx/commit", func(i int) any {
			return map[string]any{"statements": []any{map[string]any{"statement": "CREATE (n:Item {name: $name, size: size($p)})", "parameters": map[string]any{"name": fmt.Sprint("item ", i), "p": large}}}}
		}},
		{"names of properties", http.MethodPost, "/db/nornic/tx/commit", func(i int) any {
			return map[string]any{"statements": []any{map[string]any{"statement": "CREATE (n:Item $properties)", "parameters": map[string]any{"properties": map[string]any{fmt.Sprint("name", i): i + 7}, "p": large}}}}
		}},
		{"names in the catalogue", http.MethodPost, "/db/nornic/tx/commit", func(i int) any {
			return map[string]any{"statements": []any{map[string]any{"statement": fmt.Sprintf("CREATE INDEX index%d FOR (n:Label%d) ON (n.property%d)", i, i, i), "parameters": map[string]any{"p": large}}}}
		}},
		{"text of a JSON document", http.MethodPost, "/db/nornic/tx/commit", func(i int) any {
			return map[string]any{"statements": []any{map[string]any{"statement": "CREATE (n:Item {name: apoc.convert.fromJsonMap($p).name})", "parameters": map[string]any{"p": fmt.Sprintf(`{"name":"read %d","other":"%s"}`, i, large)}}}}
		}},
		{"open transaction", http.MethodPost, "/db/nornic/tx", transaction},
		{"query/v2", http.MethodPost, "/db/nornic/query/v2", func(i int) any { return statement(i + 1000) }},
		{"query/v2 open transaction", http.MethodPost, "/db/nornic/query/v2/tx", func(i int) any { return statement(i + 2000) }},
		{"search", http.MethodPost, "/nornicdb/search", func(i int) any {
			return map[string]any{"query": fmt.Sprint("teapot ", i), "unknown": large}
		}},
		{"user", http.MethodPost, "/auth/users", func(i int) any {
			return map[string]any{"username": fmt.Sprint("user", i), "password": "password123", "roles": []string{"viewer"}, "unknown": large}
		}},
		{"role", http.MethodPost, "/auth/roles", func(i int) any {
			return map[string]any{"name": fmt.Sprint("role", i), "unknown": large}
		}},
		{"settings of a database", http.MethodPut, "/admin/databases/nornic/config", func(i int) any {
			return map[string]any{"overrides": map[string]string{"db.nornic.embedding.model": fmt.Sprint("model-", i)}, "unknown": large}
		}},
		{"GraphQL", http.MethodPost, "/graphql", func(i int) any {
			return map[string]any{"query": fmt.Sprintf("query Q%d { __typename }", i), "variables": map[string]any{"p": large}}
		}},
		{"MCP", http.MethodPost, "/mcp", func(i int) any {
			return map[string]any{"jsonrpc": "2.0", "id": i, "method": "tools/call", "params": map[string]any{"name": "discover", "arguments": map[string]any{"query": fmt.Sprint("teapot ", i), "unknown": large}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			send := func(i int) {
				answer := makeRequest(t, server, tc.method, tc.path, tc.body(i), token)
				require.Less(t, answer.Code, 300, answer.Body.String())
				require.Equal(t, tc.name == "refused statement", strings.Contains(answer.Body.String(), `"code":"Neo.`), answer.Body.String())
			}
			const requests = 30
			send(0)
			before := liveHeap()
			for i := range requests {
				send(i + 1)
			}
			held := liveHeap() - before
			t.Logf("KEEP %s: %d requests of 1 MiB hold %.1f MiB", tc.name, requests, float64(held)/(1<<20))
			require.Less(t, held, int64(10<<20))
		})
	}
}

// The answers of a statement stay in the result cache, with names from its text. They hold
// neither the text nor the request. The large value is no parameter here: the key of a kept
// answer contains the parameters themselves.
func TestKeptAnswersDoNotHoldTheirRequests(t *testing.T) {
	server, users := setupTestServerWithConfig(t, func(c *Config) { c.RateLimitEnabled = false })
	token := "Bearer " + getAuthToken(t, users, "admin")
	metrics := observability.NewCacheMetrics(prometheus.NewRegistry())
	server.db.GetCypherExecutor().SetCacheMetrics(metrics)
	hits := func() float64 { return promtest.ToFloat64(metrics.Hits.WithLabelValues("query_result")) }
	large := strings.Repeat("x", 1<<20)
	ask := func(i int) {
		answer := makeRequest(t, server, http.MethodPost, "/db/nornic/tx/commit", map[string]any{"statements": []any{map[string]any{
			"statement": "MATCH (n:Item) WITH count(n) AS found RETURN found, $name AS name", "parameters": map[string]any{"name": fmt.Sprint("name ", i)}}}, "unknown": large}, token)
		require.Contains(t, answer.Body.String(), fmt.Sprintf(`"row":[0,"name %d"]`, i))
	}
	const requests = 30
	ask(0)
	before := liveHeap()
	for i := range requests {
		ask(i + 1)
	}
	held := liveHeap() - before
	t.Logf("KEEP %d kept answers to requests of 1 MiB hold %.1f MiB", requests, float64(held)/(1<<20))
	kept := hits()
	for i := range requests {
		ask(i + 1)
	}
	require.Equal(t, kept+requests, hits(), "every answer was in the cache")
	server.db.GetCypherExecutor().ClearQueryCaches()
	t.Logf("KEEP without the caches %.1f MiB", float64(liveHeap()-before)/(1<<20))
	require.Less(t, held, int64(10<<20))
}

// The assistant stores the title of a conversation and the name of its database.
func TestAssistantRequestsDoNotStayInMemory(t *testing.T) {
	server, users := setupTestServerWithConfig(t, func(c *Config) { c.RateLimitEnabled = false })
	token := "Bearer " + getAuthToken(t, users, "admin")
	large := strings.Repeat("x", 1<<20)
	workspace := func(int) {
		answer := makeRequest(t, server, http.MethodPost, "/api/bifrost/workspace", map[string]any{"database": "assistant-files", "unknown": large}, token)
		require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
	}
	workspace(0)
	heimdall.ResetSubsystemManagerForTests()
	manager := heimdall.GetSubsystemManager()
	manager.SetContext(heimdall.SubsystemHost{Database: newHeimdallDBRouter(server.db, server.dbManager, nil), Config: heimdall.DefaultConfig()})
	require.NoError(t, manager.RegisterPlugin(&watcher.WatcherPlugin{}, "", true))
	t.Cleanup(func() { require.NoError(t, manager.StopAll()); heimdall.ResetSubsystemManagerForTests() })
	for name, send := range map[string]func(i int){
		"workspace": workspace,
		"conversation": func(i int) {
			answer := makeRequest(t, server, http.MethodPost, "/api/bifrost/conversations", map[string]any{"title": fmt.Sprint("title ", i), "unknown": large}, token)
			require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
			require.Contains(t, answer.Body.String(), fmt.Sprint("title ", i))
		},
	} {
		t.Run(name, func(t *testing.T) {
			send(0)
			before := liveHeap()
			for i := range 30 {
				send(i + 1)
			}
			held := liveHeap() - before
			t.Logf("KEEP assistant, %s: 30 requests of 1 MiB hold %.1f MiB", name, float64(held)/(1<<20))
			require.Less(t, held, int64(10<<20))
		})
	}
}
