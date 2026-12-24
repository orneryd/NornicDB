package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

// modelStandIns holds one HTTP server for each model and records which of them
// was asked to embed a text.
type modelStandIns struct {
	mu    sync.Mutex
	asked map[string][]string
}

func (m *modelStandIns) start(t *testing.T, name string) (url string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data := make([]map[string]any, len(request.Input))
		m.mu.Lock()
		for i, text := range request.Input {
			m.asked[name] = append(m.asked[name], text)
			data[i] = map[string]any{"index": i, "embedding": []float32{1, 0}}
		}
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data, "usage": map[string]any{"total_tokens": 1}})
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// timesAsked counts the requests to embed exactly this text.
func (m *modelStandIns) timesAsked(name, text string) (count int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, asked := range m.asked[name] {
		if asked == text {
			count++
		}
	}
	return count
}

// askedAbout names every model that was asked to embed a text with marker.
func (m *modelStandIns) askedAbout(marker string) (names []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, name := range []string{"global", "own", "changed"} {
		for _, text := range m.asked[name] {
			if strings.Contains(text, marker) {
				names = append(names, name)
				break
			}
		}
	}
	return names
}

// Cypher, MCP and WITH EMBEDDING ask the model of the database, as the worker
// and the HTTP search do, also after its settings changed (N152-1047).
func TestCypherAndMCPEmbedWithTheModelOfTheDatabase(t *testing.T) {
	models := &modelStandIns{asked: map[string][]string{}}
	url := map[string]string{}
	for _, name := range []string{"global", "own", "changed"} {
		url[name] = models.start(t, name)
	}
	server, _ := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Memory.EmbeddingEnabled, c.Memory.EmbeddingDimensions = true, 2
	}, func(c *Config) {
		c.EmbeddingEnabled, c.EmbeddingDimensions, c.EmbeddingProvider = true, 2, "voyage"
		c.EmbeddingModel, c.EmbeddingAPIURL, c.EmbeddingAPIKey = "voyage-4-large", url["global"], "mock-only"
	})
	server.auth = nil
	require.Eventually(t, func() bool { return server.db.GetCypherExecutor().GetEmbedder() != nil }, 20*time.Second, 20*time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	request := func(method, path string, body any) string {
		response := makeRequest(t, server, method, path, body, "")
		return fmt.Sprint(response.Code, " ", response.Body.String())
	}
	cypher := func(t *testing.T, database, statement string) string {
		t.Helper()
		answer := request(http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{"statements": []map[string]any{{"statement": statement}}})
		require.Contains(t, answer, `"errors":[]`, statement)
		return answer
	}
	configure := func(database string, settings map[string]string) {
		settings["db.nornic.embedding.enabled"] = "true"
		require.Contains(t, request(http.MethodPut, "/admin/databases/"+database+"/config", map[string]any{"overrides": settings}), "200 ")
	}
	use := func(database, model string) {
		configure(database, map[string]string{
			"db.nornic.embedding.provider": "voyage", "db.nornic.embedding.model": "voyage-4-large",
			"db.nornic.embedding.api.url": url[model], "db.nornic.embedding.api.key": "mock-only",
			"db.nornic.embedding.dimensions": "2",
		})
	}
	// The worker embeds a document, so that every search has a vector to find.
	embedded := func(database, model string) {
		marker := "document of " + database + " for " + model
		cypher(t, database, "MERGE (n:Doc {id: 'doc'}) SET n.content = '"+marker+"' RETURN count(n)")
		require.Eventually(t, func() bool {
			require.NoError(t, server.db.WaitForEmbeddings(ctx))
			return len(models.askedAbout(marker)) > 0 && server.db.GetDatabaseSearchStatus(database).Ready
		}, 20*time.Second, 50*time.Millisecond, marker)
		require.Equal(t, []string{model}, models.askedAbout(marker), "worker")
	}

	const embed = "CALL db.index.vector.embed('%s') YIELD embedding RETURN embedding"
	consumers := []struct {
		name string
		ask  func(t *testing.T, database, text string) string
	}{
		{"db.retrieve", func(t *testing.T, database, text string) string {
			return cypher(t, database, "CALL db.retrieve({query: '"+text+"', limit: 5}) YIELD node RETURN node.id")
		}},
		{"queryNodes", func(t *testing.T, database, text string) string {
			return cypher(t, database, "CALL db.index.vector.queryNodes('documents', 5, '"+text+"') YIELD node RETURN node.id")
		}},
		{"embed", func(t *testing.T, database, text string) string { return cypher(t, database, fmt.Sprintf(embed, text)) }},
		{"WITH EMBEDDING", func(t *testing.T, database, text string) string {
			return cypher(t, database, "CREATE (n:Note {content: '"+text+"'}) WITH EMBEDDING RETURN count(n)")
		}},
		{"USE", func(t *testing.T, database, text string) string {
			return cypher(t, "nornic", "USE "+database+" "+fmt.Sprintf(embed, text))
		}},
		{"USE constituent", func(t *testing.T, database, text string) string {
			return cypher(t, "comp", "USE comp."+database+" "+fmt.Sprintf(embed, text))
		}},
		{"CALL { USE constituent }", func(t *testing.T, database, text string) string {
			return cypher(t, "comp", "CALL { USE comp."+database+" "+fmt.Sprintf(embed, text)+" } RETURN embedding")
		}},
		{"HTTP search", func(t *testing.T, database, text string) string {
			return request(http.MethodPost, "/nornicdb/search", map[string]any{"database": database, "query": text, "limit": 5})
		}},
		{"MCP discover", func(t *testing.T, database, text string) string {
			return request(http.MethodPost, "/mcp/tools/call", map[string]any{"name": "discover", "arguments": map[string]any{"database": database, "query": text}})
		}},
	}
	// Each consumer has a text of its own and asks it twice in every state, so
	// a cached vector or result of an earlier state would show.
	ask := func(database, state string, want ...string) {
		for index, consumer := range consumers {
			t.Run(state+"/"+consumer.name, func(t *testing.T) {
				marker := fmt.Sprintf("question to %s %02d", database, index)
				for range 2 {
					answer := consumer.ask(t, database, marker)
					require.Equal(t, want, models.askedAbout(marker), answer)
				}
			})
		}
	}

	cypher(t, "system", "CREATE DATABASE tenant")
	cypher(t, "system", "CREATE COMPOSITE DATABASE comp ALIAS nornic FOR DATABASE nornic ALIAS tenant FOR DATABASE tenant")
	const createIndex = "CREATE VECTOR INDEX documents FOR (n:Doc) ON (n.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}"
	cypher(t, "nornic", createIndex)
	cypher(t, "tenant", createIndex)
	configure("nornic", map[string]string{})
	embedded("nornic", "global")
	ask("nornic", "no settings of its own", "global")

	use("tenant", "own")
	embedded("tenant", "own")
	ask("tenant", "own settings", "own")

	use("tenant", "changed")
	embedded("tenant", "changed")
	ask("tenant", "settings changed while running", "own", "changed")
	ask("nornic", "the other database keeps its model", "global")

	// Vector queries cache question vectors. Those of a dropped database are
	// released, so one with the same name and settings asks its model again.
	const text = "asked before and after the drop"
	const search = "CALL db.index.vector.queryNodes('documents', 5, '" + text + "') YIELD node RETURN node.id"
	cypher(t, "tenant", search)
	cypher(t, "tenant", search)
	require.Equal(t, 1, models.timesAsked("changed", text))
	cypher(t, "system", "DROP COMPOSITE DATABASE comp")
	cypher(t, "system", "DROP DATABASE tenant")
	cypher(t, "system", "CREATE DATABASE tenant")
	cypher(t, "tenant", createIndex)
	use("tenant", "changed")
	cypher(t, "tenant", search)
	require.Equal(t, 2, models.timesAsked("changed", text))
}
