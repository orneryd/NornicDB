package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

// A reader asks with a picture over HTTP. The model is the one of the database's own
// settings; the other database takes texts only. Neither the slow-query log nor the audit
// log nor an answer shows the picture.
func TestHTTPEmbedsContentParts(t *testing.T) {
	var asked, fail atomic.Int64
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/embeddings" { // the server tries its own model when it starts
			_, _ = io.WriteString(w, `{"data":[{"index":0,"embedding":[1,0]}]}`)
			return
		}
		asked.Add(1)
		if fail.Load() > 0 {
			http.Error(w, "cannot read "+string(body[:min(len(body), 2000)]), http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"data":[{"index":0,"embedding":[1,0]}],"usage":{"total_tokens":7}}`)
	}))
	defer provider.Close()
	slowLog := filepath.Join(t.TempDir(), "slow.log")
	server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Memory.EmbeddingEnabled, c.Memory.EmbeddingDimensions = true, 2
	}, func(c *Config) {
		c.EmbeddingEnabled, c.EmbeddingDimensions, c.EmbeddingProvider = true, 2, "voyage"
		c.EmbeddingModel, c.EmbeddingAPIURL, c.EmbeddingAPIKey = "voyage-4-large", provider.URL, "mock-only"
		c.SlowQueryEnabled, c.Logging.SlowQueryThreshold, c.Logging.SlowQueryLogFile = true, time.Nanosecond, slowLog
		c.RateLimitEnabled = false
	})
	var audited bytes.Buffer
	logger := audit.NewLoggerWithWriter(&audited, audit.Config{Enabled: true})
	server.SetAuditLogger(logger)
	require.Eventually(t, func() bool { return server.db.GetCypherExecutor().GetEmbedder() != nil }, 20*time.Second, 20*time.Millisecond)
	admin, reader := "Bearer "+getAuthToken(t, authenticator, "admin"), "Bearer "+getAuthToken(t, authenticator, "reader")
	ask := func(token, path, statement string, parameters any) (int, string) {
		body := map[string]any{"statement": statement, "parameters": parameters}
		if strings.HasSuffix(path, "commit") {
			body = map[string]any{"statements": []any{body}}
		}
		response := makeRequest(t, server, http.MethodPost, path, body, token)
		return response.Code, response.Body.String()
	}
	_, answer := ask(admin, "/db/system/tx/commit", "CREATE DATABASE pictures", nil)
	require.Contains(t, answer, `"errors":[]`)
	settings := makeRequest(t, server, http.MethodPut, "/admin/databases/pictures/config", map[string]any{"overrides": map[string]string{
		"db.nornic.embedding.enabled": "true", "db.nornic.embedding.provider": "voyage", "db.nornic.embedding.mode": "multimodal",
		"db.nornic.embedding.model": "voyage-multimodal-3.5", "db.nornic.embedding.api.url": provider.URL,
		"db.nornic.embedding.api.key": "mock-only", "db.nornic.embedding.dimensions": "2",
	}}, admin)
	require.Equal(t, http.StatusOK, settings.Code, settings.Body.String())

	parts := func(size int) map[string]any {
		return map[string]any{"q": []any{
			map[string]any{"type": "text", "text": "a red teapot"},
			map[string]any{"type": "image_base64", "image_base64": "data:image/png;base64," + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("teapot"), size/6))},
		}}
	}
	secret := base64.StdEncoding.EncodeToString([]byte("teapot"))
	const embed = "CALL db.index.vector.embed($q) YIELD embedding RETURN embedding"
	for _, path := range []string{"/db/pictures/tx/commit", "/db/pictures/query/v2"} {
		for _, size := range []int{600, 3_000_000} {
			before := asked.Load()
			code, answer := ask(reader, path, embed, parts(size))
			require.Less(t, code, 300, answer)
			require.Regexp(t, `\[1(\.0)?,0(\.0)?\]`, answer)
			require.Equal(t, before+1, asked.Load())
		}
		before := asked.Load()
		code, answer := ask(reader, path, embed, parts(20_000_000))
		require.Equal(t, http.StatusBadRequest, code, "over the size of an HTTP request")
		require.Equal(t, before, asked.Load())
		require.NotContains(t, answer, secret)
		fail.Store(1)
		_, answer = ask(reader, path, embed, parts(600))
		fail.Store(0)
		require.Contains(t, answer, "status 400")
		require.NotContains(t, answer, secret)
		require.Equal(t, before+1, asked.Load())
		_, answer = ask(reader, strings.Replace(path, "pictures", "nornic", 1), embed, parts(600))
		require.Contains(t, answer, "takes text only")
		require.NotContains(t, answer, secret)
		require.Equal(t, before+1, asked.Load())
	}
	require.NoError(t, logger.Close())
	slow, err := os.ReadFile(slowLog)
	require.NoError(t, err)
	require.Contains(t, string(slow), "param_count=1")
	require.Contains(t, audited.String(), fmt.Sprintf("%x", sha256.Sum256([]byte(embed))))
	for _, line := range []string{string(slow), audited.String()} {
		require.NotContains(t, line, secret)
	}
	var event map[string]any
	require.NoError(t, json.Unmarshal([]byte(strings.SplitN(audited.String(), "\n", 2)[0]), &event))
}
