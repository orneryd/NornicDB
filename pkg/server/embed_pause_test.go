package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

var embedPauseRoutes = []struct{ method, path string }{
	{http.MethodPost, "/nornicdb/embed/pause"},
	{http.MethodPost, "/nornicdb/embed/resume"},
	{http.MethodGet, "/nornicdb/embed/status"},
}

var embedPauseStatements = []string{"CALL apoc.embedding.pause()", "CALL apoc.embedding.resume()", "CALL apoc.embedding.status()"}

// The routes and the procedures over HTTP: administrators only, the state in effect as
// {paused, pending}, idempotent, POST to change and GET to read.
func TestEmbedPauseRoutes(t *testing.T) {
	server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) { c.Memory.EmbeddingEnabled = true }, nil)
	adminToken, readerToken := getAuthToken(t, authenticator, "admin"), getAuthToken(t, authenticator, "reader")
	admin, reader := "Bearer "+adminToken, "Bearer "+readerToken
	paused := func() bool { return server.db.EmbedQueueStats().Paused }

	state := func(method, path string) bool {
		t.Helper()
		rec := makeRequest(t, server, method, path, nil, admin)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var body map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
		require.Len(t, body, 2, rec.Body.String())
		require.Contains(t, body, "pending")
		return body["paused"].(bool)
	}

	for _, route := range embedPauseRoutes {
		require.Equal(t, http.StatusUnauthorized, makeRequest(t, server, route.method, route.path, nil, "").Code, route.path)
		require.Equal(t, http.StatusForbidden, makeRequest(t, server, route.method, route.path, nil, reader).Code, route.path)
	}
	require.Equal(t, http.StatusMethodNotAllowed, makeRequest(t, server, "GET", "/nornicdb/embed/pause", nil, admin).Code)
	require.Equal(t, http.StatusMethodNotAllowed, makeRequest(t, server, "GET", "/nornicdb/embed/resume", nil, admin).Code)
	require.Equal(t, http.StatusMethodNotAllowed, makeRequest(t, server, "POST", "/nornicdb/embed/status", nil, admin).Code)
	require.False(t, paused(), "refused calls change nothing")

	require.False(t, state("GET", "/nornicdb/embed/status"))
	require.True(t, state("POST", "/nornicdb/embed/pause"))
	require.True(t, state("POST", "/nornicdb/embed/pause"), "idempotent")
	require.True(t, state("GET", "/nornicdb/embed/status"))
	require.True(t, paused())
	require.Contains(t, makeRequest(t, server, "GET", "/nornicdb/embed/stats", nil, reader).Body.String(), `"paused":true`)

	// The same state through the procedures.
	for _, statement := range embedPauseStatements {
		require.Equal(t, "Neo.ClientError.Security.Forbidden", txErrorCode(t, server, "nornic", readerToken, statement), statement)
	}
	require.True(t, paused(), "a reader cannot resume")
	require.Empty(t, txErrorCode(t, server, "nornic", adminToken, "CALL apoc.embedding.resume()"))
	require.False(t, state("GET", "/nornicdb/embed/status"))
	require.False(t, state("POST", "/nornicdb/embed/resume"), "idempotent")
	require.Empty(t, txErrorCode(t, server, "system", adminToken, "CALL apoc.embedding.pause()"))
	require.True(t, state("GET", "/nornicdb/embed/status"))
}

// The pause acts on all databases and the status counts the nodes of all, so an
// administrator who may not open one of them gets neither, by route or by statement.
func TestEmbedPauseNeedsEveryDatabase(t *testing.T) {
	server, authenticator := setupTestServer(t)
	ctx := t.Context()
	require.NoError(t, server.dbManager.CreateDatabase(ctx, multidb.DatabaseCreateRequest{Name: "closed"}))
	require.NoError(t, server.roleStore.CreateRole(ctx, "partial"))
	require.NoError(t, server.roleEntitlementsStore.Set(ctx, "partial", []string{"read", "write", "admin"}))
	require.NoError(t, server.allowlistStore.SaveRoleDatabases(ctx, "partial", []string{"nornic", "system"}))
	_, err := authenticator.CreateUser(ctx, "partial", "password123", []auth.Role{"partial"})
	require.NoError(t, err)
	token := getAuthToken(t, authenticator, "partial")
	require.Empty(t, txErrorCode(t, server, "nornic", token, "CALL db.clearQueryCaches()"), "the role is an administrator")
	for _, route := range embedPauseRoutes {
		require.Equal(t, http.StatusForbidden, makeRequest(t, server, route.method, route.path, nil, "Bearer "+token).Code, route.path)
	}
	for _, statement := range embedPauseStatements {
		require.Equal(t, "Neo.ClientError.Security.Forbidden", txErrorCode(t, server, "nornic", token, statement), statement)
	}
	require.NoError(t, server.allowlistStore.SaveRoleDatabases(ctx, "partial", []string{auth.AllDatabases}))
	for _, route := range embedPauseRoutes {
		require.Equal(t, http.StatusOK, makeRequest(t, server, route.method, route.path, nil, "Bearer "+token).Code, route.path)
	}
	for _, statement := range embedPauseStatements {
		require.Empty(t, txErrorCode(t, server, "nornic", token, statement), statement)
	}
}

// With fine-grained rights everybody may execute procedures by default, and being an
// administrator is no right of its own. The calls have actions, which a role needs for all
// databases, on both ways alike.
func TestEmbedPauseFineGrainedRights(t *testing.T) {
	server, authenticator := setupTestServer(t)
	require.NoError(t, server.initializeFineGrainedRuntime(t.Context()))
	admin := getAuthToken(t, authenticator, "admin")
	require.Empty(t, txErrorCode(t, server, "system", admin, "CREATE ROLE embedder"))
	require.Empty(t, txErrorCode(t, server, "system", admin, "GRANT ROLE embedder TO reader"))
	require.Empty(t, txErrorCode(t, server, "system", admin, "GRANT ACCESS ON DATABASE nornic TO embedder"))
	reader := getAuthToken(t, authenticator, "reader")
	check := func(token string, allowed ...bool) {
		t.Helper()
		for i, route := range embedPauseRoutes {
			status, code := http.StatusForbidden, "Neo.ClientError.Security.Forbidden"
			if allowed[i] {
				status, code = http.StatusOK, ""
			}
			require.Equal(t, status, makeRequest(t, server, route.method, route.path, nil, "Bearer "+token).Code, route.path)
			require.Equal(t, code, txErrorCode(t, server, "nornic", token, embedPauseStatements[i]), embedPauseStatements[i])
		}
	}
	check(admin, true, true, true)
	require.Empty(t, txErrorCode(t, server, "nornic", reader, "CALL db.clearQueryCaches()"), "everybody may execute procedures")
	check(reader, false, false, false)

	grant := func(id, action, database string) {
		editFineGrainedCatalog(t, server, admin, func(catalog *auth.FineGrainedCatalog) {
			catalog.Definitions = append(catalog.Definitions, auth.FineGrainedEntitlement{ID: id, Action: action,
				Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, DatabaseID: database}})
			catalog.Assignments["embedder"] = append(catalog.Assignments["embedder"], id)
		})
	}
	databaseID, _ := server.dbManager.DatabaseIdentity("nornic")
	grant("pause-one", "embedding.pause", databaseID)
	check(reader, false, false, false)
	grant("pause-all", "embedding.pause", "")
	check(reader, true, false, false)
	grant("status-all", "embedding.status.read", "")
	check(reader, true, false, true)
}

// While paused, a trigger, a regeneration and a retry are accepted, and their nodes wait.
// The answers say so.
func TestEmbeddingRequestsWhilePaused(t *testing.T) {
	server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Memory.EmbeddingEnabled = true
		c.EmbeddingWorker.TriggerDebounceDelay = 0
	}, nil)
	admin := "Bearer " + getAuthToken(t, authenticator, "admin")
	provider := &embeddingSubmissionRecorder{}
	// The test server is configured without a provider: its databases embed nothing by default.
	server.db.SetEmbedConfigForDB(nil)
	server.db.SetDatabaseEmbeddingsEnabled("nornic", true)
	require.True(t, server.db.SetEmbedder(provider))
	engine, err := server.dbManager.GetStorage("nornic")
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "embedded", Labels: []string{"Doc"}, Properties: map[string]any{"content": "embedded before"}})
	require.NoError(t, err)
	server.db.GetEmbedQueue().TriggerImmediate()
	require.Eventually(t, func() bool { return hasEmbedding(t, engine, "embedded") }, 20*time.Second, 10*time.Millisecond)
	_, err = server.db.SetEmbeddingPaused(t.Context(), true)
	require.NoError(t, err)
	provider.mu.Lock()
	provider.calls = nil
	provider.mu.Unlock()
	parkEmbeddingFailure(t, server, "nornic", "parked")

	request := func(path string, code int) string {
		t.Helper()
		response := makeRequest(t, server, http.MethodPost, path, nil, admin)
		require.Equal(t, code, response.Code, response.Body.String())
		return response.Body.String()
	}
	const waits = "Automatic embedding is paused"
	require.Contains(t, request("/nornicdb/embed/trigger", http.StatusOK), waits)
	require.Contains(t, request("/nornicdb/embed/retry-failures", http.StatusAccepted), `"retried":1`)
	require.Contains(t, request("/nornicdb/embed/trigger?regenerate=true&database=nornic", http.StatusAccepted), waits)
	require.Eventually(t, func() bool { return !hasEmbedding(t, engine, "embedded") }, 20*time.Second, 10*time.Millisecond)
	require.Contains(t, request("/nornicdb/embed/trigger?regenerate=true", http.StatusAccepted), waits, "this one starts the worker again")
	time.Sleep(1500 * time.Millisecond)
	status, err := server.db.EmbeddingStatus(t.Context())
	require.NoError(t, err)
	require.Equal(t, cypher.EmbeddingStatus{Paused: true, Pending: 2}, status)
	provider.mu.Lock()
	require.Empty(t, provider.calls)
	provider.mu.Unlock()

	_, err = server.db.SetEmbeddingPaused(t.Context(), false)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return hasEmbedding(t, engine, "embedded") && hasEmbedding(t, engine, "parked") }, 20*time.Second, 10*time.Millisecond)
	require.NotContains(t, request("/nornicdb/embed/trigger", http.StatusOK), waits)
}

// The setting of a database holds whether the database is running or stopped, and also if
// it is changed while the database is stopped. That is so with a store of its own and in
// the common one.
func TestEmbeddingSettingOfAStoppedDatabase(t *testing.T) {
	server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Memory.EmbeddingEnabled = true
		c.Memory.SearchRelationshipsEnabled = true
		c.EmbeddingWorker.TriggerDebounceDelay = 0
	}, nil)
	admin := getAuthToken(t, authenticator, "admin")
	server.db.SetEmbedConfigForDB(nil)
	provider := &embeddingSubmissionRecorder{}
	require.True(t, server.db.SetEmbedder(provider))
	sent := func(text string) (count int) {
		provider.mu.Lock()
		defer provider.mu.Unlock()
		for _, call := range provider.calls {
			count += strings.Count(call, text)
		}
		return count
	}
	for name, options := range map[string]string{"own": " OPTIONS {storage: 'isolated'}", "common": " OPTIONS {storage: 'shared'}"} {
		t.Run(name, func(t *testing.T) {
			setting := func(value string) {
				t.Helper()
				response := makeRequest(t, server, http.MethodPatch, "/admin/databases/"+name+"/config",
					map[string]any{"overrides": map[string]string{"db.nornic.embedding.enabled": value}}, "Bearer "+admin)
				require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			}
			status := func(status string) {
				t.Helper()
				require.NoError(t, server.dbManager.SetDatabaseStatus(t.Context(), name, status))
			}
			run := func(statement string) {
				t.Helper()
				require.Empty(t, txErrorCode(t, server, name, admin, statement), statement)
			}
			require.Empty(t, txErrorCode(t, server, "system", admin, "CREATE DATABASE "+name+options))
			setting("true")
			engine, err := server.dbManager.GetStorage(name)
			require.NoError(t, err)
			_, err = server.db.GetOrCreateSearchService(name, engine)
			require.NoError(t, err)

			status("offline")
			setting("false")
			status("online")
			run("CREATE (:Doc {content: '" + name + " node'})-[:CITES {reason: '" + name + " relationship'}]->(:End)")
			server.db.GetEmbedQueue().TriggerImmediate()
			time.Sleep(time.Second)
			status("offline")
			for _, paused := range []bool{true, false} {
				_, err := server.db.SetEmbeddingPaused(t.Context(), paused)
				require.NoError(t, err)
			}
			time.Sleep(time.Second)
			require.Zero(t, sent(name+" node")+sent(name+" relationship"), "it is switched off")

			setting("true")
			status("online")
			server.db.GetEmbedQueue().TriggerImmediate()
			require.Eventually(t, func() bool { return sent(name+" node") == 1 && sent(name+" relationship") == 1 }, 10*time.Second, 10*time.Millisecond)
		})
	}
}

// A label that is excluded for the server stays excluded in a database whose setting is
// switched off and on again.
func TestExcludedLabelSurvivesTheSwitchOfADatabase(t *testing.T) {
	server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Memory.EmbeddingEnabled = true
		c.EmbeddingWorker.TriggerDebounceDelay = 0
		c.EmbeddingWorker.ExcludedLabels = []string{"Secret"}
	}, nil)
	admin := getAuthToken(t, authenticator, "admin")
	server.db.SetEmbedConfigForDB(nil)
	require.True(t, server.db.SetEmbedder(&embeddingSubmissionRecorder{}))
	require.Empty(t, txErrorCode(t, server, "system", admin, "CREATE DATABASE fresh"))
	for _, value := range []string{"true", "false", "true"} {
		response := makeRequest(t, server, http.MethodPatch, "/admin/databases/fresh/config",
			map[string]any{"overrides": map[string]string{"db.nornic.embedding.enabled": value}}, "Bearer "+admin)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	}
	engine, err := server.dbManager.GetStorage("fresh")
	require.NoError(t, err)
	for _, label := range []string{"Secret", "Doc"} {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(label), Labels: []string{label}, Properties: map[string]any{"content": "a text"}})
		require.NoError(t, err)
	}
	server.db.GetEmbedQueue().TriggerImmediate()
	require.Eventually(t, func() bool { return hasEmbedding(t, engine, "Doc") }, 20*time.Second, 10*time.Millisecond)
	time.Sleep(500 * time.Millisecond)
	require.False(t, hasEmbedding(t, engine, "Secret"))
}

// The worker stops at once, also in the middle of a scan of a large store of either kind.
func TestEmbedQueueStopsDuringAScan(t *testing.T) {
	const count = 200000
	for _, layout := range []string{"shared", "isolated"} {
		t.Run(layout, func(t *testing.T) {
			server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) { c.Memory.EmbeddingEnabled = true }, nil)
			server.db.SetEmbedConfigForDB(nil)
			require.True(t, server.db.SetEmbedder(&embeddingSubmissionRecorder{}))
			require.Empty(t, txErrorCode(t, server, "system", getAuthToken(t, authenticator, "admin"), "CREATE DATABASE big OPTIONS {storage: '"+layout+"'}"))
			server.db.SetDatabaseEmbeddingsEnabled("big", false)
			engine, err := server.dbManager.GetStorage("big")
			require.NoError(t, err)
			nodes := make([]*storage.Node, 1000)
			for start := 0; start < count; start += len(nodes) {
				for i := range nodes {
					nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%06d", start+i)), Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}}
				}
				require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
			}
			time.Sleep(2 * time.Second)
			server.db.SetDatabaseEmbeddingsEnabled("big", true)
			time.Sleep(300 * time.Millisecond)
			began := time.Now()
			server.db.GetEmbedQueue().Close()
			require.Less(t, time.Since(began), time.Second)
			require.Less(t, server.db.PendingEmbeddingsCount(), count, "the scan was not finished")
		})
	}
}
