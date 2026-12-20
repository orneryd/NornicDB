// Package server covers issue #563: database-scoped executors must inherit
// the base executor's logger and slow-query threshold. Both HTTP and Bolt
// now use Server.DatabaseScopedExecutorOptions; cmd/nornicdb covers the
// production Bolt host wiring. These tests also exercise authenticated
// composite access and the Heimdall router.
package server

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/cypher/testutil"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/prometheus/client_golang/prometheus"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// Both wire protocols construct database-scoped executors through these
// options. Metrics configured at server startup must reach those executors.
func TestDatabaseScopedExecutor_RecordsServedCypherMetrics(t *testing.T) {
	server, auth := setupTestServer(t)
	token := getAuthToken(t, auth, "admin")
	registry := prometheus.NewRegistry()
	cypherMetrics := observability.NewCypherMetrics(registry, false, func() float64 { return 0 })
	cacheMetrics := observability.NewCacheMetrics(registry)
	base := server.db.GetCypherExecutor()
	require.NotNil(t, base)
	base.SetCypherMetrics(cypherMetrics, "nornic")
	base.SetCacheMetrics(cacheMetrics)
	base.SetSlowQueryThreshold(time.Nanosecond)

	createDatabase(t, server, "obs_metrics", token)
	for i := 0; i < 2; i++ {
		resp := makeRequest(t, server, "POST", "/db/obs_metrics/tx/commit", map[string]interface{}{
			"statements": []map[string]interface{}{{"statement": "MATCH (n:Probe) RETURN n"}},
		}, "Bearer "+token)
		require.Equal(t, 200, resp.Code, resp.Body.String())
	}
	require.Equal(t, float64(2), promtest.ToFloat64(cypherMetrics.Queries.WithLabelValues("read")))
	require.Greater(t, promtest.ToFloat64(cacheMetrics.Hits.WithLabelValues("query_result"))+promtest.ToFloat64(cacheMetrics.Misses.WithLabelValues("query_result")), float64(0))

	// The Bolt adapter receives the same options and builds a fresh executor.
	boltExecutor, err := cypher.NewDatabaseScopedExecutor(server.DatabaseScopedExecutorOptions("obs_metrics", ""))
	require.NoError(t, err)
	_, err = boltExecutor.Execute(t.Context(), "MATCH (n:Probe) RETURN n", nil)
	require.NoError(t, err)
	require.Equal(t, float64(3), promtest.ToFloat64(cypherMetrics.Queries.WithLabelValues("read")))
	require.Equal(t, float64(3), promtest.ToFloat64(cypherMetrics.SlowQueries.WithLabelValues()))
	count, err := promtest.GatherAndCount(registry, "nornicdb_cypher_query_duration_seconds")
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

func TestDatabaseScopedExecutor_CypherMetricsUseSelectedDatabaseLabel(t *testing.T) {
	server, auth := setupTestServer(t)
	token := getAuthToken(t, auth, "admin")
	registry := prometheus.NewRegistry()
	cypherMetrics := observability.NewCypherMetrics(registry, true, nil)
	base := server.db.GetCypherExecutor()
	require.NotNil(t, base)
	base.SetCypherMetrics(cypherMetrics, "nornic")
	createDatabase(t, server, "obs_metrics_tenant", token)

	executor, err := cypher.NewDatabaseScopedExecutor(server.DatabaseScopedExecutorOptions("obs_metrics_tenant", ""))
	require.NoError(t, err)
	_, err = executor.Execute(t.Context(), "MATCH (n:Probe) RETURN n", nil)
	require.NoError(t, err)
	require.Equal(t, float64(1), promtest.ToFloat64(cypherMetrics.BindQueries("read", "obs_metrics_tenant")))
	require.Equal(t, float64(0), promtest.ToFloat64(cypherMetrics.BindQueries("read", "nornic")))
}

// TestDatabaseScopedExecutor_InheritsLoggerAndSlowQueryThreshold proves a
// query executed against a NON-default, newly-created database (which is
// always served by a freshly constructed per-database StorageExecutor, never
// the primary one) still emits a slow_query record once the primary
// executor's logger + threshold are configured — exactly as main.go's
// bootstrap configures the primary executor in production.
func TestDatabaseScopedExecutor_InheritsLoggerAndSlowQueryThreshold(t *testing.T) {
	server, auth := setupTestServer(t)
	token := getAuthToken(t, auth, "admin")

	te := observability.NewTestEnv(t)
	te.CaptureRecords()

	// Mirrors cmd/nornicdb/main.go's Phase 2 D-01+D-04c bootstrap wiring:
	// thread the structured logger and slow-query threshold onto the base
	// (primary) executor before any per-database executor is constructed.
	baseExec := server.db.GetCypherExecutor()
	if baseExec == nil {
		t.Fatalf("server.db.GetCypherExecutor() returned nil")
	}
	baseExec.SetLogger(te.Logger)
	baseExec.SetSlowQueryThreshold(1 * time.Nanosecond)

	createDatabase(t, server, "obs_db_scoped", token)

	resp := makeRequest(t, server, "POST", "/db/obs_db_scoped/tx/commit", map[string]interface{}{
		"statements": []map[string]interface{}{
			{"statement": "CREATE (n:Probe {name: 'trigger'}) RETURN n"},
		},
	}, "Bearer "+token)
	if resp.Code != 200 {
		t.Fatalf("expected 200, got %d: %s", resp.Code, resp.Body.String())
	}

	var found bool
	var planHash string
	for _, rec := range te.LoggedRecords() {
		if rec["event"] != "slow_query" {
			continue
		}
		found = true
		if ph, ok := rec["plan_hash"].(string); ok {
			planHash = ph
		}
		break
	}
	if !found {
		t.Fatalf("no slow_query record captured for a query against a per-database executor; logger/threshold did not propagate from the base executor (NornicDB issue #563 defect 1)")
	}
	if planHash == "" || planHash == "0000000000000000" {
		t.Errorf("expected a non-zero plan_hash, got %q (NornicDB issue #563 defect 2)", planHash)
	}
}

// executorEmitsSlowQueryLog runs statement directly against exec (threshold
// must already be near-zero) and reports whether a event="slow_query"
// record landed in te's captured buffer. Used to prove logger/threshold
// inheritance functionally: SetLogger wraps the base logger in a NEW
// *slog.Logger via .With("component", "cypher"), so comparing
// exec.Logger() against the base logger by pointer never matches even when
// inheritance is wired correctly — the only faithful proof is that a
// record this executor emits actually reaches the base logger's underlying
// sink.
func executorEmitsSlowQueryLog(t *testing.T, te *observability.TestEnv, exec *cypher.StorageExecutor, statement string) bool {
	t.Helper()
	_, err := exec.Execute(context.Background(), statement, nil)
	require.NoError(t, err)
	for _, rec := range te.LoggedRecords() {
		if rec["event"] == "slow_query" {
			return true
		}
	}
	return false
}

// TestGetExecutorForDatabaseWithAuth_InheritsLoggerAndSlowQueryThreshold
// covers the second of the 4 construction sites review finding C3 flagged
// as untested: authenticated composite executor construction. It verifies
// logger and threshold inheritance on the fresh remote-auth view.
func TestGetExecutorForDatabaseWithAuth_InheritsLoggerAndSlowQueryThreshold(t *testing.T) {
	server, _ := setupTestServer(t)

	baseExec := server.db.GetCypherExecutor()
	require.NotNil(t, baseExec)
	te := observability.NewTestEnv(t)
	te.CaptureRecords()
	baseExec.SetLogger(te.Logger)
	baseExec.SetSlowQueryThreshold(1 * time.Nanosecond)

	// A local constituent alongside a remote one: databaseHasRemoteConstituent
	// only needs ONE remote constituent to route through
	// the remote-auth storage selection (the code under
	// test), but querying the LOCAL constituent below keeps this test
	// in-process — no real dial to the remote constituent's URI needed.
	require.NoError(t, server.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "obs_local_shard"}))
	require.NoError(t, server.dbManager.CreateCompositeDatabase(t.Context(), "obs_comp_remote", []multidb.ConstituentRef{
		{Alias: "local1", DatabaseName: "obs_local_shard", Type: "local", AccessMode: "read_write"},
		{
			Alias:        "r1",
			DatabaseName: "remote_db",
			Type:         "remote",
			AccessMode:   "read",
			URI:          "http://remote.example",
		},
	}))

	require.True(t, server.databaseHasRemoteConstituent("obs_comp_remote"))
	exec, err := cypher.NewDatabaseScopedExecutor(server.DatabaseScopedExecutorOptions("obs_comp_remote", "Bearer remote-token"))
	require.NoError(t, err)
	require.NotNil(t, exec)

	// Composite databases refuse ungrounded queries; target the local
	// constituent explicitly, same as TestCompositeExplicitTx_SecondWriteShardErrorCode.
	require.True(t, executorEmitsSlowQueryLog(t, te, exec, "CALL { USE obs_comp_remote.local1 "+testutil.SlowQueryWorkload+" } RETURN total"),
		"the composite/remote-auth executor did not inherit the base executor's logger/threshold (NornicDB issue #563 defect 1)")
}

// TestHeimdallRouter_ExecutorForDatabase_InheritsLoggerAndSlowQueryThreshold
// covers the third of the 4 construction sites review finding C3 flagged as
// untested: heimdallDBRouter.executorForDatabase, the Heimdall AI-assistant
// query path. Verified by mutation: commenting out either SetLogger or
// SetSlowQueryThreshold in that function's base-executor block fails this
// test.
func TestHeimdallRouter_ExecutorForDatabase_InheritsLoggerAndSlowQueryThreshold(t *testing.T) {
	server, _ := setupTestServer(t)

	baseExec := server.db.GetCypherExecutor()
	require.NotNil(t, baseExec)
	te := observability.NewTestEnv(t)
	te.CaptureRecords()
	baseExec.SetLogger(te.Logger)
	baseExec.SetSlowQueryThreshold(1 * time.Nanosecond)

	router := newHeimdallDBRouter(server.db, server.dbManager, nil)
	dbName, exec, _, err := router.executorForDatabase("nornic")
	require.NoError(t, err)
	require.NotNil(t, exec)
	require.Equal(t, "nornic", dbName)

	require.True(t, executorEmitsSlowQueryLog(t, te, exec, testutil.SlowQueryWorkload),
		"heimdallDBRouter.executorForDatabase's executor did not inherit the base executor's logger/threshold (NornicDB issue #563 defect 1)")
}
