package server

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/stretchr/testify/require"
)

func TestReplicationControlPlaneRecordsObservationWithoutPromotion(t *testing.T) {
	const peer = "127.0.0.1:17001"
	t.Setenv("NORNICDB_CLUSTER_MODE", "ha_standby")
	t.Setenv("NORNICDB_CLUSTER_NODE_ID", "standby-1")
	t.Setenv("NORNICDB_CLUSTER_BIND_ADDR", "127.0.0.1:0")
	t.Setenv("NORNICDB_CLUSTER_DATA_DIR", t.TempDir())
	t.Setenv("NORNICDB_CLUSTER_HA_ROLE", "standby")
	t.Setenv("NORNICDB_CLUSTER_HA_PEER_ADDR", peer)
	t.Setenv("NORNICDB_CLUSTER_HA_SYNC_MODE", "quorum")
	t.Setenv("NORNICDB_CLUSTER_HA_AUTO_FAILOVER", "false")
	server, authenticator := setupTestServer(t)

	admin := "Bearer " + getAuthToken(t, authenticator, "admin")
	reader := "Bearer " + getAuthToken(t, authenticator, "reader")
	const statusPath = "/admin/replication"
	const observationPath = statusPath + "/fence-observations"
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, statusPath},
		{http.MethodPost, observationPath},
	} {
		require.Equal(t, http.StatusUnauthorized, makeRequest(t, server, route.method, route.path, nil, "").Code)
		require.Equal(t, http.StatusForbidden, makeRequest(t, server, route.method, route.path, nil, reader).Code)
	}

	observation := map[string]any{
		"peer": peer, "resource": "vm-primary-42", "reference": "inc-51/power-off", "powered_off": true,
	}
	require.Equal(t, http.StatusServiceUnavailable, makeRequest(t, server, http.MethodPost, observationPath, observation, admin).Code)

	cfg := audit.DefaultConfig()
	cfg.LogPath = filepath.Join(t.TempDir(), "replication.jsonl")
	logger, err := audit.NewLogger(cfg)
	require.NoError(t, err)
	server.SetAuditLogger(logger)
	t.Cleanup(func() { require.NoError(t, logger.Close()) })

	statusResponse := makeRequest(t, server, http.MethodGet, statusPath, nil, admin)
	require.Equal(t, http.StatusOK, statusResponse.Code, statusResponse.Body.String())
	require.Equal(t, "no-store", statusResponse.Header().Get("Cache-Control"))
	var status map[string]any
	require.NoError(t, json.Unmarshal(statusResponse.Body.Bytes(), &status))
	require.Equal(t, "ha_standby", status["mode"])
	require.Equal(t, "quorum", status["ack_mode"])
	require.Equal(t, "standby", status["role"])
	require.Equal(t, true, status["can_record_fence"])

	observation["peer"] = "stale-primary"
	require.Equal(t, http.StatusConflict, makeRequest(t, server, http.MethodPost, observationPath, observation, admin).Code)
	observation["peer"] = peer
	observation["powered_off"] = false
	require.Equal(t, http.StatusBadRequest, makeRequest(t, server, http.MethodPost, observationPath, observation, admin).Code)
	observation["powered_off"] = true
	result := makeRequest(t, server, http.MethodPost, observationPath, observation, admin)
	require.Equal(t, http.StatusCreated, result.Code, result.Body.String())
	require.False(t, server.db.GetReplicator().IsLeader())

	raw, err := os.ReadFile(logger.Path())
	require.NoError(t, err)
	require.Contains(t, string(raw), `"type":"REPLICATION_FENCE_OBSERVATION"`)
	require.Contains(t, string(raw), `"resource_id":"vm-primary-42"`)
	require.Contains(t, string(raw), `"external_ref":"inc-51/power-off"`)
	require.Contains(t, string(raw), `"username":"admin"`)
}
