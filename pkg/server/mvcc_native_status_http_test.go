package server

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestNativeMVCCPruneReportsWorkOverHTTP(t *testing.T) {
	s, authn := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
		c.Database.MVCCLifecycleEnabled = true
		c.Database.MVCCLifecycleCycleInterval = 0
		c.Database.MVCCRetentionMaxVersions = 100
		c.Database.MVCCLifecycleMaxChainCap = 5
	}, nil)
	engine, err := s.dbManager.GetStorage("nornic")
	require.NoError(t, err)
	ctx := context.Background()
	id := storage.NodeID("native-prune-http-status")
	_, err = engine.CreateNode(ctx, &storage.Node{ID: id, Properties: map[string]any{"v": 0}})
	require.NoError(t, err)
	for v := 1; v <= 12; v++ {
		require.NoError(t, engine.UpdateNode(ctx, storage.NodeUpdateRequest{After: &storage.Node{ID: id, Properties: map[string]any{"v": v}}}))
	}
	token := "Bearer " + getAuthToken(t, authn, "admin")
	prune := makeRequest(t, s, http.MethodPost, "/admin/databases/nornic/mvcc/prune", nil, token)
	require.Equal(t, http.StatusOK, prune.Code, prune.Body.String())
	response := makeRequest(t, s, http.MethodGet, "/admin/databases/nornic/mvcc/status", nil, token)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var status struct {
		Database              string `json:"database"`
		PrunedBytesTotal      int64  `json:"mvcc_pruned_bytes_total"`
		PruneKeysScannedTotal int64  `json:"mvcc_prune_run_keys_scanned_total"`
		LastRun               struct {
			KeysProcessed int64 `json:"keys_processed"`
			BytesFreed    int64 `json:"bytes_freed"`
		} `json:"last_run"`
		PerNamespace map[string]struct {
			PrunedBytesTotal int64 `json:"pruned_bytes_total"`
		} `json:"per_namespace"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &status))
	require.Equal(t, "nornic", status.Database)
	require.Positive(t, status.LastRun.KeysProcessed)
	require.Positive(t, status.LastRun.BytesFreed)
	require.Positive(t, status.PrunedBytesTotal)
	require.Positive(t, status.PruneKeysScannedTotal)
	require.Positive(t, status.PerNamespace["nornic"].PrunedBytesTotal)
}

func TestNativeMVCCLifecycleStatusMatchesRetainedHistory(t *testing.T) {
	for _, tt := range []struct {
		name        string
		versions    int
		ttl         time.Duration
		enabled     bool
		wantEnabled bool
	}{
		{name: "one historical version", versions: 1, enabled: true, wantEnabled: true},
		{name: "ttl without historical versions", ttl: time.Hour, enabled: true, wantEnabled: true},
		{name: "head only still reclaims deleted entities", enabled: true, wantEnabled: true},
		{name: "explicitly disabled", enabled: false, wantEnabled: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, authn := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
				c.Database.MVCCLifecycleEnabled = tt.enabled
				c.Database.MVCCLifecycleCycleInterval = 0
				c.Database.MVCCRetentionMaxVersions = tt.versions
				c.Database.MVCCRetentionTTL = tt.ttl
			}, nil)
			token := "Bearer " + getAuthToken(t, authn, "admin")
			response := makeRequest(t, s, http.MethodGet, "/admin/databases/nornic/mvcc/status", nil, token)
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			var status struct {
				Enabled bool `json:"enabled"`
			}
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &status))
			require.Equal(t, tt.wantEnabled, status.Enabled)
		})
	}
}
