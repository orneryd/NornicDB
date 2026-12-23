package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEmbedStatsDoesNotReturnUnknownPendingCountAsSuccess(t *testing.T) {
	server, _ := setupTestServer(t)
	server.db.SetEmbedder(&countingEmbedder{dims: 4})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := as(httptest.NewRequest(http.MethodGet, "/nornicdb/embed/stats", nil).WithContext(ctx), "admin")
	rec := httptest.NewRecorder()
	server.handleEmbedStats(rec, req)
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	require.NotContains(t, rec.Body.String(), "pending_nodes")
}
