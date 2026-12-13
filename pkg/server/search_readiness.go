package server

import (
	"net/http"

	"github.com/orneryd/nornicdb/internal/httpresponse"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/search"
)

// writeSearchNotReady keeps early readiness checks and a search interrupted by
// a concurrent rebuild on the same HTTP contract.
func (s *Server) writeSearchNotReady(w http.ResponseWriter, database string, status nornicdb.DatabaseSearchStatus) {
	retryable := status.Phase != "failed"
	message, requestStatus := search.ErrSearchIndexBuilding.Error(), "search_not_ready"
	if !retryable {
		// Build errors can include storage details. Keep those in diagnostics.
		status.Error = ""
		message, requestStatus = search.ErrSearchIndexFailed.Error(), "search_index_failed"
	}
	httpresponse.WritePropertyJSON(w, http.StatusServiceUnavailable, map[string]interface{}{
		"error":          message,
		"database":       database,
		"bm25_enabled":   status.BM25Enabled,
		"vector_enabled": status.VectorEnabled,
		"search_status":  status,
		"retryable":      retryable,
		"http_code":      http.StatusServiceUnavailable,
		"request_status": requestStatus,
	})
}
