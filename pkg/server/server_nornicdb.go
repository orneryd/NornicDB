package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/httpresponse"

	"github.com/orneryd/nornicdb/pkg/auth"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// =============================================================================
// NornicDB-Specific Handlers (Memory OS for LLMs)
// =============================================================================

// Search Handlers
// =============================================================================

// handleDecay returns memory decay information (NornicDB-specific)
func (s *Server) handleDecay(w http.ResponseWriter, r *http.Request) {
	database := s.dbManager.DefaultDatabaseName()
	if auth.FineGrainedRequestFromContext(r.Context()) != nil {
		if !s.authorizeFineGrainedDatabaseOperation(w, r, database, "knowledge.decay.info") {
			return
		}
	} else if !s.authorizeDatabaseRead(w, r, database) {
		return
	}

	info := s.db.GetDecayInfo()

	response := map[string]interface{}{
		"enabled":             info.Enabled,
		"visibilityThreshold": info.VisibilityThreshold,
		"flushInterval":       info.FlushInterval.String(),
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

// handleEmbedTrigger triggers the embedding worker to process nodes without embeddings.
// Query params:
//   - regenerate=true: Clear all existing embeddings first, then regenerate (async)
//   - database=<name>: Restrict clearing to this database; omit for legacy behavior.
func (s *Server) handleEmbedTrigger(w http.ResponseWriter, r *http.Request) {
	database := r.URL.Query().Get("database")
	regenerate := r.URL.Query().Get("regenerate") == "true"
	// Waking the shared worker still visits every database. Only regeneration
	// has a database-scoped mutation; a database parameter cannot narrow wake access.
	if !regenerate {
		database = ""
	}
	action := "embedding.trigger"
	if regenerate {
		action = "embedding.regenerate"
	}
	if !s.authorizeFineGrainedDatabaseOperation(w, r, database, action, auth.PermRead, auth.PermWrite) {
		return
	}
	var scopedStorage storage.Engine
	if database != "" {
		if s.dbManager.IsCompositeDatabase(database) {
			s.writeNeo4jError(w, http.StatusBadRequest, "Neo.ClientError.Statement.NotSupported", "Embedding regeneration requires a concrete database; select a constituent database.")
			return
		}
		var err error
		scopedStorage, err = s.dbManager.GetStorage(database)
		if err != nil {
			s.writeDatabaseNotFound(w, r, http.StatusNotFound, ErrNotFound, database)
			return
		}
	}

	if r.Method != http.MethodPost {
		s.writeNeo4jPostRequired(w, r, "Neo.ClientError.Request.Invalid")
		return
	}

	stats := s.db.EmbedQueueStats()
	if stats == nil {
		s.writeNeo4jAutoEmbedNotEnabled(w, r)
		return
	}

	// Check if regenerate=true to clear existing embeddings first
	if regenerate {
		if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil {
			s.regenerateEmbeddingsForCaller(w, r, database, principal, embeddingRegenerationMessage(stats))
			return
		}
		// Regenerating clears embeddings, which /nornicdb/embed/clear reserves for admins;
		// the route only requires write (enough to wake the worker), so check here.
		if s.isRBACEnforced() {
			claims := getClaims(r)
			if claims == nil || !hasPermission(s, claims.Roles, auth.PermAdmin) {
				s.writeNeo4jInsufficientPermissions(w, r)
				return
			}
		}
		// Return 202 Accepted immediately - clearing happens in background
		response := map[string]interface{}{
			"accepted":   true,
			"regenerate": true,
			"message":    s.localizedText(w, r, embeddingRegenerationMessage(stats)),
		}
		if database != "" {
			response["database"] = database
		}
		httpresponse.WritePropertyJSON(w, http.StatusAccepted, response)

		// Start background clearing and regeneration.
		s.runBackground(r.Context(), func(ctx context.Context) {
			defer func() {
				if rec := recover(); rec != nil {
					// Background regeneration can race with DB shutdown in tests/teardown.
					// Never crash the process for this async maintenance path.
					s.logEvent(context.Background(), slog.LevelWarn, localization.ServerEmbedRegenerationAbortedEvent(rec))
				}
			}()

			s.logEvent(context.Background(), slog.LevelInfo, localization.ServerEmbedRegenerationStartingEvent())

			// First, reset the embed worker to stop any in-progress work and clear its state
			if scopedStorage == nil {
				if err := s.db.ResetEmbedWorker(); err != nil {
					s.logEvent(context.Background(), slog.LevelWarn, localization.ServerEmbedWorkerResetFailedEvent(err))
				}
			}

			// Now clear all embeddings
			var cleared int
			var err error
			if scopedStorage != nil {
				cleared, err = s.db.ClearDatabaseEmbeddings(database, scopedStorage)
			} else {
				cleared, err = s.db.ClearAllEmbeddings()
			}
			if err != nil {
				if errors.Is(err, nornicdb.ErrClosed) || strings.Contains(strings.ToLower(err.Error()), "closed") {
					s.logEvent(context.Background(), slog.LevelInfo, localization.ServerEmbedRegenerationSkippedDBClosingEvent())
					return
				}
				s.logEvent(context.Background(), slog.LevelError, localization.ServerEmbedClearFailedEvent(err))
				return
			}
			s.logEvent(context.Background(), slog.LevelInfo, localization.ServerEmbedClearedEvent(cleared))

			// Trigger embedding worker to regenerate (worker was already restarted by Reset)
			if _, err := s.db.EmbedExisting(ctx); err != nil {
				s.logEvent(ctx, slog.LevelError, localization.ServerEmbedWorkerTriggerFailedEvent(err))
				return
			}
			s.logEvent(ctx, slog.LevelInfo, localization.ServerEmbedWorkerTriggeredEvent())
		})
		return
	}

	// Non-regenerate case: just trigger the worker (fast, synchronous is fine)
	wasRunning, paused := stats.Running, stats.Paused

	// Trigger (safe to call even if already running - just wakes up worker)
	_, err := s.db.EmbedExisting(r.Context())
	if err != nil {
		s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
		return
	}

	// Get updated stats
	stats = s.db.EmbedQueueStats()

	var message localization.Message
	switch {
	case paused:
		message = localization.EmbeddingPaused()
	case wasRunning:
		message = localization.EmbeddingWorkerAlreadyRunning()
	default:
		message = localization.EmbeddingWorkerTriggered()
	}

	response := map[string]interface{}{
		"triggered":      true,
		"regenerate":     false,
		"already_active": wasRunning,
		"message":        s.localizedText(w, r, message),
		"stats":          stats,
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

// embeddingRegenerationMessage: a paused server clears the embeddings at once, but
// makes the new ones only after the resume.
func embeddingRegenerationMessage(stats *nornicdb.QueueStats) localization.Message {
	if stats.Paused {
		return localization.EmbeddingPaused()
	}
	return localization.EmbeddingRegenerationStarted()
}

func (s *Server) readEmbeddingMonitoringStats(ctx context.Context) *nornicdb.QueueStats {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	return s.db.EmbedQueueMonitoringStats(ctx)
}

func writeEmbedStatsCountUnavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	httpresponse.WritePropertyJSON(w, http.StatusServiceUnavailable, map[string]interface{}{
		"error":          "pending embedding count is temporarily unavailable",
		"retryable":      true,
		"request_status": "embedding_count_unavailable",
	})
}

// handleEmbedStats returns embedding worker statistics.
func (s *Server) handleEmbedStats(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeFineGrainedDatabaseOperation(w, r, "", "embedding.status.read", auth.PermRead) {
		return
	}

	stats := s.readEmbeddingMonitoringStats(r.Context())
	if stats != nil && stats.Pending < 0 {
		writeEmbedStatsCountUnavailable(w)
		return
	}
	// Keep contended stats reads bounded. total_embeddings uses authoritative
	// aggregate count to avoid false zeros.
	readIntWithTimeout := func(timeout time.Duration, fallback int, fn func(context.Context) int) int {
		done := make(chan int, 1)
		if !s.runBackground(r.Context(), func(ctx context.Context) {
			done <- fn(ctx)
		}) {
			return fallback
		}
		select {
		case v := <-done:
			return v
		case <-time.After(timeout):
			return fallback
		}
	}

	// Use authoritative aggregate count so we never report a false zero.
	// This may be a bit slower than cached-only reads, but correctness is required.
	totalEmbeddings := s.db.EmbeddingCount()
	vectorIndexDims := readIntWithTimeout(100*time.Millisecond, s.config.EmbeddingDimensions, func(context.Context) int {
		return s.db.VectorIndexDimensionsCached()
	})
	if stats == nil {
		pendingEmbeddings := readIntWithTimeout(100*time.Millisecond, -1, func(ctx context.Context) int {
			count, err := s.db.ReadPendingEmbeddingsCount(ctx)
			if err != nil {
				return -1
			}
			return count
		})
		if pendingEmbeddings < 0 {
			writeEmbedStatsCountUnavailable(w)
			return
		}
		response := map[string]interface{}{
			"enabled":                 false,
			"message":                 "Auto-embed not enabled",
			"total_embeddings":        totalEmbeddings,
			"pending_nodes":           pendingEmbeddings,
			"configured_model":        s.config.EmbeddingModel,
			"configured_dimensions":   s.config.EmbeddingDimensions,
			"configured_provider":     s.config.EmbeddingProvider,
			"vector_index_dimensions": vectorIndexDims,
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, response)
		return
	}
	response := map[string]interface{}{
		"enabled":                 true,
		"stats":                   stats,
		"total_embeddings":        totalEmbeddings,
		"pending_nodes":           stats.Pending,
		"configured_model":        s.config.EmbeddingModel,
		"configured_dimensions":   s.config.EmbeddingDimensions,
		"configured_provider":     s.config.EmbeddingProvider,
		"vector_index_dimensions": vectorIndexDims,
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

type embeddingFailureOperation uint8

const (
	embeddingFailureList embeddingFailureOperation = iota
	embeddingFailureRetry
)

// handleEmbeddingFailures owns durable terminal failure operations. The list
// covers every database. Retry accepts an empty body or list to retry all
// failures; a retry that names entities is authorized for the databases that
// own them instead of for the whole population.
func (s *Server) handleEmbeddingFailures(w http.ResponseWriter, r *http.Request, operation embeddingFailureOperation) {
	required := [2]auth.Permission{auth.PermRead, auth.PermWrite}
	permissions := required[:1]
	action := "embedding.failures.list"
	if operation == embeddingFailureRetry {
		permissions = required[:]
		action = "embedding.failures.retry"
	}
	switch operation {
	case embeddingFailureList:
		if !s.authorizeFineGrainedDatabaseOperation(w, r, "", action, permissions...) {
			return
		}
		if r.Method != http.MethodGet {
			s.writeNeo4jMethodNotAllowed(w, r, "Neo.ClientError.Request.Invalid")
			return
		}
		limit := 100
		if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 || parsed > 1000 {
				s.writeNeo4jError(w, http.StatusBadRequest, "Neo.ClientError.Request.Invalid", "limit must be between 1 and 1000")
				return
			}
			limit = parsed
		}
		failures, err := s.db.EmbeddingFailures(r.Context(), limit)
		if err != nil {
			// Only classify a scan stopped by this request. An unrelated
			// storage error still needs to be reported as a failure.
			if ended := r.Context().Err(); ended != nil && errors.Is(err, ended) {
				if ended == context.Canceled {
					// Log the conventional client-closed status even when
					// the disconnected client cannot receive a response.
					const statusClientClosedRequest = 499
					w.WriteHeader(statusClientClosedRequest)
				} else {
					w.WriteHeader(http.StatusRequestTimeout)
				}
				return
			}
			s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
			return
		}
		total := len(failures)
		if stats := s.db.EmbedQueueStats(); stats != nil {
			total = stats.Parked
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]any{"failures": failures, "count": total, "returned": len(failures)})
	case embeddingFailureRetry:
		if r.Method != http.MethodPost {
			s.writeNeo4jPostRequired(w, r, "Neo.ClientError.Request.Invalid")
			return
		}
		var retryRequest struct {
			NodeIDs []storage.NodeID `json:"node_ids"`
		}
		if err := valueconvert.CypherInputJSON.NewDecoder(r.Body).Decode(&retryRequest); err != nil && !errors.Is(err, io.EOF) {
			s.writeNeo4jError(w, http.StatusBadRequest, "Neo.ClientError.Request.Invalid", "invalid retry request")
			return
		}
		// Named entities are authorized in the database that owns each one; an
		// unnamed retry still targets the whole parked population.
		if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil && len(retryRequest.NodeIDs) > 0 {
			if !s.authorizeFineGrainedEmbeddingTargets(w, r, action, retryRequest.NodeIDs) {
				return
			}
		} else if !s.authorizeFineGrainedDatabaseOperation(w, r, "", action, permissions...) {
			return
		}
		ctx := r.Context()
		if authority := s.embeddingJobAuthority(r, action); authority != nil {
			ctx = nornicdb.WithEmbeddingJobAuthority(ctx, authority)
		}
		retried, err := s.db.RetryEmbeddingFailures(ctx, retryRequest.NodeIDs)
		if err != nil {
			s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
			return
		}
		httpresponse.WritePropertyJSON(w, http.StatusAccepted, map[string]any{"accepted": true, "retried": retried})
	default:
		s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", errors.New("invalid embedding failure operation"))
	}
}

// authorizeFineGrainedEmbeddingTargets admits a caller operation that names
// specific stored entities. Every named parked failure is checked in the
// database that owns it, so a database-scoped grant is usable and no entity
// outside the caller's scope is requeued. The whole operation is refused when
// one named entity is not admitted; nothing is requeued before that decision.
func (s *Server) authorizeFineGrainedEmbeddingTargets(w http.ResponseWriter, r *http.Request, action string, ids []storage.NodeID) bool {
	principal := auth.FineGrainedRequestFromContext(r.Context())
	if principal == nil {
		return true
	}
	failures, err := s.db.EmbeddingFailures(r.Context(), 0)
	if err != nil {
		s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
		return false
	}
	parked := make(map[storage.NodeID]struct{}, len(failures))
	for _, failure := range failures {
		parked[failure.NodeID] = struct{}{}
	}
	for _, id := range ids {
		if _, named := parked[id]; !named {
			// Not a target of this operation: the retry does not touch it.
			continue
		}
		database, ok := s.db.EmbeddingDatabaseOfNodeID(id)
		if !ok || !principal.CanAccessDatabase(database) || !principal.AllowsDatabase(action, database, "") {
			s.writeNeo4jInsufficientPermissions(w, r)
			return false
		}
	}
	return true
}

func (s *Server) regenerateEmbeddingsForCaller(w http.ResponseWriter, r *http.Request, database string, principal *auth.FineGrainedRequest, message localization.Message) {
	selected := database
	if selected == "" {
		selected = s.dbManager.DefaultDatabaseName()
	}
	resolved, err := s.dbManager.ResolveDatabase(selected)
	if err != nil {
		s.writeDatabaseNotFound(w, r, http.StatusNotFound, ErrNotFound, selected)
		return
	}
	authority := s.embeddingJobAuthority(r, "embedding.regenerate")
	authority.targetDatabaseID = principal.DatabaseID(resolved)
	if !s.runBackground(r.Context(), func(ctx context.Context) {
		queued, err := s.db.RegenerateDatabaseEmbeddingsForCaller(ctx, resolved, authority)
		if err != nil {
			s.logEvent(ctx, slog.LevelError, localization.ServerEmbedClearFailedEvent(err))
			return
		}
		s.logEvent(ctx, slog.LevelInfo, localization.ServerEmbedClearedEvent(queued))
	}) {
		s.writeInternalServerError(w, r)
		return
	}
	response := map[string]any{
		"accepted": true, "regenerate": true,
		"message": s.localizedText(w, r, message),
	}
	if database != "" {
		response["database"] = database
	}
	httpresponse.WritePropertyJSON(w, http.StatusAccepted, response)
}

// embeddingJobAuthority returns the authority that a caller-caused embedding
// requeue records with the queue. The worker consults it immediately before the
// provider request, so a caller operation whose policy, role membership or
// database access changed while its work was queued submits nothing.
func (s *Server) embeddingJobAuthority(r *http.Request, action string) *embeddingJobAuthority {
	principal := auth.FineGrainedRequestFromContext(r.Context())
	if principal == nil || s.fineGrainedRuntime == nil {
		return nil
	}
	if getClaims(r) == nil {
		return nil
	}
	return &embeddingJobAuthority{
		principal: principal,
		identity:  auth.RequestIdentityFromContext(r.Context()),
		action:    action,
		database:  s.db.EmbeddingDatabaseOfNodeID,
	}
}

// embeddingJobAuthority revalidates a caller-caused embedding operation at the
// provider submission boundary. It reuses the request admission owner: the
// principal is revalidated for its current directory roles and every named target must
// still be admitted in its own database.
type embeddingJobAuthority struct {
	principal        *auth.FineGrainedRequest
	identity         auth.RequestIdentity
	action           string
	database         func(storage.NodeID) (string, bool)
	targetDatabaseID string
}

// RevalidateEmbeddingJob refuses the batch unless the recorded operation still
// admits every entity in it. It never mutates queue state.
func (a *embeddingJobAuthority) RevalidateEmbeddingJob(ctx context.Context, nodes []*storage.Node) error {
	if a.principal == nil || a.principal.Revalidate(ctx, a.identity) != nil {
		return nornicdb.ErrEmbeddingSubmissionRefused
	}
	input, providerSubmission := nornicdb.EmbeddingJobInputsFromContext(ctx)
	for _, node := range nodes {
		database, ok := a.database(node.ID)
		if !ok || !a.principal.CanAccessDatabase(database) || !a.principal.AllowsDatabase(a.action, database, "") ||
			(a.targetDatabaseID != "" && a.principal.DatabaseID(database) != a.targetDatabaseID) {
			return nornicdb.ErrEmbeddingSubmissionRefused
		}
		if providerSubmission && !a.principal.AllowsManagedEmbedding(database, node, input.Text, input.AllProperties) {
			return nornicdb.ErrEmbeddingSubmissionRefused
		}
	}
	return nil
}

// handleEmbedClear clears all embeddings from nodes (admin only).
// This allows regeneration with a new model or fixing corrupted embeddings.
func (s *Server) handleEmbedClear(w http.ResponseWriter, r *http.Request) {
	if request := auth.FineGrainedRequestFromContext(r.Context()); request != nil {
		if !s.authorizeFineGrainedDatabaseOperation(w, r, "", "embedding.clear") {
			return
		}
	} else if !s.authorizeDatabaseOperation(w, r, s.dbManager.DefaultDatabaseName(), auth.PermRead, auth.PermWrite, auth.PermAdmin) {
		return
	}

	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		s.writeNeo4jPostOrDeleteRequired(w, r)
		return
	}

	cleared, err := s.db.ClearAllEmbeddings()
	if err != nil {
		s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
		return
	}

	response := map[string]interface{}{
		"success": true,
		"cleared": cleared,
		"message": fmt.Sprintf("Cleared embeddings from %d nodes - use /nornicdb/embed/trigger to regenerate", cleared),
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

// handleEmbedPause pauses or resumes automatic embedding, as apoc.embedding.pause and
// apoc.embedding.resume do (POST, administrators of all databases), and answers the
// state in effect.
func (s *Server) handleEmbedPause(w http.ResponseWriter, r *http.Request, paused bool) {
	action := "embedding.resume"
	if paused {
		action = "embedding.pause"
	}
	if !s.authorizeFineGrainedDatabaseOperation(w, r, "", action, auth.PermAdmin) {
		return
	}
	if r.Method != http.MethodPost {
		s.writeNeo4jPostRequired(w, r, "Neo.ClientError.Request.Invalid")
		return
	}
	status, err := s.db.SetEmbeddingPaused(r.Context(), paused)
	s.writeEmbeddingStatus(w, r, status, err)
}

// handleEmbedStatus answers as apoc.embedding.status does (GET, administrators of all
// databases).
func (s *Server) handleEmbedStatus(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeFineGrainedDatabaseOperation(w, r, "", "embedding.status.read", auth.PermAdmin) {
		return
	}
	if r.Method != http.MethodGet {
		s.writeNeo4jGetRequired(w, r, "Neo.ClientError.Request.Invalid")
		return
	}
	status, err := s.db.EmbeddingStatus(r.Context())
	s.writeEmbeddingStatus(w, r, status, err)
}

func (s *Server) writeEmbeddingStatus(w http.ResponseWriter, r *http.Request, status cypher.EmbeddingStatus, err error) {
	if err != nil {
		s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
		return
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, status)
}

// handleSearchRebuild rebuilds search indexes from all nodes in the specified database.
func (s *Server) handleSearchRebuild(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeNeo4jPostRequired(w, r, "Neo.ClientError.Request.Invalid")
		return
	}

	var req struct {
		Database string `json:"database,omitempty"` // Optional: defaults to default database
	}

	if err := s.readJSON(r, &req); err != nil {
		// If no JSON body, use default database
		req.Database = ""
	}

	dbName := req.Database
	if dbName == "" {
		dbName = s.dbManager.DefaultDatabaseName()
	}

	// Per-database RBAC: deny if principal may not access this database (Neo4j-aligned).
	if !s.authorizeFineGrainedDatabaseOperation(w, r, dbName, "database.search.rebuild", auth.PermRead, auth.PermWrite) {
		return
	}
	if s.dbManager.IsCompositeDatabase(dbName) {
		s.writeNeo4jError(w, http.StatusBadRequest, "Neo.ClientError.Statement.NotSupported",
			fmt.Sprintf("Search rebuild on composite database '%s' is not supported; target a constituent database explicitly.", dbName))
		return
	}

	// Get namespaced storage for the specified database
	storageEngine, err := s.dbManager.GetStorage(dbName)
	if err != nil {
		s.writeDatabaseNotFound(w, r, http.StatusNotFound, ErrNotFound, dbName)
		return
	}

	// Invalidate cache and rebuild from scratch
	s.db.ResetSearchService(dbName)

	searchSvc, err := s.db.GetOrCreateSearchService(dbName, storageEngine)
	if err != nil {
		s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
		return
	}

	if err := searchSvc.BuildIndexes(r.Context()); err != nil {
		s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", err)
		return
	}

	response := map[string]interface{}{
		"success":  true,
		"database": dbName,
		"message":  fmt.Sprintf("Search indexes rebuilt for database '%s'", dbName),
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

// getOrCreateSearchService returns a cached search service for the database,
// creating and caching it if it doesn't exist. Search services are namespace-aware
// because they're built from NamespacedEngine which automatically filters nodes.
func (s *Server) getOrCreateSearchService(dbName string, storageEngine storage.Engine) (*search.Service, error) {
	return s.db.GetOrCreateSearchService(dbName, storageEngine)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	reqStart := time.Now()
	searchDiagEnabled := false
	if raw := os.Getenv("NORNICDB_SEARCH_DIAG_TIMINGS"); raw != "" {
		if b, err := strconv.ParseBool(raw); err == nil {
			searchDiagEnabled = b
		}
	}
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}

	var req struct {
		Database          string              `json:"database,omitempty"` // Optional: defaults to default database
		Query             string              `json:"query"`
		Labels            []string            `json:"labels,omitempty"`
		Limit             int                 `json:"limit,omitempty"`
		Filters           map[string][]string `json:"filters,omitempty"`
		IncludeProperties []string            `json:"include_properties,omitempty"`
		ExcludeProperties []string            `json:"exclude_properties,omitempty"`
		QID               string              `json:"qid,omitempty"`
		N                 int                 `json:"n,omitempty"`
		Discard           bool                `json:"discard,omitempty"`
		MaxResults        int                 `json:"max_results,omitempty"`
		Mode              string              `json:"mode,omitempty"`
		GroupBy           string              `json:"group_by,omitempty"`
		RankedLimit       int                 `json:"ranked_limit,omitempty"`
		// Relationships searches relationships instead of nodes (#1065).
		Relationships bool `json:"relationships,omitempty"`
	}

	if err := s.readJSON(r, &req); err != nil {
		s.writeInvalidRequestBody(w, r)
		return
	}

	if req.Limit <= 0 {
		req.Limit = 10
	}
	if req.QID != "" && req.N == 0 {
		req.N = 50
	}

	owner := transactionOwnerKey(r, getClaims(r))
	// A qid selects its signed database binding. An explicit database is only
	// accepted when it matches that binding.
	dbName := req.Database
	// Authorize the selected graph before replacing a local constituent with
	// its database. The index, embedding provider, and signed cursor all belong
	// to that database. A remote name must never select a local index.
	if strings.Contains(dbName, ".") {
		mode := s.getDatabaseAccessMode(getClaims(r))
		if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil {
			mode = principal
		}
		target, remote, allowed := s.graphSelectionTarget(dbName, mode)
		if !allowed {
			s.writeNeo4jDatabaseAccessDenied(w, r, dbName)
			return
		}
		if remote {
			s.writeNeo4jError(w, http.StatusBadRequest, "Neo.ClientError.Statement.NotSupported", "Search requires a local database.")
			return
		}
		// The constituent may itself refer to a local database alias.
		resolved, err := s.dbManager.ResolveDatabase(target)
		if err != nil {
			s.writeDatabaseNotFound(w, r, http.StatusNotFound, ErrNotFound, dbName)
			return
		}
		dbName = resolved
	}
	if req.QID != "" {
		var err error
		dbName, err = s.db.ResolveSearchContinuationDatabase(owner, req.QID, dbName)
		if err != nil {
			s.writeSearchContinuationError(w, r, err)
			return
		}
	} else if dbName == "" {
		dbName = s.dbManager.DefaultDatabaseName()
	}
	s.logEvent(r.Context(), slog.LevelInfo, localization.ServerSearchRequestEvent(dbName, req.Query))
	if dbName == "translations" {
		searchDiagEnabled = true
	}

	var (
		serviceLookupDur   time.Duration
		embedTotalDur      time.Duration
		searchExecDur      time.Duration
		chunkLoopDur       time.Duration
		embedCalls         int
		embedSuccessCalls  int
		searchCalls        int
		fallbackBM25Calls  int
		vectorChunkQueries int
	)

	// Per-database RBAC: the principal must be allowed to use and to read
	// this database (Neo4j-aligned).
	if !s.authorizeDatabaseRead(w, r, dbName) {
		return
	}
	if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil &&
		!principal.AllowsDatabase("database.search.execute", dbName, "") {
		s.writeNeo4jInsufficientPermissions(w, r)
		return
	}
	if req.Discard && req.QID != "" {
		if err := s.db.DiscardSearchContinuation(owner, req.QID, dbName); err != nil {
			s.writeSearchContinuationError(w, r, err)
			return
		}
		s.writeSearchContinuationPage(w, r, owner, dbName, &search.SearchContinuationPage{Released: true})
		return
	}
	if s.dbManager.IsCompositeDatabase(dbName) {
		s.writeNeo4jError(w, http.StatusBadRequest, "Neo.ClientError.Statement.NotSupported",
			fmt.Sprintf("Search on composite database '%s' is not supported; target a constituent database explicitly.", dbName))
		return
	}

	// Get namespaced storage for the specified database
	storageEngine, err := s.dbManager.GetStorage(dbName)
	if err != nil {
		s.logEvent(r.Context(), slog.LevelWarn, localization.ServerSearchStorageLookupFailedEvent(dbName, err))
		s.writeDatabaseNotFound(w, r, http.StatusNotFound, ErrNotFound, dbName)
		return
	}

	// Per-DB master switches: only the "both off" case short-circuits the
	// handler — that's a configuration result, not a transient state.
	// Lazy-warming readers fall through to Service.Search which calls
	// EnsureWarm() and blocks until the build completes; that path is
	// shared by every search entry point (Bolt, GraphQL, gRPC, Cypher
	// procedures), not just HTTP.
	mode := search.SearchContinuationMode(req.Mode)
	idStart := req.QID == "" && mode == search.SearchContinuationID
	continuationResume := req.QID != ""
	searchStatus := s.db.GetDatabaseSearchStatus(dbName)
	if !req.Relationships && !continuationResume && !idStart && !searchStatus.BM25Enabled && !searchStatus.VectorEnabled {
		httpresponse.WritePropertyJSON(w, http.StatusServiceUnavailable, map[string]interface{}{
			"error":          "search is disabled for this database",
			"database":       dbName,
			"bm25_enabled":   false,
			"vector_enabled": false,
			"retryable":      false,
			"http_code":      http.StatusServiceUnavailable,
			"request_status": "search_disabled_for_database",
		})
		return
	}
	// "Still building" 503 — fires when an EAGER build is mid-flight at
	// the moment of the request. Lazy databases skip this branch because
	// LazyTriggerNeeded=true; the handler then falls through to
	// GetOrCreateSearchService + EnsureWarm which synchronously triggers
	// the build and blocks until ready. That preserves correctness for
	// the first lazy request: by the time we reach EmbeddingCount() and
	// the embedding decision, the in-memory ANN substrate is populated.
	if !req.Relationships && !continuationResume && !idStart && !searchStatus.Ready && !searchStatus.LazyTriggerNeeded {
		s.writeSearchNotReady(w, dbName, searchStatus)
		return
	}

	// Search service should already be initialized at startup once status is ready.
	ctx := r.Context()
	serviceLookupStart := time.Now()
	searchSvc, err := s.db.GetOrCreateSearchService(dbName, storageEngine)
	serviceLookupDur = time.Since(serviceLookupStart)
	if err != nil {
		s.writeSearchServiceUnavailable(w, r)
		return
	}
	// Lazy-warm: synchronously trigger and wait for the build BEFORE any
	// handler-side decisions that depend on search state (EmbeddingCount,
	// RerankerAvailable, ChunkQueryForDB, etc). Without this, a lazy DB's
	// first request would observe EmbeddingCount=0, skip query embedding,
	// and return BM25-only results — even though vector search is enabled
	// and embeddings exist. EnsureWarm is a fast no-op for already-warm
	// services, so this is free for the steady-state hot path.
	if !continuationResume && !idStart {
		if err := searchSvc.EnsureWarm(ctx); err != nil {
			httpresponse.WritePropertyJSON(w, http.StatusServiceUnavailable, map[string]interface{}{
				"error":          "search index warming did not complete: " + err.Error(),
				"database":       dbName,
				"bm25_enabled":   searchStatus.BM25Enabled,
				"vector_enabled": searchStatus.VectorEnabled,
				"retryable":      true,
				"http_code":      http.StatusServiceUnavailable,
				"request_status": "search_index_warming_failed",
			})
			return
		}
	}

	continuationRequested := req.N != 0 || req.QID != "" || req.Discard || req.Mode != "" || req.GroupBy != "" || req.RankedLimit != 0
	if req.Relationships {
		if continuationRequested {
			s.writeLocalizedError(w, r, http.StatusBadRequest, localization.SearchRelationshipsContinuation(), nil)
			return
		}
		if !searchSvc.RelationshipSearchEnabled() {
			s.writeLocalizedError(w, r, http.StatusBadRequest, localization.SearchRelationshipsDisabled(), nil)
			return
		}
	}
	continuationRequest := search.SearchContinuationRequest{
		Owner:       owner,
		Database:    dbName,
		QID:         req.QID,
		N:           req.N,
		Discard:     req.Discard,
		MaxResults:  req.MaxResults,
		Mode:        mode,
		GroupBy:     req.GroupBy,
		RankedLimit: req.RankedLimit,
	}
	if req.QID != "" {
		page, continuationErr := searchSvc.SearchTextContinuation(ctx, "", nil, continuationRequest, nil, nil, nil, search.ChunkedSearchErrorPolicy{})
		if continuationErr != nil {
			s.writeSearchContinuationError(w, r, continuationErr)
			return
		}
		s.writeSearchContinuationPage(w, r, owner, dbName, page)
		return
	}

	const embedTimeout = 8 * time.Second

	var queryEmbedding nornicdb.QueryEmbeddingSnapshot
	queryChunks := []string(nil)
	if !idStart {
		queryEmbedding = s.db.QueryEmbeddingForDB(dbName)
		queryChunks, err = queryEmbedding.ChunkQuery(ctx, req.Query)
		if err != nil {
			s.writeQueryChunkingFailed(w, r)
			return
		}
	}

	opts := search.GetAdaptiveRRFConfig(req.Query)
	opts.Limit = req.Limit
	if len(req.Labels) > 0 {
		opts.Types = req.Labels
	}
	if len(req.Filters) > 0 {
		opts.Filters = req.Filters
	}
	opts.IncludeProperties = append([]string(nil), req.IncludeProperties...)
	opts.ExcludeProperties = append([]string(nil), req.ExcludeProperties...)
	opts.RerankEnabled = searchSvc.RerankerAvailable(ctx)
	opts.Relationships = req.Relationships

	var embedQuery search.EmbedQueryFunc
	embeddings := searchSvc.EmbeddingCount()
	if req.Relationships {
		embeddings = searchSvc.RelationshipEmbeddingCount()
	}
	if !idStart && embeddings > 0 {
		embedQuery = func(parent context.Context, query string) ([]float32, error) {
			embedCalls++
			embedStart := time.Now()
			embedding, embedErr := runEmbedWithTimeout(parent, embedTimeout, func(embedCtx context.Context) ([]float32, error) {
				return queryEmbedding.EmbedQuery(embedCtx, query)
			})
			embedTotalDur += time.Since(embedStart)
			if embedErr == nil && len(embedding) > 0 {
				embedSuccessCalls++
			}
			return embedding, embedErr
		}
	}

	searchQuery := func(searchCtx context.Context, query string, embedding []float32, searchOpts *search.SearchOptions) (*search.SearchResponse, error) {
		searchCalls++
		if len(embedding) > 0 {
			vectorChunkQueries++
		} else {
			fallbackBM25Calls++
		}
		searchStart := time.Now()
		response, searchErr := searchSvc.Search(searchCtx, query, embedding, searchOpts)
		searchExecDur += time.Since(searchStart)
		return response, searchErr
	}

	chunkLoopStart := time.Now()
	errorPolicy := search.ChunkedSearchErrorPolicy{
		Transport: "http",
		Logger:    s.config.Logger,
		FatalEmbeddingError: func(err error) bool {
			return errors.Is(err, nornicdb.ErrQueryEmbeddingDimensionMismatch)
		},
		FatalSearchError: func(err error) bool {
			return errors.Is(err, search.ErrSearchIndexBuilding) || errors.Is(err, search.ErrSearchIndexFailed)
		},
	}
	var searchResponse *search.SearchResponse
	var continuationPage *search.SearchContinuationPage
	if continuationRequested {
		continuationPage, err = searchSvc.SearchTextContinuation(
			ctx,
			req.Query,
			opts,
			continuationRequest,
			func(context.Context, string) ([]string, error) { return queryChunks, nil },
			embedQuery,
			searchQuery,
			errorPolicy,
		)
		if continuationPage != nil {
			searchResponse = continuationPage.SearchResponse()
		}
	} else {
		searchResponse, err = search.SearchTextChunksWithErrorPolicy(
			ctx,
			req.Query,
			opts,
			func(context.Context, string) ([]string, error) { return queryChunks, nil },
			embedQuery,
			searchQuery,
			errorPolicy,
		)
	}
	chunkLoopDur = time.Since(chunkLoopStart)
	if errors.Is(err, nornicdb.ErrQueryEmbeddingDimensionMismatch) {
		s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
		return
	}

	if err != nil {
		if searchDiagEnabled {
			s.logEvent(ctx, slog.LevelInfo, localization.ServerSearchTimingEvent(localization.ServerSearchTimingFields{
				Status:        "error",
				Database:      dbName,
				Total:         time.Since(reqStart),
				ServiceLookup: serviceLookupDur,
				EmbedTotal:    embedTotalDur,
				EmbedCalls:    embedCalls,
				EmbedOK:       embedSuccessCalls,
				SearchTotal:   searchExecDur,
				SearchCalls:   searchCalls,
				Chunks:        len(queryChunks),
				VectorChunks:  vectorChunkQueries,
				ChunkLoop:     chunkLoopDur,
				FallbackBM25:  fallbackBM25Calls,
				Error:         err,
			}))
		}
		if errors.Is(err, search.ErrSearchIndexBuilding) || errors.Is(err, search.ErrSearchIndexFailed) {
			// Readiness may change while embedding the query. A direct rebuild
			// can also fail after the database's initial build succeeded.
			searchStatus = s.db.GetDatabaseSearchStatus(dbName)
			if errors.Is(err, search.ErrSearchIndexFailed) && !searchStatus.Ready && !searchStatus.Building {
				searchStatus.Phase = "failed"
			}
			s.writeSearchNotReady(w, dbName, searchStatus)
			return
		}
		if continuationRequested {
			s.writeSearchContinuationError(w, r, err)
			return
		}
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return
	}

	// Canonical mapping keeps DB and server adapters consistent.
	if continuationPage != nil {
		s.writeSearchContinuationPage(w, r, owner, dbName, continuationPage)
		return
	}
	results := nornicdb.MapSearchResponse(searchResponse)
	setSearchFallbackReasonHeader(w, searchResponse.FallbackReason)
	if searchDiagEnabled {
		s.logEvent(ctx, slog.LevelInfo, localization.ServerSearchTimingEvent(localization.ServerSearchTimingFields{
			Status:        "ok",
			Database:      dbName,
			Total:         time.Since(reqStart),
			ServiceLookup: serviceLookupDur,
			EmbedTotal:    embedTotalDur,
			EmbedCalls:    embedCalls,
			EmbedOK:       embedSuccessCalls,
			SearchTotal:   searchExecDur,
			SearchCalls:   searchCalls,
			Chunks:        len(queryChunks),
			VectorChunks:  vectorChunkQueries,
			ChunkLoop:     chunkLoopDur,
			FallbackBM25:  fallbackBM25Calls,
			SearchMethod:  searchResponse.SearchMethod,
			Fallback:      searchResponse.FallbackTriggered,
			Results:       len(searchResponse.Results),
		}))
	}

	httpresponse.WritePropertyJSON(w, http.StatusOK, results)
}

func (s *Server) writeSearchContinuationError(w http.ResponseWriter, _ *http.Request, err error) {
	status := http.StatusBadRequest
	retryable := false
	requestStatus := "continuation_invalid"
	switch {
	case errors.Is(err, resultstream.ErrDisabled):
		status = http.StatusConflict
		requestStatus = "continuation_disabled"
	case errors.Is(err, resultstream.ErrCapacity), errors.Is(err, resultstream.ErrClosed):
		status = http.StatusServiceUnavailable
		retryable = true
		requestStatus = "continuation_saturated"
		w.Header().Set("Retry-After", "1")
	case errors.Is(err, resultstream.ErrExpiredQID), errors.Is(err, resultstream.ErrGoneQID), errors.Is(err, resultstream.ErrInvalidated):
		status = http.StatusGone
		requestStatus = "continuation_gone"
	}
	body := map[string]any{
		"error": err.Error(), "retryable": retryable,
		"http_code": status, "request_status": requestStatus,
	}
	var oversized *resultstream.PageSizeExceededError
	if errors.As(err, &oversized) {
		body["request_status"] = "page_size_exceeded"
		body["max_page_size"] = oversized.MaxPageSize
	}
	httpresponse.WritePropertyJSON(w, status, body)
}

func (s *Server) writeSearchContinuationPage(w http.ResponseWriter, r *http.Request, owner, database string, page *search.SearchContinuationPage) {
	response := page.SearchResponse()
	setSearchFallbackReasonHeader(w, page.FallbackReason)
	if provider, ok := any(response).(interface{ ResponseHeaders() map[string]string }); ok {
		for key, value := range provider.ResponseHeaders() {
			w.Header().Set(key, value)
		}
	}
	body := map[string]any{
		"results":               nornicdb.MapSearchResponse(page.SearchResponse()),
		"qid":                   page.QID,
		"has_more":              page.HasMore,
		"position":              page.Position,
		"returned":              page.Returned,
		"discovered":            page.Discovered,
		"total":                 page.Total,
		"expires_at":            page.ExpiresAt,
		"released":              page.Released,
		"search_method":         page.SearchMethod,
		"fallback_triggered":    page.FallbackTriggered,
		"fallback_reason":       page.FallbackReason,
		"mode":                  page.Mode,
		"ranked_count":          page.RankedCount,
		"eligible_count":        page.EligibleCount,
		"ranked_pool_exhausted": page.RankedPoolExhausted,
		"collection_exhausted":  page.CollectionExhausted,
		"completion":            page.Completion,
		"max_page_size":         page.MaxPageSize,
	}
	if provider, ok := any(response).(interface{ ResultMetadata() map[string]any }); ok {
		for key, value := range provider.ResultMetadata() {
			body[key] = value
		}
	}
	addQueryChunkCounts(body, page.QueryChunksSearched, page.QueryChunksTotal)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	err := valueconvert.PropertyJSON.NewEncoder(w).Encode(body)
	if err == nil {
		err = r.Context().Err()
	}
	if err != nil && page.QID != "" {
		_ = s.db.DiscardSearchContinuation(owner, page.QID, database)
		s.logEvent(r.Context(), slog.LevelWarn, localization.ServerSearchStorageLookupFailedEvent(database, err))
	}
}

// addQueryChunkCounts adds how many chunks of a long query were searched,
// of how many, as search.SearchResponse.ResultMetadata does.
func addQueryChunkCounts(body map[string]any, searched, total int) {
	if total > 0 {
		body["query_chunks_searched"] = searched
		body["query_chunks_total"] = total
	}
}

func setSearchFallbackReasonHeader(w http.ResponseWriter, reason search.SearchFallbackReason) {
	if reason != search.SearchFallbackNone {
		w.Header().Set("X-NornicDB-Search-Fallback-Reason", string(reason))
	}
}

func runEmbedWithTimeout(parent context.Context, timeout time.Duration, fn func(context.Context) ([]float32, error)) ([]float32, error) {
	if parent == nil {
		parent = context.Background()
	}
	embedCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	emb, err := fn(embedCtx)
	if errors.Is(err, context.DeadlineExceeded) || embedCtx.Err() == context.DeadlineExceeded {
		return nil, context.DeadlineExceeded
	}
	return emb, err
}

func (s *Server) handleSimilar(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}

	var req struct {
		Database string `json:"database,omitempty"` // Optional: defaults to default database
		NodeID   string `json:"node_id"`
		Limit    int    `json:"limit,omitempty"`
	}

	if err := s.readJSON(r, &req); err != nil {
		s.writeInvalidRequestBody(w, r)
		return
	}

	if req.Limit <= 0 {
		req.Limit = 10
	}

	// Get database name (default to default database if not specified)
	dbName := req.Database
	if dbName == "" {
		dbName = s.dbManager.DefaultDatabaseName()
	}

	// Per-database RBAC: the principal must be allowed to use and to read
	// this database (Neo4j-aligned).
	if !s.authorizeDatabaseRead(w, r, dbName) {
		return
	}
	if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil &&
		!principal.AllowsDatabase("database.search.execute", dbName, "") {
		s.writeNeo4jInsufficientPermissions(w, r)
		return
	}
	if s.dbManager.IsCompositeDatabase(dbName) {
		s.writeNeo4jError(w, http.StatusBadRequest, "Neo.ClientError.Statement.NotSupported",
			fmt.Sprintf("Vector similarity on composite database '%s' is not supported; target a constituent database explicitly.", dbName))
		return
	}

	// Get namespaced storage for the specified database
	storageEngine, err := s.dbManager.GetStorage(dbName)
	if err != nil {
		s.writeDatabaseNotFound(w, r, http.StatusNotFound, ErrNotFound, dbName)
		return
	}

	if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil {
		storageEngine = principal.Graph(storageEngine, dbName)
	}

	ctx, projection, releaseProjection := storage.BeginQueryResultProjectionContext(r.Context(), storageEngine)
	defer releaseProjection()

	// Stored IDs are opaque and can themselves look like element IDs. Give an
	// exact match precedence and never use the input to select another database.
	targetNode, err := storageEngine.GetNode(ctx, storage.NodeID(req.NodeID))
	if errors.Is(err, storage.ErrNotFound) {
		kind, database, local, ok := storage.ParseElementID(req.NodeID)
		if ok && kind == "4" && database != "" && database == storage.DatabaseOf(storageEngine) && local != "" {
			targetNode, err = storageEngine.GetNode(ctx, storage.NodeID(local))
		}
	}
	if err != nil {
		s.writeLocalizedError(w, r, http.StatusNotFound, localization.SearchNodeNotFound(req.NodeID), ErrNotFound)
		return
	}

	if len(targetNode.ChunkEmbeddings) == 0 || len(targetNode.ChunkEmbeddings[0]) == 0 {
		s.writeNodeHasNoEmbedding(w, r)
		return
	}

	// Find similar nodes using vector similarity search
	type scored struct {
		node  *storage.Node
		score float64
	}
	var results []scored

	err = storage.StreamNodesWithFallback(ctx, storageEngine, 1000, func(n *storage.Node) error {
		// Skip self and nodes without embeddings
		if n.ID == targetNode.ID || len(n.ChunkEmbeddings) == 0 || len(n.ChunkEmbeddings[0]) == 0 {
			return nil
		}

		// Use first chunk embedding for similarity (always stored in ChunkEmbeddings, even single chunk = array of 1)
		var targetEmb, nEmb []float32
		if len(targetNode.ChunkEmbeddings) > 0 && len(targetNode.ChunkEmbeddings[0]) > 0 {
			targetEmb = targetNode.ChunkEmbeddings[0]
		}
		if len(n.ChunkEmbeddings) > 0 && len(n.ChunkEmbeddings[0]) > 0 {
			nEmb = n.ChunkEmbeddings[0]
		}
		sim := vector.CosineSimilarity(targetEmb, nEmb)

		// Maintain top-k results
		if len(results) < req.Limit {
			results = append(results, scored{node: n, score: sim})
			if len(results) == req.Limit {
				sort.Slice(results, func(i, j int) bool {
					return results[i].score > results[j].score
				})
			}
		} else if sim > results[req.Limit-1].score {
			results[req.Limit-1] = scored{node: n, score: sim}
			sort.Slice(results, func(i, j int) bool {
				return results[i].score > results[j].score
			})
		}
		return nil
	})

	if err != nil {
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return
	}

	// Final sort
	sort.Slice(results, func(i, j int) bool {
		return results[i].score > results[j].score
	})

	// Convert to response format (node IDs are already unprefixed from NamespacedEngine)
	searchResults := make([]*nornicdb.SearchResult, len(results))
	for i, r := range results {
		searchResults[i] = &nornicdb.SearchResult{
			Node: &nornicdb.Node{
				ID:         string(r.node.ID),
				Labels:     r.node.Labels,
				Properties: projection.NodeProperties(r.node),
				CreatedAt:  r.node.CreatedAt,
			},
			Score: r.score,
		}
	}

	httpresponse.WritePropertyJSON(w, http.StatusOK, searchResults)
}
