package server

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/security"
)

// =============================================================================
// Router Setup
// =============================================================================

// routeSpec declares one authenticated endpoint: path, required permission,
// handler and what a request to it may change. registerRouteTable wires every
// entry through withAuth, so an endpoint can never be registered without its
// permission check.
//
// changes decides whether the request's line is in the audit log, on the disk,
// before the client has its answer (audit.Change). A route that may do several
// kinds of things, or that runs what the client sends without a line for each
// statement, declares the strongest: audit.AdministrationChange.
type routeSpec struct {
	path    string
	perm    auth.Permission
	handler http.HandlerFunc
	changes audit.Change
}

type routeChangesKey struct{}

// routeChanges returns what the route of a request may change. A handler that
// did not come through a route table has not declared it, and its line waits.
func routeChanges(ctx context.Context) audit.Change {
	changes, _ := ctx.Value(routeChangesKey{}).(audit.Change)
	return changes
}

// authenticated returns the handler of route behind its permission check. It is
// the only caller of withAuth. A route that does not declare what it changes is
// a programming error that must not reach a running server.
func (s *Server) authenticated(route routeSpec) http.HandlerFunc {
	if route.changes == audit.Unclassified {
		panic("route " + route.path + " does not declare what it changes")
	}
	if s.routeRegistered != nil {
		s.routeRegistered(route)
	}
	handler := s.withAuth(route.handler, route.perm)
	return func(w http.ResponseWriter, r *http.Request) {
		handler(w, r.WithContext(context.WithValue(r.Context(), routeChangesKey{}, route.changes)))
	}
}

// registerRouteTable registers each authenticated endpoint on mux. The
// NornicDB, admin, GDPR and retention registrars are route tables over this
// helper, so the path/permission/handler shape cannot drift between them.
func (s *Server) registerRouteTable(mux *http.ServeMux, routes []routeSpec) {
	for _, route := range routes {
		mux.HandleFunc(route.path, s.authenticated(route))
	}
}

func (s *Server) buildRouter() http.Handler {
	mux := http.NewServeMux()

	uiHandler := s.registerUIRoutes(mux)
	s.registerNeo4jRoutes(mux, uiHandler)
	s.registerHealthRoutes(mux)
	s.registerAuthRoutes(mux)
	s.registerProductRoutes(mux)
	s.registerMCPRoutes(mux)
	s.registerHeimdallRoutes(mux)
	s.registerGraphQLRoutes(mux)

	return s.wrapWithMiddleware(mux)
}

func (s *Server) registerUIRoutes(mux *http.ServeMux) *uiHandler {
	// ==========================================================================
	// UI Browser (if enabled and not in headless mode)
	// ==========================================================================
	if s.config.Headless {
		s.logEvent(context.Background(), slog.LevelInfo, localization.ServerUIHeadlessEvent())
		return nil
	}

	uiHandler, uiErr := newUIHandler(s.config.BasePath)
	if uiErr != nil {
		s.logEvent(context.Background(), slog.LevelWarn, localization.ServerUIInitializationFailedEvent(uiErr))
		return nil
	}
	if uiHandler == nil {
		return nil
	}

	s.logEvent(context.Background(), slog.LevelInfo, localization.ServerUIEnabledEvent("/"))

	// Serve UI assets
	mux.Handle("/assets/", uiHandler)
	mux.HandleFunc("/favicon.ico", func(w http.ResponseWriter, r *http.Request) {
		uiHandler.ServeHTTP(w, r)
	})
	mux.HandleFunc("/nornicdb.svg", func(w http.ResponseWriter, r *http.Request) {
		uiHandler.ServeHTTP(w, r)
	})

	// UI routes (SPA)
	mux.HandleFunc("/login", func(w http.ResponseWriter, r *http.Request) {
		uiHandler.ServeHTTP(w, r)
	})
	mux.HandleFunc("/security", func(w http.ResponseWriter, r *http.Request) {
		uiHandler.ServeHTTP(w, r)
	})
	mux.HandleFunc("/security/knowledge-policies", func(w http.ResponseWriter, r *http.Request) {
		uiHandler.ServeHTTP(w, r)
	})

	// Auth config endpoint for UI
	mux.HandleFunc("/auth/config", s.handleAuthConfig)

	return uiHandler
}

func (s *Server) registerNeo4jRoutes(mux *http.ServeMux, uiHandler *uiHandler) {
	// ==========================================================================
	// Neo4j-Compatible Endpoints (for driver/browser compatibility)
	// ==========================================================================

	// Allow anonymous capability discovery. Network locations require
	// a valid identity whenever authentication is enabled.
	discover := s.authenticated(routeSpec{"/", "", s.handleDiscovery, audit.NoChange})
	// Also serves UI for browser requests (unless headless)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Serve UI for browser requests (SPA) unless headless.
		// This enables deep links like /help or /security/admin to render correctly
		// instead of falling through to the Neo4j discovery JSON.
		if uiHandler != nil && isUIRequest(r) {
			uiHandler.ServeHTTP(w, r)
			return
		}
		// Otherwise serve Neo4j discovery JSON
		w.Header().Set("Cache-Control", "private, no-store")
		if r.URL.Path == "/" && (len(r.Header.Values("Authorization")) != 0 || requestBearerToken(r) != "") {
			discover(w, r)
			return
		}
		s.handleDiscovery(w, r)
	})

	// Neo4j HTTP API - Transaction endpoints (database-specific)
	// Pattern: /db/{databaseName}/tx/commit for implicit transactions
	// Pattern: /db/{databaseName}/tx for explicit transaction creation
	// Pattern: /db/{databaseName}/tx/{txId} for transaction operations
	// Pattern: /db/{databaseName}/tx/{txId}/commit for transaction commit
	s.registerRouteTable(mux, []routeSpec{
		{"/db/", auth.PermRead, s.handleDatabaseEndpoint, audit.StatementsLogged},
		{"/db/{database}/query/v2", auth.PermRead, s.handleQueryAPI, audit.StatementsLogged},
		{"/db/{database}/query/v2/tx", auth.PermRead, s.handleQueryAPITransaction, audit.StatementsLogged},
		{"/db/{database}/query/v2/tx/{transaction}", auth.PermRead, s.handleQueryAPITransaction, audit.StatementsLogged},
		{"/db/{database}/query/v2/tx/{transaction}/commit", auth.PermRead, s.handleQueryAPITransaction, audit.StatementsLogged},
	})
}

func (s *Server) registerHealthRoutes(mux *http.ServeMux) {
	// ==========================================================================
	// Health/Status/Metrics Endpoints
	// ==========================================================================
	// Health check is public (required for load balancers/k8s probes)
	mux.HandleFunc("/health", s.handleHealth)
	// Status and metrics require authentication to prevent information disclosure
	// These expose node counts, uptime, request stats that aid reconnaissance
	s.registerRouteTable(mux, []routeSpec{
		{"/status", auth.PermRead, s.handleStatus, audit.NoChange},
		{"/metrics", auth.PermRead, s.handleMetrics, audit.NoChange}, // Prometheus-compatible metrics
	})
}

func (s *Server) registerAuthRoutes(mux *http.ServeMux) {
	// ==========================================================================
	// Authentication Endpoints (NornicDB additions)
	// ==========================================================================
	mux.HandleFunc("/auth/token", s.handleToken)
	mux.HandleFunc("/auth/logout", s.handleLogout)
	mux.HandleFunc("/auth/passkeys/login/{phase}", s.handlePasskeyLogin)

	s.registerRouteTable(mux, []routeSpec{
		{"/auth/me", "", s.handleMe, audit.NoChange},
		{"/auth/token/rotate", "", s.handleRotateAccountJWT, audit.AdministrationChange},
		{"/auth/passkeys", "", s.handlePasskeys, audit.AdministrationChange},
		{"/auth/passkeys/register/{phase}", "", s.handlePasskeyRegistration, audit.AdministrationChange},
		{"/auth/password", auth.PermRead, s.handleChangePassword, audit.AdministrationChange}, // Users can change their own password
		{"/auth/profile", auth.PermRead, s.handleUpdateProfile, audit.AdministrationChange},   // Users can update their own profile
		{"/auth/api-token", "", s.handleGenerateAPIToken, audit.AdministrationChange},         // Authenticated users mint tokens for their own identity
	})

	// OAuth endpoints
	mux.HandleFunc("/auth/oauth/redirect", s.handleOAuthRedirect)
	mux.HandleFunc("/auth/oauth/callback", s.handleOAuthCallback)

	// User management, roles, database access and entitlements.
	s.registerRouteTable(mux, []routeSpec{
		{"/auth/users", auth.PermUserManage, s.handleUsers, audit.AdministrationChange},
		{"/auth/users/", auth.PermUserManage, s.handleUserByID, audit.AdministrationChange},
		{"/auth/users/{username}/token/rotate", auth.PermUserManage, s.handleRotateAccountJWT, audit.AdministrationChange},
		{"/auth/roles", auth.PermAdmin, s.handleRoles, audit.AdministrationChange},
		{"/auth/roles/", auth.PermAdmin, s.handleRoles, audit.AdministrationChange},
		{"/auth/access/databases", auth.PermAdmin, s.handleAccessDatabases, audit.AdministrationChange},
		{"/auth/access/privileges", auth.PermAdmin, s.handleAccessPrivileges, audit.AdministrationChange},
		{"/auth/entitlements", auth.PermRead, s.handleEntitlements, audit.NoChange},
		{"/auth/role-entitlements", auth.PermAdmin, s.handleRoleEntitlements, audit.AdministrationChange},
	})
	if s.fineGrainedRuntime != nil {
		s.registerRouteTable(mux, []routeSpec{
			{"/auth/fgac/catalog", auth.PermAdmin, s.handleFineGrainedCatalog, audit.AdministrationChange},
			{"/auth/fgac/effective", "", s.handleFineGrainedEffective, audit.NoChange},
			{"/auth/fgac/entity", auth.PermAdmin, s.handleFineGrainedEntity, audit.NoChange},
		})
	}
}

func (s *Server) registerMCPRoutes(mux *http.ServeMux) {
	// ==========================================================================
	// MCP Tool Endpoints (LLM-native interface)
	// ==========================================================================
	// Register MCP routes on the same server (port 7474)
	// Routes: /mcp, /mcp/initialize, /mcp/tools/list, /mcp/tools/call, /mcp/health
	// plus database-pinned variants /mcp/{database}, /mcp/{database}/initialize,
	// /mcp/{database}/tools/list and /mcp/{database}/tools/call, where the URL
	// database becomes the tool's database argument and cannot be overridden by
	// the payload. All MCP endpoints require authentication (PermRead minimum).
	if s.mcpServer == nil {
		return
	}

	serveMCP := func(w http.ResponseWriter, r *http.Request) {
		r = s.withBifrostRBAC(r)
		s.mcpServer.ServeHTTP(w, r)
	}

	// Wrap MCP endpoints with auth - MCP is a powerful API that allows full DB access
	// A tool may run any statement, and only the request has a line for it.
	mux.HandleFunc("/mcp/health", s.handleHealth) // Health check can remain public
	s.registerRouteTable(mux, []routeSpec{
		{"/mcp", auth.PermRead, serveMCP, audit.AdministrationChange},
		{"/mcp/initialize", auth.PermRead, serveMCP, audit.NoChange},
		{"/mcp/tools/list", auth.PermRead, serveMCP, audit.NoChange},
		{"/mcp/tools/call", auth.PermRead, serveMCP, audit.AdministrationChange},
		// Database-pinned variants. ServeHTTP extracts the database from the path.
		{"/mcp/{database}", auth.PermRead, serveMCP, audit.AdministrationChange},
		{"/mcp/{database}/initialize", auth.PermRead, serveMCP, audit.NoChange},
		{"/mcp/{database}/tools/list", auth.PermRead, serveMCP, audit.NoChange},
		{"/mcp/{database}/tools/call", auth.PermRead, serveMCP, audit.AdministrationChange},
	})
}

func (s *Server) registerHeimdallRoutes(mux *http.ServeMux) {
	// ==========================================================================
	// Heimdall AI Assistant Endpoints (Bifrost chat interface)
	// ==========================================================================
	// Routes: /api/bifrost/status, /api/bifrost/chat/completions, /api/bifrost/autocomplete, /api/bifrost/events
	// All Bifrost endpoints require authentication (PermRead minimum)
	serveHeimdall := func(w http.ResponseWriter, r *http.Request) {
		if s.config != nil && s.config.Features != nil && !s.config.Features.HeimdallEnabled {
			s.writeLocalizedError(w, r, http.StatusServiceUnavailable, localization.HeimdallDisabled(), nil)
			return
		}
		handler := s.getHeimdallHandler()
		if handler == nil {
			s.writeLocalizedError(w, r, http.StatusServiceUnavailable, localization.HeimdallInitializing(), nil)
			return
		}
		r = s.withBifrostRBAC(r)
		handler.ServeHTTP(w, r)
	}

	// Workspace/history stay available when inference is unavailable. Persistence
	// is delegated to the registered conversation plugin, under the request user.
	s.registerRouteTable(mux, []routeSpec{
		{"/api/bifrost/workspace", auth.PermRead, s.handleAssistantWorkspace, audit.DataChange},
		{"/api/bifrost/conversations", auth.PermRead, s.handleAssistantConversations, audit.DataChange},
		{"/api/bifrost/conversations/", auth.PermRead, s.handleAssistantConversations, audit.DataChange},
		{"/api/bifrost/status", auth.PermRead, serveHeimdall, audit.NoChange},
		// OpenAI-compatible models endpoint
		{"/v1/models", auth.PermRead, serveHeimdall, audit.NoChange},
		// Inference requires read access; tools retain their own scoped
		// write/admin checks and may change whatever those allow.
		{"/api/bifrost/chat/completions", auth.PermRead, serveHeimdall, audit.AdministrationChange},
		{"/v1/chat/completions", auth.PermRead, serveHeimdall, audit.AdministrationChange},
		// Autocomplete queries the schema and generates suggestions.
		{"/api/bifrost/autocomplete", auth.PermRead, serveHeimdall, audit.NoChange},
		// SSE events
		{"/api/bifrost/events", auth.PermRead, func(w http.ResponseWriter, r *http.Request) {
			if !s.authorizeAllDatabaseOperation(w, r, auth.PermRead) {
				return
			}
			serveHeimdall(w, r)
		}, audit.NoChange},
	})
}

func (s *Server) registerGraphQLRoutes(mux *http.ServeMux) {
	// ==========================================================================
	// GraphQL API Endpoints
	// ==========================================================================
	// Routes: /graphql (query/mutation), /graphql/playground (GraphQL IDE)
	// GraphQL provides a flexible query language for accessing NornicDB
	if s.graphqlHandler == nil {
		return
	}

	// GraphQL endpoint - read access required; enrich request with RBAC for per-DB enforcement
	// A mutation may run any statement, and only the request has a line for it.
	s.registerRouteTable(mux, []routeSpec{{"/graphql", auth.PermRead, func(w http.ResponseWriter, r *http.Request) {
		r = s.withBifrostRBAC(r)
		if os.Getenv("NORNICDB_TRACE_GRAPHQL") != "" {
			start := time.Now()
			s.graphqlHandler.ServeHTTP(w, r)
			s.logEvent(r.Context(), slog.LevelDebug, localization.ServerGraphQLRequestEvent(r.Method, r.URL.Path, time.Since(start)))
			return
		}
		s.graphqlHandler.ServeHTTP(w, r)
	}, audit.AdministrationChange}})

	// GraphQL Playground - interactive IDE (read access required)
	if !s.config.Headless {
		s.registerRouteTable(mux, []routeSpec{{"/graphql/playground", auth.PermRead, func(w http.ResponseWriter, r *http.Request) {
			r = s.withBifrostRBAC(r)
			s.graphqlHandler.Playground().ServeHTTP(w, r)
		}, audit.NoChange}})
	}
	s.logEvent(context.Background(), slog.LevelInfo, localization.ServerGraphQLEnabledEvent("/graphql"))
}

func (s *Server) wrapWithMiddleware(next http.Handler) http.Handler {
	// Wrap with middleware (order matters: outermost runs first)
	// Metadata admission encloses the entire chain, before any application
	// middleware can parse request-derived bytes. Body guards stay in workers.
	securityConfig := security.SecurityConfig{Environment: "development", AllowHTTP: true}
	if process := s.config.ProcessConfig; process != nil {
		securityConfig.Environment = process.Server.Environment
		securityConfig.AllowHTTP = process.Server.AllowHTTP
	}
	securityMiddleware := security.NewSecurityMiddlewareWithConfig(securityConfig)
	securityMiddleware.SetLocalizer(s.localizer)
	handler := securityMiddleware.ValidateRequest(s.bodyAdmissionMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		labels := knowledgepolicy.QueryAccess{Session: r.Header.Get("X-Query-Session"), Agent: r.Header.Get("X-Query-Agent")}
		if labels != (knowledgepolicy.QueryAccess{}) {
			r = r.WithContext(knowledgepolicy.WithQueryAccess(r.Context(), labels))
		}
		next.ServeHTTP(w, r)
	})))
	if !securityConfig.AllowHTTP {
		secured := handler
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !isHTTPSRequest(r) {
				http.Error(w, "plaintext HTTP is disabled", http.StatusForbidden)
				return
			}
			secured.ServeHTTP(w, r)
		})
	}
	handler = s.corsMiddleware(handler)
	handler = s.rateLimitMiddleware(handler) // Rate limit after CORS preflight
	handler = s.requestTimeoutMiddleware(handler)
	handler = s.loggingMiddleware(handler)
	handler = s.recoveryMiddleware(handler)
	handler = s.metricsMiddleware(handler)
	handler = s.localizationMiddleware(handler)
	// Base path middleware runs FIRST (outermost) to strip prefix before routing
	handler = s.basePathMiddleware(handler)
	// Authenticate proxy metadata before base-path and other middleware consume it.
	handler = s.trustedProxyMiddleware(handler)

	// Include tracing propagation at this same ingress boundary. Start mounts
	// this assembled handler without adding any application wrapper outside it.
	return s.workMiddleware(s.metadataAdmissionMiddleware(instrumentedMux(handler, s.httpMetrics)))
}

// registerProductRoutes owns the authenticated product endpoint table. Entry
// order and each original path, permission and handler are retained verbatim.
func (s *Server) registerProductRoutes(mux *http.ServeMux) {
	s.registerRouteTable(mux, []routeSpec{
		// Vector search (NornicDB-specific)
		{"/nornicdb/search", auth.PermRead, s.handleSearch, audit.NoChange},
		{"/nornicdb/similar", auth.PermRead, s.handleSimilar, audit.NoChange},
		{"/nornicdb/graph/{database}/neighborhood", auth.PermRead, s.handleGraphNeighborhood, audit.NoChange},
		{"/nornicdb/graph/{database}/expand", auth.PermRead, s.handleGraphExpand, audit.NoChange},
		{"/nornicdb/graph/{database}/path", auth.PermRead, s.handleGraphPath, audit.NoChange},
		{"/nornicdb/graph/{database}/temporal", auth.PermRead, s.handleGraphTemporal, audit.NoChange},
		{"/nornicdb/graph/{database}/diff", auth.PermRead, s.handleGraphDiff, audit.NoChange},

		// Memory decay (NornicDB-specific)
		{"/nornicdb/decay", auth.PermRead, s.handleDecay, audit.NoChange},

		// Embedding control (NornicDB-specific)
		{"/nornicdb/embed/trigger", auth.PermWrite, s.handleEmbedTrigger, audit.DataChange},
		{"/nornicdb/embed/stats", auth.PermRead, s.handleEmbedStats, audit.NoChange},
		{"/nornicdb/embed/failures", auth.PermRead, func(w http.ResponseWriter, r *http.Request) { s.handleEmbeddingFailures(w, r, embeddingFailureList) }, audit.NoChange},
		{"/nornicdb/embed/retry-failures", auth.PermWrite, func(w http.ResponseWriter, r *http.Request) { s.handleEmbeddingFailures(w, r, embeddingFailureRetry) }, audit.DataChange},
		{"/nornicdb/embed/clear", auth.PermAdmin, s.handleEmbedClear, audit.DataChange},
		{"/nornicdb/embed/pause", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleEmbedPause(w, r, true) }, audit.AdministrationChange},
		{"/nornicdb/embed/resume", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleEmbedPause(w, r, false) }, audit.AdministrationChange},
		{"/nornicdb/embed/status", auth.PermAdmin, s.handleEmbedStatus, audit.NoChange},
		{"/nornicdb/search/rebuild", auth.PermWrite, s.handleSearchRebuild, audit.DataChange},
		{"/admin/stats", auth.PermAdmin, s.handleAdminStats, audit.NoChange},
		{"/admin/config", auth.PermAdmin, s.handleAdminConfig, audit.NoChange},
		{"/admin/replication", auth.PermAdmin, s.handleReplicationStatus, audit.NoChange},
		{"/admin/replication/fence-observations", auth.PermAdmin, s.handleFenceObservation, audit.AdministrationChange},
		{"/admin/replication/promote", auth.PermAdmin, s.handleStandbyPromotion, audit.AdministrationChange},
		{"/admin/replication/reseed", auth.PermAdmin, s.handleStandbyReseed, audit.AdministrationChange},
		{"/admin/databases/imports/publish", auth.PermAdmin, s.handlePublishPreparedDatabase, audit.AdministrationChange},
		{"/admin/backup", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleBackupOperation(w, r, backupCreate) }, audit.AdministrationChange},
		{"/admin/restore", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleBackupOperation(w, r, backupRestore) }, audit.AdministrationChange},

		// GPU control endpoints (NornicDB-specific)
		{"/admin/gpu/status", auth.PermAdmin, s.handleGPUStatus, audit.NoChange},
		{"/admin/gpu/enable", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleGPUControl(w, r, gpuControlEnable) }, audit.AdministrationChange},
		{"/admin/gpu/disable", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleGPUControl(w, r, gpuControlDisable) }, audit.AdministrationChange},
		{"/admin/gpu/test", auth.PermAdmin, s.handleGPUTest, audit.NoChange},

		// Per-database config overrides (admin only)
		{"/admin/databases/config/keys", auth.PermAdmin, s.handleDbConfigPrefix, audit.AdministrationChange},
		{"/admin/databases/", auth.PermAdmin, s.handleDbConfigPrefix, audit.AdministrationChange},
		{"/admin/retention/policies", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionPoliciesRoute) }, audit.AdministrationChange},
		{"/admin/retention/policies/{id}", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionPolicyRoute) }, audit.AdministrationChange},
		{"/admin/retention/policies/defaults", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionDefaultsRoute) }, audit.AdministrationChange},
		{"/admin/retention/holds", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionHoldsRoute) }, audit.AdministrationChange},
		{"/admin/retention/holds/{id}", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionHoldRoute) }, audit.AdministrationChange},
		{"/admin/retention/erasures", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionErasuresRoute) }, audit.AdministrationChange},
		{"/admin/retention/erasures/{id}/process", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionProcessRoute) }, audit.AdministrationChange},
		{"/admin/retention/sweep", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionSweepRoute) }, audit.AdministrationChange},
		{"/admin/retention/status", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionStatusRoute) }, audit.NoChange},
		{"/gdpr/export", auth.PermRead, s.handleGDPRExport, audit.AdministrationChange},
		{"/gdpr/{database}/export", auth.PermRead, s.handleGDPRExport, audit.AdministrationChange},
		{"/gdpr/delete", auth.PermDelete, s.handleGDPRDelete, audit.AdministrationChange},
		{"/gdpr/{database}/delete", auth.PermDelete, s.handleGDPRDelete, audit.AdministrationChange},
	})
}
