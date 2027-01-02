package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/auditcases"
	"github.com/orneryd/nornicdb/internal/auditdisk"
	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func diskAuditLogger(t *testing.T, disk *auditdisk.Disk, strict bool) *audit.Logger {
	t.Helper()
	logger, err := audit.NewLogger(audit.Config{Enabled: true, SyncWrites: true, SyncChanges: strict,
		LogPath: filepath.Join(t.TempDir(), "audit.log"), Logger: slog.New(slog.DiscardHandler),
		OpenFile: func(path string) (audit.File, error) { return disk.Open(path) }})
	require.NoError(t, err)
	return logger
}

// answeredWriter notes what was on the disk when the answer began.
type answeredWriter struct {
	*httptest.ResponseRecorder
	disk     *auditdisk.Disk
	durable  string
	answered bool
}

func (w *answeredWriter) note() {
	if !w.answered {
		w.durable, w.answered = w.disk.Durable(), true
	}
}
func (w *answeredWriter) WriteHeader(status int)      { w.note(); w.ResponseRecorder.WriteHeader(status) }
func (w *answeredWriter) Write(p []byte) (int, error) { w.note(); return w.ResponseRecorder.Write(p) }

// answer sends one request. If its line need not be flushed first, the disk
// hangs meanwhile, and the answer must come all the same.
func answer(t *testing.T, handler http.Handler, disk *auditdisk.Disk, waits bool, method, path, body, token, agent string) *answeredWriter {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	request := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("User-Agent", agent)
	response := &answeredWriter{ResponseRecorder: httptest.NewRecorder(), disk: disk}
	if !waits {
		latch := disk.Hold()
		defer latch.Release()
	}
	done := make(chan struct{})
	go func() { defer close(done); handler.ServeHTTP(response, request) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatalf("%s %s waits for the disk", method, path)
	}
	response.note() // an answer without a body
	return response
}

// The line of a statement says what the store says, and is on the disk before the
// answer if the statement has changed what the promise names. The same rows as
// TestBoltLinesSayWhatTheStoreSays.
func TestHTTPLinesSayWhatTheStoreSays(t *testing.T) {
	for _, path := range []string{"/db/nornic/tx/commit", "/db/nornic/query/v2"} {
		for _, strict := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/strict=%v", path, strict), func(t *testing.T) {
				s, authenticator := setupTestServerWithConfig(t, func(c *Config) { c.RateLimitEnabled = false })
				require.NoError(t, s.initializeFineGrainedRuntime(t.Context()))
				cypher.ClearUserProcedures()
				t.Cleanup(cypher.ClearUserProcedures)
				require.NoError(t, auditcases.RegisterProcedures(t.Context))
				handler := s.buildRouter()
				token := getAuthToken(t, authenticator, "admin")
				base := s.db.GetBaseStorageForManager()
				before, err := auditcases.ReadStored(t.Context(), base)
				require.NoError(t, err)
				seen := map[audit.Change]int{}
				for i, query := range auditcases.Statements {
					disk := auditdisk.New()
					logger := diskAuditLogger(t, disk, strict)
					s.SetAuditLogger(logger)
					statement, err := json.Marshal(query)
					require.NoError(t, err)
					body := `{"statement":` + string(statement) + `}`
					if strings.HasSuffix(path, "commit") {
						body = `{"statements":[` + body + `]}`
					}
					response := answer(t, handler, disk, true, http.MethodPost, path, body, token, "statement")
					require.NotEqual(t, http.StatusUnauthorized, response.Code, "%s", response.Body)
					after, err := auditcases.ReadStored(t.Context(), base)
					require.NoError(t, err)
					change := before.Change(after)
					before = after
					seen[change]++
					label := "statement_read"
					if change != audit.NoChange {
						label = "statement_write"
					}
					sum := sha256.Sum256([]byte(query))
					hash := hex.EncodeToString(sum[:])
					if auditcases.Waits(change, strict) {
						assert.Contains(t, response.durable, hash, "%d: %s: the answer came before the line was flushed", i, query)
					}
					require.NoError(t, logger.Close())
					lines := 0
					for _, line := range strings.Split(disk.Durable(), "\n") {
						if !strings.Contains(line, hash) {
							continue
						}
						lines++
						var event audit.Event
						require.NoError(t, json.Unmarshal([]byte(line), &event))
						assert.Equal(t, label, event.Action, "%d: %s -> %.300s", i, query, response.Body.String())
						assert.Equal(t, !strings.Contains(response.Body.String(), `"errors":[{`), event.Success, "%d: %s -> %.300s", i, query, response.Body.String())
					}
					assert.Equal(t, 1, lines, "%d: %s", i, query)
				}
				for _, change := range []audit.Change{audit.NoChange, audit.DataChange, audit.AdministrationChange} {
					require.NotZero(t, seen[change], "no statement with change %d", change)
				}
				// Reads never wait, and changes of data only in the strict mode.
				disk := auditdisk.New()
				logger := diskAuditLogger(t, disk, strict)
				s.SetAuditLogger(logger)
				for _, query := range []string{"RETURN 1 AS one", "MATCH (n) RETURN count(n) AS c", "CREATE (:AuditHung)"} {
					if strict && strings.HasPrefix(query, "CREATE") {
						continue
					}
					body := `{"statement":"` + query + `"}`
					if strings.HasSuffix(path, "commit") {
						body = `{"statements":[` + body + `]}`
					}
					answer(t, handler, disk, false, http.MethodPost, path, body, token, "hung disk")
				}
				require.NoError(t, logger.Close())
			})
		}
	}
}

// routeKinds says for every route behind a permission check what its requests may
// change. It is written out here and not read from the table, so a wrong
// declaration fails, and so does a new route that nobody has thought about.
var routeKinds = map[audit.Change][]string{
	audit.AdministrationChange: {
		"/auth/token/rotate", "/auth/passkeys", "/auth/passkeys/register/{phase}", "/auth/password", "/auth/profile",
		"/auth/api-token", "/auth/users", "/auth/users/", "/auth/users/{username}/token/rotate", "/auth/roles",
		"/auth/roles/", "/auth/access/databases", "/auth/access/privileges", "/auth/role-entitlements",
		"/auth/fgac/catalog", "/mcp", "/mcp/tools/call", "/mcp/{database}", "/mcp/{database}/tools/call",
		"/api/bifrost/chat/completions", "/v1/chat/completions", "/graphql", "/admin/databases/imports/publish",
		"/admin/backup", "/admin/restore", "/admin/replication/fence-observations", "/admin/replication/promote", "/admin/replication/reseed", "/admin/gpu/enable", "/admin/gpu/disable", "/admin/databases/config/keys",
		"/admin/databases/", "/admin/retention/policies", "/admin/retention/policies/{id}",
		"/admin/retention/policies/defaults", "/admin/retention/holds", "/admin/retention/holds/{id}",
		"/admin/retention/erasures", "/admin/retention/erasures/{id}/process", "/admin/retention/sweep",
		"/gdpr/export", "/gdpr/{database}/export", "/gdpr/delete", "/gdpr/{database}/delete",
		"/nornicdb/embed/pause", "/nornicdb/embed/resume",
	},
	audit.DataChange: {
		"/api/bifrost/workspace", "/api/bifrost/conversations", "/api/bifrost/conversations/",
		"/nornicdb/embed/trigger", "/nornicdb/embed/retry-failures", "/nornicdb/embed/clear",
		"/nornicdb/search/rebuild",
	},
	audit.StatementsLogged: {
		"/db/", "/db/{database}/query/v2", "/db/{database}/query/v2/tx", "/db/{database}/query/v2/tx/{transaction}",
		"/db/{database}/query/v2/tx/{transaction}/commit",
	},
	audit.NoChange: {
		"/", "/status", "/metrics", "/auth/me", "/auth/entitlements", "/auth/fgac/effective", "/auth/fgac/entity",
		"/mcp/initialize", "/mcp/tools/list", "/mcp/{database}/initialize", "/mcp/{database}/tools/list",
		"/api/bifrost/status", "/v1/models", "/api/bifrost/autocomplete", "/api/bifrost/events",
		"/graphql/playground", "/nornicdb/search", "/nornicdb/similar", "/nornicdb/graph/{database}/neighborhood",
		"/nornicdb/graph/{database}/expand", "/nornicdb/graph/{database}/path", "/nornicdb/graph/{database}/temporal",
		"/nornicdb/graph/{database}/diff", "/nornicdb/decay", "/nornicdb/embed/stats", "/nornicdb/embed/failures",
		"/nornicdb/embed/status",
		"/admin/stats", "/admin/config", "/admin/replication", "/admin/gpu/status", "/admin/gpu/test", "/admin/retention/status",
	},
}

func TestHTTPAnswerKeepsThePromiseOfTheAuditLog(t *testing.T) {
	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("strict=%v", strict), func(t *testing.T) {
			s, authenticator := setupTestServerWithConfig(t, func(c *Config) { c.RateLimitEnabled = false })
			var routes []routeSpec
			s.routeRegistered = func(route routeSpec) { routes = append(routes, route) }
			handler := s.buildRouter()
			s.routeRegistered = nil
			disk := auditdisk.New()
			logger := diskAuditLogger(t, disk, strict)
			s.SetAuditLogger(logger)

			// Every route behind a permission check, as it is registered.
			placeholders := strings.NewReplacer("{database}", "nornic", "{phase}", "begin", "{username}", "nobody", "{id}", "none", "{transaction}", "none")
			expected := map[string]audit.Change{}
			for kind, paths := range routeKinds {
				for _, path := range paths {
					expected[path] = kind
				}
			}
			seen := map[string]bool{}
			for _, route := range routes {
				seen[route.path] = true
				kind, listed := expected[route.path]
				require.True(t, listed, "%s is not in routeKinds", route.path)
				require.Equal(t, kind, route.changes, route.path)
				path := placeholders.Replace(route.path)
				if strings.HasSuffix(path, "/") && path != "/" {
					path += "nobody"
				}
				token := getAuthToken(t, authenticator, "admin")
				for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
					agent := fmt.Sprintf("agent of %s %s;", method, route.path)
					waits := auditcases.Waits(kind, strict)
					response := answer(t, handler, disk, waits, method, path, "{}", token, agent)
					if waits {
						require.Contains(t, response.durable, agent, "%s %s: the answer came before the line was flushed", method, route.path)
					}
				}
			}
			for _, path := range []string{"/", "/db/", "/mcp", "/graphql", "/auth/roles", "/auth/role-entitlements", "/admin/retention/policies", "/nornicdb/search"} {
				require.True(t, seen[path], "%s was not tested", path)
			}

			// A refusal waits, whatever the route changes.
			reader := getAuthToken(t, authenticator, "reader")
			for _, route := range routes {
				if route.perm != auth.PermAdmin {
					continue
				}
				agent := "refused agent of " + route.path + ";"
				response := answer(t, handler, disk, true, http.MethodGet, strings.TrimSuffix(placeholders.Replace(route.path), "/"), "", reader, agent)
				if response.Code == http.StatusForbidden {
					require.Contains(t, response.durable, agent, route.path)
				}
			}
			require.NoError(t, logger.Close())
		})
	}
}

func TestRouteWithoutDeclarationDoesNotRegister(t *testing.T) {
	s := &Server{}
	require.PanicsWithValue(t, "route /new does not declare what it changes", func() {
		s.registerRouteTable(http.NewServeMux(), []routeSpec{{path: "/new", perm: auth.PermRead, handler: s.handleStatus}})
	})
	require.Equal(t, audit.Unclassified, routeChanges(t.Context()), "a request that came past the table is not classified, and waits")
}

// Only the route table puts a handler behind the permission check.
func TestRouteTableIsTheOnlyWayBehindThePermissionCheck(t *testing.T) {
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	var callers []string
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), entry.Name(), nil, 0)
		require.NoError(t, err)
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(function, func(node ast.Node) bool {
				if selector, ok := node.(*ast.SelectorExpr); ok && selector.Sel.Name == "withAuth" {
					callers = append(callers, function.Name.Name)
				}
				return true
			})
		}
	}
	require.Equal(t, []string{"authenticated"}, callers)
}

func TestAuditFailuresDoNotFillTheMemoryUntilShutdown(t *testing.T) {
	s, _ := setupTestServerWithConfig(t, func(c *Config) { c.RateLimitEnabled = false })
	disk := auditdisk.New()
	logger := diskAuditLogger(t, disk, true)
	s.SetAuditLogger(logger)
	full := errors.New("no space left on device")
	disk.Fail(func([]byte) (int, error) { return 0, full }, nil)
	const refused = 50
	for range refused {
		require.Equal(t, http.StatusUnauthorized, makeRequest(t, s, http.MethodGet, "/status", nil, "").Code)
	}
	err := s.Stop(context.Background())
	require.ErrorIs(t, err, full, "shutdown still reports that the log failed")
	require.Equal(t, 1, strings.Count(err.Error(), full.Error()), "one error for each refused request was kept")
	require.ErrorContains(t, logger.Close(), fmt.Sprintf("%d events were lost", refused))
}
