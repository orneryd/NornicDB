package server

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// opensOverHTTP reports whether the user reads, and writes, the database.
func opensOverHTTP(t *testing.T, server *Server, user, database string) (reads, writes bool) {
	t.Helper()
	run := func(statement string) bool {
		response := makeRequest(t, server, http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{"statements": []map[string]any{{"statement": statement}}}, basicAuthorization(user))
		refused := response.Code == http.StatusForbidden || strings.Contains(response.Body.String(), "Security.Forbidden")
		require.True(t, refused || response.Code == http.StatusOK && strings.Contains(response.Body.String(), `"errors":[]`), "%d %s", response.Code, response.Body.String())
		return !refused
	}
	return run("MATCH (n) RETURN count(n)"), run("CREATE (:Written)")
}

// A role that replication creates in the store of a running server opens its
// databases there at once: nothing has to start or load again, also when the
// server becomes the leader.
func TestRunningServerDecidesByReplicatedRoles(t *testing.T) {
	server, users := setupTestServer(t)
	_, err := users.CreateUser(t.Context(), "worker", "password123", []auth.Role{"tenant"})
	require.NoError(t, err)
	reads, _ := opensOverHTTP(t, server, "worker", "nornic")
	require.False(t, reads)

	// Another server creates the role; its log is applied to this one's store.
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	primaryLog, err := replication.NewStorageAdapterWithWAL(engine, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, primaryLog.Close()) })
	primary := replication.NewStandaloneReplicator(replication.DefaultConfig(), primaryLog)
	require.NoError(t, primary.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, primary.Shutdown()) })
	system := storage.NewNamespacedEngine(replication.NewReplicatedEngine(engine, primary, 0), "system")
	require.NoError(t, auth.NewRoleStore(system).CreateRoleWithStores(t.Context(), "tenant", []string{"nornic"}, auth.RoleMutationStores{}))
	require.NoError(t, primaryLog.FlushWAL())
	entries, err := primaryLog.GetWALEntries(0, 100)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	standbyLog, err := replication.NewStorageAdapterWithWAL(server.db.GetBaseStorageForManager(), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, standbyLog.Close()) })
	_, err = replication.NewWALApplier(standbyLog).ApplyBatch(t.Context(), entries)
	require.NoError(t, err)

	admin := basicAuthorization("admin")
	require.Equal(t, []string{"nornic"}, listsOverHTTP(t, server, admin)["tenant"])
	require.Contains(t, decodeBody[[]string](t, server, http.MethodGet, "/auth/roles", nil, admin, http.StatusOK), "tenant")
	response := makeRequest(t, server, http.MethodPut, "/auth/role-entitlements", map[string]any{"role": "tenant", "entitlements": []string{"read"}}, admin)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	reads, writes := opensOverHTTP(t, server, "worker", "nornic")
	require.True(t, reads, "the list that came with the role")
	require.False(t, writes)
}

// unreadableRecords is a store in which the records of one kind can't be read.
type unreadableRecords struct {
	storage.Engine
	prefix string
}

func (e *unreadableRecords) GetInnerEngine() storage.Engine { return e.Engine }

func (e *unreadableRecords) StreamNodesWithOptions(ctx context.Context, options storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if e.prefix != "" && options.Prefix == e.prefix {
		return errors.New("the records can't be read")
	}
	return e.Engine.StreamNodesWithOptions(ctx, options, visit)
}

// After an online restore the server decides by the restored roles, lists,
// privileges and entitlements, not by those from before. What it can't read
// grants nothing until it can; the answer says so, and no restart is needed.
func TestRestoreDecidesByTheRestoredRoles(t *testing.T) {
	for _, test := range []struct{ name, prefix, failed string }{
		{"all readable", "", ""},
		{"roles", "role:", "roles"},
		{"databases of the roles", "role_db_access:", "databases of the roles"},
		{"database privileges", "db_priv:", "database privileges"},
		{"entitlements of the roles", "role_entitlement:", "entitlements of the roles"},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, users := setupTestServer(t)
			admin := basicAuthorization("admin")
			change := func(method, path string, body any, status int) string {
				t.Helper()
				response := makeRequest(t, server, method, path, body, admin)
				require.Equal(t, status, response.Code, response.Body.String())
				return response.Body.String()
			}
			tenant := func(write bool) {
				t.Helper()
				change(http.MethodPost, "/auth/roles", map[string]any{"name": "tenant", "databases": []string{"nornic"}}, http.StatusCreated)
				change(http.MethodPut, "/auth/role-entitlements", map[string]any{"role": "tenant", "entitlements": []string{"read", "write"}}, http.StatusOK)
				change(http.MethodPut, "/auth/access/privileges", []map[string]any{{"role": "tenant", "database": "nornic", "read": true, "write": write}}, http.StatusOK)
			}
			tenant(false)
			_, err := users.CreateUser(t.Context(), "worker", "password123", []auth.Role{"tenant"})
			require.NoError(t, err)
			reads, writes := opensOverHTTP(t, server, "worker", "nornic")
			require.True(t, reads)
			require.False(t, writes)
			backup := filepath.Join(t.TempDir(), "roles.backup")
			require.NoError(t, server.db.Backup(t.Context(), backup))

			// Afterwards the role is replaced by one that may write, and another comes.
			change(http.MethodDelete, "/auth/roles/tenant", nil, http.StatusOK)
			tenant(true)
			change(http.MethodPut, "/auth/users/worker", map[string]any{"roles": []string{"tenant"}}, http.StatusOK)
			change(http.MethodPost, "/auth/roles", map[string]any{"name": "later"}, http.StatusCreated)
			_, writes = opensOverHTTP(t, server, "worker", "nornic")
			require.True(t, writes)

			if test.failed != "" {
				system := &unreadableRecords{Engine: mustSystemStorage(t, server)}
				server.roleStore, server.allowlistStore = auth.NewRoleStore(system), auth.NewAllowlistStore(system)
				server.privilegesStore, server.roleEntitlementsStore = auth.NewPrivilegesStore(system), auth.NewRoleEntitlementsStore(system)
				require.NoError(t, errors.Join(server.roleStore.Load(t.Context()), server.allowlistStore.Load(t.Context()),
					server.privilegesStore.Load(t.Context()), server.roleEntitlementsStore.Load(t.Context())))
				_, writes = opensOverHTTP(t, server, "worker", "nornic")
				require.True(t, writes)
				system.prefix = test.prefix
				require.Contains(t, change(http.MethodPost, "/admin/restore", map[string]any{"path": backup}, http.StatusInternalServerError), "the "+test.failed+" can't be read, and until they can ")
				reads, writes = opensOverHTTP(t, server, "worker", "nornic")
				require.False(t, reads)
				require.False(t, writes)
				system.prefix = ""
			} else {
				change(http.MethodPost, "/admin/restore", map[string]any{"path": backup}, http.StatusOK)
			}
			reads, writes = opensOverHTTP(t, server, "worker", "nornic")
			require.True(t, reads)
			require.False(t, writes, "the privilege from the backup")
			names := decodeBody[[]string](t, server, http.MethodGet, "/auth/roles", nil, admin, http.StatusOK)
			require.True(t, slices.Contains(names, "tenant") && !slices.Contains(names, "later"), "%v", names)
		})
	}
}
