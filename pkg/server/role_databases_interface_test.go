package server

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func listsOverHTTP(t *testing.T, server *Server, admin string) map[string][]string {
	t.Helper()
	lists := make(map[string][]string)
	for _, row := range decodeBody[[]roleDatabasesJSON](t, server, http.MethodGet, "/auth/access/databases", nil, admin, http.StatusOK) {
		require.NotNil(t, row.Databases, "no database is [], never null")
		lists[row.Role] = row.Databases
	}
	return lists
}

func TestRoleDatabasesInterface(t *testing.T) {
	server, users := setupTestServer(t)
	admin := "Bearer " + getAuthToken(t, users, "admin")
	all := []string{"*"}
	require.Equal(t, map[string][]string{"admin": all, "editor": all, "viewer": all}, listsOverHTTP(t, server, admin))

	type created struct {
		Name      string   `json:"name"`
		Databases []string `json:"databases"`
	}
	for _, test := range []struct {
		body map[string]any
		want created
	}{
		{map[string]any{"name": "Nothing_yet"}, created{"nothing_yet", []string{}}},
		{map[string]any{"name": "null", "databases": nil}, created{"null", []string{}}},
		{map[string]any{"name": "star", "databases": all}, created{"star", all}},
		{map[string]any{"name": "tenant", "databases": []string{"a", "b"}}, created{"tenant", []string{"a", "b"}}},
		{map[string]any{"name": "closed", "databases": []string{}}, created{"closed", []string{}}},
	} {
		require.Equal(t, test.want, decodeBody[created](t, server, http.MethodPost, "/auth/roles", test.body, admin, http.StatusCreated))
		require.Equal(t, test.want.Databases, listsOverHTTP(t, server, admin)[test.want.Name])
	}
	refused := func(method, path string, body any, message string) {
		t.Helper()
		before := listsOverHTTP(t, server, admin)
		response := makeRequest(t, server, method, path, body, admin)
		require.Equal(t, http.StatusBadRequest, response.Code, response.Body.String())
		require.Contains(t, response.Body.String(), "Neo.ClientError.Request.InvalidFormat")
		require.Contains(t, response.Body.String(), message)
		require.Equal(t, before, listsOverHTTP(t, server, admin))
	}
	mixed := []string{"*", "a"}
	refused(http.MethodPost, "/auth/roles", map[string]any{"name": "mixed", "databases": mixed}, "must be the only entry")
	require.False(t, server.roleStore.Exists("mixed"))
	const path = "/auth/access/databases"
	refused(http.MethodPut, path, map[string]any{"role": "tenant", "databases": mixed}, "must be the only entry")
	refused(http.MethodPut, path, map[string]any{"role": "tenant"}, "databases")
	refused(http.MethodPut, path, map[string]any{"role": "tenant", "databases": nil}, "databases")
	refused(http.MethodPut, path, map[string]any{"mappings": []map[string]any{{"role": "closed", "databases": all}, {"role": "tenant"}}}, "databases")

	status := decodeBody[map[string]string](t, server, http.MethodPut, path, map[string]any{"mappings": []map[string]any{
		{"role": "closed", "databases": all}, {"role": "tenant", "databases": []string{}}, {"role": "nothing_yet", "databases": []string{"no_such_database"}},
	}}, admin, http.StatusOK)
	require.Equal(t, "updated", status["status"])
	lists := listsOverHTTP(t, server, admin)
	require.Equal(t, all, lists["closed"])
	require.Equal(t, []string{}, lists["tenant"])
	// A name without a database is kept, and opens the database once it exists.
	require.Equal(t, []string{"no_such_database"}, lists["nothing_yet"])

	// A role whose record is gone is shown as one that opens nothing.
	system := mustSystemStorage(t, server)
	require.NoError(t, system.DeleteNode(t.Context(), "role_db_access:star"))
	require.NoError(t, server.allowlistStore.Load(t.Context()))
	require.Equal(t, []string{}, listsOverHTTP(t, server, admin)["star"])
}

// No route gives a role that nobody named, and the answer says that the user
// has none.
func TestCreatedUserHasOnlyNamedRoles(t *testing.T) {
	server, users := setupTestServer(t)
	admin := "Bearer " + getAuthToken(t, users, "admin")
	for name, body := range map[string]map[string]any{"missing": {}, "null": {"roles": nil}, "empty": {"roles": []string{}}, "viewer": {"roles": []string{"viewer"}}} {
		body["username"], body["password"] = name, "password123"
		created := decodeBody[struct {
			Roles  []string `json:"roles"`
			Notice string   `json:"notice"`
		}](t, server, http.MethodPost, "/auth/users", body, admin, http.StatusCreated)
		if name == "viewer" {
			require.Equal(t, []string{"viewer"}, created.Roles)
			require.Empty(t, created.Notice)
			continue
		}
		require.Equal(t, []string{}, created.Roles, name)
		require.Contains(t, created.Notice, "no role", name)
	}
	user, err := users.CreateUser(t.Context(), "embedded", "password123", nil)
	require.NoError(t, err)
	require.Empty(t, user.Roles)
	stored, err := mustSystemStorage(t, server).GetNode(t.Context(), "user:embedded")
	require.NoError(t, err)
	require.Equal(t, "[]", stored.Properties["roles"])
}

// CREATE DATABASE opens the new database to the administrator's and the
// creator's roles, and says so when it can't.
func TestCreateDatabaseGrantIsKeptOrReported(t *testing.T) {
	server, users := setupTestServer(t)
	admin := "Bearer " + getAuthToken(t, users, "admin")
	system := mustSystemStorage(t, server)
	require.NoError(t, server.roleStore.CreateRoleWithStores(t.Context(), "maker", []string{"system"}, auth.RoleMutationStores{Allowlist: server.allowlistStore}))
	require.NoError(t, server.roleEntitlementsStore.Set(t.Context(), "maker", []string{"read", "write", "admin", "schema", "create", "delete"}))
	_, err := users.CreateUser(t.Context(), "maker", "password123", []auth.Role{"maker", "no-such-role"})
	require.NoError(t, err)
	maker := getAuthToken(t, users, "maker")

	var made sync.WaitGroup
	names := []string{"made0", "made1", "made2", "made3"}
	codes := make([]string, len(names))
	for i, name := range names {
		made.Go(func() { codes[i] = txErrorCode(t, server, "system", maker, "CREATE DATABASE "+name) })
	}
	made.Wait()
	require.Equal(t, make([]string, len(names)), codes)
	lists := listsOverHTTP(t, server, admin)
	require.Equal(t, []string{"*"}, lists["admin"])
	require.ElementsMatch(t, append([]string{"system"}, names...), lists["maker"])

	fault := storagefault.NewMutationFailureEngine(system, storagefault.MutationUpdate, errors.New("injected"), 0, auth.WithStoreTransaction)
	fault.ID = "role_db_access:maker"
	server.allowlistStore = auth.NewAllowlistStore(fault)
	require.NoError(t, server.allowlistStore.Load(t.Context()))
	response := makeRequest(t, server, http.MethodPost, "/db/system/tx/commit", map[string]any{"statements": []map[string]any{{"statement": "CREATE DATABASE unopened"}}}, "Bearer "+maker)
	require.Contains(t, response.Body.String(), "Database 'unopened' was created, but it could not be added")
	require.True(t, server.dbManager.Exists("unopened"))
	routes := startDatabaseRoutes(t, server, users)
	_, err = routes.boltRows(t, maker, "system", "CREATE DATABASE unopened_over_bolt")
	require.ErrorContains(t, err, "Database 'unopened_over_bolt' was created, but it could not be added")
	require.ErrorContains(t, err, "Neo.DatabaseError.General.UnknownError")
	require.True(t, server.dbManager.Exists("unopened_over_bolt"))
}

// A server that opens a store of an earlier version, and one that restores an
// older backup while running, keep the access the roles had there.
func TestRestoredOlderBackupKeepsItsRolesAccess(t *testing.T) {
	var logged synchronizedLogBuffer
	server, users := setupTestServerWithConfig(t, func(config *Config) { config.Logger = slog.New(slog.NewJSONHandler(&logged, nil)) })
	admin := "Bearer " + getAuthToken(t, users, "admin")
	system := mustSystemStorage(t, server)
	for _, role := range []string{"unlisted", "listed", "damaged", "star"} {
		require.NoError(t, server.roleStore.CreateRole(t.Context(), role), role)
	}
	// Back to what an earlier version stores: no mark, no flag.
	replace := func(id storage.NodeID, databases string) {
		require.NoError(t, system.DeleteNode(t.Context(), id))
		_, err := system.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"_RoleDbAccess", "_System"}, Properties: map[string]any{"databases": databases}})
		require.NoError(t, err)
	}
	require.NoError(t, system.DeleteNode(t.Context(), "role_db_access_explicit"))
	require.NoError(t, system.DeleteNode(t.Context(), "role_db_access:unlisted"))
	replace("role_db_access:admin", `[]`)
	replace("role_db_access:listed", `["other"]`)
	replace("role_db_access:damaged", `[`)
	replace("role_db_access:star", `["other","*"]`) // a database that is really called "*"
	backup := filepath.Join(t.TempDir(), "older.backup")
	require.NoError(t, server.db.Backup(t.Context(), backup))

	require.NoError(t, server.allowlistStore.Load(t.Context()))
	server.settleRoleDatabases(t.Context(), server.allowlistStore)
	require.NoError(t, server.allowlistStore.SaveMappings(t.Context(), map[string][]string{"unlisted": {}, "listed": {"nornic"}, "viewer": {}}))
	loggedBefore := len(logged.Bytes())
	response := makeRequest(t, server, http.MethodPost, "/admin/restore", map[string]any{"path": backup}, admin)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())

	all := []string{"*"}
	want := map[string][]string{"admin": all, "editor": all, "viewer": all, "unlisted": all, "listed": {"other"}, "damaged": {}, "star": {"other"}}
	require.Equal(t, want, listsOverHTTP(t, server, admin))
	reloaded := auth.NewAllowlistStore(system)
	require.NoError(t, reloaded.Load(t.Context()))
	update, err := reloaded.WriteExplicitAccess(t.Context())
	require.NoError(t, err)
	require.Empty(t, update, "the restored store was updated at once")
	restoreLog := string(logged.Bytes()[loggedBefore:])
	require.Contains(t, restoreLog, "role opens no database until its databases are set")
	require.Contains(t, restoreLog, `"role":"damaged"`)
	require.Contains(t, restoreLog, `"roles":["admin","unlisted"]`)
	require.Equal(t, 1, strings.Count(restoreLog, "server.rbac.star_database_lost"), "one line at the update")
	require.Contains(t, restoreLog, `"roles":["star"]`)
}

// A first sign-in through an identity provider gives the roles its claims
// name, as far as they exist here, and nothing else.
func TestIdentityProviderSignInOpensOnlyItsRoles(t *testing.T) {
	for _, test := range []struct {
		name, claims string
		roles        []string
		opens        map[string]bool
	}{
		{"no role claim", ``, []string{}, nil},
		{"null claim", `,"roles":null`, []string{}, nil},
		{"empty claim", `,"roles":[]`, []string{}, nil},
		{"unknown role", `,"roles":["sales","role_admin"]`, []string{}, nil},
		{"custom role", `,"roles":["Tenant","sales"]`, []string{"tenant"}, map[string]bool{"first_db": true}},
		{"viewer", `,"roles":["viewer"]`, []string{"viewer"}, map[string]bool{"first_db": true, "second_db": true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			provider := &fakeServerOAuthProvider{accessToken: "fixture-access-token", expiresIn: 3600}
			issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/oauth2/v1/userinfo" {
					provider.serve(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"sub":"subject-1","preferred_username":"worker","email":"worker@example.invalid"` + test.claims + `}`))
			}))
			t.Cleanup(issuer.Close)
			for key, value := range map[string]string{
				"NORNICDB_AUTH_PROVIDER": "oauth", "NORNICDB_OAUTH_ISSUER": issuer.URL, "NORNICDB_OAUTH_CLIENT_ID": "roles-test",
				"NORNICDB_OAUTH_CLIENT_SECRET": "provider-client-secret", "NORNICDB_OAUTH_CALLBACK_URL": "http://127.0.0.1:7474/auth/oauth/callback",
				"NORNICDB_FGAC_REQUIRE_LOCAL_USER": "false",
			} {
				t.Setenv(key, value)
			}
			var logged synchronizedLogBuffer
			server, users := setupTestServerWithConfig(t, func(config *Config) { config.Logger = slog.New(slog.NewJSONHandler(&logged, nil)) })
			routes := startDatabaseRoutes(t, server, users)
			require.NoError(t, server.roleStore.CreateRoleWithStores(t.Context(), "tenant", []string{"first_db", "nornic"}, auth.RoleMutationStores{Allowlist: server.allowlistStore}))
			require.NoError(t, server.roleEntitlementsStore.Set(t.Context(), "tenant", []string{"read"}))
			routes.create(t, "first_db")
			routes.create(t, "second_db")

			signIns := 0
			for range 2 {
				// The callback exchanges the code; its session token is the
				// bearer token of HTTP and Bolt.
				token := signInThroughHTTPOAuth(t, server.buildRouter())
				signIns++
				me := decodeBody[struct {
					Roles []string `json:"roles"`
				}](t, server, http.MethodGet, "/auth/me", nil, "Bearer "+token, http.StatusOK)
				require.Equal(t, test.roles, me.Roles)
				for _, database := range []string{"first_db", "second_db"} {
					const read = "MATCH (n:Doc) RETURN n.content"
					rows, err := routes.boltRows(t, token, database, read)
					response := makeRequest(t, server, http.MethodPost, "/db/"+database+"/tx/commit", map[string]any{"statements": []map[string]any{{"statement": read}}}, "Bearer "+token)
					overHTTP := strings.Contains(response.Body.String(), "content of "+database)
					if test.opens[database] {
						require.NoError(t, err)
						require.Len(t, rows, 1)
						require.True(t, overHTTP, response.Body.String())
						continue
					}
					require.ErrorContains(t, err, "Security.Forbidden")
					require.False(t, overHTTP, response.Body.String())
					if len(test.roles) == 0 {
						require.ErrorContains(t, err, "has no role")
						require.Contains(t, response.Body.String(), "has no role")
					}
				}
			}
			warnings := 0
			for line := range strings.Lines(string(logged.Bytes())) {
				if !strings.Contains(line, "signed-in user has no role") {
					continue
				}
				warnings++
				var entry map[string]any
				require.NoError(t, json.Unmarshal([]byte(line), &entry))
				require.Equal(t, "worker", entry["username"])
				require.NotContains(t, line, "example.invalid")
				require.NotContains(t, line, "subject-1")
			}
			if len(test.roles) == 0 {
				require.Equal(t, signIns, warnings, "one line for each sign-in")
			} else {
				require.Zero(t, warnings)
			}
		})
	}
}

// Accounts that exist keep the roles stored for them, whatever a later
// sign-in's claims say: an administrator may have given or taken them.
func TestIdentityProviderSignInKeepsStoredRoles(t *testing.T) {
	provider := &fakeServerOAuthProvider{accessToken: "fixture-access-token", expiresIn: 3600}
	server, router := setupHTTPOAuthProvider(t, provider)
	signInThroughHTTPOAuth(t, router)
	for _, roles := range [][]auth.Role{{auth.RoleViewer}, {}} {
		require.NoError(t, server.auth.UpdateRoles(t.Context(), "oauthuser", roles))
		signInThroughHTTPOAuth(t, router)
		user, err := server.auth.GetUser("oauthuser")
		require.NoError(t, err)
		require.Equal(t, roles, user.Roles)
	}
}
