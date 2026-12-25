package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/adminimport"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// creationServer has a database creator with a list of names, and narrows what
// a creation gave.
func creationServer(t *testing.T) (routes *databaseRoutes, config *nornicdb.Config, creator string, list func() []string) {
	t.Helper()
	var logged synchronizedLogBuffer
	server, users := setupTestServerWithDatabaseConfig(t, func(settings *nornicdb.Config) { config = settings }, func(settings *Config) {
		settings.Logger = slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	})
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("server log: %s", logged.Bytes())
		}
	})
	routes = startDatabaseRoutes(t, server, users)
	return routes, config, databaseCreator(t, routes, "maker"), func() []string { return server.allowlistStore.Allowlist()["maker"] }
}

// databaseCreator adds a role that may create databases and has a list of
// names, and a user of that name who holds it. It returns the user's token.
func databaseCreator(t *testing.T, routes *databaseRoutes, name string) string {
	t.Helper()
	server := routes.server
	require.NoError(t, server.roleStore.CreateRoleWithStores(t.Context(), name, []string{"system", "nornic"}, auth.RoleMutationStores{Allowlist: server.allowlistStore}))
	require.NoError(t, server.roleEntitlementsStore.Set(t.Context(), name, []string{"read", "write", "create", "delete", "schema", "admin"}))
	_, err := routes.users.CreateUser(t.Context(), name, "password123", []auth.Role{auth.Role(name)})
	require.NoError(t, err)
	return getAuthToken(t, routes.users, name)
}

// stagedImport prepares an import of one node and returns its id.
func stagedImport(t *testing.T, config *nornicdb.Config, database string) string {
	t.Helper()
	nodes := filepath.Join(t.TempDir(), "nodes.csv")
	require.NoError(t, os.WriteFile(nodes, []byte(":ID\na\n"), 0o600))
	key, err := nornicdb.ReadStorageEncryptionKey(config.Database.DataDir, config)
	require.NoError(t, err)
	id, _, err := adminimport.StageFullWithKey(t.Context(), config.Database.DataDir, adminimport.Options{DatabaseName: database, NodeSources: []string{"Item=" + nodes}}, key)
	require.NoError(t, err)
	return id
}

// heldWrite holds the first transaction of the store it wraps.
type heldWrite struct {
	storage.Engine
	once             sync.Once
	entered, release chan struct{}
}

func (h *heldWrite) WithStoreTransaction(ctx context.Context, mutate func(storage.Engine) error) error {
	h.once.Do(func() {
		close(h.entered)
		select {
		case <-h.release:
		case <-ctx.Done():
		}
	})
	return auth.WithStoreTransaction(ctx, h.Engine, mutate)
}

// A request repeated after its database was created gives nothing back that an
// administrator has taken away since, unless it creates the database anew.
func TestRepeatedCreationGrantsNothing(t *testing.T) {
	routes, _, creator, list := creationServer(t)
	server := routes.server
	narrow := func(t *testing.T) {
		t.Helper()
		require.NoError(t, server.allowlistStore.SaveRoleDatabases(t.Context(), "maker", []string{"system", "nornic"}))
	}
	overBolt := func(query string) func(*testing.T) error {
		return func(t *testing.T) error {
			_, err := routes.boltRows(t, creator, "system", query)
			return err
		}
	}
	overHTTP := func(path, query string) func(*testing.T) error {
		return func(t *testing.T) error {
			body := map[string]any{"statement": query}
			if !strings.HasSuffix(path, "v2") {
				body = map[string]any{"statements": []map[string]any{body}}
			}
			if response := makeRequest(t, server, http.MethodPost, path, body, "Bearer "+creator); strings.Contains(response.Body.String(), `"message"`) {
				return errors.New(response.Body.String())
			}
			return nil
		}
	}
	for _, test := range []struct {
		name    string
		request func(*testing.T) error
		again   bool // the repetition succeeds
		creates bool // and creates the database anew
	}{
		{name: "bolt", request: overBolt("CREATE DATABASE bolt")},
		{name: "bolt_if_not_exists", request: overBolt("CREATE DATABASE bolt_if_not_exists IF NOT EXISTS"), again: true},
		{name: "bolt_or_replace", request: overBolt("CREATE OR REPLACE DATABASE bolt_or_replace"), again: true, creates: true},
		{name: "bolt_composite", request: overBolt("CREATE COMPOSITE DATABASE bolt_composite ALIAS part FOR DATABASE nornic")},
		{name: "http", request: overHTTP("/db/system/tx/commit", "CREATE DATABASE http")},
		{name: "http_if_not_exists", request: overHTTP("/db/system/tx/commit", "CREATE DATABASE http_if_not_exists IF NOT EXISTS"), again: true},
		{name: "query_api", request: overHTTP("/db/system/query/v2", "CREATE DATABASE query_api")},
	} {
		t.Run(test.name, func(t *testing.T) {
			narrow(t)
			require.NoError(t, test.request(t))
			require.Contains(t, list(), test.name)
			narrow(t)
			err := test.request(t)
			require.Equal(t, test.again, err == nil, "%v", err)
			require.Equal(t, test.creates, len(list()) == 3, "%v", list())
		})
	}
	t.Run("transaction retried by the driver", func(t *testing.T) {
		narrow(t)
		driver, err := neo4j.NewDriverWithContext(routes.bolt, neo4j.BearerAuth(creator))
		require.NoError(t, err)
		defer driver.Close(t.Context())
		session := driver.NewSession(t.Context(), neo4j.SessionConfig{DatabaseName: "system"})
		defer session.Close(t.Context())
		attempts := 0
		_, err = session.ExecuteWrite(t.Context(), func(transaction neo4j.ManagedTransaction) (any, error) {
			attempts++
			result, err := transaction.Run(t.Context(), "CREATE DATABASE retried", nil)
			if err == nil {
				_, err = result.Consume(t.Context())
			}
			if err != nil {
				return nil, err
			}
			require.Contains(t, list(), "retried")
			narrow(t)
			return nil, &neo4j.Neo4jError{Code: "Neo.TransientError.General.TemporarilyUnavailable", Msg: "the answer was lost"}
		})
		require.Error(t, err)
		require.Equal(t, 2, attempts)
		require.NotContains(t, list(), "retried")
	})
	t.Run("qdrant", func(t *testing.T) {
		require.NoError(t, server.allowlistStore.SaveRoleDatabases(t.Context(), "admin", []string{"system", "vectors"}))
		ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+getAuthToken(t, routes.users, "admin")))
		create := func() error {
			_, err := qpb.NewCollectionsClient(routes.grpc).Create(ctx, &qpb.CreateCollection{CollectionName: "vectors", VectorsConfig: &qpb.VectorsConfig{
				Config: &qpb.VectorsConfig_Params{Params: &qpb.VectorParams{Size: 4, Distance: qpb.Distance_Cosine}}}})
			return err
		}
		require.NoError(t, create())
		require.True(t, grantedAccess(server.privilegesStore, []string{"admin"}, "vectors").Read)
		require.NoError(t, server.privilegesStore.SavePrivilege(t.Context(), "admin", "vectors", false, true))
		require.Error(t, create())
		require.False(t, grantedAccess(server.privilegesStore, []string{"admin"}, "vectors").Read)
	})
}

// The publication of an import succeeds when it is repeated. It opens the
// database to its roles once: the first time, or, if that was interrupted, at
// the repetition, and then too to the roles of the user who created it.
func TestRepeatedPublicationGrantsOnce(t *testing.T) {
	for _, completion := range []string{"at once", "by its creator's repetition", "by another user's repetition"} {
		t.Run(completion, func(t *testing.T) {
			routes, config, creator, list := creationServer(t)
			server := routes.server
			id := stagedImport(t, config, "imported")
			publish := func(token string, status int) {
				t.Helper()
				response := makeRequest(t, server, http.MethodPost, "/admin/databases/imports/publish", map[string]string{"database": "imported", "import_id": id}, "Bearer "+token)
				require.Equal(t, status, response.Code, response.Body.String())
			}
			lists := server.allowlistStore
			completes := creator
			if completion != "at once" {
				fault := storagefault.NewMutationFailureEngine(mustSystemStorage(t, server), storagefault.MutationUpdate, errors.New("injected"), 0, auth.WithStoreTransaction)
				fault.ID = "role_db_access:maker"
				privileges := server.privilegesStore
				server.allowlistStore = auth.NewAllowlistStore(fault)
				server.privilegesStore = auth.NewPrivilegesStore(fault)
				require.NoError(t, server.allowlistStore.Load(t.Context()))
				publish(creator, http.StatusInternalServerError)
				require.True(t, server.dbManager.Exists("imported"))
				server.allowlistStore = lists
				server.privilegesStore = privileges
				require.NotContains(t, list(), "imported")
				if completion == "by another user's repetition" {
					completes = databaseCreator(t, routes, "other")
				}
			}
			publish(completes, http.StatusOK)
			require.Contains(t, list(), "imported")
			require.NotContains(t, lists.Allowlist()["other"], "imported")
			publish(creator, http.StatusOK)

			// Another administrator narrows the role; a late repetition by a
			// user who holds it changes nothing.
			_, err := routes.users.CreateUser(t.Context(), "both", "password123", []auth.Role{auth.RoleAdmin, "maker"})
			require.NoError(t, err)
			require.NoError(t, lists.SaveRoleDatabases(t.Context(), "maker", []string{"system", "nornic"}))
			require.NoError(t, server.privilegesStore.SavePrivilege(t.Context(), "maker", "imported", true, false))
			publish(getAuthToken(t, routes.users, "both"), http.StatusOK)
			require.Equal(t, []string{"system", "nornic"}, list())
			require.False(t, grantedAccess(server.privilegesStore, []string{"maker"}, "imported").Write)
			publish(creator, http.StatusForbidden)
		})
	}
}

func TestPublicationRetryAfterGrantCommit(t *testing.T) {
	routes, config, creator, list := creationServer(t)
	s := routes.server
	id := stagedImport(t, config, "imported")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := s.dbManager.PublishPreparedDatabase(ctx, "imported", id, []string{"maker"}, func(ctx context.Context, roles []string) error {
		err := s.allowlistStore.GrantPreparedDatabase(ctx, s.privilegesStore, s.databaseCreatorRoles(roles), "imported", id)
		cancel() // The catalog cannot acknowledge the committed grant.
		return err
	})
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, s.dbManager.PreparedGrantPending("imported", id))
	require.Contains(t, list(), "imported")
	require.True(t, grantedAccess(s.privilegesStore, []string{"maker"}, "imported").Write)
	require.NoError(t, s.allowlistStore.SaveRoleDatabases(t.Context(), "maker", []string{"system", "nornic"}))
	require.NoError(t, s.privilegesStore.SavePrivilege(t.Context(), "maker", "imported", true, false))
	response := makeRequest(t, s, http.MethodPost, "/admin/databases/imports/publish", map[string]string{"database": "imported", "import_id": id}, "Bearer "+creator)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	require.False(t, s.dbManager.PreparedGrantPending("imported", id))
	require.NotContains(t, list(), "imported")
	require.False(t, grantedAccess(s.privilegesStore, []string{"maker"}, "imported").Write)
}

// Two requests publish the same import while the first is still opening the
// database to its roles. The one that created it decides whose roles get it.
func TestOverlappingPublicationsGrantOnce(t *testing.T) {
	routes, config, creator, list := creationServer(t)
	server := routes.server
	other := databaseCreator(t, routes, "other")
	id := stagedImport(t, config, "imported")
	held := &heldWrite{Engine: mustSystemStorage(t, server), entered: make(chan struct{}), release: make(chan struct{})}
	server.allowlistStore = auth.NewAllowlistStore(held)
	require.NoError(t, server.allowlistStore.Load(t.Context()))
	server.privilegesStore = auth.NewPrivilegesStore(held)
	require.NoError(t, server.privilegesStore.Load(t.Context()))
	type answer struct {
		status int
		body   string
	}
	publish := func(token string) <-chan answer {
		done := make(chan answer, 1)
		go func() {
			response := makeRequest(t, server, http.MethodPost, "/admin/databases/imports/publish", map[string]string{"database": "imported", "import_id": id}, "Bearer "+token)
			done <- answer{response.Code, response.Body.String()}
		}()
		return done
	}
	first := publish(creator)
	select {
	case <-held.entered:
	case early := <-first:
		t.Fatalf("the first publication ended before its grant: %+v", early)
	case <-time.After(30 * time.Second):
		t.Fatal("the first publication did not reach its grant")
	}
	second := publish(other)
	select {
	case early := <-second:
		t.Errorf("the second publication did not wait: %+v", early)
	case <-time.After(time.Second):
	}
	close(held.release)
	for name, done := range map[string]<-chan answer{"first": first, "second": second} {
		select {
		case got := <-done:
			if got.status != http.StatusOK {
				t.Errorf("%s publication: %+v", name, got)
			}
		case <-time.After(30 * time.Second):
			t.Fatal(name + " publication did not end")
		}
	}
	require.Contains(t, list(), "imported")
	require.NotContains(t, server.allowlistStore.Allowlist()["other"], "imported")
}

// Users of one role, and of two, create databases at the same time. Every
// creation succeeds and opens its database to its creator's role; of two that
// create the same database one is refused, and its role does not get it.
func TestOverlappingCreations(t *testing.T) {
	routes, _, creator, list := creationServer(t)
	server := routes.server
	tokens := map[string]string{"maker": creator, "other": databaseCreator(t, routes, "other")}
	type answer struct{ role, database, failure string }
	create := func(role, database string, done chan<- answer) {
		response := makeRequest(t, server, http.MethodPost, "/db/system/query/v2", map[string]any{"statement": "CREATE DATABASE " + database}, "Bearer "+tokens[role])
		failure := ""
		if strings.Contains(response.Body.String(), `"message"`) {
			failure = response.Body.String()
		}
		done <- answer{role, database, failure}
	}
	const count = 12
	t.Run("one role", func(t *testing.T) {
		done := make(chan answer, count)
		for i := range count {
			go create("maker", fmt.Sprintf("own%d", i), done)
		}
		for range count {
			got := <-done
			if got.failure != "" {
				t.Errorf("%+v", got)
			}
		}
		for i := range count {
			database := fmt.Sprintf("own%d", i)
			if !slices.Contains(list(), database) || !grantedAccess(server.privilegesStore, []string{"maker"}, database).Write {
				t.Errorf("%s is not open to its creator's role: %v", database, list())
			}
		}
	})
	t.Run("one database", func(t *testing.T) {
		done := make(chan answer, 2*count)
		for i := range count {
			go create("maker", fmt.Sprintf("same%d", i), done)
			go create("other", fmt.Sprintf("same%d", i), done)
		}
		won := map[string]string{}
		for range 2 * count {
			if got := <-done; got.failure == "" {
				require.Empty(t, won[got.database], "%s was created twice", got.database)
				won[got.database] = got.role
			}
		}
		for i := range count {
			database := fmt.Sprintf("same%d", i)
			for role := range tokens {
				if slices.Contains(server.allowlistStore.Allowlist()[role], database) != (won[database] == role) {
					t.Errorf("%s was created by %q; list of %s: %v", database, won[database], role, server.allowlistStore.Allowlist()[role])
				}
			}
		}
	})
}
