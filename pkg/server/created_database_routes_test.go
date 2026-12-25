package server

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/auth"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// Whoever creates a database can use it at once, by whatever way they created
// it, and nobody else can.
func TestCreatorOpensTheNewDatabaseOnEveryWay(t *testing.T) {
	server, users := setupTestServer(t)
	routes := startDatabaseRoutes(t, server, users)
	admin := "Bearer " + getAuthToken(t, users, "admin")
	ok := func(method, path string, body any, authorization string) string {
		t.Helper()
		response := makeRequest(t, server, method, path, body, authorization)
		require.Less(t, response.Code, 300, "%s: %s", path, response.Body.String())
		return response.Body.String()
	}
	role := func(name string, databases ...string) string {
		ok(http.MethodPost, "/auth/roles", map[string]any{"name": name}, admin)
		ok(http.MethodPut, "/auth/role-entitlements", map[string]any{"role": name, "entitlements": []string{"read", "write", "create", "delete", "schema", "admin"}}, admin)
		ok(http.MethodPut, "/auth/access/databases", map[string]any{"role": name, "databases": databases}, admin)
		ok(http.MethodPost, "/auth/users", map[string]any{"username": name, "password": "password123", "roles": []string{name}}, admin)
		return getAuthToken(t, users, name)
	}
	outsider := role("outsider", "system", "nornic")
	// A list of names for admin shows that the administrator gets each database too.
	ok(http.MethodPut, "/auth/access/databases", map[string]any{"role": "admin", "databases": []string{"system", "nornic"}}, admin)

	statements := func(query string) map[string]any {
		return map[string]any{"statements": []map[string]any{{"statement": query}}}
	}
	post := func(t *testing.T, path string, body any, token string) string {
		t.Helper()
		response := makeRequest(t, server, http.MethodPost, path, body, "Bearer "+token)
		text := response.Body.String()
		require.Less(t, response.Code, 300, text)
		require.NotContains(t, text, `"message"`)
		return text
	}
	overBolt := func(query string) func(*testing.T, string) {
		return func(t *testing.T, token string) {
			_, err := routes.boltRows(t, token, "system", query)
			require.NoError(t, err)
		}
	}
	for _, way := range []struct {
		name      string
		composite bool
		create    func(t *testing.T, token string)
	}{
		{name: "bolt", create: overBolt("CREATE DATABASE bolt")},
		{name: "bolt_if_not_exists", create: overBolt("CREATE DATABASE bolt_if_not_exists IF NOT EXISTS")},
		{name: "bolt_or_replace", create: overBolt("CREATE OR REPLACE DATABASE bolt_or_replace")},
		{name: "bolt_composite", composite: true, create: overBolt("CREATE COMPOSITE DATABASE bolt_composite ALIAS part FOR DATABASE nornic")},
		{name: "bolt_transaction", create: func(t *testing.T, token string) {
			driver, err := neo4j.NewDriverWithContext(routes.bolt, neo4j.BearerAuth(token))
			require.NoError(t, err)
			defer driver.Close(t.Context())
			session := driver.NewSession(t.Context(), neo4j.SessionConfig{DatabaseName: "system"})
			defer session.Close(t.Context())
			transaction, err := session.BeginTransaction(t.Context())
			require.NoError(t, err)
			result, err := transaction.Run(t.Context(), "CREATE DATABASE bolt_transaction", nil)
			require.NoError(t, err)
			_, err = result.Consume(t.Context())
			require.NoError(t, err)
			require.NoError(t, transaction.Commit(t.Context()))
		}},
		{name: "http", create: func(t *testing.T, token string) {
			post(t, "/db/system/tx/commit", statements("CREATE DATABASE http"), token)
		}},
		{name: "http_composite", composite: true, create: func(t *testing.T, token string) {
			post(t, "/db/system/tx/commit", statements("CREATE COMPOSITE DATABASE http_composite ALIAS part FOR DATABASE nornic"), token)
		}},
		{name: "http_transaction", create: func(t *testing.T, token string) {
			var opened struct{ Commit string }
			require.NoError(t, json.Unmarshal([]byte(post(t, "/db/system/tx", statements("CREATE DATABASE http_transaction"), token)), &opened))
			address, err := url.Parse(opened.Commit)
			require.NoError(t, err)
			post(t, address.Path, map[string]any{"statements": []any{}}, token)
		}},
		{name: "query_api", create: func(t *testing.T, token string) {
			post(t, "/db/system/query/v2", map[string]any{"statement": "CREATE DATABASE query_api"}, token)
		}},
		{name: "graphql", create: func(t *testing.T, token string) {
			post(t, "/graphql", map[string]any{"query": `mutation { executeCypher(input: {statement: "CREATE DATABASE graphql", database: "nornic"}) { rowCount } }`}, token)
		}},
	} {
		t.Run(way.name, func(t *testing.T) {
			creator := role("creator_"+way.name, "system", "nornic")
			way.create(t, creator)
			require.True(t, server.dbManager.Exists(way.name))
			target := "USE " + way.name + " "
			if way.composite {
				target = "USE " + way.name + ".part "
			}
			_, err := routes.boltRows(t, creator, way.name, target+"CREATE (:Made {by: 'creator'})")
			require.NoError(t, err, "the creator writes")
			rows, err := routes.boltRows(t, creator, way.name, target+"MATCH (n:Made) RETURN n.by LIMIT 1")
			require.NoError(t, err, "the creator reads")
			require.Len(t, rows, 1)
			_, err = routes.boltRows(t, outsider, way.name, target+"MATCH (n:Made) RETURN n.by")
			require.ErrorContains(t, err, "Security.Forbidden")
			require.True(t, server.GetDatabaseAccessModeForRoles([]string{"admin"}).CanAccessDatabase(way.name), "the administrator's list")
		})
	}
	t.Run("qdrant", func(t *testing.T) {
		// The interface admits built-in roles only, and only names their list has.
		ok(http.MethodPut, "/auth/access/databases", map[string]any{"role": "editor", "databases": []string{"qdrant"}}, admin)
		ok(http.MethodPost, "/auth/users", map[string]any{"username": "vectors", "password": "password123", "roles": []string{string(auth.RoleEditor)}}, admin)
		ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+getAuthToken(t, users, "vectors")))
		_, err := qpb.NewCollectionsClient(routes.grpc).Create(ctx, &qpb.CreateCollection{CollectionName: "qdrant", VectorsConfig: &qpb.VectorsConfig{
			Config: &qpb.VectorsConfig_Params{Params: &qpb.VectorParams{Size: 4, Distance: qpb.Distance_Cosine}}}})
		require.NoError(t, err)
		_, err = qpb.NewPointsClient(routes.grpc).Count(ctx, &qpb.CountPoints{CollectionName: "qdrant"})
		require.NoError(t, err)
		require.True(t, server.GetDatabaseAccessModeForRoles([]string{"admin"}).CanAccessDatabase("qdrant"), "the administrator's list")
	})
	t.Run("no new database", func(t *testing.T) {
		_, err := routes.boltRows(t, outsider, "system", "CREATE DATABASE bolt IF NOT EXISTS")
		require.NoError(t, err)
		_, err = routes.boltRows(t, outsider, "bolt", "RETURN 1")
		require.True(t, err != nil && strings.Contains(err.Error(), "Security.Forbidden"), "naming an existing database opens nothing: %v", err)
	})
}
