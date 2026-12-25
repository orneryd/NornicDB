package server

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// opened runs every route to database and returns what each one gave: true
// for the database's content, false for a refusal. Anything else fails.
func (r *databaseRoutes) opened(t *testing.T, token, database string) map[string]bool {
	t.Helper()
	const read = "MATCH (n:Doc) RETURN n.content AS content"
	content := "content of " + database
	opened := make(map[string]bool)
	overBolt := func(route, session, query string) {
		rows, err := r.boltRows(t, token, session, query)
		if err != nil {
			require.Contains(t, err.Error(), "Security.Forbidden", route)
		}
		opened[route] = err == nil && len(rows) == 1 && rows[0].Values[0] == content
	}
	overBolt("Bolt session", database, read)
	overBolt("Bolt USE", "nornic", "USE "+database+" "+read)
	overBolt("Bolt composite", "routes_all", "USE routes_all."+database+" "+read)

	rows, err := r.boltRows(t, token, "nornic", "SHOW DATABASES")
	require.True(t, err == nil || strings.Contains(err.Error(), "Security.Forbidden"), "%v", err)
	opened["Bolt SHOW DATABASES"] = slices.ContainsFunc(rows, func(row *neo4j.Record) bool { return row.Values[0] == database })

	overHTTP := func(route, path string, body any) {
		response := makeRequest(t, r.server, http.MethodPost, path, body, "Bearer "+token)
		opened[route] = strings.Contains(response.Body.String(), content)
		if !opened[route] {
			text := response.Body.String()
			require.True(t, strings.Contains(text, "Forbidden") || strings.Contains(text, "not allowed") || strings.Contains(text, `"isError":true`) || strings.Contains(text, "has no role"), "%s: %d %s", route, response.Code, text)
		}
	}
	statements := func(query string) map[string]any {
		return map[string]any{"statements": []map[string]any{{"statement": query}}}
	}
	overHTTP("HTTP transaction", "/db/"+database+"/tx/commit", statements(read))
	overHTTP("HTTP open transaction", "/db/"+database+"/tx", statements(read))
	overHTTP("HTTP USE", "/db/nornic/tx/commit", statements("USE "+database+" "+read))
	overHTTP("HTTP query API", "/db/"+database+"/query/v2", map[string]any{"statement": read})
	overHTTP("GraphQL", "/graphql", map[string]any{"query": `{ cypher(input: {statement: "` + read + `", database: "` + database + `"}) { rows } }`})
	overHTTP("MCP argument", "/mcp/tools/call", map[string]any{"name": "recall", "arguments": map[string]any{"database": database, "type": []string{"Doc"}, "limit": 2}})
	overHTTP("MCP address", "/mcp/"+database+"/tools/call", map[string]any{"name": "recall", "arguments": map[string]any{"type": []string{"Doc"}, "limit": 2}})

	// The search answers with its hits; what counts here is its admission.
	search := makeRequest(t, r.server, http.MethodPost, "/nornicdb/search", map[string]any{"query": "content", "database": database}, "Bearer "+token)
	opened["search"] = search.Code != http.StatusForbidden
	if opened["search"] {
		require.Equal(t, http.StatusOK, search.Code, search.Body.String())
	}
	return opened
}

// The Qdrant interface reads the same lists. Its method check knows only the
// built-in roles' permissions, so a built-in role carries each kind of list.
func TestQdrantOpensWhatTheRolesListSays(t *testing.T) {
	server, users := setupTestServer(t)
	routes := startDatabaseRoutes(t, server, users)
	routes.create(t, "listed_db")
	routes.create(t, "other_db")
	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+getAuthToken(t, users, "reader")))
	for _, list := range [][]string{{auth.AllDatabases}, {"listed_db"}, {}} {
		require.NoError(t, server.allowlistStore.SaveRoleDatabases(t.Context(), "viewer", list))
		if !slices.Contains(server.dbManager.ListDatabaseNames(), "later_db") {
			routes.create(t, "later_db")
		}
		collections, err := qpb.NewCollectionsClient(routes.grpc).List(ctx, &qpb.ListCollectionsRequest{})
		require.NoError(t, err)
		for _, database := range []string{"listed_db", "other_db", "later_db"} {
			open := slices.Equal(list, []string{auth.AllDatabases}) || slices.Contains(list, database)
			_, err := qpb.NewPointsClient(routes.grpc).Count(ctx, &qpb.CountPoints{CollectionName: database})
			if open {
				require.NoError(t, err, "%v opens %s", list, database)
			} else {
				require.Equal(t, codes.PermissionDenied, status.Code(err), "%v opens %s: %v", list, database, err)
			}
			require.Equal(t, open, slices.ContainsFunc(collections.Collections, func(c *qpb.CollectionDescription) bool { return c.Name == database }), "%v shows %s", list, database)
		}
	}
}

// Every kind of role, on every route, opens what its list says: two databases
// of which one is listed, and one created after the roles.
func TestEveryRouteOpensWhatTheRolesListSays(t *testing.T) {
	server, users := setupTestServer(t)
	routes := startDatabaseRoutes(t, server, users)
	admin := "Bearer " + getAuthToken(t, users, "admin")
	for _, database := range []string{"listed_db", "other_db"} {
		routes.create(t, database)
	}
	system := mustSystemStorage(t, server)
	role := func(name string, body map[string]any) {
		body["name"] = name
		response := makeRequest(t, server, http.MethodPost, "/auth/roles", body, admin)
		require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
		response = makeRequest(t, server, http.MethodPut, "/auth/role-entitlements", map[string]any{"role": name, "entitlements": []string{"read", "write"}}, admin)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	}
	role("everything", map[string]any{"databases": []string{"*"}})
	role("without_databases", map[string]any{})
	role("listed", map[string]any{"databases": []string{"nornic", "routes_all", "listed_db"}})
	role("closed", map[string]any{"databases": []string{}})
	role("unlisted", map[string]any{})
	role("damaged", map[string]any{})
	require.NoError(t, system.DeleteNode(t.Context(), "role_db_access:unlisted"))
	record, err := system.GetNode(t.Context(), "role_db_access:damaged")
	require.NoError(t, err)
	record.Properties = map[string]any{"role": "damaged", "databases": "[", "all_databases": true}
	require.NoError(t, system.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: record}))
	require.NoError(t, server.allowlistStore.Load(t.Context()))

	routes.create(t, "later_db")
	constituents := []multidb.ConstituentRef{}
	for _, database := range []string{"listed_db", "other_db", "later_db"} {
		constituents = append(constituents, multidb.ConstituentRef{Alias: database, DatabaseName: database, Type: "local", AccessMode: "read_write"})
	}
	require.NoError(t, server.dbManager.CreateCompositeDatabase(t.Context(), "routes_all", constituents))

	all := map[string]bool{"listed_db": true, "other_db": true, "later_db": true}
	listed := map[string]bool{"listed_db": true}
	for _, test := range []struct {
		user  string
		roles []string
		opens map[string]bool
	}{
		{"u-everything", []string{"everything"}, all},
		{"u-listed", []string{"listed"}, listed},
		{"u-closed", []string{"closed"}, nil},
		{"u-without-databases", []string{"without_databases"}, nil},
		{"u-unlisted", []string{"unlisted"}, nil},
		{"u-damaged", []string{"damaged"}, nil},
		{"u-listed-and-closed", []string{"listed", "closed", "without_databases", "unlisted", "damaged"}, listed},
		{"u-listed-and-everything", []string{"listed", "everything"}, all},
		{"u-viewer", []string{"viewer"}, all},
		{"u-without-role", []string{}, nil},
	} {
		t.Run(test.user, func(t *testing.T) {
			response := makeRequest(t, server, http.MethodPost, "/auth/users", map[string]any{"username": test.user, "password": "password123", "roles": test.roles}, admin)
			require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
			token := getAuthToken(t, users, test.user)
			for database := range all {
				opened := routes.opened(t, token, database)
				require.Len(t, opened, 12)
				for route, open := range opened {
					require.Equal(t, test.opens[database], open, "%s to %s", route, database)
				}
			}
		})
	}
}

// A user without a role learns why nothing opens, on every protocol.
func TestAccountWithoutRoleIsTold(t *testing.T) {
	server, users := setupTestServer(t)
	routes := startDatabaseRoutes(t, server, users)
	admin := "Bearer " + getAuthToken(t, users, "admin")
	response := makeRequest(t, server, http.MethodPost, "/auth/users", map[string]any{"username": "newcomer", "password": "password123"}, admin)
	require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
	require.Contains(t, response.Body.String(), `"roles":[]`)
	require.Contains(t, response.Body.String(), `"notice":"This account has no role, so it opens no database.`)
	token := getAuthToken(t, users, "newcomer")
	const told = "This account has no role, so it opens no database."

	_, err := routes.boltRows(t, token, "nornic", "RETURN 1")
	require.ErrorContains(t, err, told)
	_, err = qpb.NewPointsClient(routes.grpc).Count(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token)), &qpb.CountPoints{CollectionName: "nornic"})
	require.ErrorContains(t, err, told)
	for _, path := range []string{"/db/nornic/tx/commit", "/db/nornic/query/v2", "/nornicdb/search", "/graphql", "/mcp/tools/call"} {
		response := makeRequest(t, server, http.MethodPost, path, map[string]any{}, "Bearer "+token)
		require.Equal(t, http.StatusForbidden, response.Code, path)
		require.Contains(t, response.Body.String(), told, path)
	}
	response = makeRequest(t, server, http.MethodGet, "/auth/me", nil, "Bearer "+token)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	require.Contains(t, response.Body.String(), `"roles":[]`)

	// Roles given afterwards count at once, and an empty list takes them all.
	put := func(body map[string]any) {
		response := makeRequest(t, server, http.MethodPut, "/auth/users/newcomer", body, admin)
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	}
	put(map[string]any{"roles": []string{"viewer"}})
	_, err = routes.boltRows(t, token, "nornic", "RETURN 1")
	require.NoError(t, err)
	put(map[string]any{"disabled": false})
	_, err = routes.boltRows(t, token, "nornic", "RETURN 1")
	require.NoError(t, err, "without the field the user keeps the roles")
	put(map[string]any{"roles": []string{}})
	_, err = routes.boltRows(t, token, "nornic", "RETURN 1")
	require.ErrorContains(t, err, told)
}

func decodeBody[T any](t *testing.T, server *Server, method, path string, body any, authorization string, status int) T {
	t.Helper()
	response := makeRequest(t, server, method, path, body, authorization)
	require.Equal(t, status, response.Code, response.Body.String())
	var value T
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &value))
	return value
}
