package server

import (
	"net/http"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/retention"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestGDPRDatabaseSelection(t *testing.T) {
	t.Run("shared", func(t *testing.T) { checkGDPRDatabaseSelection(t, nil) })
	t.Run("isolated", func(t *testing.T) {
		checkGDPRDatabaseSelection(t, map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated})
	})
}

func checkGDPRDatabaseSelection(t *testing.T, options map[string]string) {
	t.Helper()
	s, accounts := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, accounts, "admin")
	ctx := t.Context()
	require.NoError(t, s.dbManager.CreateDatabase(ctx, multidb.DatabaseCreateRequest{Name: "second", Options: options}))
	primary := s.dbManager.DefaultDatabaseName()
	for _, name := range []string{primary, "second"} {
		engine, err := s.dbManager.GetStorage(name)
		require.NoError(t, err)
		for _, subject := range []string{"erase", "hide", "keep"} {
			_, err = engine.CreateNode(ctx, &storage.Node{ID: storage.NodeID(subject), Labels: []string{"Person"}, Properties: map[string]any{"owner_id": subject, "email": name + "@example.org"}})
			require.NoError(t, err)
		}
	}
	for _, format := range []string{"json", "csv"} {
		body := map[string]any{"user_id": "erase", "format": format}
		for _, name := range []string{primary, "second"} {
			path := "/gdpr/export"
			if name != primary && format == "json" {
				path = "/gdpr/second/export"
			} else if name != primary {
				body["database"] = name
			}
			resp := makeRequest(t, s, http.MethodPost, path, body, token)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			require.Equal(t, name, resp.Header().Get("X-NornicDB-Database"))
			require.Contains(t, resp.Body.String(), name+"@example.org")
			require.Equal(t, 1, strings.Count(resp.Body.String(), "@example.org"))
			if format == "json" {
				require.Contains(t, resp.Body.String(), `"database":"`+name+`"`)
			}
		}
	}
	for _, action := range []string{"export", "delete"} {
		resp := makeRequest(t, s, http.MethodPost, "/gdpr/second/"+action, map[string]any{"database": primary, "user_id": "erase", "confirm": true}, token)
		require.Equal(t, http.StatusBadRequest, resp.Code, resp.Body.String())
	}
	for _, invalid := range []string{"system", "missing"} {
		resp := makeRequest(t, s, http.MethodPost, "/gdpr/delete", map[string]any{"database": invalid, "user_id": "erase", "confirm": true}, token)
		require.GreaterOrEqual(t, resp.Code, 400)
	}
	for _, subject := range []string{"hide", "erase"} {
		resp := makeRequest(t, s, http.MethodPost, "/gdpr/second/delete", map[string]any{"user_id": subject, "confirm": true, "anonymize": subject == "hide"}, token)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		require.Contains(t, resp.Body.String(), `"database":"second"`)
	}
	second, err := s.dbManager.GetStorage("second")
	require.NoError(t, err)
	_, err = second.GetNode(ctx, "erase")
	require.ErrorIs(t, err, storage.ErrNotFound)
	hidden, err := second.GetNode(ctx, "hide")
	require.NoError(t, err)
	require.NotContains(t, hidden.Properties, "email")
	require.NotEqual(t, "hide", hidden.Properties["owner_id"])
	_, err = second.GetNode(ctx, "keep")
	require.NoError(t, err)
	for _, id := range []storage.NodeID{"erase", "hide"} {
		node, err := s.db.GetStorage().GetNode(ctx, id)
		require.NoError(t, err)
		require.Equal(t, primary+"@example.org", node.Properties["email"])
	}
}

func TestGDPRDatabaseAuthorization(t *testing.T) {
	s, _ := setupTestServer(t)
	require.NoError(t, s.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "named"}))
	principals := setupBoundaryReadPrincipals(t, s)
	for _, action := range []string{"export", "delete"} {
		handler := s.handleGDPRExport
		if action == "delete" {
			handler = s.handleGDPRDelete
		}
		denied := boundaryHandlerRequest(t, http.MethodPost, "/gdpr/named/"+action, map[string]any{"user_id": "boundary_default_reader", "confirm": true}, principals["boundary_default_reader"], func(w http.ResponseWriter, r *http.Request) {
			r.SetPathValue("database", "named")
			handler(w, r)
		})
		require.Equal(t, http.StatusForbidden, denied.Code, denied.Body.String())
	}
	allowed := boundaryHandlerRequest(t, http.MethodPost, "/gdpr/export", map[string]any{"user_id": "boundary_named_reader", "database": "named"}, principals["boundary_named_reader"], s.handleGDPRExport)
	require.Equal(t, http.StatusOK, allowed.Code, allowed.Body.String())
	require.Equal(t, "named", allowed.Header().Get("X-NornicDB-Database"))
}

func TestGDPRNamedAliasRespectsHoldAndNeverQueuesDefaultErasure(t *testing.T) {
	s, accounts := setupRetentionTestServer(t)
	ctx := t.Context()
	token := "Bearer " + getAuthToken(t, accounts, "admin")
	require.NoError(t, s.dbManager.CreateDatabase(ctx, multidb.DatabaseCreateRequest{Name: "tenant"}))
	require.NoError(t, s.dbManager.CreateAlias(ctx, "local_alias", "tenant"))
	engine, err := s.dbManager.GetStorage("tenant")
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &storage.Node{ID: "subject", Labels: []string{"Person"}, Properties: map[string]any{"owner_id": "subject"}})
	require.NoError(t, err)
	manager := s.db.GetRetentionManager()
	require.NotNil(t, manager)
	require.NoError(t, manager.PlaceLegalHold(&retention.LegalHold{ID: "case", SubjectIDs: []string{"subject"}}))
	body := map[string]any{"user_id": "subject", "confirm": true}
	path := "/gdpr/local_alias/delete"
	held := makeRequest(t, s, http.MethodPost, path, body, token)
	require.Equal(t, http.StatusConflict, held.Code, held.Body.String())
	_, err = engine.GetNode(ctx, "subject")
	require.NoError(t, err)
	require.NoError(t, manager.ReleaseLegalHold("case"))
	done := makeRequest(t, s, http.MethodPost, path, body, token)
	require.Equal(t, http.StatusOK, done.Code, done.Body.String())
	require.Equal(t, "tenant", done.Header().Get("X-NornicDB-Database"))
	require.Empty(t, manager.ListErasureRequests())
	_, err = engine.GetNode(ctx, "subject")
	require.ErrorIs(t, err, storage.ErrNotFound)
	sweep := makeRequest(t, s, http.MethodPost, "/admin/retention/sweep", nil, token)
	require.Equal(t, http.StatusOK, sweep.Code, sweep.Body.String())
	require.Contains(t, sweep.Body.String(), `"database":"`+s.dbManager.DefaultDatabaseName()+`"`)
}

func TestGDPRSelectedDatabaseWithFineGrainedSelfGrants(t *testing.T) {
	s, users := setupTestServer(t)
	require.NoError(t, s.initializeFineGrainedRuntime(t.Context()))
	admin := getAuthToken(t, users, "admin")
	reader := getAuthToken(t, users, "reader")
	claims, err := users.ValidateToken(reader)
	require.NoError(t, err)
	require.NoError(t, s.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "tenant"}))
	// The bootstrap PUBLIC role already has ACCESS ON HOME DATABASE.
	require.NoError(t, s.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "unassigned"}))
	id, _ := s.dbManager.DatabaseIdentity("tenant")
	require.NotEmpty(t, id)
	editFineGrainedCatalog(t, s, admin, func(c *auth.FineGrainedCatalog) {
		rules := []auth.FineGrainedEntitlement{
			{ID: "gdpr-tenant", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, DatabaseID: id}},
			{ID: "gdpr-own-export", Action: "dbms.gdpr.self.export", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}},
			{ID: "gdpr-own-delete", Action: "dbms.gdpr.self.delete", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDBMS}},
		}
		c.Definitions = append(c.Definitions, rules...)
		if c.Assignments == nil {
			c.Assignments = make(map[string][]string)
		}
		c.Assignments[auth.NormalizeRoleName(string(auth.RoleViewer))] = []string{rules[0].ID, rules[1].ID, rules[2].ID}
	})
	for _, op := range []string{"export", "delete"} {
		for _, tc := range []struct {
			path, user string
			status     int
		}{
			{"/gdpr/unassigned/", claims.Sub, http.StatusForbidden},
			{"/gdpr/tenant/", "other", http.StatusForbidden},
			{"/gdpr/tenant/", claims.Sub, http.StatusOK},
		} {
			resp := makeRequest(t, s, http.MethodPost, tc.path+op, map[string]any{"user_id": tc.user, "confirm": true}, "Bearer "+reader)
			require.Equal(t, tc.status, resp.Code, "%s %s %s %s", tc.path, op, tc.user, resp.Body.String())
			if tc.status == http.StatusOK {
				require.Equal(t, "tenant", resp.Header().Get("X-NornicDB-Database"))
			}
		}
	}
}

// Both route forms must document the same request and scoped response.
func TestGDPROpenAPIScopedRoutes(t *testing.T) {
	type ref struct {
		Ref string `yaml:"$ref"`
	}
	var spec struct {
		Paths map[string]struct {
			Post struct {
				RequestBody ref `yaml:"requestBody"`
				Responses   map[string]ref
			}
		}
		Components struct {
			Requests  map[string]any `yaml:"requestBodies"`
			Responses map[string]struct{ Headers map[string]any }
		}
	}
	data := readDocumentationFile(t, "docs/api-reference/openapi.yaml")
	require.NoError(t, yaml.Unmarshal([]byte(data), &spec))
	for op, key := range map[string]string{"export": "GDPRExport", "delete": "GDPRDelete"} {
		require.Contains(t, spec.Components.Requests, key)
		require.Contains(t, spec.Components.Responses[key].Headers, "X-NornicDB-Database")
		for _, prefix := range []string{"/gdpr/", "/gdpr/{database}/"} {
			post := spec.Paths[prefix+op].Post
			require.Equal(t, "#/components/requestBodies/"+key, post.RequestBody.Ref)
			require.Equal(t, "#/components/responses/"+key, post.Responses["200"].Ref)
		}
	}
}
