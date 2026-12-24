package server

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestSearchCompositeAlias(t *testing.T) {
	s, users := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, users, "admin")
	const database = "searchtenant"
	const selection = "searchcomp.tenant"
	require.NoError(t, s.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: database}))
	require.NoError(t, s.dbManager.CreateAlias(t.Context(), "tenant_alias", database))
	require.NoError(t, s.dbManager.CreateCompositeDatabase(t.Context(), "searchcomp", []multidb.ConstituentRef{
		{Alias: "tenant", DatabaseName: database, Type: "local", AccessMode: "read"},
		{Alias: "indirect", DatabaseName: "tenant_alias", Type: "local", AccessMode: "read"},
		{Alias: "remote", DatabaseName: database, Type: "remote", AccessMode: "read", URI: "http://remote.example"},
	}))
	engine, err := s.dbManager.GetStorage(database)
	require.NoError(t, err)
	// Complete the managed initial build before populating the fixture; its
	// later explicit build must not race an asynchronously scheduled one.
	svc, err := s.db.EnsureSearchIndexes(t.Context(), database, engine, nornicdb.SearchIndexBuildWait)
	require.NoError(t, err)
	for _, id := range []storage.NodeID{"first", "second"} {
		_, err = engine.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Article"}, Properties: map[string]any{"title": "composite search probe", "draft": "undisclosed"}})
		require.NoError(t, err)
	}
	require.NoError(t, svc.BuildIndexes(t.Context()))

	var want []any
	requestSearchLifecycle(t, s, token, map[string]any{"database": database, "query": "probe"}, http.StatusOK, &want)
	require.Len(t, want, 2)
	for _, name := range []string{selection, "searchcomp.INDIRECT"} {
		var hits []any
		requestSearchLifecycle(t, s, token, map[string]any{"database": name, "query": "probe"}, http.StatusOK, &hits)
		require.Equal(t, want, hits)
		require.False(t, s.db.GetDatabaseSearchStatus(name).Initialized, "must reuse the constituent service")
	}
	requestSearchLifecycle(t, s, token, map[string]any{"database": "searchcomp.remote", "query": "probe"}, http.StatusBadRequest, nil)
	requestSearchLifecycle(t, s, token, map[string]any{"database": "searchcomp.missing", "query": "probe"}, http.StatusNotFound, nil)

	var first, last searchLifecyclePage
	requestSearchLifecycle(t, s, token, map[string]any{"database": selection, "query": "probe", "n": 1}, http.StatusOK, &first)
	require.NotEmpty(t, first.QID)
	require.Len(t, first.Results, 1)
	requestSearchLifecycle(t, s, token, map[string]any{"database": s.dbManager.DefaultDatabaseName(), "qid": first.QID, "n": 1}, http.StatusBadRequest, nil)
	requestSearchLifecycle(t, s, token, map[string]any{"database": selection, "qid": first.QID, "n": 1}, http.StatusOK, &last)
	require.Empty(t, last.QID)
	require.Len(t, last.Results, 1)
	require.Equal(t, want, append(first.Results, last.Results...))

	// Selecting a constituent requires access to the composite and permission
	// to search the physical database. Its property policy still applies.
	dbID, _ := s.dbManager.DatabaseIdentity(database)
	compositeID, _ := s.dbManager.DatabaseIdentity("searchcomp")
	search := graphDatabaseGrant("database.search.execute", dbID)
	access := graphDatabaseGrant("database.access", compositeID)
	for _, tc := range []struct {
		grants []auth.FineGrainedEntitlement
		want   int
	}{
		{[]auth.FineGrainedEntitlement{search}, http.StatusForbidden},
		{[]auth.FineGrainedEntitlement{access}, http.StatusForbidden},
		{[]auth.FineGrainedEntitlement{access, search}, http.StatusOK},
	} {
		grants := append(graphArticleGrants(dbID), tc.grants...)
		principal := fineGrainedGraphPrincipal(t, s, "graph_reader", grants...)
		req := fineGrainedGraphRequest("", principal, `{"database":"searchcomp.tenant","query":"probe"}`)
		req.URL.Path = "/nornicdb/search"
		response := httptest.NewRecorder()
		s.handleSearch(response, req)
		require.Equal(t, tc.want, response.Code, response.Body.String())
		if tc.want == http.StatusOK {
			require.Contains(t, response.Body.String(), "composite search probe")
		}
		require.NotContains(t, response.Body.String(), "undisclosed")
	}
}
