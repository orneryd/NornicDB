package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/graphql"
	"github.com/orneryd/nornicdb/pkg/heimdall"
	"github.com/orneryd/nornicdb/pkg/mcp"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/nornicgrpc"
	gen "github.com/orneryd/nornicdb/pkg/nornicgrpc/gen"
	"github.com/orneryd/nornicdb/pkg/storage"
	watcher "github.com/orneryd/nornicdb/plugins/heimdall"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
)

// Every transport receives the same guided object over the same graph. A
// temporal boundary distinguishes actual traversal from ignoring the option.
func TestGuidedRetrievalTransports(t *testing.T) {
	s, auth := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, auth, "admin")
	db := s.dbManager.DefaultDatabaseName()
	engine, err := s.dbManager.GetStorage(db)
	require.NoError(t, err)
	ctx := t.Context()
	for _, id := range []storage.NodeID{"root", "via", "target", "decoy"} {
		_, err := engine.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"Procedure"}, Properties: map[string]any{"title": string(id), "content": "maintenance inventory"}})
		require.NoError(t, err)
	}
	for _, link := range [][3]string{{"root", "via", "START"}, {"via", "target", "NEXT"}} {
		require.NoError(t, engine.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(link[2]), StartNode: storage.NodeID(link[0]), EndNode: storage.NodeID(link[1]), Type: link[2], Properties: map[string]any{"validFrom": "2026-01-01", "validTo": "2027-01-01"}}))
	}
	require.NoError(t, s.db.BuildSearchIndexes(ctx))
	svc, err := s.db.GetOrCreateSearchService(db, engine)
	require.NoError(t, err)
	rpc, err := nornicgrpc.NewService(nornicgrpc.Config{DefaultDatabase: db}, nil, nil, svc)
	require.NoError(t, err)
	g := graphql.NewHandler(s.db, s.dbManager)
	m := mcp.NewServer(s.db, nil)
	router := newHeimdallDBRouter(s.db, s.dbManager, nil)
	t.Cleanup(router.Close)
	plugin := &watcher.WatcherPlugin{}
	action := plugin.Actions()["search"]
	pair := func(at string) map[string]any {
		return map[string]any{"type": "NEXT", "firstType": "START", "startId": "root", "asOf": at}
	}
	for _, tc := range []struct {
		name     string
		guided   map[string]any
		enabled  bool
		expected []string
	}{
		{"disabled", pair("2026-06-01"), false, nil},
		{"active", pair("2026-06-01"), true, []string{"via", "target"}},
		{"expired", pair("2027-01-01"), true, nil},
		{"breadth-first", map[string]any{"startId": storage.NodeElementID(db, "target"), "type": "NEXT", "maxDepth": 2, "direction": "incoming"}, true, []string{"via"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(config.EnvGuidedTraversalEnabled, strconv.FormatBool(tc.enabled))
			request := map[string]any{"query": "inventory", "limit": 2, "guided": tc.guided}
			t.Run("http", func(t *testing.T) {
				rec := makeRequest(t, s, http.MethodPost, "/nornicdb/search", request, token)
				if !tc.enabled {
					require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
					return
				}
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				var rows []*nornicdb.SearchResult
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &rows))
				var ids []string
				for _, row := range rows {
					ids = append(ids, string(row.Node.ID))
				}
				require.Equal(t, tc.expected, ids)
			})
			t.Run("mcp", func(t *testing.T) {
				result, err := m.CallTool(ctx, mcp.ToolDiscover, request)
				if !tc.enabled {
					require.ErrorContains(t, err, "disabled")
					return
				}
				require.NoError(t, err)
				var ids []string
				for _, hit := range result.(mcp.DiscoverResult).Results {
					ids = append(ids, hit.Title)
				}
				require.Equal(t, tc.expected, ids)
			})
			t.Run("grpc", func(t *testing.T) {
				raw, err := json.Marshal(request)
				require.NoError(t, err)
				var req gen.SearchTextRequest
				require.NoError(t, protojson.Unmarshal(raw, &req))
				resp, err := rpc.SearchText(ctx, &req)
				if !tc.enabled {
					require.Equal(t, codes.InvalidArgument, status.Code(err))
					return
				}
				require.NoError(t, err)
				var ids []string
				for _, hit := range resp.Hits {
					ids = append(ids, hit.NodeId)
				}
				require.Equal(t, tc.expected, ids)
			})
			t.Run("heimdall", func(t *testing.T) {
				result, err := action.Handler(heimdall.ActionContext{Context: heimdallAuthDisabled(), Database: router, Params: request})
				require.NoError(t, err)
				if !tc.enabled {
					require.False(t, result.Success)
					require.Contains(t, result.Message, "disabled")
					return
				}
				require.True(t, result.Success, result.Message)
				var ids []string
				for _, hit := range result.Data["results"].([]heimdall.SearchResult) {
					ids = append(ids, hit.ID)
				}
				require.Equal(t, tc.expected, ids)
			})
			t.Run("graphql", func(t *testing.T) {
				body, err := json.Marshal(map[string]any{"query": `query ($guide:JSON){search(query:"inventory",options:{limit:2,guided:$guide}) { results { node { id } } }}`, "variables": map[string]any{"guide": tc.guided}})
				require.NoError(t, err)
				req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				g.ServeHTTP(rec, req)
				if !tc.enabled {
					require.Contains(t, rec.Body.String(), "disabled")
					return
				}
				var resp struct {
					Data struct {
						Search struct {
							Results []struct{ Node struct{ ID string } }
						}
					}
					Errors []any
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
				require.Empty(t, resp.Errors, rec.Body.String())
				var ids []string
				for _, hit := range resp.Data.Search.Results {
					ids = append(ids, hit.Node.ID)
				}
				require.Equal(t, tc.expected, ids)
			})
		})
	}

	t.Run("missing-query-vector", func(t *testing.T) {
		t.Setenv(config.EnvGuidedTraversalEnabled, "true")
		guided := pair("2026-06-01")
		guided["fields"] = true
		rec := makeRequest(t, s, http.MethodPost, "/nornicdb/search", map[string]any{"query": "inventory", "limit": 2, "guided": guided}, token)
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		guide, err := structpb.NewStruct(guided)
		require.NoError(t, err)
		_, err = rpc.SearchText(ctx, &gen.SearchTextRequest{Query: "inventory", Limit: 2, Guided: guide})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})
	t.Run("http-continuation", func(t *testing.T) {
		t.Setenv(config.EnvGuidedTraversalEnabled, "true")
		guided := pair("2026-06-01")
		post := func(request map[string]any, code int) string {
			rec := makeRequest(t, s, http.MethodPost, "/nornicdb/search", request, token)
			require.Equal(t, code, rec.Code, rec.Body.String())
			return rec.Body.String()
		}
		var page struct {
			QID     string
			Results []*nornicdb.SearchResult
		}
		start := post(map[string]any{"query": "inventory", "limit": 2, "n": 1, "guided": guided}, 200)
		require.NoError(t, json.Unmarshal([]byte(start), &page))
		require.Len(t, page.Results, 1)
		require.Equal(t, "via", page.Results[0].Node.ID)
		require.NotEmpty(t, page.QID)
		post(map[string]any{"qid": page.QID, "n": 1, "guided": guided}, 400)
		pull := post(map[string]any{"qid": page.QID, "n": 1}, 200)
		require.NoError(t, json.Unmarshal([]byte(pull), &page))
		require.Len(t, page.Results, 1)
		require.Equal(t, "target", page.Results[0].Node.ID)
		post(map[string]any{"query": "inventory", "limit": 2, "n": 1, "mode": "id", "guided": guided}, 400)
	})
	t.Run("grpc-continuation", func(t *testing.T) {
		t.Setenv(config.EnvGuidedTraversalEnabled, "true")
		guided, err := structpb.NewStruct(pair("2026-06-01"))
		require.NoError(t, err)
		first, err := rpc.SearchText(ctx, &gen.SearchTextRequest{Query: "inventory", Limit: 2, N: 1, Guided: guided})
		require.NoError(t, err)
		require.Len(t, first.Hits, 1)
		require.Equal(t, "via", first.Hits[0].NodeId)
		require.NotEmpty(t, first.Qid)
		_, err = rpc.SearchText(ctx, &gen.SearchTextRequest{Qid: first.Qid, N: 1, Guided: guided})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		second, err := rpc.SearchText(ctx, &gen.SearchTextRequest{Qid: first.Qid, N: 1})
		require.NoError(t, err)
		require.Len(t, second.Hits, 1)
		require.Equal(t, "target", second.Hits[0].NodeId)
	})
}
