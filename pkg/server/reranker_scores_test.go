package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/nornicgrpc"
	gen "github.com/orneryd/nornicdb/pkg/nornicgrpc/gen"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// rerankWays is a server with a reranker over HTTP that scores a document by the word in it,
// and every way to ask it: Cypher, POST /nornicdb/search and gRPC.
type rerankWays struct {
	t          *testing.T
	server     *Server
	database   string
	token      string
	scores     map[string]float64 // a document without one is not answered
	set        func(search.Reranker)
	reranker   search.Reranker
	connection *grpc.ClientConn
	service    *search.Service
	bolt       neo4j.DriverWithContext
	asked      int
	steps      int // the depth of the first step, if not 5
}

// newRerankWays has the nodes first and second, both labelled Two and the first One, too. With
// more nodes, all of them have the label Three.
func newRerankWays(t *testing.T, more ...string) *rerankWays {
	t.Helper()
	ways := &rerankWays{t: t}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Documents []string }
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			return
		}
		results := []map[string]any{}
		for index, document := range request.Documents {
			for word, score := range ways.scores {
				if strings.Contains(document, word) {
					results = append(results, map[string]any{"index": index, "relevance_score": score})
				}
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	t.Cleanup(provider.Close)
	server, authenticator := setupTestServer(t)
	server.db.SetDbConfigResolver(func(string) (int, float64) { return 2, 0 })
	server.db.SetEmbedConfigForDB(nil)
	server.db.SetEmbedder(fixedSearchEmbedder{})
	ways.server, ways.database = server, server.dbManager.DefaultDatabaseName()
	engine, err := server.dbManager.GetStorage(ways.database)
	require.NoError(t, err)
	for id, labels := range map[string][]string{"first": {"One", "Two", "Three"}, "second": {"Two", "Three"}} {
		y := map[string]float32{"first": 0, "second": 0.2}[id]
		_, err = engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: labels, Properties: map[string]any{"content": "alpha document " + id}, ChunkEmbeddings: [][]float32{{1, y}}})
		require.NoError(t, err)
	}
	for index, id := range more {
		addThree(t, engine, id, 0.4+0.2*float32(index))
	}
	require.NoError(t, server.db.BuildSearchIndexes(t.Context()))
	service, err := server.db.GetOrCreateSearchService(ways.database, engine)
	require.NoError(t, err)
	service.SetSearchResultCachePolicy(0, 0)
	ways.service = service
	ways.reranker = search.NewCrossEncoder(&search.CrossEncoderConfig{Enabled: true, APIURL: provider.URL + "/rerank", Model: "stand-in", Timeout: 5 * time.Second})
	ways.set = func(r search.Reranker) {
		server.db.SetRerankerResolver(func(string) search.Reranker { return r })
		server.db.SetSearchReranker(r)
		service.SetReranker(r)
	}
	ways.token = "Bearer " + getAuthToken(t, authenticator, "admin")
	api, err := nornicgrpc.NewService(nornicgrpc.Config{RerankEnabled: true, DefaultDatabase: ways.database}, func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil },
		func(_ context.Context, query string) ([]string, error) { return []string{query}, nil }, service)
	require.NoError(t, err)
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	gen.RegisterNornicSearchServer(grpcServer, api)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	ways.connection, err = grpc.NewClient("passthrough:///rerank", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = ways.connection.Close() })
	return ways
}

func (w *rerankWays) cypher(statement string) (columns []string, rows [][]any) {
	w.t.Helper()
	// The result cache would answer the same statement again: each has a number of its own.
	numbered := strings.Contains(statement, " RETURN ")
	if w.asked++; numbered {
		statement += fmt.Sprintf(", %d AS call", w.asked)
	}
	columns, rows = w.same(statement)
	if numbered {
		columns = columns[:len(columns)-1]
		for index := range rows {
			rows[index] = rows[index][:len(columns)]
		}
	}
	return columns, rows
}

// same asks exactly this statement, so that the result cache may answer it.
func (w *rerankWays) same(statement string) (columns []string, rows [][]any) {
	w.t.Helper()
	response := makeRequest(w.t, w.server, http.MethodPost, "/db/"+w.database+"/tx/commit", map[string]any{"statements": []any{map[string]any{"statement": statement}}}, w.token)
	var body struct {
		Results []struct {
			Columns []string
			Data    []struct{ Row []any }
		}
		Errors []any
	}
	require.NoError(w.t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Empty(w.t, body.Errors, statement)
	for _, row := range body.Results[0].Data {
		rows = append(rows, row.Row)
	}
	return body.Results[0].Columns, rows
}

func (w *rerankWays) http(label string) (hits []map[string]any, header http.Header) {
	w.t.Helper()
	response := makeRequest(w.t, w.server, http.MethodPost, "/nornicdb/search", map[string]any{"query": "alpha", "limit": 5, "labels": []string{label}}, w.token)
	require.Equal(w.t, http.StatusOK, response.Code)
	require.NoError(w.t, json.Unmarshal(response.Body.Bytes(), &hits), "the body is the list of the hits")
	return hits, response.Header()
}

const rerankWaysCandidates = "{id: 'first', content: 'alpha document first', score: 1.0}, {id: 'second', content: 'alpha document second', score: 0.9}"

// A minimum rejects what the reranker rejects, also a single candidate and candidates whose
// scores are alike; and cross_score is never the score that was given.
func TestRerankMinimumIsComparedWithTheReranker(t *testing.T) {
	ways := newRerankWays(t)
	ways.set(ways.reranker)
	for name, scores := range map[string]map[string]float64{
		"one candidate": {"first": .01}, "far below": {"first": .01, "second": .01}, "close": {"first": .50, "second": .54},
	} {
		t.Run(name, func(t *testing.T) {
			ways.t, ways.scores = t, scores
			label, candidates := "Two", rerankWaysCandidates
			if len(scores) == 1 {
				label, candidates = "One", strings.SplitAfter(candidates, "}")[0]
			}
			_, rows := ways.cypher("CALL db.rerank({query: 'alpha', candidates: [" + candidates + "]}) YIELD id, cross_score, final_score RETURN id, cross_score, final_score")
			require.Len(t, rows, len(scores))
			for _, row := range rows {
				require.Equal(t, []any{scores[row[0].(string)], scores[row[0].(string)]}, row[1:])
			}
			_, rows = ways.cypher("CALL db.rerank({query: 'alpha', rerankMinScore: 0.6, candidates: [" + candidates + "]}) YIELD id RETURN id")
			require.Empty(t, rows)
			_, rows = ways.cypher("CALL db.rretrieve({query: 'alpha', limit: 5, rerankMinScore: 0.6, types: ['" + label + "']}) YIELD node RETURN node.content")
			require.Empty(t, rows)
		})
	}
}

// A client written before the reranker's score had a field of its own goes on working.
func TestEarlierRerankClientsStillWork(t *testing.T) {
	ways := newRerankWays(t)
	ways.scores = map[string]float64{"first": .20, "second": .90}
	ways.set(ways.reranker)
	earlier := []string{"id", "content", "original_rank", "new_rank", "bi_score", "cross_score", "final_score"}
	call := "CALL db.rerank({query: 'alpha', candidates: [" + rerankWaysCandidates + "]})"

	// The earlier columns, in their places and with their types, without YIELD and by name.
	want := []any{"second", "alpha document second", 2.0, 1.0, .9, .9, .9}
	columns, rows := ways.cypher(call)
	require.Equal(t, append(slices.Clone(earlier), "final_score_source"), columns)
	require.Equal(t, want, rows[0][:len(earlier)])
	names := strings.Join(earlier, ", ")
	columns, rows = ways.cypher(call + " YIELD " + names + " RETURN " + names)
	require.Equal(t, earlier, columns)
	require.Equal(t, want, rows[0])
	columns, rows = ways.cypher("CALL db.rretrieve({query: 'alpha', limit: 5})")
	require.Equal(t, []string{"node", "score", "rrf_score", "vector_rank", "bm25_rank", "search_method", "fallback_triggered", "fallback_reason", "query_chunks_searched", "query_chunks_total", "matches"}, columns[:11])
	require.Equal(t, []string{"rerank_score"}, columns[11:])
	require.Equal(t, .9, rows[0][1])

	// The HTTP body, read into what a client declared before.
	response := makeRequest(t, ways.server, http.MethodPost, "/nornicdb/search", map[string]any{"query": "alpha", "limit": 5}, ways.token)
	var hits []struct {
		Node struct {
			ID         string         `json:"id"`
			Labels     []string       `json:"labels"`
			Properties map[string]any `json:"properties"`
		} `json:"node"`
		Score      *float64 `json:"score"`
		RRFScore   *float64 `json:"rrf_score"`
		VectorRank *int     `json:"vector_rank"`
		BM25Rank   *int     `json:"bm25_rank"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &hits))
	require.Len(t, hits, 2)
	require.Equal(t, "second", hits[0].Node.ID)
	for _, hit := range hits {
		require.True(t, hit.Score != nil && hit.RRFScore != nil && hit.VectorRank != nil && hit.BM25Rank != nil)
	}

	// A gRPC client made from the proto before: SearchHit has no field 12.
	file := protodesc.ToFileDescriptorProto(gen.File_pkg_nornicgrpc_proto_nornicdb_search_proto)
	for _, message := range file.MessageType {
		if message.GetName() == "SearchHit" {
			message.Field = slices.DeleteFunc(message.Field, func(field *descriptorpb.FieldDescriptorProto) bool { return field.GetNumber() == 12 })
			message.OneofDecl = nil
			require.Len(t, message.Field, 11)
		}
	}
	before, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	require.NoError(t, err)
	answer := dynamicpb.NewMessage(before.Messages().ByName("SearchTextResponse"))
	require.NoError(t, ways.connection.Invoke(t.Context(), gen.NornicSearch_SearchText_FullMethodName, &gen.SearchTextRequest{Query: "alpha", Limit: 5}, answer))
	list := answer.Get(answer.Descriptor().Fields().ByName("hits")).List()
	require.Equal(t, 2, list.Len())
	first := list.Get(0).Message()
	require.Equal(t, "second", first.Get(first.Descriptor().Fields().ByName("node_id")).String())
	require.InDelta(t, .9, first.Get(first.Descriptor().Fields().ByName("score")).Float(), 1e-6)
	encoded, err := proto.Marshal(answer)
	require.NoError(t, err)
	require.NotEmpty(t, encoded)
}
