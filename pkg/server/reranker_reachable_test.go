package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gen "github.com/orneryd/nornicdb/pkg/nornicgrpc/gen"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A reranker can be reached if its server answers, whatever it says about a health address that it
// needn't have: a hosted one wants its key at every address, and then says 404. Only no answer, or
// a server that says itself that it can't (5xx), is an outage. Whether the key is right is shown by
// the rerank.
func TestARerankerCanBeReachedIfItsServerAnswers(t *testing.T) {
	ways := newRerankWays(t)
	var key atomic.Value // that the server wants
	var healthStatus, health, calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rerank := strings.HasSuffix(r.URL.Path, "/v1/rerank")
		if !rerank {
			health.Add(1)
		}
		if r.Header.Get("Authorization") != "Bearer "+key.Load().(string) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if !rerank {
			w.WriteHeader(int(healthStatus.Load()))
			return
		}
		calls.Add(1)
		var request struct{ Documents []string }
		_ = json.NewDecoder(r.Body).Decode(&request)
		results := []map[string]any{}
		for index, document := range request.Documents {
			score := 0.1
			if strings.Contains(document, "second") {
				score = 0.9
			}
			results = append(results, map[string]any{"index": index, "relevance_score": score})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	t.Cleanup(provider.Close)
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	for _, c := range []struct {
		name, url, key string
		status         int
		reranked       bool
	}{
		{"no health address", provider.URL, "right", http.StatusNotFound, true},
		{"it is loading", provider.URL, "right", http.StatusServiceUnavailable, false},
		{"and then there", provider.URL, "right", http.StatusOK, true},
		{"another key", provider.URL, "wrong", http.StatusNotFound, false},
		{"nobody answers", closed.URL, "right", http.StatusOK, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			ways.t = t
			key.Store("right")
			healthStatus.Store(int32(c.status))
			ways.set(search.NewCrossEncoder(&search.CrossEncoderConfig{Enabled: true, APIURL: c.url + "/v1/rerank", APIKey: c.key, Model: "stand-in", Timeout: 5 * time.Second}))
			grpcClient := rerankWaysGRPC(t, ways)
			want, reason := "first", "rerank_failed"
			if c.reranked {
				want, reason = "second", ""
			}
			for _, way := range []string{"db.rretrieve", "db.rretrieveGraph", "HTTP", "gRPC"} {
				health.Store(0)
				calls.Store(0)
				var first, said string
				switch way {
				case "HTTP":
					hits, header := ways.http("Two")
					require.Len(t, hits, 2)
					content, err := json.Marshal(hits[0])
					require.NoError(t, err)
					first, said = string(content), header.Get("X-NornicDB-Search-Fallback-Reason")
				case "gRPC":
					answer, err := grpcClient.SearchText(t.Context(), &gen.SearchTextRequest{Query: "alpha", Limit: 5, Labels: []string{"Two"}})
					require.NoError(t, err)
					require.Len(t, answer.Hits, 2)
					first, said = answer.Hits[0].NodeId, answer.FallbackReason
				default:
					_, rows := ways.cypher("CALL " + way + "({query: 'alpha', limit: 5, types: ['Two']}) YIELD node, fallback_reason RETURN node.content, fallback_reason")
					require.Len(t, rows, 2)
					first, said = rows[0][0].(string), rows[0][1].(string)
				}
				t.Logf("WAY %s, %s: reason %q, health %d, reranks %d, first %.60s", c.name, way, said, health.Load(), calls.Load(), first)
				assert.Contains(t, first, want, way)
				assert.Equal(t, reason, said, way)
				if c.url == provider.URL {
					assert.EqualValues(t, 1, health.Load(), "%s asks once", way)
				}
			}
		})
	}
}

func rerankWaysGRPC(_ *testing.T, ways *rerankWays) gen.NornicSearchClient {
	return gen.NewNornicSearchClient(ways.connection)
}

// Nobody waits for the health address of a reranker that hangs if the answer needs no rerank: a page of
// the catalogue, or an answer out of the cache.
func TestNobodyWaitsForARerankerThatIsNotNeeded(t *testing.T) {
	ways := newRerankWays(t)
	openBolt(ways)
	var hangs atomic.Bool
	var health atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/rerank") {
			if health.Add(1); hangs.Load() {
				<-r.Context().Done()
			}
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{map[string]any{"index": 0, "relevance_score": 0.9}}})
	}))
	t.Cleanup(provider.Close)
	ways.set(search.NewCrossEncoder(&search.CrossEncoderConfig{Enabled: true, APIURL: provider.URL + "/rerank", Model: "stand-in", Timeout: 30 * time.Second}))
	ways.service.SetSearchResultCachePolicy(100, time.Hour)
	http := func(request map[string]any) func(*testing.T) {
		return func(t *testing.T) {
			response := makeRequest(t, ways.server, "POST", "/nornicdb/search", request, ways.token)
			require.Equal(t, 200, response.Code, response.Body.String())
		}
	}
	grpc := func(request *gen.SearchTextRequest) func(*testing.T) {
		return func(t *testing.T) {
			_, err := gen.NewNornicSearchClient(ways.connection).SearchText(t.Context(), request)
			require.NoError(t, err)
		}
	}
	const catalogue = "CALL db.rretrieve({mode: 'id', n: 1}) YIELD page RETURN page.has_more"
	cached := http(map[string]any{"query": "alpha", "limit": 5, "labels": []string{"Two"}})
	for range 2 {
		cached(t)
		time.Sleep(500 * time.Millisecond) // the vector graph is there, and the index stays the same
	}
	hangs.Store(true)
	for name, ask := range map[string]func(*testing.T){
		"catalogue over HTTP":   http(map[string]any{"mode": "id", "n": 1}),
		"catalogue over gRPC":   grpc(&gen.SearchTextRequest{Mode: "id", N: 1}),
		"catalogue over Cypher": func(*testing.T) { ways.cypherRows(catalogue) },
		"catalogue over Bolt":   func(*testing.T) { ways.boltRows(catalogue) },
		"out of the cache":      cached,
	} {
		t.Run(name, func(t *testing.T) {
			ways.t = t
			health.Store(0)
			started := time.Now()
			ask(t)
			t.Logf("WAIT %s: %v, health %d", name, time.Since(started).Round(time.Millisecond), health.Load())
			assert.Zero(t, health.Load())
			assert.Less(t, time.Since(started), 4*time.Second)
		})
	}
}

// A question in three query chunks waits once for a server that hangs, five seconds and not fifteen.
func TestSeveralChunksWaitOnceForAHangingReranker(t *testing.T) {
	ways := newRerankWays(t)
	ways.server.db.SetEmbedder(chunkedEmbedder{})
	var health, calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/rerank") {
			calls.Add(1)
			return
		}
		health.Add(1)
		<-r.Context().Done()
	}))
	t.Cleanup(provider.Close)
	ways.set(search.NewCrossEncoder(&search.CrossEncoderConfig{Enabled: true, APIURL: provider.URL + "/rerank", Model: "stand-in", Timeout: 30 * time.Second}))
	started := time.Now()
	_, rows := ways.cypher("CALL db.rretrieve({query: 'alpha / document / second', limit: 5, types: ['Two'], rerankMinScore: 0.5}) YIELD node, fallback_reason RETURN node.content, fallback_reason")
	t.Logf("WAIT three chunks: %v, health %d", time.Since(started).Round(time.Millisecond), health.Load())
	require.Len(t, rows, 2)
	require.Equal(t, "rerank_failed", rows[0][1])
	require.Less(t, time.Since(started), 9*time.Second)
	require.EqualValues(t, 1, health.Load())
	require.Zero(t, calls.Load())
}
