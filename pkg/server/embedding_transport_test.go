package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/bolt"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

// embeddingAddress stands in for the embedding service. It notes at which of its addresses a
// text has arrived. "/moved" sends the request on to "/v1/embeddings" with 307.
type embeddingAddress struct {
	mu    sync.Mutex
	texts map[string]int
	moved func() // before the answer of "/moved"
}

func (e *embeddingAddress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct{ Input []string }
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	_ = json.Unmarshal(raw, &body)
	if strings.Contains(string(raw), "the text") {
		e.mu.Lock()
		e.texts[r.URL.Path]++
		e.mu.Unlock()
	}
	if r.URL.Path == "/moved" {
		e.moved()
		http.Redirect(w, r, "/v1/embeddings", http.StatusTemporaryRedirect)
		return
	}
	data := make([]map[string]any, len(body.Input))
	for i := range data {
		data[i] = map[string]any{"index": i, "embedding": []float32{1, 0}}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func (e *embeddingAddress) got(path string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.texts[path]
}

// A request that has been let through can still wait in the HTTP client of the server: for
// its connection, or for the answer of an address that sends it on. If an administrator
// pauses then, over Bolt or HTTP, the text does not leave any more, of a node or of a
// relationship. After the resume it is sent once, and nothing has counted as a failure.
func TestPauseHoldsWhatWaitsInTheHTTPClient(t *testing.T) {
	for _, protocol := range []string{"Bolt", "HTTP"} {
		for _, what := range []string{"node", "relationship"} {
			for _, wait := range []string{"connection", "redirect"} {
				t.Run(protocol+"/"+what+"/"+wait, func(t *testing.T) {
					reached, proceed := make(chan struct{}), make(chan struct{})
					release := sync.OnceFunc(func() { close(proceed) })
					var held atomic.Bool
					hold := func() { // once
						if held.CompareAndSwap(false, true) {
							close(reached)
							<-proceed
						}
					}
					service := &embeddingAddress{texts: map[string]int{}, moved: hold}
					upstream := httptest.NewServer(service)
					t.Cleanup(upstream.Close)
					t.Cleanup(release)
					path := "/moved"
					if wait == "connection" {
						path = "/v1/embeddings"
						// The clients of the providers use the transport of the process.
						transport := http.DefaultTransport.(*http.Transport).Clone()
						dial := transport.DialContext
						transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
							if address == upstream.Listener.Addr().String() {
								hold()
							}
							return dial(ctx, network, address)
						}
						previous := http.DefaultTransport
						http.DefaultTransport = transport
						t.Cleanup(func() { http.DefaultTransport = previous })
					}

					server, authenticator := setupTestServerWithDatabaseConfig(t, func(c *nornicdb.Config) {
						c.Memory.EmbeddingEnabled = true
						c.Memory.EmbeddingDimensions = 2
						c.Memory.SearchRelationshipsEnabled = true
						c.EmbeddingWorker.TriggerDebounceDelay = 0
					}, func(c *Config) { c.EmbeddingEnabled = false })
					// A server without a provider of its own has the databases switched off.
					response := makeRequest(t, server, http.MethodPatch, "/admin/databases/nornic/config", map[string]any{"overrides": map[string]string{"db.nornic.embedding.enabled": "true"}}, "Bearer "+getAuthToken(t, authenticator, "admin"))
					require.Equal(t, http.StatusOK, response.Code, response.Body.String())
					server.db.SetEmbedConfigForDB(nil) // the one provider for all
					call := publicCall(t, server, authenticator, protocol)
					_, err := server.db.GetOrCreateSearchService("nornic", nil)
					require.NoError(t, err)
					require.True(t, server.db.SetEmbedder(embed.NewOpenAI(&embed.Config{Provider: "openai", APIURL: upstream.URL, APIPath: path, Model: "one", Dimensions: 2, Timeout: time.Minute})))

					statement := "CREATE (:Doc {content: 'the text'})"
					if what == "relationship" {
						statement = "CREATE (:A {embedding_skipped: true})-[:CITES {content: 'the text'}]->(:B {embedding_skipped: true})"
					}
					call(statement)
					select {
					case <-reached:
					case <-time.After(20 * time.Second):
						t.Fatal("the request does not come")
					}
					require.True(t, call("CALL apoc.embedding.pause()"))
					before := map[string]int{"/moved": service.got("/moved"), "/v1/embeddings": 0}
					release()
					time.Sleep(500 * time.Millisecond)
					require.Zero(t, service.got("/v1/embeddings"), "the text has left after the pause had answered")
					require.True(t, call("CALL apoc.embedding.status()"))
					if what == "node" {
						require.Equal(t, 1, server.db.PendingEmbeddingsCount())
					}

					require.False(t, call("CALL apoc.embedding.resume()"))
					require.Eventually(t, func() bool { return service.got("/v1/embeddings") == 1 }, 20*time.Second, 5*time.Millisecond)
					require.Eventually(t, func() bool {
						stats := server.db.EmbedQueueStats()
						return stats.InFlight == 0 && server.db.PendingEmbeddingsCount() == 0
					}, 20*time.Second, 5*time.Millisecond)
					time.Sleep(200 * time.Millisecond)
					require.Equal(t, 1, service.got("/v1/embeddings"))
					if wait == "redirect" {
						require.Equal(t, before["/moved"]+1, service.got("/moved"))
					}
					require.Zero(t, server.db.EmbedQueueStats().Failed)
				})
			}
		}
	}
}

// publicCall runs a statement as an administrator over a real connection. For the calls of
// the pause it takes their own routes over HTTP. It reports the state "paused" they answer.
func publicCall(t *testing.T, server *Server, authenticator *auth.Authenticator, protocol string) func(statement string) bool {
	if protocol == "HTTP" {
		public := httptest.NewServer(server.buildRouter())
		t.Cleanup(public.Close)
		client := &http.Client{Transport: &http.Transport{}}
		t.Cleanup(client.CloseIdleConnections)
		token := getAuthToken(t, authenticator, "admin")
		return func(statement string) bool {
			method, path, body := http.MethodPost, "/db/nornic/tx/commit", fmt.Sprintf(`{"statements":[{"statement":%q}]}`, statement)
			control := strings.TrimSuffix(strings.TrimPrefix(statement, "CALL apoc.embedding."), "()")
			if control != statement {
				path, body = "/nornicdb/embed/"+control, ""
			}
			if control == "status" {
				method = http.MethodGet
			}
			request, err := http.NewRequest(method, public.URL+path, strings.NewReader(body))
			require.NoError(t, err)
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+token)
			response, err := client.Do(request)
			require.NoError(t, err)
			defer response.Body.Close()
			raw, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode, string(raw))
			var answer struct {
				Paused bool
				Errors []any
			}
			require.NoError(t, json.Unmarshal(raw, &answer), string(raw))
			require.Empty(t, answer.Errors)
			return answer.Paused
		}
	}
	config := bolt.DefaultConfig()
	config.Authenticator = bolt.NewAuthenticatorAdapter(authenticator)
	config.RequireAuth = true
	config.DatabaseExecutorOptions = server.DatabaseScopedExecutorOptions
	wire := bolt.NewWithDatabaseManager(config, nil, server.GetDatabaseManager())
	wire.SetDatabaseAccessMode(auth.FullDatabaseAccessMode)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- wire.Serve(listener) }()
	t.Cleanup(func() {
		require.NoError(t, wire.Close())
		<-served
	})
	driver, err := neo4j.NewDriverWithContext("bolt://"+listener.Addr().String(), neo4j.BasicAuth("admin", "password123", ""))
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(context.Background()) })
	return func(statement string) bool {
		session := driver.NewSession(t.Context(), neo4j.SessionConfig{DatabaseName: "nornic"})
		defer session.Close(context.Background())
		result, err := session.Run(t.Context(), statement, nil)
		require.NoError(t, err)
		records, err := result.Collect(t.Context())
		require.NoError(t, err)
		if len(records) == 0 {
			return false
		}
		paused, _ := records[0].Get("paused")
		return paused.(bool)
	}
}
