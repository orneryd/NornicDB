package nornicdb

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	voyageContextRoute = "/v1/contextualizedembeddings voyage-context-4"
	voyageTextRoute    = "/v1/embeddings voyage-4-large"
)

type voyageSpaceCall struct {
	Route, InputType string // Route is the endpoint and the model.
	Chunked          bool   // Voyage chunks the text: only the worker asks for it.
}

// voyageSpaceServer stands in for Voyage. Its context model and its text model
// place the same text in different spaces, as unrelated models do.
type voyageSpaceServer struct {
	*httptest.Server
	mu         sync.Mutex
	calls      []voyageSpaceCall
	onQuestion func()
}

func newVoyageSpaceServer(t *testing.T) *voyageSpaceServer {
	t.Helper()
	voyage := &voyageSpaceServer{}
	voyage.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Input     []string          `json:"input"`
			Inputs    []json.RawMessage `json:"inputs"`
			Model     string            `json:"model"`
			InputType string            `json:"input_type"`
			Chunked   bool              `json:"enable_auto_chunking"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		texts := request.Input
		for _, input := range request.Inputs {
			texts = append(texts, string(input))
		}
		contextual := r.URL.Path == "/v1/contextualizedembeddings"
		if contextual && !request.Chunked && len(strings.Join(texts, "")) > 33_000 {
			http.Error(w, "more than 32,000 tokens", http.StatusBadRequest)
			return
		}
		voyage.mu.Lock()
		voyage.calls = append(voyage.calls, voyageSpaceCall{r.URL.Path + " " + request.Model, request.InputType, request.Chunked})
		onQuestion := voyage.onQuestion
		voyage.mu.Unlock()
		if onQuestion != nil && request.InputType == "query" {
			onQuestion()
		}
		data := make([]map[string]any, len(texts))
		for i, text := range texts {
			vector := voyageSpaceVector(r.URL.Path+" "+request.Model, strings.Contains(text, "cat") || strings.Contains(text, "feline"))
			data[i] = map[string]any{"index": i, "embedding": vector}
			if contextual {
				data[i] = map[string]any{"index": i, "data": []map[string]any{{"index": 0, "text": text, "embedding": vector}}}
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data, "model": request.Model, "usage": map[string]any{"total_tokens": len(texts)}})
	}))
	t.Cleanup(voyage.Close)
	return voyage
}

func voyageSpaceVector(route string, animal bool) []float32 {
	if animal == (route == voyageContextRoute) {
		return []float32{1, 0}
	}
	return []float32{0, 1}
}

func (v *voyageSpaceServer) config(route string) *embed.Config {
	config := &embed.Config{
		Provider: "voyage", Mode: embed.VoyageModeText, Model: strings.Fields(route)[1],
		APIURL: v.URL, APIKey: "mock-only", Dimensions: 2, Timeout: 5 * time.Second,
	}
	if route == voyageContextRoute {
		config.Mode = embed.VoyageModeContextualized
	}
	return config
}

// routes counts the calls with this input type by endpoint and model.
func (v *voyageSpaceServer) routes(inputType string) map[string]int {
	v.mu.Lock()
	defer v.mu.Unlock()
	routes := map[string]int{}
	for _, call := range v.calls {
		if call.InputType == inputType {
			routes[call.Route]++
		}
	}
	return routes
}

func openVoyageSpaceDB(t *testing.T, dir string, voyage *voyageSpaceServer, route string) *DB {
	t.Helper()
	config := plaintextTestConfig()
	config.Memory.EmbeddingEnabled = true
	config.Memory.EmbeddingDimensions = 2
	db, err := Open(dir, config)
	require.NoError(t, err)
	db.embedWorkerConfig.BatchDelay = 0
	provider, err := embed.NewEmbedder(t.Context(), voyage.config(route))
	require.NoError(t, err)
	require.True(t, db.SetEmbedder(embed.NewCachedEmbedder(provider, 16)))
	return db
}

func runVoyageCypher(t *testing.T, db *DB, statement string, params map[string]any) [][]any {
	t.Helper()
	result, err := db.ExecuteCypher(t.Context(), statement, params)
	require.NoError(t, err, statement)
	return result.Rows
}

const voyageCatDocument = "the cat sleeps on the sofa"

// askVoyageCat asks for "feline". No word of the question occurs in a document,
// so only the vectors decide. The index follows the stored vectors, so the
// answer may need a moment.
func askVoyageCat(t *testing.T, db *DB, question string) (found string) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); found != voyageCatDocument && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		result, err := db.ExecuteCypher(t.Context(), question, nil)
		if err == nil && len(result.Rows) == 1 {
			found, _ = result.Rows[0][0].(string)
		}
	}
	return found
}

// With a contextualized Voyage model a search question has to land in the
// space of the documents (N152-1047), and the stored vectors stay in use.
func TestVoyageContextualizedQuestionFindsTheDocument(t *testing.T) {
	const question = "CALL db.retrieve({query: 'feline', limit: 1}) YIELD node RETURN node.content"
	voyage := newVoyageSpaceServer(t)
	dir := t.TempDir()
	db := openVoyageSpaceDB(t, dir, voyage, voyageContextRoute)
	runVoyageCypher(t, db, "CREATE (:Memory {content: 'the ship leaves the harbour'}), (:Memory {content: $cat})", map[string]any{"cat": voyageCatDocument})
	require.NoError(t, db.WaitForEmbeddings(t.Context()))
	assert.Equal(t, voyageCatDocument, askVoyageCat(t, db, question))
	assert.Equal(t, []string{voyageContextRoute}, voyageRouteNames(voyage.routes("query")), "questions")

	inline := func() (calls int) {
		voyage.mu.Lock()
		defer voyage.mu.Unlock()
		for _, call := range voyage.calls {
			if call.InputType == "document" && !call.Chunked {
				calls++
			}
		}
		return calls
	}
	require.Zero(t, inline(), "the worker has Voyage chunk the documents")
	runVoyageCypher(t, db, "CREATE (n:Note {content: 'the harbour is empty'}) WITH EMBEDDING RETURN count(n)", nil)
	assert.Equal(t, 1, inline(), "WITH EMBEDDING embeds the node in the statement")
	require.NoError(t, db.WaitForEmbeddings(t.Context()))
	documents := voyage.routes("document")
	assert.Equal(t, []string{voyageContextRoute}, voyageRouteNames(documents), "documents, by the worker and by WITH EMBEDDING")
	require.NoError(t, db.Close())

	db = openVoyageSpaceDB(t, dir, voyage, voyageContextRoute)
	defer func() { require.NoError(t, db.Close()) }()
	assert.Equal(t, voyageCatDocument, askVoyageCat(t, db, question))
	require.NoError(t, db.WaitForEmbeddings(t.Context()))
	assert.Equal(t, documents, voyage.routes("document"), "a restart must not embed stored documents again")
}

func voyageRouteNames(routes map[string]int) (keys []string) {
	for route := range maps.Keys(routes) {
		keys = append(keys, route)
	}
	return keys
}

// A chunk size above Voyage's limit for one whole text must not make the
// statement fail: the worker's chunk size is bounded the same way.
func TestVoyageInlineEmbeddingKeepsTheTextLimit(t *testing.T) {
	t.Setenv("NORNICDB_EMBED_CHUNK_SIZE", "50000")
	voyage := newVoyageSpaceServer(t)
	db := openVoyageSpaceDB(t, t.TempDir(), voyage, voyageContextRoute)
	defer func() { require.NoError(t, db.Close()) }()
	runVoyageCypher(t, db, "CREATE (n:Note {content: $text}) WITH EMBEDDING RETURN count(n)", map[string]any{"text": strings.Repeat("harbour ", 5_000)})
}

// Cypher embeds a text with the model that embedded the documents of the
// database the statement runs in, also when that database's settings name
// another model than the global one.
func TestCypherEmbedsWithTheModelOfTheDatabase(t *testing.T) {
	const (
		embedCat = "CALL db.index.vector.embed('feline') YIELD embedding RETURN embedding"
		embedTwo = "CALL db.index.vector.embed('feline one') YIELD embedding AS first CALL db.index.vector.embed('feline two') YIELD embedding AS second RETURN first, second"
	)
	for name, tc := range map[string]struct{ global, own string }{
		"own contextualized model": {voyageTextRoute, voyageContextRoute},
		"own text model":           {voyageContextRoute, voyageTextRoute},
	} {
		t.Run(name, func(t *testing.T) {
			voyage := newVoyageSpaceServer(t)
			db := openVoyageSpaceDB(t, t.TempDir(), voyage, tc.global)
			defer func() { require.NoError(t, db.Close()) }()
			var setting atomic.Value
			use := func(route string) {
				setting.Store(route)
				db.ResetSearchServicesForConfig(db.defaultDatabaseName())
			}
			use(tc.own)
			db.SetDefaultEmbedConfig(voyage.config(tc.global))
			db.SetEmbedConfigForDB(func(database string) (*embed.Config, error) {
				if database == db.defaultDatabaseName() {
					return voyage.config(setting.Load().(string)), nil
				}
				return voyage.config(tc.global), nil
			})
			prepare := func(database string) {
				runVoyageCypher(t, db, database+"CREATE (:Memory {content: 'the ship leaves the harbour'}), (:Memory {content: $cat})", map[string]any{"cat": voyageCatDocument})
				runVoyageCypher(t, db, database+"CREATE VECTOR INDEX memories FOR (m:Memory) ON (m.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}", nil)
				require.NoError(t, db.WaitForEmbeddings(t.Context()))
			}
			// The same text goes to both databases and models, so a vector
			// kept for one must not answer for the other.
			ask := func(database, route string) {
				assert.Equal(t, voyageCatDocument, askVoyageCat(t, db, database+"CALL db.retrieve({query: 'feline', limit: 1}) YIELD node RETURN node.content"), "%sdb.retrieve", database)
				assert.Equal(t, voyageCatDocument, askVoyageCat(t, db, database+"CALL db.index.vector.queryNodes('memories', 1, 'feline') YIELD node RETURN node.content"), "%squeryNodes", database)
				assert.Equal(t, [][]any{{voyageSpaceVector(route, true)}}, runVoyageCypher(t, db, database+embedCat, nil), "%sembed", database)
			}

			prepare("")
			ask("", tc.own)
			assert.Equal(t, []string{tc.own}, voyageRouteNames(voyage.routes("query")), "questions")
			documents := voyage.routes("document")
			documents[tc.own]++
			runVoyageCypher(t, db, "CREATE (n:Note {content: 'the harbour is empty'}) WITH EMBEDDING RETURN count(n)", nil)
			assert.Equal(t, documents, voyage.routes("document"), "WITH EMBEDDING")

			prepare("USE other ")
			ask("USE other ", tc.global)
			ask("", tc.own)

			// The same statement again, with no other sign of the change.
			setting.Store(tc.global)
			assert.Equal(t, [][]any{{voyageSpaceVector(tc.global, true)}}, runVoyageCypher(t, db, embedCat, nil), "after a change of the setting")
			setting.Store(tc.own)
			assert.Equal(t, [][]any{{voyageSpaceVector(tc.own, true)}}, runVoyageCypher(t, db, embedCat, nil), "and back")
			voyage.mu.Lock()
			voyage.onQuestion = func() { setting.Store(tc.global) }
			voyage.mu.Unlock()
			own := voyageSpaceVector(tc.own, true)
			assert.Equal(t, [][]any{{own, own}}, runVoyageCypher(t, db, embedTwo, nil), "one statement keeps one model")
		})
	}
}

// The registry can replace a provider while the database's settings stay the
// same. Cypher then has to use the new one, as the native search does.
func TestCypherUsesTheProviderThatReplacedAnother(t *testing.T) {
	const embedCat = "CALL db.index.vector.embed('feline') YIELD embedding RETURN embedding"
	voyage := newVoyageSpaceServer(t)
	db := openVoyageSpaceDB(t, t.TempDir(), voyage, voyageTextRoute)
	defer func() { require.NoError(t, db.Close()) }()
	shared, own := voyage.config(voyageTextRoute), voyage.config(voyageContextRoute)
	db.SetDefaultEmbedConfig(shared)
	db.SetEmbedConfigForDB(func(string) (*embed.Config, error) { return own, nil })
	require.Equal(t, [][]any{{voyageSpaceVector(voyageContextRoute, true)}}, runVoyageCypher(t, db, embedCat, nil))

	// For a moment the database's settings are the global ones as well.
	replacement := &staticTestEmbedder{dims: 2}
	db.SetDefaultEmbedConfig(own)
	require.True(t, db.SetEmbedder(replacement))
	db.SetDefaultEmbedConfig(shared)
	provider, err := embed.NewEmbedder(t.Context(), shared)
	require.NoError(t, err)
	require.True(t, db.SetEmbedder(provider))

	want, err := replacement.Embed(t.Context(), "feline")
	require.NoError(t, err)
	native, err := db.EmbedQueryForDB(t.Context(), db.defaultDatabaseName(), "feline")
	require.NoError(t, err)
	require.Equal(t, want, native, "native search")
	require.Equal(t, [][]any{{want}}, runVoyageCypher(t, db, embedCat, nil), "Cypher")
}

// Statements run while a database's model changes back and forth. Each one uses
// one model from start to end, and the other database keeps its own.
func TestStatementsKeepOneModelWhileSettingsChange(t *testing.T) {
	voyage := newVoyageSpaceServer(t)
	db := openVoyageSpaceDB(t, t.TempDir(), voyage, voyageTextRoute)
	defer func() { require.NoError(t, db.Close()) }()
	db.SetDefaultEmbedConfig(voyage.config(voyageTextRoute))
	var setting atomic.Value
	setting.Store(voyageContextRoute)
	db.SetEmbedConfigForDB(func(database string) (*embed.Config, error) {
		if database == "other" {
			return voyage.config(voyageTextRoute), nil
		}
		return voyage.config(setting.Load().(string)), nil
	})
	stop := make(chan struct{})
	var changes, statements sync.WaitGroup
	changes.Go(func() {
		for route := range cycleRoutes(stop, voyageTextRoute, voyageContextRoute) {
			setting.Store(route)
		}
	})
	for worker := range 6 {
		statements.Go(func() {
			for i := range 40 {
				text := fmt.Sprintf("feline %d", (worker+i)%5)
				two := fmt.Sprintf("CALL db.index.vector.embed('%s') YIELD embedding AS first CALL db.index.vector.embed('%s more') YIELD embedding AS second RETURN first, second", text, text)
				result, err := db.ExecuteCypher(t.Context(), two, nil)
				if assert.NoError(t, err) {
					assert.Equal(t, result.Rows[0][0], result.Rows[0][1], "one statement, one model")
				}
				result, err = db.ExecuteCypher(t.Context(), "USE other "+two, nil)
				if assert.NoError(t, err) {
					vector := voyageSpaceVector(voyageTextRoute, true)
					assert.Equal(t, []any{vector, vector}, result.Rows[0])
				}
			}
		})
	}
	statements.Wait()
	close(stop)
	changes.Wait()
}

func cycleRoutes(stop <-chan struct{}, routes ...string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				if !yield(routes[i%len(routes)]) {
					return
				}
			}
		}
	}
}
