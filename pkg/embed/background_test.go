package embed

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// askingServer answers every protocol of the providers, and notes what comes: "asked" from
// the question, and the number of inputs of each request.
type askingServer struct {
	mu     sync.Mutex
	events []string
	busy   int // so many requests are refused as too many first
}

func (s *askingServer) note(event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *askingServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Prompt        string
		Input, Inputs []any
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	inputs := append(body.Input, body.Inputs...)
	count := max(1, len(inputs))
	s.note(fmt.Sprint(count))
	s.mu.Lock()
	busy := s.busy > 0
	s.busy--
	s.mu.Unlock()
	if busy {
		http.Error(w, "busy", http.StatusTooManyRequests)
		return
	}
	vector := []float32{1, 0}
	data, plain := make([]map[string]any, count), make([][]float32, count)
	for i := range data {
		plain[i] = vector
		data[i] = map[string]any{"index": i, "embedding": vector}
		if strings.Contains(r.URL.Path, "contextualized") {
			data[i] = map[string]any{"index": i, "data": []map[string]any{{"index": 0, "text": "piece", "embedding": vector}}}
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data, "embeddings": plain, "embedding": vector})
}

// foreignEmbedder is a provider that an application brings. It does not ask. The types below
// take whole documents, one with its properties, and several of these.
type foreignEmbedder struct{ server *askingServer }
type foreignDocuments struct{ foreignEmbedder }
type foreignProperties struct{ foreignEmbedder }
type foreignPropertyBatches struct{ foreignProperties }

func (e foreignDocuments) EmbedDocumentChunks(ctx context.Context, text string, size, overlap int) (*DocumentChunkResult, error) {
	results, err := e.EmbedDocumentBatchChunks(ctx, []string{text}, size, overlap)
	return results[0], err
}
func (e foreignDocuments) EmbedDocumentBatchChunks(_ context.Context, texts []string, _, _ int) ([]*DocumentChunkResult, error) {
	e.server.note(fmt.Sprint(len(texts)))
	results := make([]*DocumentChunkResult, len(texts))
	for i, text := range texts {
		results[i] = &DocumentChunkResult{Chunks: []string{text}, Embeddings: [][]float32{{1, 0}}}
	}
	return results, nil
}
func (e foreignProperties) UsesDocumentProperties() bool { return true }
func (e foreignProperties) EmbedDocumentPropertyChunks(ctx context.Context, text string, _ map[string]any, size, overlap int) (*DocumentChunkResult, error) {
	return foreignDocuments(e).EmbedDocumentChunks(ctx, text, size, overlap)
}
func (e foreignPropertyBatches) EmbedDocumentPropertyBatchChunks(ctx context.Context, texts []string, _ []map[string]any, size, overlap int) ([]*DocumentChunkResult, error) {
	return foreignDocuments{e.foreignEmbedder}.EmbedDocumentBatchChunks(ctx, texts, size, overlap)
}

func (e foreignEmbedder) Embed(context.Context, string) ([]float32, error) {
	return nil, errors.New("a question of a search")
}
func (e foreignEmbedder) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	e.server.note(fmt.Sprint(len(texts)))
	vectors := make([][]float32, len(texts))
	for i := range vectors {
		vectors[i] = []float32{1, 0}
	}
	return vectors, nil
}
func (e foreignEmbedder) ChunkText(text string, _, _ int) ([]string, error) {
	e.server.note("cut")
	return strings.Split(text, "|"), nil
}
func (e foreignEmbedder) Dimensions() int { return 2 }
func (e foreignEmbedder) Model() string   { return "foreign" }
func (e foreignEmbedder) Backend() string { return "cpu" }

// askingWrappers are the providers of this package that hold another one.
var askingWrappers = map[string]func(Embedder) Embedder{
	"plain":          func(e Embedder) Embedder { return e },
	"traced":         func(e Embedder) Embedder { return NewTracedEmbedder(e) },
	"cached":         func(e Embedder) Embedder { return NewCachedEmbedder(e, 0) },
	"cached, traced": func(e Embedder) Embedder { return NewCachedEmbedder(NewTracedEmbedder(e), 0) },
	"traced, cached": func(e Embedder) Embedder { return NewTracedEmbedder(NewCachedEmbedder(e, 0)) },
}

// Every request of a call asks right before it leaves, once for each, with everything
// prepared. If the answer is no, neither it nor a later one leaves, and what the requests
// before have brought is not lost.
func TestBackgroundAsksBeforeEveryRequest(t *testing.T) {
	long := strings.Repeat("words ", 1300) // of 8 KB, near the limit for one input
	texts := func(count int) []string { return slices.Repeat([]string{long}, count) }
	http := func(change func(*Config)) func(*testing.T, *askingServer) Embedder {
		return func(t *testing.T, server *askingServer) Embedder {
			listener := httptest.NewServer(server)
			t.Cleanup(listener.Close)
			config := &Config{Provider: "openai", APIURL: listener.URL, APIPath: "/v1/embeddings", APIKey: "key", Model: "one", Dimensions: 2, Timeout: time.Minute}
			change(config)
			provider, err := NewEmbedder(context.Background(), config)
			require.NoError(t, err)
			return provider
		}
	}
	foreign := func(provider func(foreignEmbedder) Embedder) func(*testing.T, *askingServer) Embedder {
		return func(_ *testing.T, server *askingServer) Embedder { return provider(foreignEmbedder{server}) }
	}
	documents := func(b Background, ask func() error, texts []string) ([]*DocumentChunkResult, error) {
		return b.SendDocuments(context.Background(), ask, texts, 8192, 0)
	}
	pieces := func(b Background, ask func() error, texts []string) ([]*DocumentChunkResult, error) {
		vectors, err := b.SendPieces(context.Background(), ask, texts)
		results := make([]*DocumentChunkResult, len(vectors))
		for i, vector := range vectors {
			if vector != nil {
				results[i] = &DocumentChunkResult{Embeddings: [][]float32{vector}}
			}
		}
		return results, err
	}
	properties := func(b Background, ask func() error, texts []string) ([]*DocumentChunkResult, error) {
		return b.SendPropertyBatch(context.Background(), ask, texts, make([]map[string]any, len(texts)), 0, 0)
	}
	oneByOne := func(b Background, ask func() error, texts []string) ([]*DocumentChunkResult, error) {
		if b.TakesBatches() { // the wrappers do it
			return properties(b, ask, texts)
		}
		results := make([]*DocumentChunkResult, len(texts))
		for i, text := range texts {
			result, err := b.SendProperties(context.Background(), ask, text, nil, 0, 0)
			if err != nil {
				return results, err
			}
			results[i] = result
		}
		return results, nil
	}
	voyage := func(mode string) func(*Config) {
		return func(c *Config) { c.Provider, c.APIPath, c.Mode, c.Model = "voyage", "", mode, "" }
	}
	for name, test := range map[string]struct {
		provider func(*testing.T, *askingServer) Embedder
		send     func(Background, func() error, []string) ([]*DocumentChunkResult, error)
		texts    []string
		asks     int    // for each request: HTTP asks again at the first byte of the text
		events   string // of a call that may send
		complete int    // results when the second request may not leave
		kept     bool   // by a cache
	}{
		"openai":                {http(func(*Config) {}), pieces, texts(80), 2, "asked asked 38 asked asked 38 asked asked 4", 38, true},
		"ollama":                {http(func(c *Config) { c.Provider, c.APIPath = "ollama", "/api/embed" }), pieces, texts(3), 2, "asked asked 3", 0, false},
		"ollama, one by one":    {http(func(c *Config) { c.Provider, c.APIPath = "ollama", "/custom" }), pieces, texts(3), 2, "asked asked 1 asked asked 1 asked asked 1", 1, true},
		"voyage":                {http(voyage(VoyageModeText)), documents, texts(20), 2, "asked asked 15 asked asked 5", 15, false},
		"voyage contextualized": {http(voyage(VoyageModeContextualized)), documents, texts(30), 2, "asked asked 12 asked asked 12 asked asked 6", 12, false},
		"voyage multimodal":     {http(voyage(VoyageModeMultimodal)), properties, texts(50), 2, "asked asked 40 asked asked 10", 40, false},
		"foreign":               {foreign(func(e foreignEmbedder) Embedder { return e }), pieces, texts(3), 1, "asked 3", 0, false},
		"foreign documents":     {foreign(func(e foreignEmbedder) Embedder { return foreignDocuments{e} }), documents, texts(3), 1, "asked 3", 0, false},
		"foreign properties": {foreign(func(e foreignEmbedder) Embedder { return foreignPropertyBatches{foreignProperties{e}} }),
			properties, texts(3), 1, "asked 3", 0, false},
		"foreign properties, one by one": {foreign(func(e foreignEmbedder) Embedder { return foreignProperties{e} }), oneByOne, texts(3), 1, "asked 1 asked 1 asked 1", 1, false},
	} {
		for wrapper, wrap := range askingWrappers {
			t.Run(name+"/"+wrapper, func(t *testing.T) {
				cached := strings.HasPrefix(wrapper, "cached") || wrapper == "traced, cached"
				if cached { // a text it knows is not sent again
					for i := range test.texts {
						test.texts[i] = fmt.Sprintf("%03d%s", i, long[3:])
					}
				}
				server := &askingServer{}
				provider := InBackground(wrap(test.provider(t, server)))
				asked := 0
				ask := func(refuseAt int) func() error {
					return func() error {
						if asked++; asked == refuseAt {
							return ErrNotSent
						}
						server.note("asked")
						return nil
					}
				}
				_, err := test.send(provider, nil, test.texts)
				require.ErrorIs(t, err, ErrNotSent)
				require.Empty(t, server.events, "without a question nothing is sent")

				var results []*DocumentChunkResult
				for at := 1; at <= test.asks; at++ {
					asked, server.events = 0, nil
					results, err = test.send(provider, ask(at), test.texts)
					require.ErrorIs(t, err, ErrNotSent)
					require.Equal(t, strings.TrimSpace(strings.Repeat("asked ", at-1)), strings.Join(server.events, " "), "nothing is sent")
					require.Zero(t, len(slices.DeleteFunc(results, func(r *DocumentChunkResult) bool { return r == nil })))
				}

				// The second request is refused, at either question. A cache has the first by then.
				first := strings.Join(strings.Fields(test.events)[:test.asks+1], " ")
				for at := 1; at <= test.asks && test.complete > 0; at++ {
					if at > 1 && cached && test.kept {
						break
					}
					asked, server.events = 0, nil
					results, err = test.send(provider, ask(test.asks+at), test.texts)
					require.ErrorIs(t, err, ErrNotSent)
					require.Len(t, results, len(test.texts))
					require.Equal(t, test.complete, len(slices.DeleteFunc(results, func(r *DocumentChunkResult) bool { return r == nil })))
					require.Equal(t, first+strings.Repeat(" asked", at-1), strings.Join(server.events, " "))
				}

				server.events = nil
				results, err = test.send(provider, ask(0), test.texts)
				require.NoError(t, err)
				require.Len(t, results, len(test.texts))
				require.NotContains(t, results, (*DocumentChunkResult)(nil))
				if !cached || test.complete == 0 || !test.kept {
					require.Equal(t, test.events, strings.Join(server.events, " "))
					return
				}
				inputs := 0
				for i := 0; i < len(server.events); i += test.asks + 1 {
					require.Equal(t, slices.Repeat([]string{"asked"}, test.asks), server.events[i:i+test.asks])
					count, err := strconv.Atoi(server.events[i+test.asks])
					require.NoError(t, err)
					inputs += count
				}
				require.Equal(t, len(test.texts)-test.complete, inputs, "what is there is not sent again")
			})
		}
	}
}

// A request that is repeated because the provider was busy asks again, before it and at the
// first byte of the text.
func TestRepeatedRequestAsksAgain(t *testing.T) {
	for _, no := range []int{3, 4} {
		server := &askingServer{busy: 1}
		listener := httptest.NewServer(server)
		t.Cleanup(listener.Close)
		voyage, err := NewVoyage(&Config{APIURL: listener.URL, APIKey: "key", Dimensions: 2, Timeout: time.Minute})
		require.NoError(t, err)
		asked := 0
		_, err = InBackground(voyage).SendPieces(t.Context(), func() error {
			if asked++; asked == no {
				return ErrNotSent
			}
			return nil
		}, []string{"text"})
		require.ErrorIs(t, err, ErrNotSent)
		require.Equal(t, no, asked)
		require.Equal(t, []string{"1"}, server.events)
	}
}

// What is cut on this side is cut before the question, also for a provider that an
// application brings.
func TestBackgroundCutsBeforeItAsks(t *testing.T) {
	for name, wrap := range askingWrappers {
		if name == "plain" { // the queue cuts the text, by Cut
			continue
		}
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batch=%t", name, batch), func(t *testing.T) {
				server := &askingServer{}
				provider := InBackground(wrap(foreignEmbedder{server}))
				cut := func() error {
					require.Contains(t, server.events, "cut")
					server.note("asked")
					return ErrNotSent
				}
				var err error
				if batch {
					_, err = provider.SendDocuments(t.Context(), cut, []string{"one|two"}, 0, 0)
				} else {
					_, err = provider.SendDocument(t.Context(), cut, "one|two", 0, 0)
				}
				require.ErrorIs(t, err, ErrNotSent)
				require.Equal(t, []string{"cut", "asked"}, server.events)
			})
		}
	}
}

// A question can say no by any error. The request counts as not sent then, and is not
// repeated.
func TestAnyErrorOfTheQuestionHoldsTheRequest(t *testing.T) {
	server := &askingServer{}
	listener := httptest.NewServer(server)
	t.Cleanup(listener.Close)
	for _, name := range []string{"openai", "ollama", "ollama /custom", "voyage"} {
		for _, no := range []int{1, 2} { // before the request, and at the first byte of the text
			name, path, _ := strings.Cut(name, " ")
			provider, err := NewEmbedder(t.Context(), &Config{Provider: name, APIURL: listener.URL, APIPath: cmp.Or(path, "/api/embed"), APIKey: "key", Model: "one", Dimensions: 2, Timeout: time.Minute})
			require.NoError(t, err)
			asked := 0
			_, err = InBackground(provider).SendPieces(t.Context(), func() error {
				if asked++; asked == no {
					return context.DeadlineExceeded
				}
				return nil
			}, []string{"text"})
			require.ErrorIs(t, err, ErrNotSent, name)
			require.ErrorIs(t, err, context.DeadlineExceeded, name)
			require.Equal(t, no, asked, name)
			require.NotContains(t, err.Error(), listener.URL, "it is no failure of the network")
		}
	}
	require.Empty(t, server.events)
}

// functionEmbedder is a provider that is a function and more. Two of them have the same code.
type functionEmbedder struct {
	Embedder
	embed func() string
}

// Two providers are the same only if they can be compared: the nodes of both go into one call.
func TestSameProvider(t *testing.T) {
	model := func(name string) func() string { return func() string { return name } }
	one, two := &askingServer{}, &askingServer{}
	pointer := NewCachedEmbedder(foreignEmbedder{one}, 0)
	for name, test := range map[string]struct {
		a, b Embedder
		same bool
	}{
		"one pointer":           {pointer, pointer, true},
		"two pointers":          {pointer, NewCachedEmbedder(foreignEmbedder{one}, 0), false},
		"equal values":          {foreignEmbedder{one}, foreignEmbedder{one}, true},
		"values that differ":    {foreignEmbedder{one}, foreignEmbedder{two}, false},
		"of two types":          {foreignEmbedder{one}, foreignProperties{foreignEmbedder{one}}, false},
		"functions of one code": {functionEmbedder{embed: model("one")}, functionEmbedder{embed: model("two")}, false},
		"none":                  {nil, nil, false},
	} {
		require.Equal(t, test.same, InBackground(test.a).Same(InBackground(test.b)), name)
		require.Equal(t, test.same, InBackground(test.b).Same(InBackground(test.a)), name)
	}
}
