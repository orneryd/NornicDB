package embed

import (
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

// foreignEmbedder is a provider that an application brings. It does not ask.
type foreignEmbedder struct{ server *askingServer }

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
	foreign := func(_ *testing.T, server *askingServer) Embedder { return foreignEmbedder{server} }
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
	voyage := func(mode string) func(*Config) {
		return func(c *Config) { c.Provider, c.APIPath, c.Mode, c.Model = "voyage", "", mode, "" }
	}
	for name, test := range map[string]struct {
		provider func(*testing.T, *askingServer) Embedder
		send     func(Background, func() error, []string) ([]*DocumentChunkResult, error)
		texts    []string
		events   string // of a call that may send
		complete int    // results when the second request may not leave
		kept     bool   // by a cache
	}{
		"openai":                {http(func(*Config) {}), pieces, texts(80), "asked 38 asked 38 asked 4", 38, true},
		"ollama":                {http(func(c *Config) { c.Provider, c.APIPath = "ollama", "/api/embed" }), pieces, texts(3), "asked 3", 0, false},
		"ollama, one by one":    {http(func(c *Config) { c.Provider, c.APIPath = "ollama", "/custom" }), pieces, texts(3), "asked 1 asked 1 asked 1", 1, true},
		"voyage":                {http(voyage(VoyageModeText)), documents, texts(20), "asked 15 asked 5", 15, false},
		"voyage contextualized": {http(voyage(VoyageModeContextualized)), documents, texts(30), "asked 12 asked 12 asked 6", 12, false},
		"voyage multimodal":     {http(voyage(VoyageModeMultimodal)), properties, texts(50), "asked 40 asked 10", 40, false},
		"foreign":               {foreign, pieces, texts(3), "asked 3", 0, false},
	} {
		for wrapper, wrap := range map[string]func(Embedder) Embedder{
			"plain":  func(e Embedder) Embedder { return e },
			"traced": func(e Embedder) Embedder { return NewTracedEmbedder(e) },
			"cached": func(e Embedder) Embedder { return NewCachedEmbedder(NewTracedEmbedder(e), 0) },
		} {
			t.Run(name+"/"+wrapper, func(t *testing.T) {
				if wrapper == "cached" { // a text it knows is not sent again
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
				once := func() string { // a foreign provider is asked for at each step
					events := slices.Compact(slices.Clone(server.events))
					if name == "foreign" {
						return strings.Join(events, " ")
					}
					return strings.Join(server.events, " ")
				}

				_, err := test.send(provider, nil, test.texts)
				require.ErrorIs(t, err, ErrNotSent)
				require.Empty(t, server.events, "without a question nothing is sent")

				results, err := test.send(provider, ask(1), test.texts)
				require.ErrorIs(t, err, ErrNotSent)
				require.Empty(t, server.events)
				require.Zero(t, len(slices.DeleteFunc(results, func(r *DocumentChunkResult) bool { return r == nil })))

				asked = 0
				if test.complete > 0 {
					results, err = test.send(provider, ask(2), test.texts)
					require.ErrorIs(t, err, ErrNotSent)
					require.Len(t, results, len(test.texts))
					require.Equal(t, test.complete, len(slices.DeleteFunc(results, func(r *DocumentChunkResult) bool { return r == nil })))
					require.Equal(t, strings.Join(strings.Fields(test.events)[:2], " "), once())
					server.events = nil
				}

				results, err = test.send(provider, ask(0), test.texts)
				require.NoError(t, err)
				require.Len(t, results, len(test.texts))
				require.NotContains(t, results, (*DocumentChunkResult)(nil))
				if wrapper != "cached" || test.complete == 0 || !test.kept {
					require.Equal(t, test.events, once())
					return
				}
				inputs := 0
				for _, event := range server.events {
					count, _ := strconv.Atoi(event)
					inputs += count
				}
				require.Equal(t, len(test.texts)-test.complete, inputs, "what is there is not sent again")
			})
		}
	}
}

// A request that is repeated because the provider was busy asks again.
func TestRepeatedRequestAsksAgain(t *testing.T) {
	server := &askingServer{busy: 1}
	listener := httptest.NewServer(server)
	t.Cleanup(listener.Close)
	voyage, err := NewVoyage(&Config{APIURL: listener.URL, APIKey: "key", Dimensions: 2, Timeout: time.Minute})
	require.NoError(t, err)
	asked := 0
	_, err = InBackground(voyage).SendPieces(t.Context(), func() error {
		if asked++; asked == 2 {
			return ErrNotSent
		}
		return nil
	}, []string{"text"})
	require.ErrorIs(t, err, ErrNotSent)
	require.Equal(t, 2, asked)
	require.Equal(t, []string{"1"}, server.events)
}

// A provider that an application brings does not ask. It is asked for before the call, and
// by the wrappers again after they have cut a text.
func TestBackgroundAsksForAForeignProvider(t *testing.T) {
	for name, wrap := range map[string]func(Embedder) Embedder{
		"traced": func(e Embedder) Embedder { return NewTracedEmbedder(e) },
		"cached": func(e Embedder) Embedder { return NewCachedEmbedder(e, 0) },
	} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batch=%t", name, batch), func(t *testing.T) {
				server := &askingServer{}
				provider := InBackground(wrap(foreignEmbedder{server}))
				cut := func() error {
					if slices.Contains(server.events, "cut") {
						return ErrNotSent
					}
					return nil
				}
				var err error
				if batch {
					_, err = provider.SendDocuments(t.Context(), cut, []string{"one|two"}, 0, 0)
				} else {
					_, err = provider.SendDocument(t.Context(), cut, "one|two", 0, 0)
				}
				require.ErrorIs(t, err, ErrNotSent)
				require.Equal(t, []string{"cut"}, server.events)
			})
		}
	}
}
