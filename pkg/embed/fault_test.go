package embed_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/stretchr/testify/require"
)

// The same failure is judged alike, whichever provider reports it.
func TestFaultIsJudgedAlikeForEveryProvider(t *testing.T) {
	statuses := map[int]embed.Fault{}
	for fault, of := range map[embed.Fault][]int{
		embed.FaultOfText:     {400, 413, 418, 422},
		embed.FaultOfProvider: {401, 402, 403, 404, 409, 425, 429, 502, 503, 504},
		embed.FaultUnknown:    {408, 500, 501, 529},
	} {
		for _, status := range of {
			statuses[status] = fault
		}
	}
	for _, provider := range []string{"voyage", "ollama", "openai", "orca"} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			ask := func(serve http.HandlerFunc, limit time.Duration) embed.Fault {
				server := httptest.NewServer(serve)
				defer server.Close()
				e, err := embed.NewEmbedder(context.Background(), &embed.Config{Provider: provider, APIURL: server.URL, APIPath: "/v1/embeddings", APIKey: "mock-only", Model: "test-model", Dimensions: 2, Timeout: limit})
				require.NoError(t, err)
				_, err = embed.NewTracedEmbedder(embed.NewCachedEmbedder(e, 10)).EmbedBatch(context.Background(), []string{"text"})
				require.Error(t, err)
				return embed.FaultOf(fmt.Errorf("wrapped: %w", err))
			}
			for status, fault := range statuses {
				require.Equal(t, fault, ask(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }, 5*time.Second), "status %d", status)
			}
			require.Equal(t, embed.FaultOfProvider, ask(func(w http.ResponseWriter, _ *http.Request) { panic(http.ErrAbortHandler) }, 5*time.Second), "the connection ends")
			require.Equal(t, embed.FaultOfProvider, ask(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Length", "1000")
				_, _ = w.Write([]byte(`{"data": [`))
			}, 5*time.Second), "the answer breaks off")
			require.Equal(t, embed.FaultUnknown, ask(func(_ http.ResponseWriter, r *http.Request) {
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
				}
			}, 200*time.Millisecond), "the time limit")
			require.Equal(t, embed.FaultUnknown, ask(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("<html>")) }, 5*time.Second), "an answer that can't be read")

			closed := httptest.NewServer(http.NotFoundHandler())
			closed.Close()
			e, err := embed.NewEmbedder(context.Background(), &embed.Config{Provider: provider, APIURL: closed.URL, APIPath: "/v1/embeddings", APIKey: "mock-only", Model: "test-model", Dimensions: 2, Timeout: 5 * time.Second})
			require.NoError(t, err)
			_, err = e.EmbedBatch(context.Background(), []string{"text"})
			require.Equal(t, embed.FaultOfProvider, embed.FaultOf(err), "nobody listens")
		})
	}
	for _, err := range []error{&embed.UnusableEmbeddingError{Input: 0, Dimensions: 32, Want: 64}, &embed.UnusableEmbeddingError{Input: -1, Dimensions: 1, Want: 2}, errors.New("no words for it")} {
		require.Equal(t, embed.FaultOfText, embed.FaultOf(err))
	}
	require.Equal(t, embed.FaultOfProvider, embed.FaultOf(fmt.Errorf("%w: %w", embed.ErrNoProvider, errors.New("it can't be loaded"))))
}

// A vector that is not usable is not kept, also if a later request of the same call fails.
func TestUnusableVectorOfAFailedCallIsNotCached(t *testing.T) {
	var away atomic.Bool
	away.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		switch {
		case !away.Load():
			_, _ = w.Write([]byte(`{"embedding": [1, 2]}`))
		case strings.Contains(string(body), "first"):
			_, _ = w.Write([]byte(`{"embedding": [1]}`))
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(server.Close)
	e, err := embed.NewEmbedder(t.Context(), &embed.Config{Provider: "ollama", APIURL: server.URL, APIPath: "/one-text", Model: "test-model", Dimensions: 2, Timeout: 5 * time.Second})
	require.NoError(t, err)
	cached := embed.NewCachedEmbedder(e, 10)
	_, err = cached.EmbedBatch(t.Context(), []string{"first", "second"})
	require.Error(t, err)
	away.Store(false)
	vectors, err := cached.EmbedBatch(t.Context(), []string{"first", "second"})
	require.NoError(t, err)
	require.Equal(t, [][]float32{{1, 2}, {1, 2}}, vectors)
}

// breaksOff answers the first requests with the beginning of an answer, over HTTP/2.
func breaksOff(t *testing.T, requests int32) (url string, asked *atomic.Int32) {
	asked = new(atomic.Int32)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if asked.Add(1) > requests {
			_, _ = w.Write([]byte(`{"data": [{"index": 0, "embedding": [1, 2]}], "embeddings": [[1, 2]]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data": [`))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	before := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = before })
	return server.URL, asked
}

func TestAnswerThatBreaksOffIsTheProvidersFailure(t *testing.T) {
	for _, provider := range []string{"voyage", "ollama", "openai", "orca"} {
		t.Run(provider, func(t *testing.T) {
			url, _ := breaksOff(t, 1)
			e, err := embed.NewEmbedder(t.Context(), &embed.Config{Provider: provider, APIURL: url, APIPath: "/v1/embeddings", APIKey: "mock-only", Model: "test-model", Dimensions: 2, Timeout: 5 * time.Second})
			require.NoError(t, err)
			_, err = e.EmbedBatch(t.Context(), []string{"text"})
			require.Error(t, err)
			require.Equal(t, embed.FaultOfProvider, embed.FaultOf(err), "%v", err)
		})
	}
}

// The queue keeps the wait that Voyage asks for, so the client does not ask again by itself.
func TestVoyageIsNotAskedWithinTheWaitItAskedFor(t *testing.T) {
	for _, status := range []int{429, 503} {
		mock := &batchHTTPMock{status: status}
		provider := embed.InBackground(newBatchProvider(t, "voyage", "text", mock))
		_, err := provider.SendDocuments(t.Context(), func() error { return nil }, []string{"0", "1"}, 512, 0)
		require.Error(t, err)
		require.Len(t, mock.sizes, 1)
	}
}

// shiftedEmbedder fails and returns another number of vectors than it got texts.
type shiftedEmbedder struct {
	embed.Embedder
	vectors [][]float32
}

func (e shiftedEmbedder) Dimensions() int { return 2 }
func (e shiftedEmbedder) EmbedBatch(context.Context, []string) ([][]float32, error) {
	return e.vectors, &embed.ProviderError{StatusCode: 503}
}

func TestVectorsOfAFailedCallNeedTheirTexts(t *testing.T) {
	for _, vectors := range [][][]float32{{{1, 0}}, {{1, 0}, {2, 0}, {3, 0}}} {
		cached := embed.NewCachedEmbedder(shiftedEmbedder{vectors: vectors}, 10)
		_, err := cached.EmbedBatch(t.Context(), []string{"first", "second"})
		require.Error(t, err)
		require.Zero(t, cached.Stats().Size)
	}
}
