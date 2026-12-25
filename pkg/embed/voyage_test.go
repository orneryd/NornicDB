package embed

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestVoyageEmbedderUsesInputTypes(t *testing.T) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/embeddings", r.URL.Path)
		require.Equal(t, "Bearer voyage-key", r.Header.Get("Authorization"))
		var req map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		requests = append(requests, req)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{"index": 0, "embedding": []float32{1, 0, 0}},
			},
			"model": "voyage-test",
			"usage": map[string]any{"total_tokens": 3},
		}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{
		Provider:   "voyage",
		APIURL:     server.URL,
		APIKey:     "voyage-key",
		Model:      "voyage-test",
		Dimensions: 3,
		Timeout:    time.Second,
	})
	require.NoError(t, err)

	queryVec, err := embedder.Embed(context.Background(), "needle")
	require.NoError(t, err)
	docVecs, err := embedder.EmbedBatch(context.Background(), []string{"haystack"})
	require.NoError(t, err)

	require.Equal(t, []float32{1, 0, 0}, queryVec)
	require.Equal(t, [][]float32{{1, 0, 0}}, docVecs)
	require.Len(t, requests, 2)
	require.Equal(t, "query", requests[0]["input_type"])
	require.Equal(t, "document", requests[1]["input_type"])
	require.Equal(t, float64(3), requests[0]["output_dimension"])
	require.Equal(t, true, requests[0]["truncation"])
}

func TestVoyageEmbedderContextualizedDocumentChunks(t *testing.T) {
	var got struct {
		Inputs             []string `json:"inputs"`
		Model              string   `json:"model"`
		InputType          string   `json:"input_type"`
		OutputDimension    int      `json:"output_dimension"`
		EnableAutoChunking bool     `json:"enable_auto_chunking"`
		ChunkSize          int      `json:"chunk_size"`
		ChunkOverlap       int      `json:"chunk_overlap"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/contextualizedembeddings", r.URL.Path)
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{
					"index": 0,
					"data": []map[string]any{
						{"index": 0, "text": "first chunk", "embedding": []float32{1, 0}},
						{"index": 1, "text": "second chunk", "embedding": []float32{0, 1}},
					},
				},
			},
			"model":           "voyage-context-4",
			"chunker_version": "voyage-chunker-test",
			"usage":           map[string]any{"total_tokens": 9},
		}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{
		Provider:   "voyage",
		APIURL:     server.URL,
		APIKey:     "voyage-key",
		Dimensions: 2,
		Mode:       VoyageModeContextualized,
		Timeout:    time.Second,
	})
	require.NoError(t, err)

	result, err := embedder.EmbedDocumentChunks(context.Background(), "whole document", 0, 64)
	require.NoError(t, err)

	require.Equal(t, []string{"whole document"}, got.Inputs)
	require.Equal(t, "voyage-context-4", got.Model)
	require.Equal(t, "document", got.InputType)
	require.Equal(t, 2, got.OutputDimension)
	require.True(t, got.EnableAutoChunking)
	require.Equal(t, VoyageContextualizedDefaultChunkTokens, got.ChunkSize)
	require.Equal(t, 64, got.ChunkOverlap)
	require.Equal(t, []string{"first chunk", "second chunk"}, result.Chunks)
	require.Equal(t, [][]float32{{1, 0}, {0, 1}}, result.Embeddings)
	require.Equal(t, "voyage-context-4", result.Model)
	require.Equal(t, "voyage-chunker-test", result.ChunkerVersion)
	require.Equal(t, 9, result.TotalTokens)
}

func TestVoyageEmbedderContextualizedLongDocumentUsesBoundedAutoChunkedSegments(t *testing.T) {
	const safeRequestBytes = 96_000
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/contextualizedembeddings", r.URL.Path)
		var got struct {
			Inputs             []string `json:"inputs"`
			EnableAutoChunking bool     `json:"enable_auto_chunking"`
			ChunkSize          int      `json:"chunk_size"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		require.True(t, got.EnableAutoChunking)
		require.Equal(t, 128, got.ChunkSize)
		require.Len(t, got.Inputs, 1)
		require.LessOrEqual(t, len(got.Inputs[0]), safeRequestBytes)
		require.True(t, len(got.Inputs[0]) == 0 || !strings.HasPrefix(got.Inputs[0], " "), "segments must begin at a word boundary")
		requests = append(requests, got.Inputs[0])

		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "data": []map[string]any{
				{"index": 0, "text": got.Inputs[0], "embedding": []float32{1, 1}},
			}}},
			"model":           "voyage-context-4",
			"chunker_version": "voyage-auto-v1",
			"usage":           map[string]any{"total_tokens": len(got.Inputs[0]) / 2},
		}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{
		Provider:   "voyage",
		APIURL:     server.URL,
		APIKey:     "voyage-key",
		Dimensions: 2,
		Mode:       VoyageModeContextualized,
		Timeout:    time.Second,
	})
	require.NoError(t, err)

	text := strings.Repeat("привет мир. ", 20_000)
	result, err := embedder.EmbedDocumentChunks(context.Background(), text, 128, -1)
	require.NoError(t, err)

	require.Greater(t, len(requests), 1, "an oversized document must be split across requests")
	require.Equal(t, text, strings.Join(requests, ""))
	require.Equal(t, requests, result.Chunks)
	require.Len(t, result.Embeddings, len(result.Chunks))
	require.Equal(t, "voyage-auto-v1", result.ChunkerVersion)
}

func TestVoyageContextualizedOverlapDistinguishesUnsetAndZero(t *testing.T) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		requests = append(requests, got)
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{"index": 0, "data": []map[string]any{{"index": 0, "text": "document", "embedding": []float32{1}}}}},
		}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{Provider: "voyage", APIURL: server.URL, APIKey: "key", Dimensions: 1, Mode: VoyageModeContextualized})
	require.NoError(t, err)
	_, err = embedder.EmbedDocumentChunks(context.Background(), "document", 128, -1)
	require.NoError(t, err)
	_, err = embedder.EmbedDocumentChunks(context.Background(), "document", 128, 0)
	require.NoError(t, err)

	require.NotContains(t, requests[0], "chunk_overlap")
	require.Equal(t, float64(0), requests[1]["chunk_overlap"])
}

func TestVoyageContextualizedSegmentsPreserveUnicodeAndText(t *testing.T) {
	text := strings.Repeat("я", 101)
	segments := splitVoyageContextualizedSegments(text, 17)
	require.Greater(t, len(segments), 1)
	require.Equal(t, text, strings.Join(segments, ""))
	for _, segment := range segments {
		require.True(t, utf8.ValidString(segment))
		require.LessOrEqual(t, len(segment), 17)
	}
}

func TestVoyageContextualizedDocumentsShareRequest(t *testing.T) {
	requestCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		var got struct {
			Inputs []string `json:"inputs"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		require.Equal(t, []string{"first", "second", "third"}, got.Inputs)
		data := make([]map[string]any, len(got.Inputs))
		for i, input := range got.Inputs {
			data[i] = map[string]any{
				"index": i,
				"data":  []map[string]any{{"index": 0, "text": input, "embedding": []float32{float32(i), 1}}},
			}
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": data, "model": "voyage-context-4", "usage": map[string]any{"total_tokens": 3},
		}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{
		Provider: "voyage", APIURL: server.URL, APIKey: "voyage-key",
		Dimensions: 2, Mode: VoyageModeContextualized, Timeout: time.Second,
	})
	require.NoError(t, err)

	results, err := embedder.EmbedDocumentBatchChunks(context.Background(), []string{"first", "second", "third"}, 512, 0)
	require.NoError(t, err)
	require.Equal(t, 1, requestCount)
	require.Len(t, results, 3)
	for i, result := range results {
		require.Equal(t, []string{[]string{"first", "second", "third"}[i]}, result.Chunks)
		require.Len(t, result.Embeddings, 1)
	}
}

func TestVoyageContextualizedDocumentBatchPacksRequestsWithinProviderLimits(t *testing.T) {
	var requestInputs [][]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got struct {
			Inputs []string `json:"inputs"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		requestInputs = append(requestInputs, append([]string(nil), got.Inputs...))

		data := make([]map[string]any, len(got.Inputs))
		for i, input := range got.Inputs {
			data[i] = map[string]any{
				"index": i,
				"data":  []map[string]any{{"index": 0, "text": input, "embedding": []float32{float32(len(input)), 1}}},
			}
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data": data, "model": "voyage-context-4", "usage": map[string]any{"total_tokens": len(got.Inputs)},
		}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{
		Provider: "voyage", APIURL: server.URL, APIKey: "voyage-key",
		Dimensions: 2, Mode: VoyageModeContextualized, Timeout: time.Second,
	})
	require.NoError(t, err)

	texts := []string{
		strings.Repeat("a", 40_000),
		strings.Repeat("b", 40_000),
		strings.Repeat("c", 40_000),
	}
	results, err := embedder.EmbedDocumentBatchChunks(context.Background(), texts, 512, 0)
	require.NoError(t, err)
	require.Len(t, requestInputs, 2)
	for _, inputs := range requestInputs {
		requestBytes := 0
		for _, input := range inputs {
			requestBytes += len(input)
		}
		require.LessOrEqual(t, requestBytes, VoyageContextualizedSafeRequestBytes)
	}
	require.Len(t, results, len(texts))
	for i, result := range results {
		require.Equal(t, []string{texts[i]}, result.Chunks)
	}

	requestInputs = nil
	texts = make([]string, VoyageContextualizedMaxInputs+1)
	for i := range texts {
		texts[i] = "x"
	}
	results, err = embedder.EmbedDocumentBatchChunks(context.Background(), texts, 512, 0)
	require.NoError(t, err)
	require.Len(t, requestInputs, 2)
	require.Len(t, requestInputs[0], VoyageContextualizedMaxInputs)
	require.Len(t, requestInputs[1], 1)
	require.Len(t, results, len(texts))
}

// contextualizedTextRequest is one request to the contextualized endpoint for
// texts that stay whole. The pointers tell an absent field from a zero one.
type contextualizedTextRequest struct {
	Path               string
	Inputs             [][]string `json:"inputs"`
	Model              string     `json:"model"`
	InputType          string     `json:"input_type"`
	OutputDimension    int        `json:"output_dimension"`
	EnableAutoChunking *bool      `json:"enable_auto_chunking"`
	ChunkSize          *int       `json:"chunk_size"`
	ChunkOverlap       *int       `json:"chunk_overlap"`
}

// newContextualizedTextServer answers with one vector per input, last input
// first, and records the requests. The first number in a text is its vector.
func newContextualizedTextServer(t *testing.T, requests *[]contextualizedTextRequest, answer func([]map[string]any) []map[string]any) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := contextualizedTextRequest{Path: r.URL.Path}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		*requests = append(*requests, got)
		if got.Path != "/v1/contextualizedembeddings" {
			http.Error(w, "unexpected request to "+got.Path+" for "+got.Model, http.StatusNotFound)
			return
		}
		data := make([]map[string]any, 0, len(got.Inputs))
		for index := len(got.Inputs) - 1; index >= 0; index-- {
			var value float32
			_, _ = fmt.Sscan(got.Inputs[index][0], &value)
			data = append(data, map[string]any{"index": index, "data": []map[string]any{{"index": 0, "embedding": []float32{value, 1}}}})
		}
		if answer != nil {
			data = answer(data)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data, "model": got.Model, "usage": map[string]any{"total_tokens": 3}})
	}))
	t.Cleanup(server.Close)
	return server
}

func newContextualizedTextEmbedder(t *testing.T, url, model string) *VoyageEmbedder {
	t.Helper()
	embedder, err := NewVoyage(&Config{
		Provider: "voyage", APIURL: url, APIKey: "voyage-key", Model: model,
		Dimensions: 2, Mode: VoyageModeContextualized, Timeout: 5 * time.Second,
	})
	require.NoError(t, err)
	return embedder
}

// A question must be embedded by the model that embedded the documents
// (N152-1047). It went to /v1/embeddings with voyage-4-large.
func TestVoyageEmbedderContextualizedEmbedsWholeTextsWithTheDocumentModel(t *testing.T) {
	for _, tc := range []struct{ configured, want string }{
		{"", "voyage-context-4"},
		{"voyage-context-4", "voyage-context-4"},
		{" voyage-context-3 ", "voyage-context-3"},
		// A text model in this mode never embedded the documents either.
		{"voyage-4-large", "voyage-context-4"},
	} {
		t.Run(tc.configured, func(t *testing.T) {
			var requests []contextualizedTextRequest
			server := newContextualizedTextServer(t, &requests, nil)
			embedder := newContextualizedTextEmbedder(t, server.URL, tc.configured)

			vector, err := embedder.Embed(t.Context(), "7 question")
			require.NoError(t, err)
			require.Equal(t, []float32{7, 1}, vector)
			vectors, err := embedder.EmbedBatchWithInputType(t.Context(), []string{"1 a", "2 b", "3 c"}, InputTypeQuery)
			require.NoError(t, err)
			require.Equal(t, [][]float32{{1, 1}, {2, 1}, {3, 1}}, vectors, "vectors follow the order of the texts")
			vector, err = embedder.EmbedWithInputType(t.Context(), "4 passage", InputTypeDocument)
			require.NoError(t, err)
			require.Equal(t, []float32{4, 1}, vector)

			whole := func(inputType string, texts ...string) contextualizedTextRequest {
				request := contextualizedTextRequest{Path: "/v1/contextualizedembeddings", Model: tc.want, InputType: inputType, OutputDimension: 2}
				for _, text := range texts {
					request.Inputs = append(request.Inputs, []string{text})
				}
				return request
			}
			require.Equal(t, []contextualizedTextRequest{
				whole("query", "7 question"),
				whole("query", "1 a", "2 b", "3 c"),
				whole("document", "4 passage"),
			}, requests, "one input per text, and no auto-chunking")
		})
	}
}

func TestVoyageEmbedderContextualizedWholeTextsKeepTheRequestLimits(t *testing.T) {
	var requests []contextualizedTextRequest
	server := newContextualizedTextServer(t, &requests, nil)
	embedder := newContextualizedTextEmbedder(t, server.URL, "voyage-context-4")

	texts := make([]string, 5)
	for i := range texts {
		texts[i] = fmt.Sprintf("%d %s", i, strings.Repeat("x", 12_000))
	}
	vectors, err := embedder.EmbedBatchWithInputType(t.Context(), texts, InputTypeQuery)
	require.NoError(t, err)
	require.Equal(t, [][]float32{{0, 1}, {1, 1}, {2, 1}, {3, 1}, {4, 1}}, vectors)
	require.Len(t, requests, 3)
	for i, want := range []int{2, 2, 1} {
		require.Len(t, requests[i].Inputs, want, "without auto-chunking all inputs of a request share 32,000 tokens")
	}
}

func TestVoyageEmbedderContextualizedWholeTextsRejectAnUnmatchedAnswer(t *testing.T) {
	for name, answer := range map[string]func([]map[string]any) []map[string]any{
		"missing input": func(data []map[string]any) []map[string]any { return data[1:] },
		"two vectors for one text": func(data []map[string]any) []map[string]any {
			items := data[0]["data"].([]map[string]any)
			data[0]["data"] = append(items, items[0])
			return data
		},
		"a chunk that was not sent": func(data []map[string]any) []map[string]any {
			data[0]["data"].([]map[string]any)[0]["index"] = 7
			return data
		},
		"one input twice": func(data []map[string]any) []map[string]any { return append(data, data[0]) },
		"an unknown input": func(data []map[string]any) []map[string]any {
			return append(data, map[string]any{"index": 2, "data": data[0]["data"]})
		},
	} {
		t.Run(name, func(t *testing.T) {
			var requests []contextualizedTextRequest
			server := newContextualizedTextServer(t, &requests, answer)
			_, err := newContextualizedTextEmbedder(t, server.URL, "").EmbedBatchWithInputType(t.Context(), []string{"1 a", "2 b"}, InputTypeQuery)
			var unusable *UnusableEmbeddingError
			require.ErrorAs(t, err, &unusable)
		})
	}
}

// Voyage's limit makes larger chunks smaller. The overlap must not fill them:
// 32,000 bytes of it made 8,001 chunks of this text, each one byte further.
func TestVoyageEmbedderContextualizedChunksAdvanceAtTheLimit(t *testing.T) {
	embedder := newContextualizedTextEmbedder(t, "http://127.0.0.1", "")
	for _, tc := range []struct {
		size, overlap int
		chunks        []int
	}{
		{50_000, 32_000, []int{32_000, 24_000}},
		{50_000, 60_000, []int{32_000, 24_000}},
		{50_000, 50, []int{32_000, 8_050}},
		{32_000, 50, []int{32_000, 8_050}},
	} {
		chunks, err := embedder.ChunkText(strings.Repeat("x", 40_000), tc.size, tc.overlap)
		require.NoError(t, err)
		lengths := make([]int, len(chunks))
		for i, chunk := range chunks {
			lengths[i] = len(chunk)
		}
		require.Equal(t, tc.chunks, lengths, "size %d, overlap %d", tc.size, tc.overlap)
	}
}

// Model names the model that is asked. EmbeddingSpace keeps the configured
// name: stored vectors carry it, and if it changed, every document would have
// to be embedded again.
func TestVoyageEmbedderReportsTheModelItAsksAndKeepsItsSpace(t *testing.T) {
	for _, tc := range []struct{ mode, configured, model, space string }{
		{VoyageModeText, "", "voyage-4-large", "text:voyage-4-large"},
		{VoyageModeText, "voyage-4-lite", "voyage-4-lite", "text:voyage-4-lite"},
		{VoyageModeMultimodal, "", "voyage-multimodal-3.5", "multimodal:voyage-multimodal-3.5"},
		{VoyageModeContextualized, "", "voyage-context-4", "contextualized:voyage-context-4"},
		{VoyageModeContextualized, "voyage-context-3", "voyage-context-3", "contextualized:voyage-context-3"},
		{VoyageModeContextualized, "voyage-4-lite", "voyage-context-4", "contextualized:voyage-4-lite"},
	} {
		embedder, err := NewVoyage(&Config{Provider: "voyage", APIKey: "voyage-key", Mode: tc.mode, Model: tc.configured, Dimensions: 2})
		require.NoError(t, err)
		require.Equal(t, tc.model, embedder.Model(), "%s %q", tc.mode, tc.configured)
		require.Equal(t, "voyage:"+tc.space+":2:https://api.voyageai.com", embedder.EmbeddingSpace())
	}
}

func TestVoyageMultimodalEmbedsStructuredDocumentsAndTextQueries(t *testing.T) {
	type capturedRequest struct {
		Path string
		Body map[string]any
	}
	requests := make([]capturedRequest, 0, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		requests = append(requests, capturedRequest{Path: r.URL.Path, Body: body})
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"data":  []map[string]any{{"index": 0, "embedding": []float32{1, 0}}},
			"model": "voyage-multimodal-3.5",
		}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{
		Provider:   "voyage",
		APIURL:     server.URL,
		APIKey:     "voyage-key",
		Model:      "voyage-multimodal-3.5",
		Dimensions: 2,
		Mode:       VoyageModeMultimodal,
	})
	require.NoError(t, err)
	require.True(t, embedder.UsesDocumentProperties())

	result, err := embedder.EmbedDocumentPropertyChunks(context.Background(), "flattened fallback", map[string]any{
		"_embedding_content": []any{
			map[string]any{"type": "text", "text": "diagram caption"},
			map[string]any{"type": "image_url", "image_url": "https://example.invalid/diagram.png"},
		},
	}, 512, 0)
	require.NoError(t, err)
	require.Len(t, result.Embeddings, 1)

	query, err := embedder.Embed(context.Background(), "find the diagram")
	require.NoError(t, err)
	require.Equal(t, []float32{1, 0}, query)
	require.Len(t, requests, 2)
	for _, request := range requests {
		require.Equal(t, "/v1/multimodalembeddings", request.Path)
		require.Equal(t, "voyage-multimodal-3.5", request.Body["model"])
	}
	require.Equal(t, "document", requests[0].Body["input_type"])
	documentContent := requests[0].Body["inputs"].([]any)[0].(map[string]any)["content"].([]any)
	require.Equal(t, "image_url", documentContent[1].(map[string]any)["type"])
	require.Equal(t, "query", requests[1].Body["input_type"])
	queryContent := requests[1].Body["inputs"].([]any)[0].(map[string]any)["content"].([]any)
	require.Equal(t, "text", queryContent[0].(map[string]any)["type"])
	require.Equal(t, "find the diagram", queryContent[0].(map[string]any)["text"])
	require.NotEmpty(t, embedder.EmbeddingSpace())
}

func TestVoyageMultimodalBatchesStructuredDocuments(t *testing.T) {
	requestCount := 0
	inputCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount++
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		inputs := body["inputs"].([]any)
		inputCount += len(inputs)
		data := make([]map[string]any, len(inputs))
		for index := range inputs {
			data[index] = map[string]any{"index": index, "embedding": []float32{float32(index + 1), 0}}
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"data": data, "model": "voyage-multimodal-3.5"}))
	}))
	t.Cleanup(server.Close)

	embedder, err := NewVoyage(&Config{
		Provider: "voyage", APIURL: server.URL, APIKey: "voyage-key",
		Model: "voyage-multimodal-3.5", Dimensions: 2, Mode: VoyageModeMultimodal,
	})
	require.NoError(t, err)

	results, err := embedder.EmbedDocumentPropertyBatchChunks(
		context.Background(),
		[]string{"first fallback", "second fallback"},
		[]map[string]any{
			{"_embedding_content": []any{map[string]any{"type": "text", "text": "first"}}},
			{"_embedding_content": []any{map[string]any{"type": "text", "text": "second"}}},
		},
		512,
		0,
	)
	require.NoError(t, err)
	require.Len(t, results, 2)
	require.Equal(t, 1, requestCount)
	require.Equal(t, 2, inputCount)
	require.Equal(t, []float32{1, 0}, results[0].Embeddings[0])
	require.Equal(t, []float32{2, 0}, results[1].Embeddings[0])
}

func TestVoyageContextualizedChunkSizeDefaultAndExplicit(t *testing.T) {
	require.Equal(t, VoyageContextualizedDefaultChunkTokens, voyageContextualizedChunkSize(0))
	require.Equal(t, VoyageContextualizedMaxChunkTokens, voyageContextualizedChunkSize(VoyageContextualizedMaxChunkTokens+1))
	require.Equal(t, 512, voyageContextualizedChunkSize(512))
}
