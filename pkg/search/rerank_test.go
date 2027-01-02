package search

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCrossEncoderDisabled(t *testing.T) {
	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled: false,
	})

	candidates := []RerankCandidate{
		{ID: "1", Content: "First document", Score: 0.9},
		{ID: "2", Content: "Second document", Score: 0.8},
		{ID: "3", Content: "Third document", Score: 0.7},
	}

	results, err := ce.Rerank(context.Background(), "test query", candidates)
	require.NoError(t, err)

	// Should pass through without reranking
	assert.Len(t, results, 3)
	assert.Equal(t, "1", results[0].ID)
	assert.Equal(t, "2", results[1].ID)
	assert.Equal(t, "3", results[2].ID)

	// Nothing was judged.
	for _, result := range results {
		assert.Equal(t, RerankVerdict{}, result.Verdict)
	}
}

func TestCrossEncoderRerank(t *testing.T) {
	// Create mock reranking server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Return Cohere-style response that reverses the ranking
		response := map[string]interface{}{
			"results": []map[string]interface{}{
				{"index": 2, "relevance_score": 0.95}, // Third doc is most relevant
				{"index": 0, "relevance_score": 0.80}, // First doc second
				{"index": 1, "relevance_score": 0.60}, // Second doc last
			},
		}
		json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()

	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled: true,
		APIURL:  server.URL,
		Model:   "test-model",
		TopK:    100,
		Timeout: 5 * time.Second,
	})

	candidates := []RerankCandidate{
		{ID: "1", Content: "First document", Score: 0.9},
		{ID: "2", Content: "Second document", Score: 0.8},
		{ID: "3", Content: "Third document", Score: 0.7},
	}

	results, err := ce.Rerank(context.Background(), "test query", candidates)
	require.NoError(t, err)

	// Reranked order should be: 3, 1, 2
	assert.Len(t, results, 3)
	assert.Equal(t, "3", results[0].ID, "Third doc should be first after rerank")
	assert.Equal(t, "1", results[1].ID, "First doc should be second after rerank")
	assert.Equal(t, "2", results[2].ID, "Second doc should be third after rerank")

	// Check scores
	assert.Equal(t, 0.95, results[0].Verdict.Score.Value)
	assert.Equal(t, 0.80, results[1].Verdict.Score.Value)
	assert.Equal(t, 0.60, results[2].Verdict.Score.Value)

	// Check rank tracking
	assert.Equal(t, 3, results[0].OriginalRank, "Third doc was originally rank 3")
}

func TestCrossEncoderMinScore(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response := map[string]interface{}{
			"results": []map[string]interface{}{
				{"index": 0, "relevance_score": 0.9},
				{"index": 1, "relevance_score": 0.5},
				{"index": 2, "relevance_score": 0.2}, // Below threshold
			},
		}
		json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()

	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled:  true,
		APIURL:   server.URL,
		MinScore: 0.3, // Filter out scores below 0.3
		Timeout:  5 * time.Second,
	})

	candidates := []RerankCandidate{
		{ID: "1", Content: "First", Score: 0.9},
		{ID: "2", Content: "Second", Score: 0.8},
		{ID: "3", Content: "Third", Score: 0.7},
	}

	results, err := ce.Rerank(context.Background(), "query", candidates)
	require.NoError(t, err)

	// Preserve the complete raw batch so Service validates before filtering.
	assert.Len(t, results, 3)
	assert.Equal(t, "1", results[0].ID)
	assert.Equal(t, "2", results[1].ID)
	assert.Equal(t, "3", results[2].ID, "the adapter leaves nothing out")
	assert.Equal(t, 0.3, ce.MinimumScore())
}

func TestCrossEncoderHuggingFaceFormat(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// HuggingFace TEI format - scores in order
		response := map[string]interface{}{
			"scores": []float64{0.3, 0.9, 0.6},
		}
		json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()

	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled: true,
		APIURL:  server.URL,
		Timeout: 5 * time.Second,
	})

	candidates := []RerankCandidate{
		{ID: "1", Content: "First", Score: 0.9},
		{ID: "2", Content: "Second", Score: 0.8},
		{ID: "3", Content: "Third", Score: 0.7},
	}

	results, err := ce.Rerank(context.Background(), "query", candidates)
	require.NoError(t, err)

	// The scores are those of the documents in their order; runRerank ranks 2 (0.9) > 3 (0.6) > 1 (0.3).
	assert.Equal(t, []RerankAnswer{
		{ID: "1", OriginalRank: 1, Verdict: RerankScored(0.3)},
		{ID: "2", OriginalRank: 2, Verdict: RerankScored(0.9)},
		{ID: "3", OriginalRank: 3, Verdict: RerankScored(0.6)},
	}, results)
	outcome := NewService(nil, DefaultVectorDimensions, nil).rerankWith(t.Context(), ce, "query", candidates, rerankRunOptions{})
	assert.Equal(t, []string{"2", "3", "1"}, rerankResultIDs(outcome.results(candidates)))
}

func TestCrossEncoderTopK(t *testing.T) {
	callCount := 0
	var receivedDocs []string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++

		var req map[string]interface{}
		json.NewDecoder(r.Body).Decode(&req)
		if docs, ok := req["documents"].([]interface{}); ok {
			receivedDocs = make([]string, len(docs))
			for i, d := range docs {
				receivedDocs[i] = d.(string)
			}
		}

		// Return scores for whatever we received
		scores := make([]float64, len(receivedDocs))
		for i := range scores {
			scores[i] = float64(len(receivedDocs)-i) / float64(len(receivedDocs))
		}
		json.NewEncoder(w).Encode(map[string]interface{}{"scores": scores})
	}))
	defer server.Close()

	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled: true,
		APIURL:  server.URL,
		TopK:    3, // Only rerank top 3
		Timeout: 5 * time.Second,
	})

	// Send 5 candidates
	candidates := []RerankCandidate{
		{ID: "1", Content: "Doc 1", Score: 0.9},
		{ID: "2", Content: "Doc 2", Score: 0.8},
		{ID: "3", Content: "Doc 3", Score: 0.7},
		{ID: "4", Content: "Doc 4", Score: 0.6},
		{ID: "5", Content: "Doc 5", Score: 0.5},
	}

	_, err := ce.Rerank(context.Background(), "query", candidates)
	require.NoError(t, err)

	// Only 3 documents should be sent to the API
	assert.Len(t, receivedDocs, 3)
}

func TestCrossEncoderAPIError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled: true,
		APIURL:  server.URL,
		Timeout: 5 * time.Second,
	})

	candidates := []RerankCandidate{
		{ID: "1", Content: "First", Score: 0.9},
		{ID: "2", Content: "Second", Score: 0.8},
	}

	// The API error is reported; the search Service owns the fallback.
	results, err := ce.Rerank(context.Background(), "query", candidates)
	require.Error(t, err)
	assert.Nil(t, results)
}

func TestCrossEncoderEmptyCandidates(t *testing.T) {
	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled: true,
	})

	results, err := ce.Rerank(context.Background(), "query", []RerankCandidate{})
	require.NoError(t, err)
	assert.Empty(t, results)
}

func TestDefaultCrossEncoderConfig(t *testing.T) {
	config := DefaultCrossEncoderConfig()

	assert.False(t, config.Enabled)
	assert.Equal(t, "http://localhost:8081/rerank", config.APIURL)
	assert.Equal(t, "cross-encoder/ms-marco-MiniLM-L-6-v2", config.Model)
	assert.Equal(t, 100, config.TopK)
	assert.Equal(t, 30*time.Second, config.Timeout)
	assert.Equal(t, 0.0, config.MinScore)
}

func TestCrossEncoderWithAuth(t *testing.T) {
	var receivedAuth string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedAuth = r.Header.Get("Authorization")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"scores": []float64{0.9, 0.8},
		})
	}))
	defer server.Close()

	ce := NewCrossEncoder(&CrossEncoderConfig{
		Enabled: true,
		APIURL:  server.URL,
		APIKey:  "test-api-key",
		Timeout: 5 * time.Second,
	})

	candidates := []RerankCandidate{
		{ID: "1", Content: "First", Score: 0.9},
		{ID: "2", Content: "Second", Score: 0.8},
	}

	_, err := ce.Rerank(context.Background(), "query", candidates)
	require.NoError(t, err)

	assert.Equal(t, "Bearer test-api-key", receivedAuth)
}

func TestCrossEncoderAdditionalAPIResponseBranches(t *testing.T) {
	t.Run("simple rankings response", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(map[string]interface{}{
				"rankings": []map[string]interface{}{
					{"index": 1, "score": 0.95},
					{"index": 0, "score": 0.25},
				},
			})
		}))
		defer server.Close()

		ce := NewCrossEncoder(&CrossEncoderConfig{Enabled: true, APIURL: server.URL, Timeout: time.Second})
		out, err := ce.Rerank(context.Background(), "query", []RerankCandidate{
			{ID: "a", Content: "alpha", Score: 0.1},
			{ID: "b", Content: "beta", Score: 0.2},
		})
		require.NoError(t, err)
		require.Len(t, out, 2)
		assert.Equal(t, "b", out[0].ID)
		assert.Equal(t, 0.95, out[0].Verdict.Score.Value)
	})

	t.Run("malformed response is an error", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("not-json"))
		}))
		defer server.Close()

		ce := NewCrossEncoder(&CrossEncoderConfig{Enabled: true, APIURL: server.URL, Timeout: time.Second})
		out, err := ce.Rerank(context.Background(), "query", []RerankCandidate{
			{ID: "a", Content: "alpha", Score: 0.9},
			{ID: "b", Content: "beta", Score: 0.8},
		})
		require.ErrorContains(t, err, "failed to parse response")
		assert.Nil(t, out)
	})

	t.Run("unrecognized response and invalid request url are errors", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(map[string]interface{}{"ok": true})
		}))
		defer server.Close()

		candidates := []RerankCandidate{{ID: "a", Content: "alpha", Score: 0.7}}
		ce := NewCrossEncoder(&CrossEncoderConfig{Enabled: true, APIURL: server.URL, Timeout: time.Second})
		out, err := ce.Rerank(context.Background(), "query", candidates)
		require.ErrorContains(t, err, "rerank response contains no valid results")
		assert.Nil(t, out)
		svc := NewService(nil, DefaultVectorDimensions, nil)
		svc.SetReranker(ce)
		rows, err := svc.RerankCandidates(context.Background(), "query", candidates, nil)
		require.ErrorContains(t, err, "rerank failed")
		require.Nil(t, rows)

		badURL := NewCrossEncoder(&CrossEncoderConfig{Enabled: true, APIURL: "://bad-url", Timeout: time.Second})
		out, err = badURL.Rerank(context.Background(), "query", candidates)
		require.ErrorContains(t, err, "failed to create request")
		assert.Nil(t, out)
	})
}

func TestCrossEncoder_NameEnabledConfigAndAvailability(t *testing.T) {
	ce := NewCrossEncoder(nil)
	assert.Equal(t, "cross_encoder", ce.Name())
	assert.False(t, ce.Enabled())
	require.NotNil(t, ce.Config())

	health := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer health.Close()

	ce = NewCrossEncoder(&CrossEncoderConfig{
		Enabled: true,
		APIURL:  health.URL + "/rerank",
		Timeout: 5 * time.Second,
	})
	assert.True(t, ce.Enabled())
	assert.True(t, ce.IsAvailable(context.Background()))

	ce.config.Enabled = false
	assert.False(t, ce.IsAvailable(context.Background()))
}

func TestRerankCandidatesCompletesValidPartialProviderOrder(t *testing.T) {
	svc := NewService(nil, DefaultVectorDimensions, nil)
	svc.SetReranker(&testReranker{
		enabled: true,
		results: []RerankAnswer{{ID: "c", OriginalRank: 3, Verdict: RerankScored(0.9)}},
	})
	candidates := []RerankCandidate{
		{ID: "a", Content: "alpha", Score: 0.9},
		{ID: "b", Content: "beta", Score: 0.8},
		{ID: "c", Content: "gamma", Score: 0.7},
	}

	results, err := svc.RerankCandidates(context.Background(), "query", candidates, nil)
	require.NoError(t, err)
	require.Len(t, results, 3)
	require.Equal(t, []string{"c", "a", "b"}, []string{results[0].ID, results[1].ID, results[2].ID})
	require.Equal(t, []int{1, 2, 3}, []int{results[0].NewRank, results[1].NewRank, results[2].NewRank})
}

func TestLLMReranker_DefaultsAndPassThrough(t *testing.T) {
	cfg := DefaultLLMRerankerConfig()
	require.NotNil(t, cfg)
	assert.False(t, cfg.Enabled)
	assert.Equal(t, 25, cfg.MaxCandidates)

	r := NewLLMReranker(nil, nil)
	assert.Equal(t, "heimdall_llm", r.Name())
	assert.False(t, r.Enabled())
	assert.False(t, r.IsAvailable(context.Background()))

	cands := []RerankCandidate{
		{ID: "a", Content: "alpha", Score: 0.8},
		{ID: "b", Content: "beta", Score: 0.6},
	}
	out, err := r.Rerank(context.Background(), "q", cands)
	require.NoError(t, err)
	require.Len(t, out, 2)
	assert.Equal(t, "a", out[0].ID)
	assert.Equal(t, "b", out[1].ID)
}

func TestLLMReranker_BuildPromptAndParseResponse(t *testing.T) {
	r := NewLLMReranker(&LLMRerankerConfig{
		Enabled:       true,
		Timeout:       time.Second,
		MaxCandidates: 3,
		MaxDocChars:   5,
		MaxQueryChars: 5,
	}, func(ctx context.Context, prompt string) (string, error) {
		return `{"ranked":[{"index":1,"score":0.9},{"index":0,"score":0.4}]}`, nil
	})

	prompt := r.buildPrompt("query-long", []RerankCandidate{
		{ID: "a", Content: "abcdefg", Score: 0.1},
	})
	assert.Contains(t, prompt, "id=a")
	assert.Contains(t, prompt, "abcde")
	assert.False(t, strings.Contains(prompt, "abcdefg"))

	order, scores, err := parseLLMRerankResponse(`{"ranked":[{"index":2,"score":0.7},{"index":1,"score":0.5}]}`, 3)
	require.NoError(t, err)
	require.Equal(t, []int{2, 1}, order)
	require.InDelta(t, 0.7, scores[2], 1e-9)

	order, scores, err = parseLLMRerankResponse(`{"order":[1,0],"scores":[0.8,0.4]}`, 3)
	require.NoError(t, err)
	require.Equal(t, []int{1, 0}, order)
	require.InDelta(t, 0.8, scores[1], 1e-9)
	require.InDelta(t, 0.4, scores[0], 1e-9)

	order, scores, err = parseLLMRerankResponse("ranks 2 then 0", 3)
	require.Error(t, err)
	require.Nil(t, order)
	require.Nil(t, scores)

	order, scores, err = parseLLMRerankResponse(`{"order":[1,0,1],"scores":[0.8,0.4,0.1]}`, 3)
	require.Error(t, err)
	require.Nil(t, order)
	require.Nil(t, scores)

	order, scores, err = parseLLMRerankResponse("ranks 2 then 0 then 2", 3)
	require.Error(t, err)
	require.Nil(t, order)
	require.Nil(t, scores)

	order, scores, err = parseLLMRerankResponse("ranks -1 then 0", 3)
	require.Error(t, err)
	require.Nil(t, order)
	require.Nil(t, scores)

	order, scores, err = parseLLMRerankResponse("no ranking", 3)
	require.Error(t, err)
	require.Nil(t, order)
	require.Nil(t, scores)
}

// Filtering is applied only after Service validates the complete raw batch.
func TestLLMReranker_AllBelowMinScoreStaysVisibleForValidation(t *testing.T) {
	r := NewLLMReranker(&LLMRerankerConfig{Enabled: true, Timeout: time.Second, MinScore: 0.5}, func(context.Context, string) (string, error) {
		return `{"ranked":[{"index":1,"score":0.2},{"index":0,"score":0.1}]}`, nil
	})
	out, err := r.Rerank(context.Background(), "q", []RerankCandidate{{ID: "a", Content: "alpha", Score: 0.8}, {ID: "b", Content: "beta", Score: 0.6}})
	require.NoError(t, err)
	require.Equal(t, []string{"b", "a"}, []string{out[0].ID, out[1].ID})
	assert.Equal(t, 0.5, r.MinimumScore())
}

func TestLLMReranker_RerankScoredFilteredAndFallbacks(t *testing.T) {
	cfg := &LLMRerankerConfig{
		Enabled:       true,
		Timeout:       time.Second,
		MaxCandidates: 2,
		MaxDocChars:   100,
		MaxQueryChars: 4,
		MinScore:      0.5,
	}
	var gotPrompt string
	r := NewLLMReranker(cfg, func(ctx context.Context, prompt string) (string, error) {
		gotPrompt = prompt
		return `{"ranked":[{"index":1,"score":0.9},{"index":0,"score":0.2}]}`, nil
	})

	cands := []RerankCandidate{
		{ID: "a", Content: "alpha", Score: 0.8},
		{ID: "b", Content: "beta", Score: 0.6},
		{ID: "c", Content: "gamma", Score: 0.4},
	}
	out, err := r.Rerank(context.Background(), "query-long", cands)
	require.NoError(t, err)
	require.NotEmpty(t, gotPrompt)
	require.Len(t, out, 2)
	assert.Equal(t, "b", out[0].ID)
	assert.Equal(t, "a", out[1].ID, "the adapter leaves nothing out")

	// The explicit rerank API has an error channel, so malformed provider
	// output returns the canonical owner failure instead of fallback rows.
	rBad := NewLLMReranker(cfg, func(ctx context.Context, prompt string) (string, error) {
		return "{}", nil
	})
	out, err = rBad.Rerank(context.Background(), "q", cands[:2])
	require.ErrorContains(t, err, "rerank response contains no valid results")
	require.Nil(t, out)
	svc := NewService(nil, DefaultVectorDimensions, nil)
	svc.SetReranker(rBad)
	rows, err := svc.RerankCandidates(context.Background(), "q", cands[:2], nil)
	require.ErrorContains(t, err, "rerank failed")
	require.Nil(t, rows)

	// So does an order that names no candidate.
	rOutOfRange := NewLLMReranker(cfg, func(ctx context.Context, prompt string) (string, error) {
		return `{"order":[7,9]}`, nil
	})
	out, err = rOutOfRange.Rerank(context.Background(), "q", cands[:2])
	require.ErrorContains(t, err, "rerank response contains invalid results")
	require.Nil(t, out)
	svc.SetReranker(rOutOfRange)
	rows, err = svc.RerankCandidates(context.Background(), "q", cands[:2], nil)
	require.ErrorContains(t, err, "rerank failed")
	require.Nil(t, rows)
}

func TestLLMReranker_RerankOrderPreservesRawSubsetAndErrorFallback(t *testing.T) {
	cfg := &LLMRerankerConfig{
		Enabled:       true,
		Timeout:       time.Second,
		MaxCandidates: 0,
		MaxDocChars:   0,
	}
	cands := []RerankCandidate{
		{ID: "a", Content: "alpha", Score: 0.8},
		{ID: "b", Content: "beta", Score: 0.6},
		{ID: "c", Content: "gamma", Score: 0.4},
	}

	r := NewLLMReranker(cfg, func(ctx context.Context, prompt string) (string, error) {
		return `{"order":[2,0]}`, nil
	})
	out, err := r.Rerank(t.Context(), " query ", cands)
	require.NoError(t, err)
	require.Len(t, out, 2)
	assert.Equal(t, "c", out[0].ID)
	assert.Equal(t, "a", out[1].ID)
	assert.Equal(t, []RerankVerdict{RerankPlaced(1), RerankPlaced(2)}, []RerankVerdict{out[0].Verdict, out[1].Verdict})

	out, err = r.Rerank(context.Background(), "query", nil)
	require.NoError(t, err)
	assert.Empty(t, out)

	rErr := NewLLMReranker(cfg, func(ctx context.Context, prompt string) (string, error) {
		return "", context.Canceled
	})
	out, err = rErr.Rerank(context.Background(), "query", cands[:2])
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, out)
}
