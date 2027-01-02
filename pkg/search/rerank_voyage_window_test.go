package search

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/voyage"
	"github.com/stretchr/testify/require"
)

// Keep one logical search window when the adapter needs several HTTP
// requests. Only the final batch contains the best candidate. If it fails,
// none of the earlier provider scores should displace the original order.
func TestRerankVoyageWindowAcrossRequests(t *testing.T) {
	const count = 250
	query := "bandicoot " + strings.Repeat("q", 502)
	candidates := make([]RerankCandidate, count)
	for i := range candidates {
		id := fmt.Sprintf("%03d", i)
		candidates[i] = RerankCandidate{ID: id, Content: id + strings.Repeat("7", 2044), Score: float64(count-i) / count}
	}
	for _, failLast := range []bool{false, true} {
		t.Run(fmt.Sprintf("failLast=%t", failLast), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Query      string
					Documents  []string
					Truncation bool
					TopK       int `json:"top_k"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Query != query || req.Truncation || req.TopK != len(req.Documents) {
					t.Errorf("unexpected request shape: %v", err)
					http.Error(w, "malformed", 400)
					return
				}
				batch := int(calls.Add(1))
				start := (batch - 1) * 234
				if start >= count || len(req.Documents) != min(count-start, 234) {
					t.Errorf("unexpected batch %d of %d documents", batch, len(req.Documents))
					http.Error(w, "budget", 400)
					return
				}
				if batch == 2 && failLast {
					http.Error(w, "refused", 400)
					return
				}
				data := make([]map[string]any, 0, len(req.Documents))
				for j := len(req.Documents) - 1; j >= 0; j-- {
					if req.Documents[j] != candidates[start+j].Content {
						t.Errorf("wrong document at %d", start+j)
					}
					data = append(data, map[string]any{"index": j, "relevance_score": float64(start+j+1) / count})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
			}))
			defer server.Close()
			provider, err := voyage.NewReranker(&voyage.RerankerConfig{Enabled: true, Model: "rerank-3", DisableTruncation: true, TopK: count, APIURL: server.URL, APIKey: "test"})
			require.NoError(t, err)
			service := profiledRerankService(t)
			service.SetReranker(provider)
			outcome := service.rerankWith(t.Context(), provider, query, candidates, rerankRunOptions{providerLimit: count, resultLimit: count})
			require.Equal(t, int32(2), calls.Load())
			require.Len(t, outcome.rows, count)
			require.Equal(t, failLast, outcome.FallbackTriggered)
			if failLast {
				require.Equal(t, SearchFallbackRerankFailed, outcome.FallbackReason)
				require.Equal(t, rerankMethodOriginal, outcome.Method)
			} else {
				require.Equal(t, rerankMethodApplied, outcome.Method)
			}
			for i, result := range outcome.results(candidates) {
				original := count - 1 - i
				if failLast {
					original = i
				}
				require.Equal(t, candidates[original].ID, result.ID)
				require.Equal(t, original+1, result.OriginalRank)
				require.Equal(t, i+1, result.NewRank)
				if failLast {
					require.Equal(t, candidates[i].Score, result.FinalScore)
					require.False(t, result.Scored)
					require.Zero(t, result.CrossScore)
				} else {
					require.Equal(t, float64(original+1)/count, result.CrossScore)
				}
			}
		})
	}
}
