package search

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// Continued searches whose steps are empty, change, fall back, fail to rerank, and lose and get
// back the reranker while they are under way, with a minimum. All steps of a start, and all steps of a
// pull (the one that fills the first page, too), are judged by the reranker that was there when it
// began. The first time a hit is found decides about it, for good:
// no rejected hit is ever shown, none is lost or comes twice, and order and scores are those of
// that first time.
func TestRandomStepsKeepWhatWasDecided(t *testing.T) {
	const documents, minimum = 24, 0.6
	for seed := range int64(100) {
		for _, mode := range rankedModes {
			t.Run(fmt.Sprintf("%s/%d", mode, seed), func(t *testing.T) {
				random := rand.New(rand.NewSource(seed))
				service := newHybridRerankBudgetService(t, documents)
				service.SetSearchResultCachePolicy(0, 0)
				scores := make(map[string]float64)
				for place, document := range random.Perm(documents) {
					scores[fmt.Sprintf("doc-%03d", document)] = float64(place) * 0.06
				}
				fails := false
				reranker := &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
					if fails {
						return nil, errors.New("down")
					}
					var answers []RerankAnswer
					for index, candidate := range candidates {
						answers = append(answers, rerankAnswerForIndex(candidates, index, RerankScored(scores[candidate.ID])))
					}
					return answers, nil
				}}
				options := exitOptions(minimum)
				options.Limit, options.RerankTopK = 3, 1+random.Intn(4)

				// The model: what each step finds for the first time, and what that means.
				var want []SearchResult
				known, rejected := map[string]bool{}, map[string]bool{}
				last := 1 + random.Intn(5)
				asked := 0
				// installs the reranker or takes it away, and says which.
				exchange := func() bool {
					there := random.Intn(4) != 0
					service.SetReranker(nil)
					if there {
						service.SetReranker(reranker)
					}
					return there
				}
				installed := exchange()
				began, since := installed, 0
				ask := func(ctx context.Context, query string, embedding []float32, step *SearchOptions) (*SearchResponse, error) {
					whole := *step
					whole.Limit, whole.RerankEnabled = documents, false
					response, err := service.Search(ctx, query, embedding, &whole)
					if err != nil {
						return nil, err
					}
					random.Shuffle(len(response.Results), func(i, j int) {
						response.Results[i], response.Results[j] = response.Results[j], response.Results[i]
					})
					response.Results = response.Results[:random.Intn(documents+1)]
					if random.Intn(4) == 0 {
						response.Results = nil
					}
					for index := range response.Results {
						score := random.Float64() / 30
						response.Results[index].Score, response.Results[index].RRFScore = score, score
					}
					if response.fusedOrder = random.Intn(4) != 0; !response.fusedOrder {
						response.SearchMethod = "vector_hnsw"
					}
					if mode == SearchContinuationRanked && (asked == 1 || len(want) > since) { // the start is over, or the page before has its hit: this is the next pull
						began, since = installed, len(want)
					}
					there := began
					installed = exchange()
					fails = random.Intn(4) == 0
					response.RetrievalExhausted, response.CandidateBudgetReached = asked >= last, false
					asked++

					// More than the limit is cut to it only in a step with a reranker, so without one this keeps to it.
					found := response.Results[:min(len(response.Results), step.Limit)]
					if !there {
						response.Results = found
					}
					if !there && mode == SearchContinuationRankedThenID {
						want, known = nil, map[string]bool{} // without a reranker its last step alone is shown
					}
					var fresh []SearchResult
					for _, hit := range found {
						if !known[hit.ID] {
							known[hit.ID] = true
							fresh = append(fresh, hit)
						}
					}
					if !response.fusedOrder || !there || fails {
						want = append(want, fresh...)
						return response, nil
					}
					for window := range slices.Chunk(fresh, options.RerankTopK) {
						window = slices.Clone(window)
						slices.SortFunc(window, func(a, b SearchResult) int { return int(1000 * (scores[b.ID] - scores[a.ID])) })
						for _, hit := range window {
							if scores[hit.ID] < minimum {
								rejected[hit.ID] = true
								continue
							}
							hit.Score, hit.RerankScore = scores[hit.ID], RerankScore{Value: scores[hit.ID], Given: true}
							want = append(want, hit)
						}
					}
					return response, nil
				}
				hits, page := exitPages(t, service, mode, options, ask)

				shown := make(map[string]bool)
				for index, hit := range hits {
					require.False(t, rejected[hit.ID], "rejected hit %s", hit.ID)
					require.False(t, shown[hit.ID], "hit %s twice", hit.ID)
					shown[hit.ID] = true
					if index < len(want) {
						require.Equal(t, want[index].ID, hit.ID, "place %d", index)
						require.Equal(t, []any{want[index].Score, want[index].RRFScore, want[index].RerankScore}, []any{hit.Score, hit.RRFScore, hit.RerankScore}, hit.ID)
					} else {
						require.Equal(t, SearchContinuationCatalogPhase, hit.Phase)
						require.Equal(t, RerankScore{}, hit.RerankScore)
					}
				}
				require.GreaterOrEqual(t, len(hits), len(want))
				if mode == SearchContinuationRankedThenID {
					require.Len(t, hits, documents-len(rejected), "every document is ranked, in the catalogue or rejected")
				} else {
					require.Len(t, hits, len(want))
				}
				require.Equal(t, page.FallbackReason != SearchFallbackNone, page.FallbackTriggered)
			})
		}
	}
}

// The searches inside a larger one - one for each query chunk, one for each step - report what they
// found. The larger one decides: a hit that one chunk scores below the minimum is in with the better
// score of another.
func TestTheLargerSearchDecides(t *testing.T) {
	service := newHybridRerankBudgetService(t, 2)
	service.SetSearchResultCachePolicy(0, 0)
	// Each chunk scores below the minimum what the other scores above it.
	low := map[string]string{"library": "doc-000", "transcript": "doc-001"}
	service.SetReranker(&chunkScores{func(query, id string) float64 {
		if low[query] == id {
			return 0.1
		}
		return 0.9
	}})
	split := func(context.Context, string) ([]string, error) { return []string{"library", "transcript"}, nil }
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
	searches := 0
	ask := func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
		searches++
		return service.Search(ctx, query, embedding, options)
	}
	// A search by itself decides.
	response, err := service.Search(t.Context(), "library", []float32{1, 0}, exitOptions(0.6))
	require.NoError(t, err)
	require.Equal(t, []string{"doc-001"}, continuationResultIDs(response.Results))

	// As one chunk of two it doesn't: the better score of each hit does.
	response, err = SearchTextChunks(t.Context(), "library transcript", exitOptions(0.6), split, embed, ask)
	require.NoError(t, err)
	require.Equal(t, 2, searches)
	require.ElementsMatch(t, []string{"doc-000", "doc-001"}, continuationResultIDs(response.Results))
	for _, hit := range response.Results {
		require.Equal(t, 0.9, hit.RerankScore.Value)
	}

	// Nor as a step of a continued search.
	request := SearchContinuationRequest{Owner: "nested", Database: "nornic", N: 1}
	page, err := service.SearchTextContinuation(t.Context(), "library transcript", exitOptions(0.6), request, split, embed, ask, ChunkedSearchErrorPolicy{})
	var hits []SearchResult
	for {
		require.NoError(t, err)
		hits = append(hits, page.Results...)
		if !page.HasMore {
			break
		}
		request.QID = page.QID
		page, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
	}
	require.Greater(t, searches, 2)
	require.ElementsMatch(t, []string{"doc-000", "doc-001"}, continuationResultIDs(hits))
	for _, hit := range hits {
		require.Equal(t, 0.9, hit.RerankScore.Value)
	}
}

// Several pulls of one page at once, while steps go on finding and reranking hits and others count
// what the cursor holds: whoever gets the page gets the same one, and all pages together are the
// ones that a single reader gets.
func TestPullsAtOnceSeeTheSameDecisions(t *testing.T) {
	const documents, pullers = 24, 4
	service := newHybridRerankBudgetService(t, documents)
	service.SetSearchResultCachePolicy(0, 0)
	service.SetReranker(&chunkScores{func(_, id string) float64 { return float64(id[len(id)-1]-'0') / 10 }})
	options := exitOptions(0.3)
	options.Limit, options.RerankTopK = 2, 3
	want, _ := exitPages(t, service, SearchContinuationRanked, options, service.Search)
	require.NotEmpty(t, want)
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
	request := SearchContinuationRequest{Owner: "at once", Database: "nornic", Mode: SearchContinuationRanked, N: 1}
	page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, embed, service.Search, ChunkedSearchErrorPolicy{})
	require.NoError(t, err)
	got := slices.Clone(page.Results)
	for page.HasMore {
		request.QID = page.QID
		pages := make(chan *SearchContinuationPage, pullers)
		for range pullers {
			go func() {
				next, err := service.SearchTextContinuation(context.Background(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
				if err != nil {
					next = nil // another one has it already
				}
				pages <- next
			}()
		}
		page = nil
		for range pullers {
			next := <-pages
			if next == nil {
				continue
			}
			if page != nil {
				require.Equal(t, continuationResultIDs(page.Results), continuationResultIDs(next.Results))
			}
			page = next
		}
		require.NotNil(t, page)
		got = append(got, page.Results...)
	}
	require.Equal(t, continuationResultIDs(want), continuationResultIDs(got))
	for index := range want {
		require.Equal(t, want[index].Score, got[index].Score)
	}
}
