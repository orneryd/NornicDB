package search

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/stretchr/testify/require"
)

// steps answers the steps of a continued search one after the other; the last one stays. They
// take their hits from a real search.
func exitSteps(t *testing.T, service *Service, steps ...func(all *SearchResponse) *SearchResponse) SearchQueryFunc {
	t.Helper()
	asked := 0
	return func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
		whole := *options
		whole.Limit, whole.RerankEnabled = 100, false
		response, err := service.Search(ctx, query, embedding, &whole)
		if err != nil {
			return nil, err
		}
		response.RetrievalExhausted, response.CandidateBudgetReached = asked >= len(steps)-1, false
		response = steps[min(asked, len(steps)-1)](response)
		asked++
		return response, nil
	}
}

func exitPart(from, to int) func(*SearchResponse) *SearchResponse {
	return func(all *SearchResponse) *SearchResponse {
		all.Results = all.Results[from:to]
		return all
	}
}

func exitPages(t *testing.T, service *Service, mode SearchContinuationMode, options *SearchOptions, ask SearchQueryFunc) (hits []SearchResult, last *SearchContinuationPage) {
	t.Helper()
	request := SearchContinuationRequest{Owner: t.Name(), Database: "nornic", Mode: mode, N: 1}
	page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil,
		func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }, ask, ChunkedSearchErrorPolicy{})
	for {
		require.NoError(t, err)
		hits = append(hits, page.Results...)
		if !page.HasMore {
			return hits, page
		}
		request.QID = page.QID
		page, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
	}
}

func exitOptions(minimum float64) *SearchOptions {
	options := DefaultSearchOptions()
	options.Limit, options.RerankTopK, options.RerankEnabled, options.RerankMinScore, options.MinRRFScore = 2, 2, true, minimum, 0
	return options
}

var rankedModes = []SearchContinuationMode{SearchContinuationRanked, SearchContinuationRankedThenID}

// What a minimum rejected doesn't come back with a later step that is empty or falls back.
func TestRejectedHitsStayRejectedAfterAnyStep(t *testing.T) {
	empty := func(all *SearchResponse) *SearchResponse { all.Results = nil; return all }
	unfused := func(all *SearchResponse) *SearchResponse {
		all.fusedOrder, all.SearchMethod = false, "vector_hnsw"
		all.FallbackTriggered, all.FallbackReason = true, SearchFallbackNoHybridResults
		return all
	}
	for name, last := range map[string]func(*SearchResponse) *SearchResponse{"empty": empty, "a fallback": unfused} {
		for _, mode := range rankedModes {
			t.Run(name+"/"+string(mode), func(t *testing.T) {
				service := newHybridRerankBudgetService(t, 2)
				service.SetSearchResultCachePolicy(0, 0)
				service.SetReranker(minimumPathReranker{score: 0.1})
				hits, _ := exitPages(t, service, mode, exitOptions(0.6), exitSteps(t, service, exitPart(0, 2), last))
				require.Empty(t, continuationResultIDs(hits))
			})
		}
	}
}

// A reranker that is taken away between two steps changes nothing about the hits before.
func TestRerankerTakenAwayBetweenSteps(t *testing.T) {
	for _, mode := range rankedModes {
		t.Run(string(mode), func(t *testing.T) {
			service := newHybridRerankBudgetService(t, 4)
			service.SetSearchResultCachePolicy(0, 0)
			service.SetReranker(&scriptedWindowReranker{script: firstOnlyRerankResult})
			hits, last := exitPages(t, service, mode, exitOptions(0), exitSteps(t, service, func(all *SearchResponse) *SearchResponse {
				service.SetReranker(nil) // while the first step is under way
				return exitPart(0, 2)(all)
			}, exitPart(0, 4)))
			require.Equal(t, []string{"doc-000", "doc-001", "doc-002", "doc-003"}, continuationResultIDs(hits))
			require.Equal(t, 0.9, hits[0].RerankScore.Value)
			// A later pull has none any more. All steps of the start have the same one.
			require.Equal(t, mode == SearchContinuationRankedThenID, hits[2].RerankScore.Given)
			require.Equal(t, "rrf_hybrid+rerank", last.SearchMethod)
		})
	}
}

// A hit keeps the scores it was decided with, also when a deeper step fuses it differently or
// doesn't find it any more.
func TestDecidedHitsKeepTheirScores(t *testing.T) {
	for name, last := range map[string]func(*SearchResponse) *SearchResponse{
		"fused differently": func(all *SearchResponse) *SearchResponse {
			for index := range all.Results {
				all.Results[index].Score, all.Results[index].RRFScore = 0.001, 0.001
			}
			return all
		},
		"not found": exitPart(2, 3),
	} {
		for _, mode := range rankedModes {
			t.Run(name+"/"+string(mode), func(t *testing.T) {
				service := newHybridRerankBudgetService(t, 3)
				service.SetSearchResultCachePolicy(0, 0)
				service.SetReranker(&scriptedWindowReranker{script: firstOnlyRerankResult})
				hits, _ := exitPages(t, service, mode, exitOptions(0.01), exitSteps(t, service, exitPart(0, 2), last))
				require.GreaterOrEqual(t, len(hits), 2)
				require.Equal(t, []string{"doc-000", "doc-001"}, continuationResultIDs(hits[:2]))
				require.Greater(t, hits[1].Score, 0.01, "the second was left out by the reranker and passed by this score")
				require.Equal(t, hits[1].RRFScore, hits[1].Score)
				require.Equal(t, 0.9, hits[0].Score)
			})
		}
	}
}

// Scores 0.05 apart are not alike, whether they come as float64 or from a local model as float32.
func TestScoresAreApartInEveryPrecision(t *testing.T) {
	service := NewService(newNamespacedEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	candidates := []RerankCandidate{{ID: "a", Content: "a", Score: 2}, {ID: "b", Content: "b", Score: 1}}
	for hundredths := -100; hundredths <= 100; hundredths++ {
		for name, wide := range map[string]func(float64) float64{
			"float64": func(score float64) float64 { return score }, "float32": func(score float64) float64 { return float64(float32(score)) },
		} {
			lower := float64(hundredths) / 100
			for higher, apart := range map[float64]bool{float64(hundredths+5) / 100: true, float64(hundredths+4) / 100: false, float64(hundredths*10+49) / 1000: false} {
				reranker := &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
					return []RerankAnswer{{ID: "a", OriginalRank: 1, Verdict: RerankScored(wide(lower))}, {ID: "b", OriginalRank: 2, Verdict: RerankScored(wide(higher))}}, nil
				}}
				outcome := service.rerankWith(t.Context(), reranker, "query", candidates, rerankRunOptions{})
				require.Equal(t, apart, outcome.Method == rerankMethodApplied, "%s: %v and %v", name, lower, higher)
			}
		}
	}
}

// A graph search and a search in query chunks give the reason that says most.
func TestTheReasonThatSaysMostIsGiven(t *testing.T) {
	ctx := t.Context()
	chunks := func(context.Context, string) ([]string, error) { return []string{"one", "two"}, nil }
	for _, order := range [][]string{{"fails", "no vector"}, {"no vector", "fails"}} {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			asked := -1
			embed := func(context.Context, string) ([]float32, error) {
				asked++
				if order[asked] == "no vector" {
					return nil, nil
				}
				return []float32{1, 0}, nil
			}
			ask := func(_ context.Context, _ string, embedding []float32, _ *SearchOptions) (*SearchResponse, error) {
				if embedding != nil {
					return nil, errors.New("the index is closed")
				}
				return &SearchResponse{Results: []SearchResult{{ID: "a", NodeID: "a"}}}, nil
			}
			response, err := SearchTextChunks(ctx, "one two", &SearchOptions{Limit: 5}, chunks, embed, ask)
			require.NoError(t, err)
			require.Equal(t, SearchFallbackHybridSearchFailed, response.FallbackReason)
			require.True(t, response.FallbackTriggered)
		})
	}
}

// A failure of an earlier step stays the reason: its hits are still shown.
func TestAFailureOfAnEarlierStepStaysTheReason(t *testing.T) {
	failed := func(all *SearchResponse) *SearchResponse {
		all.Results, all.fusedOrder = all.Results[:2], false
		all.because(SearchFallbackHybridSearchFailed)
		return all
	}
	for name, last := range map[string]func(*SearchResponse) *SearchResponse{"finds more": exitPart(0, 4), "finds nothing new": exitPart(0, 2)} {
		for _, rerank := range []bool{false, true} {
			t.Run(fmt.Sprint(name, " rerank ", rerank), func(t *testing.T) {
				service := newHybridRerankBudgetService(t, 4)
				service.SetSearchResultCachePolicy(0, 0)
				service.SetReranker(minimumPathReranker{score: 0.8})
				options := exitOptions(0)
				options.RerankEnabled = rerank
				hits, page := exitPages(t, service, SearchContinuationRanked, options, exitSteps(t, service, failed, last))
				require.GreaterOrEqual(t, len(hits), 2)
				require.Equal(t, SearchFallbackHybridSearchFailed, page.FallbackReason)
				require.False(t, page.SearchResponse().MayBeKept())
			})
		}
	}
}

// A search that may not fall back still says what failed, so that no cache keeps its empty answer.
func TestAFailureWithoutFallbackIsReported(t *testing.T) {
	split := func(context.Context, string) ([]string, error) { return []string{"one", "two"}, nil }
	down, never := errors.New("down"), false
	for reason, embeds := range map[SearchFallbackReason]bool{SearchFallbackQueryEmbeddingFailed: false, SearchFallbackHybridSearchFailed: true} {
		response, err := SearchTextChunks(t.Context(), "one two", &SearchOptions{Limit: 2, FallbackEnabled: &never}, split,
			func(context.Context, string) ([]float32, error) {
				if embeds {
					return []float32{1, 0}, nil
				}
				return nil, down
			},
			func(context.Context, string, []float32, *SearchOptions) (*SearchResponse, error) { return nil, down })
		require.NoError(t, err)
		require.Empty(t, response.Results)
		require.Equal(t, reason, response.FallbackReason)
		require.False(t, response.MayBeKept())
	}
}

// The search's own cache keeps no answer that rests on an outage either: of the reranker, which fails or
// can't be reached, or of the embedder. The same question asks again, and the good answer is kept.
func TestTheSearchCacheKeepsNoAnswerFromAnOutage(t *testing.T) {
	split := func(context.Context, string) ([]string, error) { return []string{"library transcript"}, nil }
	for _, outage := range []string{"the rerank fails", "the reranker can't be reached", "the embedding fails"} {
		t.Run(outage, func(t *testing.T) {
			service := newHybridRerankBudgetService(t, 2)
			service.SetSearchResultCachePolicy(100, time.Hour)
			reranker := &outageReranker{}
			service.SetReranker(reranker)
			embeds := true
			embed := func(context.Context, string) ([]float32, error) {
				if !embeds {
					return nil, errors.New("down")
				}
				return []float32{1, 0}, nil
			}
			ask := func() *SearchResponse {
				options := exitOptions(0.6)
				response, err := SearchTextChunks(t.Context(), "library transcript", options, split, embed, service.Search)
				require.NoError(t, err)
				return response
			}
			reranker.fails, reranker.unreachable, embeds = outage == "the rerank fails", outage == "the reranker can't be reached", outage != "the embedding fails"
			down := ask()
			require.Len(t, down.Results, 2, "unfiltered")
			require.False(t, down.MayBeKept())
			reranker.fails, reranker.unreachable, embeds = false, false, true
			calls := reranker.calls
			for range 3 {
				up := ask()
				require.Equal(t, []string{"doc-001"}, continuationResultIDs(up.Results))
				require.Equal(t, SearchFallbackNone, up.FallbackReason)
				require.Equal(t, calls+1, reranker.calls, "asked once, and then the answer is kept")
			}
		})
	}
}

// A continued search asks again for each later page whether the reranker can be reached, and once at most:
// the hits of a page during an outage stay, and later ones are reranked when it is back.
func TestEachLaterPageAsksAgainForTheReranker(t *testing.T) {
	for _, mode := range rankedModes {
		t.Run(string(mode), func(t *testing.T) {
			service := newHybridRerankBudgetService(t, 20)
			service.SetSearchResultCachePolicy(0, 0)
			reranker := &outageReranker{unreachable: true}
			service.SetReranker(reranker)
			options := exitOptions(0.6)
			request := SearchContinuationRequest{Owner: string(mode), Database: "nornic", Mode: mode, N: 1}
			page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, oneVector, service.Search, ChunkedSearchErrorPolicy{})
			require.NoError(t, err)
			require.Equal(t, 1, reranker.asked, "once for all steps of the start")
			require.Equal(t, SearchFallbackRerankFailed, page.FallbackReason)
			ids := continuationResultIDs(page.Results)
			pull := func() {
				asked := reranker.asked
				request.QID = page.QID
				page, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
				require.NoError(t, err)
				require.LessOrEqual(t, reranker.asked, asked+1)
				ids = append(ids, continuationResultIDs(page.Results)...)
			}
			// It is still out of reach when a pull needs new hits: asked again, and not called.
			for mode == SearchContinuationRanked && reranker.asked == 1 && reranker.calls == 0 && page.HasMore {
				pull()
			}
			if mode == SearchContinuationRanked {
				require.Equal(t, 2, reranker.asked)
			}
			require.Zero(t, reranker.calls)
			require.Equal(t, SearchFallbackRerankFailed, page.FallbackReason)
			reranker.unreachable = false
			for page.HasMore {
				pull()
			}
			if mode == SearchContinuationRanked {
				require.Equal(t, []string{"doc-000", "doc-001", "doc-002", "doc-003"}, ids, "the hits of the two steps during the outage, and no later one is good enough")
				require.Positive(t, reranker.calls)
			} else {
				require.Len(t, ids, 20, "the start has found them all")
			}
		})
	}
}

// A cursor holds only the hits that it will give. With MaxResults 2 that is two, however deep the
// search goes, from the start and after later steps.
func TestACursorHoldsOnlyWhatItWillGive(t *testing.T) {
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
	for _, rerank := range []bool{false, true} {
		for _, c := range []struct {
			mode  SearchContinuationMode
			limit int
		}{{SearchContinuationRanked, 100}, {SearchContinuationRanked, 1}, {SearchContinuationRankedThenID, 100}, {SearchContinuationRankedThenID, 1}} {
			t.Run(fmt.Sprint(c.mode, " rerank ", rerank, " limit ", c.limit), func(t *testing.T) {
				service := newHybridRerankBudgetService(t, 100)
				service.SetSearchResultCachePolicy(0, 0)
				service.SetReranker(minimumPathReranker{score: 0.8})
				registry, err := resultstream.NewRegistry(resultstream.Config{MaxRetainedBytesPerOwner: 4096})
				require.NoError(t, err)
				t.Cleanup(registry.Close)
				service.SetContinuationRegistry(registry)
				options := exitOptions(0)
				options.Limit, options.RerankTopK, options.RerankEnabled, options.SkipMatches = c.limit, 100, rerank, true
				request := SearchContinuationRequest{Owner: "small", Database: "nornic", Mode: c.mode, N: 1, MaxResults: 2}
				page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, embed, service.Search, ChunkedSearchErrorPolicy{})
				var ids []string
				for {
					require.NoError(t, err)
					ids = append(ids, continuationResultIDs(page.Results)...)
					if !page.HasMore {
						break
					}
					request.QID = page.QID
					page, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
				}
				require.Equal(t, []string{"doc-000", "doc-001"}, ids)
			})
		}
	}
}

// Of two reasons that say as much, the one of the earlier step stays, as it does between query chunks.
func TestOfEqualReasonsTheFirstStays(t *testing.T) {
	gives := func(reason SearchFallbackReason, to int) func(*SearchResponse) *SearchResponse {
		return func(all *SearchResponse) *SearchResponse {
			all.Results, all.fusedOrder = all.Results[:to], false
			all.because(reason)
			return all
		}
	}
	for _, mode := range rankedModes {
		service := newHybridRerankBudgetService(t, 4)
		service.SetSearchResultCachePolicy(0, 0)
		_, page := exitPages(t, service, mode, exitOptions(0), exitSteps(t, service,
			gives(SearchFallbackHybridSearchFailed, 2), gives(SearchFallbackQueryEmbeddingFailed, 4)))
		require.Equal(t, SearchFallbackHybridSearchFailed, page.FallbackReason, mode)
	}
}

// hookReranker is a foreign adapter that does something of its own when it is asked. It gives every
// candidate its score.
type hookReranker struct {
	off       bool
	score     float64
	enabled   func()
	available func() bool
	rerank    func()
	calls     int
}

func (*hookReranker) Name() string { return "hook" }
func (r *hookReranker) Enabled() bool {
	if r.enabled != nil {
		r.enabled()
	}
	return !r.off
}
func (r *hookReranker) IsAvailable(context.Context) bool { return r.available == nil || r.available() }
func (r *hookReranker) Rerank(_ context.Context, _ string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	if r.calls++; r.rerank != nil {
		r.rerank()
	}
	answers := make([]RerankAnswer, len(candidates))
	for index := range candidates {
		answers[index] = rerankAnswerForIndex(candidates, index, RerankScored(r.score))
	}
	return answers, nil
}

// What a cursor over the catalogue will not give, it doesn't hold: there is no room behind its hits.
func TestACatalogueCursorHoldsNothingBehindItsHits(t *testing.T) {
	service := newHybridRerankBudgetService(t, 20)
	hits := rerankPageHits("doc-003", "doc-001", "doc-002")
	for name, found := range map[string]*searchDecisions{"id": nil, "ranked_then_id": {hits: hits, last: &SearchResponse{}}} {
		for most, held := range map[int]int{2: 2, 7: 7, 0: 20} {
			t.Run(fmt.Sprint(name, " ", most), func(t *testing.T) {
				options, request := SearchOptions{}, SearchContinuationRequest{Mode: SearchContinuationMode(name), MaxResults: most}
				stream, err := service.newCompleteContinuationStream(t.Context(), options, request, found, newContinuationExecution(options, request))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, stream.Close()) })
				results := stream.(*catalogContinuationStream).results
				require.Len(t, results, held)
				require.Equal(t, held, cap(results))
			})
		}
	}
}

// A step that is cancelled leaves nothing behind: the next pull finds and decides anew. Steps of that
// pull that had succeeded stay.
func TestACancelledStepLeavesNothing(t *testing.T) {
	service := newHybridRerankBudgetService(t, 4)
	service.SetSearchResultCachePolicy(0, 0)
	reranker := &hookReranker{score: 0.9}
	service.SetReranker(reranker)
	options := exitOptions(0)
	options.Limit, options.RerankTopK = 2, 1 // the second step finds two more, in two windows
	failed := func(all *SearchResponse) *SearchResponse {
		all.Results = all.Results[:3]
		all.because(SearchFallbackHybridSearchFailed)
		return all
	}
	ask := exitSteps(t, service, exitPart(0, 1), failed, exitPart(0, 3))
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
	request := SearchContinuationRequest{Owner: "cancelled", Database: "nornic", Mode: SearchContinuationRanked, N: 1}
	page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, embed, ask, ChunkedSearchErrorPolicy{})
	require.NoError(t, err)
	request.QID = page.QID
	ctx, cancel := context.WithCancel(t.Context())
	reranker.rerank = func() {
		if reranker.calls == 3 { // the second window of this pull; the first one is decided
			cancel()
		}
	}
	_, err = service.SearchTextContinuation(ctx, "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
	require.ErrorIs(t, err, context.Canceled)
	reranker.rerank, reranker.score = nil, 0.5
	var ids []string
	for page.HasMore {
		request.QID = page.QID
		page, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
		require.NoError(t, err)
		require.Equal(t, SearchFallbackNone, page.FallbackReason)
		ids = append(ids, continuationResultIDs(page.Results)...)
		for _, hit := range page.Results {
			require.Equal(t, 0.5, hit.RerankScore.Value, "decided anew")
		}
	}
	require.Equal(t, []string{"doc-001", "doc-002"}, ids)
}

// A search that is cancelled while it reranks is an error and no answer, a graph search, too.
func TestACancelledRerankIsNoAnswer(t *testing.T) {
	for _, graph := range []bool{false, true} {
		service := newHybridRerankBudgetService(t, 2)
		service.SetSearchResultCachePolicy(0, 0)
		ctx, cancel := context.WithCancel(t.Context())
		service.SetReranker(&hookReranker{available: func() bool { cancel(); return false }})
		options := exitOptions(0)
		options.Graph = graph
		response, err := service.Search(ctx, "library transcript", []float32{1, 0}, options)
		require.ErrorIs(t, err, context.Canceled, "graph %v", graph)
		require.Nil(t, response)
	}
}

// outageReranker scores doc-001 above 0.6 and any other below, unless it is down.
type outageReranker struct {
	fails, unreachable bool
	calls, asked       int
}

func (*outageReranker) Name() string  { return "outage" }
func (*outageReranker) Enabled() bool { return true }
func (r *outageReranker) IsAvailable(context.Context) bool {
	r.asked++
	return !r.unreachable
}
func (r *outageReranker) Rerank(_ context.Context, _ string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	r.calls++
	if r.fails {
		return nil, errors.New("down")
	}
	answers := make([]RerankAnswer, len(candidates))
	for index, candidate := range candidates {
		score := 0.1
		if candidate.ID == "doc-001" {
			score = 0.9
		}
		answers[index] = rerankAnswerForIndex(candidates, index, RerankScored(score))
	}
	return answers, nil
}

// A hit that one step finds twice is shown once, in with any score that is high enough.
func TestAStepNeverAddsAHitTwice(t *testing.T) {
	for _, mode := range rankedModes {
		t.Run(string(mode), func(t *testing.T) {
			service := newHybridRerankBudgetService(t, 3)
			service.SetSearchResultCachePolicy(0, 0)
			service.SetReranker(&scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
				answers := make([]RerankAnswer, len(candidates))
				for index := range candidates {
					answers[index] = rerankAnswerForIndex(candidates, index, RerankScored([]float64{0.1, 0.9}[index%2]))
				}
				return answers, nil
			}})
			hits, _ := exitPages(t, service, mode, exitOptions(0.6), exitSteps(t, service, func(all *SearchResponse) *SearchResponse {
				all.Results = []SearchResult{all.Results[0], all.Results[0]}
				return all
			}))
			ids := continuationResultIDs(hits)
			require.Equal(t, "doc-000", ids[0])
			require.Equal(t, 0.9, hits[0].RerankScore.Value)
			require.NotContains(t, ids[1:], "doc-000")
		})
	}
}

// An embedder that gives no vector is not a missing one: the search inside is given no vector and
// can only say that there is no embedder. Both reasons come through as they are, for a question of
// one chunk and of two, one-shot and continued.
func TestAnEmbedderWithoutAnAnswerIsNotAMissingOne(t *testing.T) {
	service := newHybridRerankBudgetService(t, 3)
	silent := func(context.Context, string) ([]float32, error) { return nil, nil }
	for reason, embed := range map[SearchFallbackReason]EmbedQueryFunc{SearchFallbackQueryEmbeddingUnavailable: silent, SearchFallbackNoEmbedder: nil} {
		for _, parts := range [][]string{{"library transcript"}, {"library", "transcript"}} {
			t.Run(fmt.Sprint(reason, len(parts)), func(t *testing.T) {
				split := func(context.Context, string) ([]string, error) { return parts, nil }
				response, err := SearchTextChunks(t.Context(), "library transcript", exitOptions(0), split, embed, service.Search)
				require.NoError(t, err)
				require.NotEmpty(t, response.Results)
				require.Equal(t, reason, response.FallbackReason)
				for _, mode := range rankedModes {
					page, err := service.SearchTextContinuation(t.Context(), "library transcript", exitOptions(0),
						SearchContinuationRequest{Owner: t.Name(), Database: "nornic", Mode: mode, N: 1}, split, embed, service.Search, ChunkedSearchErrorPolicy{})
					require.NoError(t, err)
					require.Equal(t, reason, page.FallbackReason, mode)
				}
			})
		}
	}
}

// Of a long question, every query chunk reports all its scores, also of hits past its limit. The best score of a hit in any chunk is shown and compared.
func TestTheBestScoreOfAnyChunkDecides(t *testing.T) {
	const documents = 14
	service := newHybridRerankBudgetService(t, documents)
	service.SetSearchResultCachePolicy(0, 0)
	// For "library" the last document is the eleventh, past the chunk's limit of 10, with 0.8. For
	// "transcript" it is the only good one of its own, with 0.2.
	score := func(query, id string) float64 {
		place := 0
		fmt.Sscanf(id, "doc-%d", &place)
		switch {
		case query == "library" && place < 10:
			return 0.99 - float64(place)/100
		case query == "library" && place == documents-1:
			return 0.8
		case query == "transcript" && place == documents-1:
			return 0.2
		}
		return 0.1
	}
	reranker := &chunkScores{score}
	service.SetReranker(reranker)
	split := func(context.Context, string) ([]string, error) { return []string{"library", "transcript"}, nil }
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
	ask := func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
		response, err := service.Search(ctx, query, embedding, options)
		if err == nil && query == "transcript" { // the second chunk finds the one document
			response.Results = slices.DeleteFunc(response.Results, func(hit SearchResult) bool { return hit.ID != "doc-013" })
		}
		return response, err
	}
	for _, minimum := range []float64{0, 0.6} {
		options := exitOptions(minimum)
		options.Limit, options.RerankTopK = 3, 100
		response, err := SearchTextChunks(t.Context(), "library transcript", options, split, embed, ask)
		require.NoError(t, err)
		// The answer is full either way. With the minimum only the chunk that rejects the document has
		// a row of it, and a rejected hit has no vote: the other one scored it well, but has already
		// given more and better hits than the answer can hold.
		require.Len(t, response.Results, 3)
		ids := continuationResultIDs(response.Results)
		require.Equal(t, minimum == 0, slices.Contains(ids, "doc-013"), "first for one chunk, eleventh for the other")
		for _, hit := range response.Results {
			best := max(score("library", hit.ID), score("transcript", hit.ID))
			require.InDelta(t, best, hit.RerankScore.Value, 1e-9, hit.ID)
			require.GreaterOrEqual(t, hit.RerankScore.Value, minimum)
		}
	}
}

// A hit that the reranker scored below its configured minimum for one query chunk stays out when
// another chunk has no score of it: that chunk's call fails, or gives an order only.
func TestNoOtherChunkBringsARejectedHitBack(t *testing.T) {
	service := newHybridRerankBudgetService(t, 3)
	service.SetSearchResultCachePolicy(0, 0)
	split := func(context.Context, string) ([]string, error) { return []string{"library", "transcript"}, nil }
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
	for name, other := range map[string]error{"only an order": nil, "fails": errors.New("down")} {
		for _, graph := range []bool{false, true} {
			for _, asked := range []float64{0, 0.6} {
				t.Run(fmt.Sprint(name, " graph ", graph, " asked ", asked), func(t *testing.T) {
					service.SetReranker(oneChunkReranker{other})
					options := exitOptions(asked)
					options.Limit, options.RerankTopK, options.Graph = 3, 3, graph
					response, err := SearchTextChunks(t.Context(), "library transcript", options, split, embed, service.Search)
					require.NoError(t, err)
					require.Empty(t, continuationResultIDs(response.Results))
				})
			}
		}
	}
}

// oneChunkReranker scores every text 0.1 for "library", below its minimum of 0.6. For any other
// question it fails, or gives an order only.
type oneChunkReranker struct{ other error }

func (oneChunkReranker) Name() string                     { return "one chunk" }
func (oneChunkReranker) Enabled() bool                    { return true }
func (oneChunkReranker) IsAvailable(context.Context) bool { return true }
func (oneChunkReranker) MinimumScore() float64            { return 0.6 }
func (r oneChunkReranker) Rerank(_ context.Context, query string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	if query != "library" && r.other != nil {
		return nil, r.other
	}
	answers := make([]RerankAnswer, len(candidates))
	for index := range candidates {
		verdict := RerankPlaced(index + 1)
		if query == "library" {
			verdict = RerankScored(0.1)
		}
		answers[index] = rerankAnswerForIndex(candidates, index, verdict)
	}
	return answers, nil
}

type chunkScores struct {
	score func(query, id string) float64
}

func (*chunkScores) Name() string                     { return "chunk scores" }
func (*chunkScores) Enabled() bool                    { return true }
func (*chunkScores) IsAvailable(context.Context) bool { return true }
func (r *chunkScores) Rerank(_ context.Context, query string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	answers := make([]RerankAnswer, len(candidates))
	for index, candidate := range candidates {
		answers[index] = rerankAnswerForIndex(candidates, index, RerankScored(r.score(query, candidate.ID)))
	}
	return answers, nil
}
