package search

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/stretchr/testify/require"
)

// verdictAnswers answers about the candidates by their text: a score, or a place, if it has one.
func verdictAnswers(candidates []RerankCandidate, verdicts map[string]RerankVerdict) []RerankAnswer {
	var answers []RerankAnswer
	for index := len(candidates) - 1; index >= 0; index-- { // not in any useful sequence
		if verdict, answered := verdicts[candidates[index].ID]; answered {
			answers = append(answers, rerankAnswerForIndex(candidates, index, verdict))
		}
	}
	return answers
}

// The windows of one search can be answered in different ways: with scores, scores alike, only
// an order, and not at all. Each one is decided by the same rules, a page shows what each hit's
// window decided, and no reason hides a failure. A deeper pull shows the same again.
func TestWindowsOfDifferentKindsInOnePage(t *testing.T) {
	const minimum = 0.6
	scored, placed := RerankScored, RerankPlaced
	verdicts := map[string]RerankVerdict{
		"a1": scored(0.7), "a2": scored(0.9), "a3": scored(0.59), // scores
		"b1": scored(0.61), "b2": scored(0.60), "b3": scored(0.62), // alike
		"c1": placed(3), "c2": placed(1), "c3": placed(2), // an order
	}
	given := func(at int) float64 { return 1 / float64(60+at) }
	type row struct {
		id    string
		score float64
		said  RerankScore
	}
	score := func(value float64) RerankScore { return RerankScore{Value: value, Given: true} }
	first := []row{{"a2", 0.9, score(0.9)}, {"a1", 0.7, score(0.7)}}
	second := []row{{"b1", given(3), score(0.61)}, {"b2", given(4), score(0.60)}, {"b3", given(5), score(0.62)}}
	third := []row{{"c2", given(7), RerankScore{}}, {"c3", given(8), RerankScore{}}, {"c1", given(6), RerankScore{}}}
	fourth := []row{{"d1", given(9), RerankScore{}}, {"d2", given(10), RerankScore{}}, {"d3", given(11), RerankScore{}}}
	ids := []string{"a1", "a2", "a3", "b1", "b2", "b3", "c1", "c2", "c3", "d1", "d2", "d3"}

	service := NewService(newNamespacedEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	reranker := &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
		if candidates[0].ID == "d1" {
			return nil, errors.New("reranker unavailable")
		}
		return verdictAnswers(candidates, verdicts), nil
	}}
	found := &searchDecisions{execution: &continuationExecution{}}
	options := &SearchOptions{RerankEnabled: true, RerankTopK: 3, RerankMinScore: minimum}
	for _, step := range []struct {
		depth  int
		want   []row
		reason SearchFallbackReason
	}{
		{3, first, SearchFallbackNone},
		{6, append(append([]row{}, first...), second...), SearchFallbackRerankScoresFlat},
		{9, append(append(append([]row{}, first...), second...), third...), SearchFallbackRerankMinScoreNotApplied},
		{12, append(append(append(append([]row{}, first...), second...), third...), fourth...), SearchFallbackRerankFailed},
		{12, append(append(append(append([]row{}, first...), second...), third...), fourth...), SearchFallbackRerankFailed},
	} {
		response := &SearchResponse{SearchMethod: "rrf_hybrid", fusedOrder: true, Results: rerankPageHits(ids[:step.depth]...)}
		takeStep(t, t.Context(), service, found, reranker, response, options)
		var got []row
		for _, hit := range found.hits {
			got = append(got, row{hit.ID, hit.Score, hit.RerankScore})
		}
		require.Equal(t, step.want, got, "depth %d", step.depth)
		require.Equal(t, step.reason, found.last.FallbackReason, "depth %d", step.depth)
		require.Equal(t, "rrf_hybrid+rerank", found.last.SearchMethod)
		require.Equal(t, map[string]struct{}{"a3": {}}, found.rejected)
	}
	require.Len(t, reranker.recorded(), 4, "each window is submitted once")
}

// Of the answers to several query chunks, the best score decides. If one of them is only an
// order, places decide for all of them, and the best real score is kept beside.
func TestChunksOfDifferentKindsMakeOneAnswer(t *testing.T) {
	candidates := []RerankCandidate{{ID: "a", Content: "a", Score: 0.03}, {ID: "b", Content: "b", Score: 0.02}, {ID: "c", Content: "c", Score: 0.01}}
	type chunk = map[string]RerankVerdict
	scores := chunk{"a": RerankScored(0.2), "b": RerankScored(0.3), "c": RerankScored(0.1)}
	better := chunk{"a": RerankScored(0.8), "c": RerankScored(0.7)}
	order := chunk{"a": RerankPlaced(2), "b": RerankPlaced(3), "c": RerankPlaced(1)}
	for name, test := range map[string]struct {
		chunks  []chunk
		minimum float64
		ids     []string
		scores  []float64 // the reranker's, NaN for none
		reason  SearchFallbackReason
	}{
		"scores":                      {chunks: []chunk{scores, better}, ids: []string{"a", "c", "b"}, scores: []float64{0.8, 0.7, 0.3}},
		"the other way round":         {chunks: []chunk{better, scores}, ids: []string{"a", "c", "b"}, scores: []float64{0.8, 0.7, 0.3}},
		"scores, a minimum":           {chunks: []chunk{scores, better}, minimum: 0.7, ids: []string{"a", "c"}, scores: []float64{0.8, 0.7}},
		"scores, then an order":       {chunks: []chunk{scores, order}, ids: []string{"b", "c", "a"}, scores: []float64{0.3, 0.1, 0.2}},
		"an order, then scores":       {chunks: []chunk{order, scores}, ids: []string{"b", "c", "a"}, scores: []float64{0.3, 0.1, 0.2}},
		"order and scores, a minimum": {chunks: []chunk{order, scores}, minimum: 0.2, ids: []string{"b", "a"}, scores: []float64{0.3, 0.2}},
		"only orders":                 {chunks: []chunk{order, order}, ids: []string{"c", "a", "b"}, scores: []float64{math.NaN(), math.NaN(), math.NaN()}},
		"only orders, a minimum":      {chunks: []chunk{order, order}, minimum: 0.6, ids: []string{"c", "a", "b"}, scores: []float64{math.NaN(), math.NaN(), math.NaN()}, reason: SearchFallbackRerankMinScoreNotApplied},
	} {
		t.Run(name, func(t *testing.T) {
			service := NewService(newNamespacedEngine(t), 2, nil)
			t.Cleanup(func() { require.NoError(t, service.Close()) })
			asked := 0
			reranker := &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
				asked++
				return verdictAnswers(candidates, test.chunks[asked-1]), nil
			}}
			outcome := service.rerankWith(t.Context(), reranker, "one two", candidates, rerankRunOptions{providerChunks: []string{"one", "two"}, minScore: test.minimum})
			require.Equal(t, 2, asked)
			require.Equal(t, rerankMethodApplied, outcome.Method)
			require.Equal(t, test.reason, outcome.FallbackReason)
			rows := outcome.results(candidates)
			require.Equal(t, test.ids, rerankResultIDs(rows))
			for index, want := range test.scores {
				require.Equal(t, !math.IsNaN(want), rows[index].Scored)
				if rows[index].Scored {
					require.Equal(t, want, rows[index].CrossScore)
				}
			}
		})
	}
}

// An order is an order however short it is and however many candidates it was chosen from: it is
// never taken for scores alike.
func TestAShortOrderIsNotScoresAlike(t *testing.T) {
	candidates := make([]RerankCandidate, 25)
	for index := range candidates {
		candidates[index] = RerankCandidate{ID: fmt.Sprint(index), Content: "text", Score: 0.1}
	}
	service := NewService(newNamespacedEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	reranker := &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
		return verdictAnswers(candidates, map[string]RerankVerdict{"1": RerankPlaced(1), "0": RerankPlaced(2)}), nil
	}}
	outcome := service.rerankWith(t.Context(), reranker, "query", candidates, rerankRunOptions{})
	require.Equal(t, rerankMethodApplied, outcome.Method)
	require.Equal(t, SearchFallbackNone, outcome.FallbackReason)
	require.Equal(t, []string{"1", "0", "2", "3"}, rerankResultIDs(outcome.results(candidates))[:4])
	require.Len(t, outcome.rows, len(candidates))
}

// Equal scores keep the given order among other scores, too, also in a window that is too long
// for a sort to be stable by chance.
func TestEqualScoresKeepTheGivenOrder(t *testing.T) {
	candidates := make([]RerankCandidate, 64)
	verdicts := make(map[string]RerankVerdict)
	var want []string
	for index := range candidates {
		id := fmt.Sprintf("%02d", index)
		candidates[index] = RerankCandidate{ID: id, Content: "text", Score: 0.5}
		verdicts[id] = RerankScored(0.2)
		if index%2 == 1 {
			verdicts[id] = RerankScored(0.9)
			want = append(want, id)
		}
	}
	for index := 0; index < len(candidates); index += 2 {
		want = append(want, candidates[index].ID)
	}
	service := NewService(newNamespacedEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	reranker := &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
		return verdictAnswers(candidates, verdicts), nil
	}}
	for _, explicit := range []bool{false, true} {
		outcome := service.rerankWith(t.Context(), reranker, "query", candidates, rerankRunOptions{explicitCandidates: explicit})
		require.Equal(t, want, rerankResultIDs(outcome.results(candidates)))
	}
}

// What a minimum rejected stays rejected, also when a later pull no longer retrieves it: the
// catalogue after the ranking doesn't bring it back.
func TestRejectedHitsStayRejectedWhenRetrievalChanges(t *testing.T) {
	service := newHybridRerankBudgetService(t, 6)
	service.SetSearchResultCachePolicy(0, 0)
	service.SetReranker(minimumPathReranker{score: 0.1})
	options := DefaultSearchOptions()
	options.Limit, options.RerankTopK, options.RerankEnabled, options.RerankMinScore, options.MinRRFScore = 2, 2, true, 0.6, 0
	asked := 0
	ask := func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
		whole := *options
		whole.Limit = 6
		response, err := service.Search(ctx, query, embedding, &whole)
		if err != nil {
			return nil, err
		}
		asked++
		if asked == 1 {
			response.Results, response.RetrievalExhausted = response.Results[:2], false
		} else {
			response.Results, response.RetrievalExhausted = response.Results[2:], true
		}
		response.CandidateBudgetReached, response.Returned = false, len(response.Results)
		return response, nil
	}
	page, err := service.SearchTextContinuation(t.Context(), "library transcript", options,
		SearchContinuationRequest{Owner: "drift", Database: "nornic", Mode: SearchContinuationRankedThenID, N: 10}, nil,
		func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }, ask, ChunkedSearchErrorPolicy{})
	require.NoError(t, err)
	require.Greater(t, asked, 1)
	require.Empty(t, continuationResultIDs(page.Results))
}

// A continued search keeps every decision while it lives, however long the ranking is, and counts
// the rejected hits in what it holds.
func TestSearchDecisionsDropNothing(t *testing.T) {
	const windows, size = 1000, 100
	found := &searchDecisions{execution: &continuationExecution{}}
	for window := range windows {
		hits := make([]SearchResult, size)
		outcome := rerankOutcome{Method: rerankMethodApplied}
		for index := range hits {
			hits[index].ID = fmt.Sprintf("%06d", window*size+index)
			if index%2 == 0 {
				outcome.judged = append(outcome.judged, judgedHit{id: hits[index].ID, below: true})
			} else {
				outcome.rows = append(outcome.rows, rerankedRow{index: index})
			}
		}
		found.decide(hits, outcome)
	}
	require.Len(t, found.hits, windows*size/2)
	require.Len(t, found.rejected, windows*size/2)
	for id := range windows * size {
		_, rejected := found.rejected[searchResultID(SearchResult{ID: fmt.Sprintf("%06d", id)})]
		require.Equal(t, id%2 == 0, rejected || !found.has(searchResultID(SearchResult{ID: fmt.Sprintf("%06d", id)})))
	}
	kept := int64(windows*size/2) * compactContinuationResultBytes(found.hits[0])
	require.Equal(t, kept+int64(windows*size/2)*(32+6), found.retainedBytes())
}

// What a minimum rejected takes no room in the list of hits, which a cursor holds.
func TestRejectedHitsTakeNoRoom(t *testing.T) {
	service := profiledRerankService(t)
	found := &searchDecisions{execution: &continuationExecution{}}
	ids := make([]string, 1000)
	for index := range ids {
		ids[index] = fmt.Sprintf("%04d", index)
	}
	reranker := &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
		answers := make([]RerankAnswer, len(candidates))
		for index, candidate := range candidates {
			score := 0.1
			if candidate.ID == "0007" || candidate.ID == "0900" {
				score = 0.9
			}
			answers[index] = rerankAnswerForIndex(candidates, index, RerankScored(score))
		}
		return answers, nil
	}}
	response := &SearchResponse{fusedOrder: true, Results: rerankPageHits(ids...)}
	takeStep(t, t.Context(), service, found, reranker, response, &SearchOptions{RerankEnabled: true, RerankMinScore: 0.5})
	require.Equal(t, []string{"0007", "0900"}, continuationResultIDs(found.hits))
	require.Len(t, found.rejected, 998)
	require.Equal(t, 2, found.execution.resultCount, "published with the hits")
	require.Equal(t, 2, cap(found.admitted()))
	found.execution.status.terminal = true
	found.admitted()
	require.Empty(t, found.known)
	require.Empty(t, found.rejected, "no step follows")
}

// Without a reranker ranked_then_id shows its last step alone: that step's list stays as it came, without
// a copy and without a list of IDs.
func TestTheLastStepIsNotCopied(t *testing.T) {
	found := &searchDecisions{execution: &continuationExecution{}}
	for range 2 {
		response := &SearchResponse{fusedOrder: true, Results: rerankPageHits("a", "b", "c")}
		require.NoError(t, found.take(continuationStep{}, response, true, nil))
		require.Len(t, found.hits, 3)
		require.Same(t, &response.Results[0], &found.hits[0])
		require.Nil(t, found.known)
	}
}

// An order without scores takes no room for scores in the cached answer.
func TestAnOrderTakesNoRoomForScores(t *testing.T) {
	service := profiledRerankService(t)
	candidates := make([]RerankCandidate, 100)
	for index := range candidates {
		candidates[index] = RerankCandidate{ID: fmt.Sprint(index), Content: "text"}
	}
	for scored := range 3 {
		outcome := service.rerankWith(t.Context(), &scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
			answers := make([]RerankAnswer, len(candidates))
			for index := range candidates {
				verdict := RerankPlaced(index + 1)
				if index < scored {
					verdict.Score = RerankScore{Value: 0.5, Given: true}
				}
				answers[index] = rerankAnswerForIndex(candidates, index, verdict)
			}
			return answers, nil
		}}, "query", candidates, rerankRunOptions{})
		require.Len(t, outcome.rows, 100)
		require.Equal(t, scored, cap(outcome.judged))
	}
}

// A score that was not given is 0, whatever a reranker put there.
func TestAScoreThatWasNotGivenIsZero(t *testing.T) {
	service := profiledRerankService(t)
	service.SetReranker(&scriptedWindowReranker{script: func(candidates []RerankCandidate) ([]RerankAnswer, error) {
		return []RerankAnswer{{ID: "a", OriginalRank: 1, Verdict: RerankVerdict{Place: 1, Score: RerankScore{Value: 7}}}}, nil
	}})
	results, err := service.RerankCandidates(t.Context(), "query", []RerankCandidate{{ID: "a", Content: "a", Score: 2}}, nil)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Zero(t, results[0].CrossScore)
	require.False(t, results[0].Scored)
	require.Equal(t, 2.0, results[0].FinalScore)
}

// A hit owns its score: changing one answer changes no later answer from the cache.
func TestCachedRerankScoreIsNotShared(t *testing.T) {
	service := newHybridRerankBudgetService(t, 2)
	service.SetReranker(minimumPathReranker{score: 0.8})
	options := DefaultSearchOptions()
	options.RerankEnabled = true
	for range 3 {
		response, err := service.Search(t.Context(), "library transcript", []float32{1, 0}, options)
		require.NoError(t, err)
		require.Equal(t, RerankScore{Value: 0.8, Given: true}, response.Results[0].RerankScore)
		response.Results[0].RerankScore.Value = 99
	}
}

// The cache counts a hit with everything in it, and the hits that a minimum rejected.
func TestCacheCountsScoresAndRejectedHits(t *testing.T) {
	empty := estimateSearchResponseBytes(&SearchResponse{})
	require.Equal(t, empty+int64(unsafe.Sizeof(SearchResult{})), estimateSearchResponseBytes(&SearchResponse{Results: make([]SearchResult, 1)}))
	judged := make([]judgedHit, 1000)
	for index := range judged {
		judged[index].id = fmt.Sprintf("rejected-%04d", index)
	}
	require.Equal(t, int64(1000*(unsafe.Sizeof(judgedHit{})+13)), estimateSearchResponseBytes(&SearchResponse{judged: judged})-empty)
}

func TestRerankScoreInJSON(t *testing.T) {
	for text, score := range map[string]RerankScore{"null": {}, "0.0": {Given: true}, "1.0": {Value: 1, Given: true}, "-1.5": {Value: -1.5, Given: true}} {
		encoded, err := json.Marshal(score)
		require.NoError(t, err)
		require.Equal(t, text, string(encoded))
		hit, err := convert.PropertyJSON.Marshal(SearchResult{Score: 1, RerankScore: score}) // as an answer over HTTP
		require.NoError(t, err)
		require.Contains(t, string(hit), `"score":1.0,`)
		require.Contains(t, string(hit), `"rerank_score":`+text)
		decoded := RerankScore{Value: 7, Given: true}
		require.NoError(t, json.Unmarshal(encoded, &decoded))
		require.Equal(t, score, decoded)
	}
}

// A reranker may name its candidates by ID alone: an ID that isn't there, or stands for two
// candidates, makes the answer unusable, and a long list takes no time.
func TestAnswersNamedByID(t *testing.T) {
	const count = 100_000
	candidates := make([]RerankCandidate, count)
	answers := make([]RerankAnswer, count)
	for index := range candidates {
		candidates[index].ID = fmt.Sprint(index)
		answers[count-1-index] = RerankAnswer{ID: candidates[index].ID, Verdict: RerankScored(float64(index))}
	}
	started := time.Now()
	rows, err := judgedRows(answers, candidates)
	require.NoError(t, err)
	require.Less(t, time.Since(started), 10*time.Second, "looked up one by one, it takes minutes")
	for position, row := range rows {
		require.Equal(t, count-1-position, row.index)
	}
	_, err = judgedRows([]RerankAnswer{{ID: "nobody", Verdict: RerankScored(1)}}, candidates[:3])
	require.Error(t, err)
	_, err = judgedRows([]RerankAnswer{{ID: "1", Verdict: RerankScored(1)}}, append(candidates[:3:3], RerankCandidate{ID: "1"}))
	require.Error(t, err)
}

// belowMinimumIDs are the hits that a minimum rejected, each once.
func belowMinimumIDs(judged []judgedHit) (ids []string) {
	for _, hit := range judged {
		if hit.below && !slices.Contains(ids, hit.id) {
			ids = append(ids, hit.id)
		}
	}
	return ids
}
