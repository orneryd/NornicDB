package search

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
	"weak"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of single stages give them a reranker that the service needn't have.

func boundTo(reranker Reranker) *rerankBinding {
	if reranker == nil || !reranker.Enabled() {
		return nil
	}
	return &rerankBinding{reranker: reranker}
}

func (s *Service) rerankWith(ctx context.Context, reranker Reranker, query string, candidates []RerankCandidate, options rerankRunOptions) rerankOutcome {
	outcome, _ := s.runRerank(ctx, boundTo(reranker), query, candidates, options)
	return outcome
}

func (s *Service) stage2With(ctx context.Context, query string, results []rrfResult, options *SearchOptions, seenOrphans map[string]bool, reranker Reranker) ([]rrfResult, rerankOutcome, error) {
	return s.applyStage2Rerank(ctx, query, results, options, seenOrphans, boundTo(reranker))
}

func (s *Service) graphPoolWith(ctx context.Context, query string, pool []*graphCandidate, options *SearchOptions) ([]*graphCandidate, rerankOutcome, error) {
	return s.rerankGraphPool(ctx, query, pool, options, s.bindReranker(true))
}

func oneVector(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }

func bindingService(t *testing.T, documents int, reranker Reranker) *Service {
	service := newHybridRerankBudgetService(t, documents)
	service.SetReranker(reranker)
	return service
}

// A reranker that is installed while a cursor is open judges the hits that later steps find. What was
// found before stays as it was.
func TestACursorUsesARerankerInstalledLater(t *testing.T) {
	service := bindingService(t, 4, nil)
	options := exitOptions(0)
	options.Limit, options.RerankTopK = 1, 1
	request := SearchContinuationRequest{Owner: "later", Database: "nornic", N: 1}
	page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, oneVector, service.Search, ChunkedSearchErrorPolicy{})
	require.NoError(t, err)
	require.Equal(t, "rrf_hybrid", page.SearchMethod)
	require.False(t, page.Results[0].RerankScore.Given)
	service.SetReranker(&hookReranker{score: 0.79})
	for page.HasMore {
		request.QID = page.QID
		page, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
		require.NoError(t, err)
		require.Equal(t, "rrf_hybrid+rerank", page.SearchMethod)
		for _, hit := range page.Results {
			require.Equal(t, 0.79, hit.RerankScore.Value)
		}
	}
}

// Without a reranker nothing is cut to what one would have been given.
func TestWithoutARerankerNothingIsCut(t *testing.T) {
	service := bindingService(t, 8, nil)
	for _, graph := range []bool{false, true} {
		options := exitOptions(0)
		options.Limit, options.Graph = 8, graph // and RerankTopK 2
		response, err := service.Search(t.Context(), "library transcript", []float32{1, 0}, options)
		require.NoError(t, err)
		require.Len(t, response.Results, 8, "graph %v", graph)
	}
}

// A rerank during which the request was cancelled is an error, also if it left no hit.
func TestACancelledRerankWithoutHitsIsNoAnswer(t *testing.T) {
	for _, graph := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		service := bindingService(t, 2, &hookReranker{score: 0.12, rerank: cancel})
		options := exitOptions(0.6)
		options.Graph = graph
		response, err := service.Search(ctx, "library transcript", []float32{1, 0}, options)
		require.ErrorIs(t, err, context.Canceled, "graph %v", graph)
		require.Nil(t, response)
	}
}

// An open cursor holds the wish, and no reranker that was taken away.
func TestAnOpenCursorHoldsNoReranker(t *testing.T) {
	service := newHybridRerankBudgetService(t, 8)
	held := func() weak.Pointer[hookReranker] {
		reranker := &hookReranker{score: 0.9}
		service.SetReranker(reranker)
		options := exitOptions(0)
		options.Limit = 1
		page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, SearchContinuationRequest{Owner: "open", Database: "nornic", N: 1}, nil, oneVector, service.Search, ChunkedSearchErrorPolicy{})
		require.NoError(t, err)
		require.True(t, page.HasMore)
		service.SetReranker(nil)
		return weak.Make(reranker)
	}()
	forgotten(t, held, "the cursor")
}

// A grouped cursor counts what it keeps: for each group its key, its first hit and its passages.
func TestAGroupedCursorCountsItsKeys(t *testing.T) {
	const length = 8193
	service := newHybridRerankBudgetService(t, 0)
	for index := range 3 {
		_, err := service.engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("n", index)), Labels: []string{"Document"},
			Properties: map[string]any{"content": "library", "group": strings.Repeat(fmt.Sprint(index), length)}})
		require.NoError(t, err)
	}
	options, request := SearchOptions{}, SearchContinuationRequest{Mode: SearchContinuationID, GroupBy: "group", MaxResults: 2}
	stream, err := service.newIDContinuationStream(t.Context(), options, request)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stream.Close()) })
	kept := stream.(*catalogContinuationStream)
	require.Len(t, kept.results, 2)
	require.Greater(t, kept.RetainedBytes(), int64(2*length))
	require.Less(t, kept.RetainedBytes(), int64(3*length), "only the groups that it will give")
}

// Whether the reranker can be reached is asked once for a search, for a question in several query chunks
// by each of them until one can't reach it, once for all
// steps of a cursor's start, and once for each pull that needs new hits, also the one that fills the first
// page. db.rerank never asks.
func TestItIsAskedOnceWhetherTheRerankerCanBeReached(t *testing.T) {
	split := func(context.Context, string) ([]string, error) { return []string{"library", "transcript"}, nil }
	for _, there := range []bool{true, false} {
		t.Run(fmt.Sprint("there ", there), func(t *testing.T) {
			asked := 0
			reranker := &hookReranker{score: 0.9, available: func() bool { asked++; return there }}
			service := bindingService(t, 16, reranker)
			service.SetSearchResultCachePolicy(0, 0)
			_, err := SearchTextChunks(t.Context(), "library transcript", exitOptions(0), split, oneVector, service.Search)
			require.NoError(t, err)
			require.Equal(t, map[bool]int{true: 2, false: 1}[there], asked, "two query chunks")

			steps := 0
			count := func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
				steps++
				return service.Search(ctx, query, embedding, options)
			}
			options := exitOptions(0)
			options.Limit, options.RerankTopK = 1, 1
			asked = 0
			_, err = service.SearchTextContinuation(t.Context(), "library transcript", options, SearchContinuationRequest{Owner: "start", Database: "nornic", Mode: SearchContinuationRankedThenID, N: 1}, nil, oneVector, count, ChunkedSearchErrorPolicy{})
			require.NoError(t, err)
			require.Greater(t, steps, 2)
			require.Equal(t, 1, asked, "a start with several steps and windows")

			// The first step of a ranked cursor is its start, and all further ones that fill the first page are one pull.
			asked, steps = 0, 0
			narrow := func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
				response, err := count(ctx, query, embedding, options)
				if err == nil {
					response.Results = response.Results[:max(1, len(response.Results)/4)]
				}
				return response, err
			}
			_, err = service.SearchTextContinuation(t.Context(), "library transcript", options, SearchContinuationRequest{Owner: "first page", Database: "nornic", N: 4}, nil, oneVector, narrow, ChunkedSearchErrorPolicy{})
			require.NoError(t, err)
			require.Greater(t, steps, 2)
			require.Equal(t, 2, asked, "a first page that takes several steps")

			request := SearchContinuationRequest{Owner: "later", Database: "nornic", N: 4}
			options.Limit = 4
			page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, oneVector, count, ChunkedSearchErrorPolicy{})
			require.NoError(t, err)
			request.QID, asked, steps = page.QID, 0, 0
			_, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
			require.NoError(t, err)
			require.Equal(t, []int{1, 1}, []int{steps, asked}, "one later step with four windows")

			asked = 0
			results, err := service.RerankCandidates(t.Context(), "query", []RerankCandidate{{ID: "a", Content: "text"}}, nil)
			require.NoError(t, err)
			require.Equal(t, 0.9, results[0].CrossScore)
			require.Zero(t, asked, "db.rerank")
		})
	}
}

// The size of a grouped cursor grows by what each further passage takes.
func TestAGroupedCursorCountsItsPassages(t *testing.T) {
	size := func(passages int) int64 {
		service := newHybridRerankBudgetService(t, 0)
		for index := range passages {
			_, err := service.engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%03d", index)), Labels: []string{"Document"}, Properties: map[string]any{"content": "library", "group": "one"}})
			require.NoError(t, err)
		}
		stream, err := service.newIDContinuationStream(t.Context(), SearchOptions{}, SearchContinuationRequest{Mode: SearchContinuationID, GroupBy: "group"})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, stream.Close()) })
		kept := stream.(*catalogContinuationStream)
		require.Len(t, kept.results, 1)
		require.Len(t, kept.results[0].Passages, passages)
		return kept.RetainedBytes()
	}
	one, many := size(1), size(41)
	passage := int64(unsafe.Sizeof(SearchResult{})) + 2*int64(len("n000")) + int64(len(SearchContinuationCatalogPhase))
	require.Equal(t, 40*passage, many-one)
}

// A page asks once whether the reranker can be reached, however many steps it takes, and keeps its
// reranker for all of them, though each exchanges it here. The next page has the new one. share is
// the part of its limit that a step finds.
func TestALaterPageOfSeveralStepsHasOneReranker(t *testing.T) {
	for _, share := range []int{1, 4} {
		for _, size := range []int{1, 10, 100} {
			t.Run(fmt.Sprintf("1 of %d found, pages of %d", share, size), func(t *testing.T) {
				asked, steps, installed, longest := 0, 0, 0, 0
				ask := func() bool { asked++; return true }
				rerankers := []*hookReranker{{score: 0.9, available: ask}, {score: 0.8, available: ask}}
				service := bindingService(t, 300, rerankers[0])
				service.SetSearchResultCachePolicy(0, 0)
				narrow := func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
					steps++
					installed = 1 - installed
					service.SetReranker(rerankers[installed])
					response, err := service.Search(ctx, query, embedding, options)
					if err == nil {
						response.Results = response.Results[:max(1, len(response.Results)/share)]
					}
					return response, err
				}
				options := exitOptions(0)
				options.Limit, options.RerankTopK = 5, 100
				request := SearchContinuationRequest{Owner: "pages", Database: "nornic", N: 1}
				page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, oneVector, narrow, ChunkedSearchErrorPolicy{})
				require.NoError(t, err)
				require.Equal(t, 1, asked, "the first page")
				request.N = size
				for page.HasMore {
					began, other := installed, rerankers[1-installed].calls
					request.QID, asked, steps = page.QID, 0, 0
					page, err = service.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
					require.NoError(t, err)
					require.LessOrEqual(t, asked, 1)
					require.Equal(t, other, rerankers[1-began].calls, "the one that came meanwhile isn't asked")
					longest = max(longest, steps)
				}
				require.Positive(t, rerankers[1].calls+rerankers[0].calls)
				if size == 100 {
					require.Greater(t, longest, 2, "a page of several steps")
				}
			})
		}
	}
}

// If the reranker can't be reached, one query chunk finds it out, and the others don't wait for it again,
// however many services they ask.
func TestOneChunkWaitsForAnUnreachableReranker(t *testing.T) {
	split := func(context.Context, string) ([]string, error) {
		return []string{"library", "transcript", "library transcript"}, nil
	}
	for name, route := range map[string][]int{"one service": {0, 0, 0}, "the second from its first chunk on": {1, 1, 1}, "a service twice": {2, 1, 1}} {
		t.Run(name, func(t *testing.T) {
			asked := 0
			down := func() bool { asked++; return false }
			services := []*Service{bindingService(t, 2, &hookReranker{available: down}), bindingService(t, 2, &hookReranker{available: down}), bindingService(t, 2, &hookReranker{score: 0.9})}
			chunk := 0
			response, err := SearchTextChunks(t.Context(), "library transcript", exitOptions(0), split, oneVector, func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
				service := services[route[chunk]]
				chunk++
				return service.Search(ctx, query, embedding, options)
			})
			require.NoError(t, err)
			require.Equal(t, SearchFallbackRerankFailed, response.FallbackReason)
			require.Equal(t, 1, asked)
		})
	}
}

// slowScorer waits for the end of its context.
type slowScorer struct{}

func (slowScorer) Score(ctx context.Context, _, _ string) (float32, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

// The question whether the local model is there has the same time limit as its scoring.
func TestTheLocalModelIsAskedWithItsTimeout(t *testing.T) {
	config := DefaultLocalRerankerConfig()
	config.Enabled, config.Timeout = true, 20*time.Millisecond
	local := NewLocalReranker(slowScorer{}, config, func(ctx context.Context) (context.Context, func(), error) { return ctx, func() {}, nil })
	started := time.Now()
	require.False(t, local.IsAvailable(t.Context()))
	require.Less(t, time.Since(started), 5*time.Second)
}

// A search that is cancelled while it reranks gives no answer beside the error, also if it may not fall
// back to another search.
func TestACancelledSearchWithoutFallbackGivesNoAnswer(t *testing.T) {
	never := false
	for _, graph := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		service := bindingService(t, 2, &hookReranker{score: 0.8, rerank: cancel})
		options := exitOptions(0.9)
		options.Graph, options.FallbackEnabled = graph, &never
		response, err := service.Search(ctx, "library transcript", []float32{1, 0}, options)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, response, "graph %v", graph)
	}
}

// The first passage of a group is its first hit once more: two structs, and what both hold once.
func TestTheFirstPassageSharesWhatItHolds(t *testing.T) {
	const length = 1000
	hit := SearchResult{ID: strings.Repeat("a", length), GroupKey: "g"}
	passage := searchPassageFromResult(hit)
	hit.Passages = []SearchPassage{passage}
	require.Equal(t, 2*int64(unsafe.Sizeof(hit))+length+1, compactContinuationResultBytes(hit))
	hit.Passages = []SearchPassage{passage, passage}
	require.Equal(t, 3*int64(unsafe.Sizeof(hit))+2*length+1, compactContinuationResultBytes(hit))
}

// failingFirst is there, refuses its first question and answers the others.
type failingFirst struct{ hookReranker }

func (r *failingFirst) Rerank(ctx context.Context, query string, candidates []RerankCandidate) ([]RerankAnswer, error) {
	answers, err := r.hookReranker.Rerank(ctx, query, candidates)
	if r.calls == 1 {
		return nil, errors.New("too long")
	}
	return answers, err
}

// A call that fails is no outage: the reranker is there, and the other query chunks are reranked.
func TestAFailedCallDoesNotStopTheOtherChunks(t *testing.T) {
	chunks := []string{"library", "transcript", "library transcript"}
	for _, graph := range []bool{false, true} {
		t.Run(fmt.Sprint("graph ", graph), func(t *testing.T) {
			reranker := &failingFirst{hookReranker{score: 0.9}}
			service := bindingService(t, 2, reranker)
			options := exitOptions(0)
			options.Graph = graph
			asked := 0
			response, err := SearchTextChunks(t.Context(), "library transcript", options, func(context.Context, string) ([]string, error) { return chunks, nil }, oneVector,
				func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
					response, err := service.Search(ctx, query, embedding, options)
					asked++
					require.NoError(t, err)
					require.Equal(t, asked > 1, response.Results[0].RerankScore.Given, query)
					return response, err
				})
			require.NoError(t, err)
			require.Equal(t, 3, reranker.calls)
			require.Equal(t, SearchFallbackRerankFailed, response.FallbackReason)
			require.Equal(t, 0.9, response.Results[0].RerankScore.Value)
		})
	}
}

// forgotten waits until nothing leads to what was held any more.
func forgotten(t *testing.T, held weak.Pointer[hookReranker], what string) {
	t.Helper()
	for range 10 {
		if runtime.GC(); held.Value() == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error(what + " leads to the reranker")
}

// Two pulls of one cursor at once: each has the reranker that was installed when it needed one. One
// that finds its rows in the buffer takes none, and changes nothing for the other.
func TestPullsAtOnceHaveTheirOwnReranker(t *testing.T) {
	first, second := &hookReranker{score: 0.91}, &hookReranker{score: 0.71}
	service := bindingService(t, 64, first)
	options := exitOptions(0)
	options.Limit, options.RerankTopK = 2, 100
	request := SearchContinuationRequest{Owner: "a", Database: "nornic", N: 1}
	steps, reading, hydrating, goOn := 0, make(chan struct{}), make(chan struct{}), make(chan struct{})
	ask := func(ctx context.Context, query string, embedding []float32, options *SearchOptions) (*SearchResponse, error) {
		if steps++; steps == 2 {
			reading <- struct{}{}
			<-goOn
		}
		return service.Search(ctx, query, embedding, options)
	}
	var stop atomic.Bool
	request.AuthorizeNode = func(*storage.Node) (bool, error) {
		if stop.Swap(false) {
			hydrating <- struct{}{}
			<-goOn
		}
		return true, nil
	}
	page, err := service.SearchTextContinuation(t.Context(), "library transcript", options, request, nil, oneVector, ask, ChunkedSearchErrorPolicy{})
	require.NoError(t, err)
	request.QID = page.QID
	type pulled struct {
		page *SearchContinuationPage
		err  error
	}
	pull := func(rows int) pulled {
		own := request
		own.N = rows
		page, err := service.SearchTextContinuation(t.Context(), "", nil, own, nil, nil, nil, ChunkedSearchErrorPolicy{})
		return pulled{page, err}
	}
	// meanwhile starts a pull, and does something at the point where it has to wait.
	meanwhile := func(rows int, at chan struct{}, do func()) pulled {
		done := make(chan pulled, 1)
		go func() { done <- pull(rows) }()
		select {
		case <-at:
		case early := <-done:
			require.FailNow(t, "the pull did not wait", "%v", early.err)
		}
		do()
		goOn <- struct{}{}
		return <-done
	}

	// The first one is in its first of several steps when another is answered from the buffer.
	long := meanwhile(9, reading, func() {
		service.SetReranker(second)
		require.NoError(t, pull(1).err)
	})
	require.NoError(t, long.err)
	require.Len(t, long.page.Results, 9)
	for _, hit := range long.page.Results {
		assert.Equal(t, 0.91, hit.RerankScore.Value)
	}
	assert.Zero(t, second.calls)

	// The first one has found new hits and reads them when the reranker goes and another needs more.
	stop.Store(true)
	found := long.page.Discovered
	require.NoError(t, meanwhile(found, hydrating, func() {
		service.SetReranker(nil)
		before := first.calls + second.calls
		rest := pull(2*found + 1)
		require.NoError(t, rest.err)
		require.Greater(t, rest.page.Discovered, 2*found)
		assert.Equal(t, before, first.calls+second.calls, "a reranker that is gone was asked")
	}).err)
}
