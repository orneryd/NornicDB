package search

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A Where that fails ends the search with its own error, marked
// ErrFilterEvaluation. No consumer replaces the failed search with another
// one that leaves out the candidate the filter could not decide: neither
// Service.Search's vector-only and full-text fallbacks, nor a one-chunk
// query's full-text fallback, nor a several-chunk query's other chunks.
func TestFilterEvaluationErrorEndsSearch(t *testing.T) {
	eng := newFilterTestEngine(t)
	ctx := context.Background()
	for _, node := range []*storage.Node{
		{ID: "nornic:a", Labels: []string{"Doc"}, Properties: map[string]any{"content": "walrus notes"}, ChunkEmbeddings: [][]float32{{1, 0, 0}}},
		{ID: "nornic:b", Labels: []string{"Doc"}, Properties: map[string]any{"content": "walrus notes"}, ChunkEmbeddings: [][]float32{{1, 0, 0}}},
		// Only the vector search reaches it: it lacks the query's term.
		{ID: "nornic:undecided", Labels: []string{"Doc"}, Properties: map[string]any{"content": "unrelated topic"}, ChunkEmbeddings: [][]float32{{1, 0, 0}}},
	} {
		_, err := eng.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	svc := NewService(eng, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	require.NoError(t, svc.BuildIndexes(ctx))

	cause := errors.New("the filter could not decide")
	options := func() *SearchOptions {
		opts := DefaultSearchOptions()
		opts.Limit = 10
		opts.Where = func(_ context.Context, node *storage.Node) (bool, error) {
			if node.ID == "nornic:undecided" {
				return false, cause
			}
			return true, nil
		}
		return opts
	}
	requireFilterError := func(response *SearchResponse, err error) {
		t.Helper()
		require.ErrorIs(t, err, ErrFilterEvaluation)
		require.ErrorIs(t, err, cause)
		require.EqualError(t, err, cause.Error(), "the filter's own message")
		require.Nil(t, response)
	}
	embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0, 0}, nil }

	requireFilterError(svc.Search(ctx, "walrus", []float32{1, 0, 0}, options()))
	requireFilterError(SearchTextChunksWithErrorPolicy(ctx, "walrus", options(), nil, embed, svc.Search, ChunkedSearchErrorPolicy{}))
	twoChunks := func(context.Context, string) ([]string, error) { return []string{"walrus", "walrus notes"}, nil }
	requireFilterError(SearchTextChunksWithErrorPolicy(ctx, "walrus notes", options(), twoChunks, embed, svc.Search, ChunkedSearchErrorPolicy{}))

	// Without a failing filter the same searches succeed.
	opts := DefaultSearchOptions()
	opts.Limit = 10
	response, err := svc.Search(ctx, "walrus", []float32{1, 0, 0}, opts)
	require.NoError(t, err)
	require.NotEmpty(t, response.Results)
}

// A transient vector failure cannot turn a failed lexical filter into a
// successful vector-only answer, including while expanding a continuation.
func TestLexicalFilterDuringVectorRecovery(t *testing.T) {
	for _, pageName := range []string{"first", "later"} {
		t.Run(pageName, func(t *testing.T) {
			later := pageName == "later"
			engine := newNamespacedEngine(t)
			svc := NewService(engine, 2, nil)
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			seed := &recordingCandidateGenerator{}
			for i := 0; i < 61; i++ {
				node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("src%02d", i)), Labels: []string{"Src"}, Properties: map[string]any{"content": "walrus notes"}}
				if i > 0 {
					seed.candidates = append(seed.candidates, Candidate{ID: string(node.ID), Score: 1})
					node.ChunkEmbeddings = [][]float32{{1, 0}}
				}
				_, err := engine.CreateNode(t.Context(), node)
				require.NoError(t, err)
				require.NoError(t, svc.IndexNode(node))
			}
			filterErr := errors.New("lexical filter failed")
			fail := false
			opts := DefaultSearchOptions()
			opts.Limit = 20
			opts.Where = func(_ context.Context, node *storage.Node) (bool, error) {
				if fail && node.ID == "src00" {
					return false, filterErr
				}
				return true, nil
			}
			request := SearchContinuationRequest{Owner: "reader", N: 10}
			next := func() (*SearchContinuationPage, error) {
				return svc.SearchTextContinuation(t.Context(), "", nil, request, nil, nil, nil, ChunkedSearchErrorPolicy{})
			}
			if later {
				svc.vectorPipeline = NewVectorSearchPipeline(seed, &IdentityExactScorer{})
				embed := func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }
				page, err := svc.SearchTextContinuation(t.Context(), "walrus", opts, request, nil, embed, svc.Search, ChunkedSearchErrorPolicy{})
				require.NoError(t, err)
				require.Len(t, page.Results, 10)
				request.QID = page.QID
				page, err = next()
				require.NoError(t, err)
				require.True(t, page.HasMore)
				request.QID = page.QID
			}
			generator := &errorThenCandidateGenerator{firstErr: errors.New("transient vector failure"), candidate: Candidate{ID: "src01", Score: 1}}
			svc.vectorPipeline = NewVectorSearchPipeline(generator, &IdentityExactScorer{})
			fail = true
			var err error
			if later {
				var page *SearchContinuationPage
				page, err = next()
				require.Nil(t, page)
			} else {
				var response *SearchResponse
				response, err = svc.Search(t.Context(), "walrus", []float32{1, 0}, opts)
				require.Nil(t, response)
			}
			require.ErrorIs(t, err, filterErr)
			require.ErrorIs(t, err, ErrFilterEvaluation)
			require.Equal(t, 1, generator.calls, "no vector fallback after a filter error")
		})
	}
}
