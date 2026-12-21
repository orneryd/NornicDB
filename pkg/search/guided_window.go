package search

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// ForStatement binds the executor's statement snapshot and adjacency policy.
// Authorization remains owned by the search service for scoped requests.
func (g GuidedTraversal) ForStatement(store storage.Engine, policy storage.EdgeMatchReadPolicy) *GuidedTraversal {
	g.statement, g.policy = store, policy
	return &g
}

// After fusion, the originating service owns both the read lifetime and
// path selection. Chunks need no access to serving state.
type guidedChunkReader interface {
	beginRead(context.Context) (context.Context, func(), error)
	guide(context.Context, *SearchOptions, []float32, *SearchResponse) (*SearchResponse, error)
}

// A chunked call fuses all of its ranked lists before any path is selected.
// The sequential chunk loop captures its service here, never on shared options.
type guidedChunks struct {
	service   guidedChunkReader
	scope     *indexedSearchScope
	embedding []float32
}

func (s *Service) guidedSearch(ctx context.Context, query string, embedding []float32, opts *SearchOptions, search SearchQueryFunc) (*SearchResponse, error) {
	g := opts.Guided
	base := *opts
	base.Guided = nil
	base.Limit = g.window(opts)
	if chunks := g.chunks; chunks != nil {
		if chunks.service != nil && chunks.service != s {
			return nil, errors.New("guided chunks require a single search service")
		}
		if chunks.service == nil {
			chunks.service, chunks.scope = s, s.indexedScope(ctx)
		}
		chunks.embedding = embedding
		base.Limit = opts.Limit
		return search(ctx, query, embedding, &base)
	}
	resp, err := search(ctx, query, embedding, &base)
	if err != nil {
		return nil, err
	}
	return s.guide(ctx, opts, embedding, resp)
}

func (g *GuidedTraversal) window(opts *SearchOptions) int {
	if opts.MaxCandidateLimit > 0 {
		return min(g.pool, opts.MaxCandidateLimit)
	}
	return g.pool
}

func (s *Service) guide(ctx context.Context, opts *SearchOptions, q []float32, resp *SearchResponse) (*SearchResponse, error) {
	if resp == nil {
		return nil, errors.New("guided search requires a ranked response")
	}
	g := *opts.Guided
	if !config.IsGuidedTraversalEnabled() || g.pool == 0 {
		return nil, errors.New("guided traversal disabled or unconfigured")
	}
	if opts.Limit > 0 {
		g.limit = opts.Limit
	}
	if g.limit == 0 {
		g.limit = 4
	}
	if g.limit < 1 || g.limit > g.pool || g.depth == 0 && g.limit < 2 {
		return nil, fmt.Errorf("%w: guided result limit outside traversal window", ErrInvalidGuidance)
	}
	if g.fields && !vector.Neo4jCosineVectorValid(q) {
		return nil, fmt.Errorf("%w: guided.fields requires one valid query embedding", ErrInvalidGuidance)
	}
	store := s.searchReadEngine(ctx)
	if s.indexedScope(ctx) == nil && (g.statement == nil || sameGuidedView(g.statement, s.engine)) {
		g.index = s
	}
	if g.statement != nil && s.indexedScope(ctx) == nil {
		store = g.statement
	}
	if g.database != "" && g.database != storage.DatabaseOf(store) {
		return nil, fmt.Errorf("%w: guided.startId belongs to a different database", ErrInvalidGuidance)
	}
	out := *resp
	var err error
	out.Results, err = g.selectPath(ctx, store, resp.Results, q, opts.RRFK)
	if err != nil {
		return nil, err
	}
	// A bounded graph window is never proof of whole-collection coverage.
	out.CandidateBudgetReached = true
	out.RetrievalExhausted = false
	return &out, nil
}

func guidedTextChunks(ctx context.Context, query string, opts *SearchOptions, chunk ChunkQueryFunc, embed EmbedQueryFunc, search SearchQueryFunc, policy ChunkedSearchErrorPolicy) (*SearchResponse, error) {
	var chunks guidedChunks
	g, base := *opts.Guided, *opts
	g.chunks = &chunks
	base.Limit, base.Guided = g.window(opts), &g
	resp, admitted, err := searchTextChunks(ctx, query, &base, chunk, embed, search, policy)
	if err != nil {
		return nil, err
	}
	s := chunks.service
	if s == nil {
		return nil, errors.New("guided retrieval requires a graph search service")
	}
	if len(admitted) > 1 {
		chunks.embedding = nil
	}
	if chunks.scope != nil {
		ctx = context.WithValue(ctx, indexedSearchScopeKey{}, chunks.scope)
	}
	ctx, finish, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()
	out, err := s.guide(ctx, opts, chunks.embedding, resp)
	if err == nil && chunks.scope != nil {
		err = chunks.scope.check(ctx)
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Only a search on the identical graph view can use the service's index.
// Transactional, historical and authorization projections use graph reads.
func sameGuidedView(a, b storage.Engine) bool {
	return a != nil && reflect.TypeOf(a).Comparable() && a == b
}
