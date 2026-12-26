package search

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/storage"
)

type SearchContinuationMode string

const (
	SearchContinuationRanked       SearchContinuationMode = "ranked"
	SearchContinuationRankedThenID SearchContinuationMode = "ranked_then_id"
	SearchContinuationID           SearchContinuationMode = "id"

	SearchContinuationRankedPhase  = "ranked"
	SearchContinuationCatalogPhase = "catalog"

	SearchContinuationMoreResults        = "more_results"
	SearchContinuationCandidateComplete  = "candidate_pool_exhausted"
	SearchContinuationCollectionComplete = "eligible_population_exhausted"
	SearchContinuationMaxResultsComplete = "max_results_reached"

	continuationNonGrowingExpansionLimit = 2
)

// NodeAuthorizationFunc decides whether the current caller may read a node.
// Adapters supply this trusted predicate; it is never accepted from the wire.
type NodeAuthorizationFunc func(*storage.Node) (bool, error)

// SearchContinuationRequest controls one start, pull, or discard operation.
// Limit belongs to SearchOptions and is only the initial retrieval depth.
type SearchContinuationRequest struct {
	// Procedure binds ranked graph pages to the initiating adapter on pull and discard.
	Procedure     string
	Owner         string
	Database      string
	QID           string
	N             int
	Discard       bool
	MaxResults    int
	Mode          SearchContinuationMode
	GroupBy       string
	RankedLimit   int
	AuthorizeNode NodeAuthorizationFunc
}

// SearchContinuationPage is the protocol-neutral continued-search response.
type SearchContinuationPage struct {
	// MaxPageSize is the effective registry limit, advertised on page responses.
	MaxPageSize int

	response            *SearchResponse
	Results             []SearchResult
	QID                 string
	HasMore             bool
	Position            uint64
	Returned            int
	Discovered          int
	Total               *uint64
	ExpiresAt           time.Time
	Released            bool
	SearchMethod        string
	FallbackTriggered   bool
	FallbackReason      SearchFallbackReason
	Mode                SearchContinuationMode
	RankedCount         int
	EligibleCount       *int
	RankedPoolExhausted bool
	CollectionExhausted bool
	Completion          string
	// QueryChunksSearched / QueryChunksTotal are SearchResponse's.
	QueryChunksSearched int
	QueryChunksTotal    int
}

type continuationRegistry interface {
	Start(context.Context, resultstream.Scope, resultstream.Stream, int) (*resultstream.Page, error)
	Pull(context.Context, resultstream.Scope, string, int) (*resultstream.Page, error)
	Discard(resultstream.Scope, string) error
	Close()
	MaxPageSize() int
}

type cachedTextPreparation struct {
	chunkOnce lifecycle.OnceCompletion
	chunks    []string
	chunkErr  error

	embedMu sync.Mutex
	embeds  map[string]cachedEmbedding
}

type cachedEmbedding struct {
	vector []float32
	err    error
}

type searchContinuationState struct {
	response          *SearchResponse
	mu                sync.RWMutex
	results           []SearchResult
	seen              map[string]struct{}
	searchMethod      string
	fallbackTriggered bool
	fallbackReason    SearchFallbackReason
	execution         *continuationExecution
	// candidates is what the cursor's filter keeps of its decisions.
	candidates *candidateMemories
	// graph is the state of the graph in which the filter admitted all of results.
	graph graphState
}

// SearchTextContinuation starts or resumes a progressively deepened canonical
// text search. Chunking and embedding execute only while starting the stream.
func (s *Service) SearchTextContinuation(
	ctx context.Context,
	query string,
	opts *SearchOptions,
	request SearchContinuationRequest,
	chunkQuery ChunkQueryFunc,
	embedQuery EmbedQueryFunc,
	searchQuery SearchQueryFunc,
	errorPolicy ChunkedSearchErrorPolicy,
) (out *SearchContinuationPage, err error) {
	registry, err := s.searchContinuationRegistry()
	if err != nil {
		return nil, err
	}
	defer func() {
		if out != nil && !out.Released {
			out.MaxPageSize = registry.MaxPageSize()
		}
	}()
	database := request.Database
	if database == "" {
		database = s.continuationDatabase()
	}
	scope := resultstream.Scope{Owner: request.Owner, Database: database, Purpose: request.Procedure}
	if opts != nil && (opts.Graph || opts.Relationships) {
		if request.Mode != "" && request.Mode != SearchContinuationRanked || request.GroupBy != "" || request.RankedLimit != 0 {
			return nil, fmt.Errorf("graph and relationship cursors support ranked mode only")
		}
		if scope.Purpose == "" {
			if opts.Graph {
				scope.Purpose = "graph"
			} else {
				scope.Purpose = "relationships"
			}
		}
	}
	if binder, ok := registry.(interface {
		BindScope(resultstream.Scope) resultstream.Scope
	}); ok {
		scope = binder.BindScope(scope)
	}
	if request.Discard {
		if request.QID == "" {
			return nil, resultstream.ErrInvalidQID
		}
		if err := registry.Discard(scope, request.QID); err != nil {
			return nil, err
		}
		return &SearchContinuationPage{Released: true}, nil
	}
	if request.QID != "" {
		page, err := registry.Pull(ctx, scope, request.QID, request.N)
		if err != nil {
			return nil, err
		}
		return searchPageFromResultStream(page)
	}
	ctx, indexedScope, err := s.withIndexedSearchScope(ctx)
	if err != nil {
		return nil, err
	}
	if indexedScope != nil {
		searchQuery = s.Search
	}
	return s.startTextContinuation(ctx, query, opts, request, chunkQuery, embedQuery, searchQuery, errorPolicy, registry, scope)
}

// startTextContinuation starts a stream over the shared database search and
// retains a fine-grained policy binding for later pages when applicable.
func (s *Service) startTextContinuation(
	ctx context.Context,
	query string,
	opts *SearchOptions,
	request SearchContinuationRequest,
	chunkQuery ChunkQueryFunc,
	embedQuery EmbedQueryFunc,
	searchQuery SearchQueryFunc,
	errorPolicy ChunkedSearchErrorPolicy,
	registry continuationRegistry,
	scope resultstream.Scope,
) (*SearchContinuationPage, error) {
	indexedScope := s.indexedScope(ctx)
	ownStream := func(stream resultstream.Stream) resultstream.Stream {
		if indexedScope == nil {
			return stream
		}
		return &fineGrainedSearchStream{Stream: stream, scope: indexedScope}
	}

	if request.Mode == "" {
		request.Mode = SearchContinuationRanked
	}
	// Grouping needs the whole ranked phase before the first page (a later
	// discovery can replace a group's best passage), which the complete
	// modes build; ranked mode pages hits as they are found, so a group_by
	// there is refused, not ignored.
	if request.GroupBy != "" && request.Mode == SearchContinuationRanked {
		return nil, localizedError(localization.SearchGroupByRankedMode(), nil)
	}
	if request.Mode == SearchContinuationID {
		if opts == nil {
			defaults := defaultSearchOptionsValue()
			opts = &defaults
		}
		stream, err := s.newIDContinuationStream(ctx, cloneContinuationSearchOptions(opts), request)
		if err != nil {
			return nil, err
		}
		page, err := registry.Start(ctx, scope, ownStream(stream), request.N)
		if err != nil {
			return nil, err
		}
		return searchPageFromResultStream(page)
	}
	if request.Mode != SearchContinuationRanked && request.Mode != SearchContinuationRankedThenID {
		return nil, fmt.Errorf("unsupported continuation mode %q", request.Mode)
	}
	if searchQuery == nil {
		return nil, errors.New("search continuation requires a search function")
	}
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}
	ownedOptions := cloneContinuationSearchOptions(opts)
	ownedOptions.continuation = true
	if ownedOptions.Limit <= 0 {
		ownedOptions.Limit = 50
	}
	if request.Mode == SearchContinuationRanked {
		ownedOptions.Limit = max(ownedOptions.Limit, request.N)
	}
	if request.Mode == SearchContinuationRankedThenID && request.RankedLimit > 0 {
		ownedOptions.Limit = request.RankedLimit
	}
	execution := newContinuationExecution(ownedOptions, request)
	preparation := &cachedTextPreparation{embeds: make(map[string]cachedEmbedding)}
	cachedChunks, cachedEmbeds := preparation.chunker(chunkQuery), preparation.embedder(embedQuery)
	rerankMemo := newRerankMemo()
	candidates := &candidateMemories{}
	// Every initial or expanded search reports its actual issued depth to the
	// same owner. Public adapters only start/pull this service-owned stream.
	searchStep := func(stepCtx context.Context, requested int) (*SearchResponse, continuationStep, error) {
		// Graph depth covers both populations. A node-only ceiling can
		// truncate a large set of edges between a handful of nodes.
		population := 0
		if !ownedOptions.Relationships {
			population = s.EmbeddingCount() + s.FulltextDocCount()
		}
		if ownedOptions.Graph || ownedOptions.Relationships {
			if rs := s.relationshipSearch(); rs != nil {
				rs.mu.RLock()
				population += len(rs.entries)
				rs.mu.RUnlock()
			}
			population = max(1, population)
		}
		step, err := execution.issue(stepCtx, requested, population)
		if err != nil {
			return nil, continuationStep{}, err
		}
		stepOptions := cloneContinuationSearchOptions(&ownedOptions)
		stepOptions.Limit = step.depth
		memory, endStep := candidates.step(stepCtx, s.engine, &stepOptions)
		defer endStep()
		stepOptions.candidates = memory
		// A graph cursor reranks the admitted fused rows in stable windows.
		// Its retrieval step must keep the whole candidate window, including
		// rows beyond RerankTopK, for the continuation to admit later pages.
		retrievalOptions := stepOptions
		if request.Mode == SearchContinuationRanked {
			// Of a hit the cursor keeps no more than its rank; its page reads the node.
			retrievalOptions.HitNodes = HitNodeIdentity
		}
		if stepOptions.Graph {
			retrievalOptions.RerankEnabled = false
		}
		if errorPolicy.Logger == nil {
			errorPolicy.Logger = s.loggerOrDefault()
		}
		response, admitted, err := searchTextChunks(withRerankMemo(stepCtx, rerankMemo), query, &retrievalOptions, cachedChunks, cachedEmbeds, searchQuery, errorPolicy)
		if err != nil {
			err = execution.observe(stepCtx, step, nil, 0, err)
			return response, step, err
		}
		// This producer owns Stage-2 reranking after the step's chunk fusion:
		// the fused order is the candidate list, the original query is the memo
		// key, and the accepted windows stay stable for every deeper pull.
		if stepOptions.RerankEnabled {
			s.mu.RLock()
			reranker := s.reranker
			s.mu.RUnlock()
			if err := s.applyContinuationRerank(withRerankMemo(stepCtx, rerankMemo), query, admitted, response, &stepOptions, reranker); err != nil {
				return nil, step, execution.observe(stepCtx, step, nil, 0, err)
			}
		}
		return response, step, err
	}
	initial, initialStep, err := searchStep(ctx, ownedOptions.Limit)
	if err != nil {
		return nil, err
	}
	if err := execution.observe(ctx, initialStep, initial, len(initial.Results), nil); err != nil {
		return nil, err
	}
	if request.Mode == SearchContinuationRankedThenID {
		ranked := initial
		for !execution.status.terminal {
			var step continuationStep
			ranked, step, err = searchStep(ctx, execution.completed.depth)
			if err != nil {
				return nil, err
			}
			if err = execution.observe(ctx, step, ranked, len(ranked.Results), nil); err != nil {
				return nil, err
			}
		}
		stream, err := s.newCompleteContinuationStream(ctx, ownedOptions, request, execution.response(ranked), execution)
		if err != nil {
			return nil, err
		}
		page, err := registry.Start(ctx, scope, ownStream(stream), request.N)
		if err != nil {
			return nil, err
		}
		return searchPageFromResultStream(page)
	}
	initialResults := initial.Results[:execution.resultCount]
	compactResults := make([]SearchResult, len(initialResults))
	for index := range initialResults {
		compactResults[index] = compactContinuationResult(initialResults[index])
	}
	state := &searchContinuationState{
		candidates: candidates,
		response:   searchResponseMetadata(execution.response(initial)), results: compactResults, graph: initial.origin.graph,
		seen: make(map[string]struct{}, len(initialResults)), execution: execution,
		searchMethod: initial.SearchMethod, fallbackTriggered: initial.FallbackTriggered, fallbackReason: initial.FallbackReason,
	}
	for index := range state.results {
		state.seen[searchResultID(state.results[index])] = struct{}{}
	}
	initialRows := continuationRows(state.results)
	rows := initialRows
	expand := func(expandCtx context.Context, requested int) ([][]any, bool, error) {
		// Progressive serializes expansions. Keep retrieval outside the metadata
		// lock so a concurrent pull can deliver rows already in its buffer.
		response, step, err := searchStep(expandCtx, requested)
		if err != nil {
			return nil, false, err
		}
		state.mu.Lock()
		defer state.mu.Unlock()
		work := newSearchBatch(expandCtx)
		for index := range response.Results {
			if work.boundary() {
				if err := work.check(); err != nil {
					return nil, false, err
				}
			}
			result := response.Results[index]
			id := searchResultID(result)
			if _, exists := state.seen[id]; exists {
				continue
			}
			state.seen[id] = struct{}{}
			state.results = append(state.results, compactContinuationResult(result))
			rows = append(rows, []any{state.results[len(state.results)-1]})
		}
		if err := execution.observe(expandCtx, step, response, len(state.results), nil); err != nil {
			return nil, false, err
		}
		state.results, rows = state.results[:execution.resultCount], rows[:execution.resultCount]
		state.graph = state.graph.and(response.origin.graph)
		state.response = searchResponseMetadata(execution.response(response))
		state.searchMethod, state.fallbackTriggered, state.fallbackReason = response.SearchMethod, response.FallbackTriggered, response.FallbackReason
		return rows, execution.status.terminal, nil
	}
	stream, err := resultstream.NewProgressive(initialRows, execution.status.terminal, execution.completed.depth, expand)
	if err != nil {
		return nil, err
	}
	page, err := registry.Start(ctx, scope, ownStream(&searchMetadataStream{
		Stream: stream, state: state, service: s, opts: &ownedOptions, engine: s.searchReadEngine(ctx), authorizeNode: request.AuthorizeNode,
		projection: newResultPropertyProjection(ownedOptions.IncludeProperties, ownedOptions.ExcludeProperties),
	}), request.N)
	if err != nil {
		return nil, err
	}
	return searchPageFromResultStream(page)
}

func (s *Service) searchContinuationRegistry() (continuationRegistry, error) {
	s.continuationMu.Lock()
	defer s.continuationMu.Unlock()
	if s.continuationRegistry != nil {
		return s.continuationRegistry, nil
	}
	registry, err := resultstream.NewRegistry(resultstream.Config{MaxPageSize: s.continuationMaxPageSize})
	if err != nil {
		return nil, err
	}
	s.continuationRegistry = registry.ForDatabase(s.continuationDatabase())
	s.continuationOwned = true
	return s.continuationRegistry, nil
}

// SetContinuationRegistry shares one process registry across database-scoped
// search services. The registry remains owned by the caller.
func (s *Service) SetContinuationRegistry(registry *resultstream.Registry) {
	if s == nil || registry == nil {
		return
	}
	s.mu.RLock()
	metrics := s.metrics
	s.mu.RUnlock()
	s.continuationMu.Lock()
	if s.continuationRegistry != nil && s.continuationOwned {
		s.continuationRegistry.Close()
	}
	s.continuationRegistry = registry.ForDatabase(s.continuationDatabase())
	s.continuationOwned = false
	if metrics != nil {
		registry.SetObserver(newCursorObserver(metrics, s.scopedLoggerLocked()))
	}
	s.continuationMu.Unlock()
}

func (s *Service) continuationDatabase() string {
	if s.cacheNamespace != "" {
		return s.cacheNamespace
	}
	return "default"
}

func (p *cachedTextPreparation) chunker(chunkQuery ChunkQueryFunc) ChunkQueryFunc {
	if chunkQuery == nil {
		return nil
	}
	return func(ctx context.Context, query string) ([]string, error) {
		p.chunkOnce.Run(func() {
			p.chunks, p.chunkErr = chunkQuery(ctx, query)
			p.chunks = append([]string(nil), p.chunks...)
		})
		return p.chunks, p.chunkErr
	}
}

func (p *cachedTextPreparation) embedder(embedQuery EmbedQueryFunc) EmbedQueryFunc {
	if embedQuery == nil {
		return nil
	}
	return func(ctx context.Context, query string) ([]float32, error) {
		p.embedMu.Lock()
		cached, exists := p.embeds[query]
		p.embedMu.Unlock()
		if exists {
			return cached.vector, cached.err
		}
		vector, err := embedQuery(ctx, query)
		vector = append([]float32(nil), vector...)
		p.embedMu.Lock()
		p.embeds[query] = cachedEmbedding{vector: vector, err: err}
		p.embedMu.Unlock()
		return vector, err
	}
}

type searchMetadataStream struct {
	resultstream.Stream
	state         *searchContinuationState
	service       *Service
	opts          *SearchOptions
	engine        storage.Engine
	authorizeNode NodeAuthorizationFunc
	projection    resultPropertyProjection
}

// Pull returns the next n results. A hit that the filter no longer admits makes room for the
// next one, as at the end of every search. One that is gone ends the cursor.
func (s *searchMetadataStream) Pull(ctx context.Context, position uint64, n int) (*resultstream.Page, error) {
	var results []SearchResult
	first := position
	var page *resultstream.Page
	for {
		var err error
		if page, err = s.Stream.Pull(ctx, position, n-len(results)); err != nil {
			return nil, err
		}
		compact := make([]SearchResult, len(page.Rows))
		for index := range page.Rows {
			if len(page.Rows[index]) != 1 {
				return nil, resultstream.ErrInvalidPosition
			}
			result, ok := page.Rows[index][0].(SearchResult)
			if !ok {
				return nil, resultstream.ErrInvalidPosition
			}
			compact[index] = result
		}
		more, err := s.current(ctx, compact)
		if err != nil {
			return nil, err
		}
		if results == nil {
			results = more
		} else {
			results = append(results, more...)
		}
		if len(results) >= n || !page.HasMore || page.Next == position {
			break
		}
		position = page.Next
	}
	page.Position = first
	page.Rows = continuationRows(results)
	s.state.mu.RLock()
	response := s.state.response
	rankedPoolExhausted, collectionExhausted, completion := s.state.execution.status.page(page.HasMore)
	page.Metadata = map[string]any{
		"search_method":         s.state.searchMethod,
		"response":              response,
		"fallback_triggered":    s.state.fallbackTriggered,
		"fallback_reason":       s.state.fallbackReason,
		"discovered":            len(s.state.results),
		"mode":                  SearchContinuationRanked,
		"ranked_count":          len(s.state.results),
		"ranked_pool_exhausted": rankedPoolExhausted,
		"collection_exhausted":  collectionExhausted,
		"completion":            completion,
	}
	s.state.mu.RUnlock()
	return page, nil
}

// current is the hits compact as they are now, without those the filter no longer admits.
func (s *searchMetadataStream) current(ctx context.Context, compact []SearchResult) ([]SearchResult, error) {
	s.state.mu.RLock()
	judged := s.state.graph
	s.state.mu.RUnlock()
	opts := *s.opts
	opts.HitNodes, opts.SkipMatches, opts.hitsUnread = HitNodeWhole, true, false // it has its matches
	images := &continuationImages{nodes: make(map[storage.NodeID]*storage.Node, len(compact)), edges: make(map[string]*storage.Edge)}
	unchanged, excluded := judged.unchanged(s.service.engine), make(map[int]bool)
	var ids []storage.NodeID
	var positions []int
	for index := range compact {
		if !compact[index].relationshipHit {
			ids, positions = append(ids, compact[index].NodeID), append(positions, index)
			continue
		}
		id := storage.EdgeID(compact[index].ID)
		var edge *storage.Edge
		var err error
		if unchanged {
			edge, err = ReadHit(ctx, id, s.engine.GetEdge)
		} else {
			edge, excluded[index], err = s.service.admittedRelationship(ctx, &opts, id)
		}
		if err != nil {
			return nil, err
		}
		images.edges[compact[index].ID] = edge
	}
	if len(ids) > 0 {
		now, err := s.service.hitsNow(ctx, &opts, judged, ids, nil)
		if err != nil {
			return nil, err
		}
		for position, index := range positions {
			if node := now.nodes[position]; node != nil {
				images.nodes[ids[position]] = node
			}
			excluded[index] = now.excluded != nil && now.excluded[position]
		}
	}
	kept := compact[:0]
	for index := range compact {
		if !excluded[index] {
			kept = append(kept, compact[index])
		}
	}
	return hydrateContinuationResultsContext(ctx, s.engine, kept, s.authorizeNode, s.projection, images)
}

func (s *searchMetadataStream) RetainedBytes() int64 {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()
	retainedBytes := s.state.candidates.bytes.Load()
	for index := range s.state.results {
		retainedBytes += compactContinuationResultBytes(s.state.results[index])
	}
	return retainedBytes
}

func (s *searchMetadataStream) SetRetainedBytesGrowthGuard(growthOK func() bool) {
	resultstream.BindRetainedBytesGrowthGuard(s.Stream, growthOK)
}

func continuationRows(results []SearchResult) [][]any {
	rows := make([][]any, len(results))
	for index := range results {
		rows[index] = []any{results[index]}
	}
	return rows
}

func searchPageFromResultStream(page *resultstream.Page) (*SearchContinuationPage, error) {
	results := make([]SearchResult, len(page.Rows))
	for index := range page.Rows {
		if len(page.Rows[index]) != 1 {
			return nil, resultstream.ErrInvalidPosition
		}
		result, ok := page.Rows[index][0].(SearchResult)
		if !ok {
			return nil, resultstream.ErrInvalidPosition
		}
		results[index] = result
	}
	out := &SearchContinuationPage{
		Results:   results,
		QID:       page.QID,
		HasMore:   page.HasMore,
		Position:  page.Position,
		Returned:  len(results),
		Total:     page.Total,
		ExpiresAt: page.ExpiresAt,
	}
	if page.Metadata != nil {
		out.response, _ = page.Metadata["response"].(*SearchResponse)
		if out.response != nil {
			out.QueryChunksSearched, out.QueryChunksTotal = out.response.QueryChunksSearched, out.response.QueryChunksTotal
		}
		out.SearchMethod, _ = page.Metadata["search_method"].(string)
		out.FallbackTriggered, _ = page.Metadata["fallback_triggered"].(bool)
		if reason, ok := page.Metadata["fallback_reason"].(SearchFallbackReason); ok {
			out.FallbackReason = reason
		} else if reason, ok := page.Metadata["fallback_reason"].(string); ok {
			out.FallbackReason = SearchFallbackReason(reason)
		}
		out.Discovered, _ = page.Metadata["discovered"].(int)
		if mode, ok := page.Metadata["mode"].(SearchContinuationMode); ok {
			out.Mode = mode
		} else if mode, ok := page.Metadata["mode"].(string); ok {
			out.Mode = SearchContinuationMode(mode)
		}
		out.RankedCount, _ = page.Metadata["ranked_count"].(int)
		out.EligibleCount, _ = page.Metadata["eligible_count"].(*int)
		out.RankedPoolExhausted, _ = page.Metadata["ranked_pool_exhausted"].(bool)
		out.CollectionExhausted, _ = page.Metadata["collection_exhausted"].(bool)
		out.Completion, _ = page.Metadata["completion"].(string)
	}
	return out, nil
}

func cloneContinuationSearchOptions(options *SearchOptions) SearchOptions {
	clone := *options
	clone.RelationshipTypes = append([]string(nil), options.RelationshipTypes...)
	clone.Types = append([]string(nil), options.Types...)
	clone.IncludeProperties = append([]string(nil), options.IncludeProperties...)
	clone.ExcludeProperties = append([]string(nil), options.ExcludeProperties...)
	if options.MinSimilarity != nil {
		value := *options.MinSimilarity
		clone.MinSimilarity = &value
	}
	if options.FallbackEnabled != nil {
		value := *options.FallbackEnabled
		clone.FallbackEnabled = &value
	}
	if options.Filters != nil {
		clone.Filters = make(map[string][]string, len(options.Filters))
		for key, values := range options.Filters {
			clone.Filters[key] = append([]string(nil), values...)
		}
	}
	return clone
}

// SearchResponse restores the canonical search response with this page's rows.
func (p *SearchContinuationPage) SearchResponse() *SearchResponse {
	response := searchResponseMetadata(p.response)
	response.Results = append([]SearchResult(nil), p.Results...)
	response.Returned = p.Returned
	response.SearchMethod = p.SearchMethod
	response.FallbackTriggered = p.FallbackTriggered
	response.FallbackReason = p.FallbackReason
	return response
}

func searchResponseMetadata(response *SearchResponse) *SearchResponse {
	if response == nil {
		return &SearchResponse{}
	}
	clone := *response
	clone.Results = nil
	return &clone
}
