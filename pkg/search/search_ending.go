package search

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// How every search ends.
//
// The indexes name the hits and a filter judges them. Then time passes: the other rankings
// of a fusion, the embedding of the next chunk, a reranker, an answer that waits in the
// result cache, a page of a cursor that is pulled later. Meanwhile the graph can be written
// to, and the indexes may not have heard of it. So a search does not return what it has
// ranked, but what is a hit still when it reads it:
//
//   - A ranking carries the state of the graph in which its filter judged the hits.
//   - hitsNow reads hits. When the graph is in another state by then, the filter judges what
//     was read, and that is what the hit is returned with. It is the only place that decides
//     whether a ranked hit is one still.
//   - AnswerHits fills the page: a hit that is none any more makes room for the next of the
//     ranking, and when that has no more while others match, the indexes are asked again.
//     Only then is the page cut.

// RankedPage is what one asking of the indexes gives for an answer.
type RankedPage struct {
	// Hits is how many hits it names, the best first, and Page how many of them the
	// answer needs.
	Hits, Page int
	// More is whether others match that it does not name.
	More bool
}

// AnswerHits is the end of every search that reads its hits after ranking them. rank asks
// the indexes, and is asked again when hits have fallen away and the page is not full. read
// reads the hits from start to end of that ranking, and reports how many the answer keeps
// and how many the next ranking would not name again.
func AnswerHits(rank func(attempt int) (RankedPage, error), read func(start, end int) (kept, gone int, err error)) error {
	for attempt := range MaxRankings {
		ranked, err := rank(attempt)
		if err != nil {
			return err
		}
		kept, gone := 0, 0
		for start := 0; start < ranked.Hits && kept < ranked.Page; {
			end := min(start+ranked.Page-kept, ranked.Hits)
			more, lost, err := read(start, end)
			if err != nil {
				return err
			}
			start, kept, gone = end, kept+more, gone+lost
		}
		if kept >= ranked.Page || gone == 0 || !ranked.More {
			return nil
		}
	}
	return nil
}

// ranking is what a search has ranked, before anything is read for its answer.
type ranking struct {
	service *Service
	// ids are the nodes, the best first, with those behind the limit; "" for a
	// relationship. slots are their slots in the word index, when it ranked them.
	ids   []storage.NodeID
	slots []uint32
	// found are the hits of a fusion as the search that found each returned them, and
	// questions what that one looked for. Without a fusion all have the same question.
	found     []SearchResult
	questions []*hitMatchQuery
	question  hitMatchQuery
	// score sets the scores and ranks that the answer shows.
	score func(index int, result *SearchResult)
	// page is how many hits the answer needs, and more whether others match than those
	// that are named.
	page int
	more bool
	// candidates is what the filter has decided and graph the state of the graph in which
	// it began to.
	candidates *candidateMemory
	graph      graphState
	// shared is whether a result has a node that someone else holds too.
	shared bool
	// ended completes the response with what depends on its results.
	ended func(ctx context.Context, response *SearchResponse)
}

// newRanking is the ranking of the search under ctx: the nodes ids, whose scores and ranks
// score sets.
func (s *Service) newRanking(ctx context.Context, opts *SearchOptions, ids []storage.NodeID, question hitMatchQuery, score func(index int, result *SearchResult)) *ranking {
	candidates := candidatesOf(ctx)
	return &ranking{service: s, ids: ids, question: question, score: score, page: answerPage(opts, len(ids), score), candidates: candidates, graph: candidates.graph}
}

// answerPage is how many of count ranked hits the answer needs.
func answerPage(opts *SearchOptions, count int, score func(index int, result *SearchResult)) int {
	page := boundedResultLimit(count, opts.Limit)
	if opts.HitPage > 0 {
		page = ScoredPage(opts.HitPage, page, func(index int) float64 {
			var result SearchResult
			score(index, &result)
			return result.Score
		})
	}
	return page
}

// rankFused is the ranking of the word and the vector branch.
func (s *Service) rankFused(ctx context.Context, fused []rrfResult, opts *SearchOptions, question hitMatchQuery) *ranking {
	ids := make([]storage.NodeID, len(fused))
	for index := range fused {
		ids[index] = storage.NodeID(fused[index].ID)
	}
	return s.newRanking(ctx, opts, ids, question, func(index int, result *SearchResult) {
		rrf := fused[index]
		result.Score, result.Similarity, result.RRFScore = rrf.RRFScore, rrf.OriginalScore, rrf.RRFScore
		result.VectorRank, result.BM25Rank = rrf.VectorRank, rrf.BM25Rank
	})
}

// rankDocuments is the ranking of the word index, which names each document once.
func (s *Service) rankDocuments(ctx context.Context, documents []indexResult, opts *SearchOptions, question hitMatchQuery) *ranking {
	ids, slots := make([]storage.NodeID, len(documents)), make([]uint32, len(documents))
	for index := range documents {
		ids[index], slots[index] = storage.NodeID(documents[index].ID), documents[index].slot
	}
	ranked := s.newRanking(ctx, opts, ids, question, func(index int, result *SearchResult) {
		result.Score, result.Similarity = documents[index].Score, documents[index].Score
	})
	ranked.slots = slots
	return ranked
}

// rankVectors is the ranking of the vector index. Every ID is an owning node ID already, as
// vector results are decoded once at collapse; one that is named twice keeps its first place.
func (s *Service) rankVectors(ctx context.Context, vectors []indexResult, opts *SearchOptions, question hitMatchQuery) *ranking {
	ids, scores := make([]storage.NodeID, 0, len(vectors)), make([]float64, 0, len(vectors))
	seen := make(map[string]struct{}, len(vectors))
	for _, vector := range vectors {
		if _, twice := seen[vector.ID]; twice {
			continue
		}
		seen[vector.ID] = struct{}{}
		ids, scores = append(ids, storage.NodeID(vector.ID)), append(scores, vector.Score)
	}
	return s.newRanking(ctx, opts, ids, question, func(index int, result *SearchResult) {
		result.Score, result.Similarity = scores[index], scores[index]
	})
}

// endSearch is the end of a search: rank names the hits (SearchResponse.ranked), and the
// results are those that are hits still, as many as opts ask for. A response without a
// ranking is an answer already. When rank is asked again its filter decides anew.
func endSearch(ctx context.Context, opts *SearchOptions, rank func(ctx context.Context, opts *SearchOptions) (*SearchResponse, error)) (response *SearchResponse, err error) {
	var results []SearchResult
	var graph graphState
	err = AnswerHits(func(attempt int) (RankedPage, error) {
		ctx, opts := ctx, opts
		if attempt > 0 {
			again := *opts
			again.candidates = &candidateMemory{readsLabels: true}
			opts = &again
			ctx = response.ranked.service.withCandidates(ctx, opts)
		}
		var err error
		if response, err = rank(ctx, opts); err != nil || response == nil || response.ranked == nil {
			return RankedPage{}, err
		}
		results, graph = nil, response.ranked.graph
		return RankedPage{Hits: len(response.ranked.ids), Page: response.ranked.page, More: response.ranked.more}, nil
	}, func(start, end int) (kept, gone int, err error) {
		more, state, gone, err := response.ranked.answer(ctx, opts, start, end)
		if err != nil {
			return 0, 0, err
		}
		if graph = graph.and(state); results == nil {
			results = more
		} else {
			results = append(results, more...)
		}
		return len(more), gone, nil
	})
	if err != nil {
		return nil, err
	}
	if response == nil || response.ranked == nil {
		return response, nil
	}
	ranked := response.ranked
	response.ranked, response.origin = nil, resultOrigin{service: ranked.service, graph: graph}
	if results != nil {
		response.Results = results
	}
	response.Returned = len(response.Results)
	response.ownsNodes = ranked.service != nil && !ranked.shared && opts.hitNodeRead() == HitNodeProperties
	if ranked.ended != nil {
		ranked.ended(ctx, response)
	}
	return response, nil
}

// answer is the results of the hits from start to end that are hits still, in their order,
// the state of the graph they are hits in, and how many of the others the next ranking would
// not name again.
func (r *ranking) answer(ctx context.Context, opts *SearchOptions, start, end int) (results []SearchResult, graph graphState, gone int, err error) {
	if r.found == nil {
		return r.service.rankedResults(ctx, opts, r, start, end)
	}
	hits, still, graph, gone, err := r.fusedResults(ctx, opts, start, end)
	if err != nil {
		return nil, graph, 0, err
	}
	results = hits[:0]
	for index := range hits {
		if still[index] {
			result := hits[index]
			r.score(start+index, &result)
			results = append(results, result)
		}
	}
	return results, graph, gone, nil
}

// rankedResults is answer for a ranking of nodes.
func (s *Service) rankedResults(ctx context.Context, opts *SearchOptions, ranked *ranking, start, end int) (results []SearchResult, graph graphState, gone int, err error) {
	ctx, visible, release := storage.BeginQueryResultProjectionContext(withMemory(ctx, ranked.candidates), s.searchReadEngine(ctx))
	defer release()
	ids, slots := ranked.ids[start:end], ranked.slots
	if slots != nil {
		slots = slots[start:end]
	}
	now, err := s.hitsNow(ctx, opts, ranked.graph, ids, slots)
	if err != nil {
		return nil, now.graph, 0, err
	}
	projection := newResultPropertyProjection(opts.IncludeProperties, opts.ExcludeProperties)
	results = make([]SearchResult, 0, len(ids))
	var nodes []*storage.Node // of the results
	if now.nodes != nil {
		nodes = make([]*storage.Node, 0, len(ids))
	}
	for index, id := range ids {
		if err := hitCancellation(ctx, index); err != nil {
			return nil, now.graph, 0, err
		}
		if now.nodes == nil {
			if !now.present[index] {
				continue
			}
			results = append(results, SearchResult{ID: string(id), NodeID: id})
		} else {
			node := visible.Node(now.nodes[index])
			if node == nil {
				continue
			}
			results, nodes = append(results, searchResultFromNode(string(id), node, projection)), append(nodes, node)
		}
		ranked.score(start+index, &results[len(results)-1])
	}
	if nodes != nil {
		if err := s.matchResults(ctx, visible, results, nodes, ranked.question, opts); err != nil {
			return nil, now.graph, 0, err
		}
	}
	return results, now.graph, now.gone, ctx.Err()
}

// matchResults sets the matches of results, whose nodes were read.
func (s *Service) matchResults(ctx context.Context, visible storage.QueryResultProjection, results []SearchResult, nodes []*storage.Node, question hitMatchQuery, opts *SearchOptions) error {
	if err := s.attachSearchMatches(ctx, results, nodes, question, opts); err != nil {
		return err
	}
	if s.indexedScope(ctx) != nil || visible.Enabled() {
		for i := range results {
			results[i].Matches = visibleSearchMatches(results[i].Matches, nodes[i].Properties)
		}
	}
	return nil
}

// fusedResults is what the hits of a fusion from start to end are returned with, and which of
// them are hits still. Those that were only ranked are read here, together, and their matches
// looked for with the question that found each. A hit has the scores and ranks of the search
// that found it.
func (r *ranking) fusedResults(ctx context.Context, opts *SearchOptions, start, end int) (hits []SearchResult, still []bool, graph graphState, gone int, err error) {
	hits, still = append([]SearchResult(nil), r.found[start:end]...), make([]bool, end-start)
	s := r.service
	if s == nil { // the caller's own search, whose results are whole
		r.shared = true
		for index := range still {
			still[index] = true
		}
		return hits, still, graph, 0, ctx.Err()
	}
	own := *opts
	own.MinSimilarity = s.resolveMinSimilarity(&own)
	unchanged := r.graph.unchanged(s.engine)
	identity := own.hitsUnread || own.hitNodeRead() == HitNodeIdentity
	var unread []int
	var ids []storage.NodeID
	for index := range hits {
		if hit := &hits[index]; unchanged && (identity || hit.isRelationship() || hit.sourceNode != nil) {
			still[index], r.shared = true, r.shared || hit.sourceNode != nil
		} else if !hit.isRelationship() {
			unread, ids = append(unread, index), append(ids, hit.NodeID)
		} else {
			unread = append(unread, index)
		}
	}
	if len(unread) == 0 {
		return hits, still, r.graph, 0, ctx.Err()
	}
	ctx, scope, err := s.withIndexedSearchScope(ctx)
	if err != nil {
		return nil, nil, graph, 0, err
	}
	ctx, finishRead, err := s.beginRead(ctx)
	if err != nil {
		return nil, nil, graph, 0, err
	}
	defer finishRead()
	endCompared, err := s.beginComparedRead()
	if err != nil {
		return nil, nil, graph, 0, err
	}
	defer func() {
		if refused := endCompared(); err == nil && refused != nil {
			err = refused
		}
	}()
	matches := !own.SkipMatches && !identity
	if matches {
		if ctx, err = scope.withNodeBM25(ctx); err != nil { // the weights of the words
			return nil, nil, graph, 0, err
		}
		checkRows := s.watchVectorRows()
		defer func() {
			if damaged := checkRows(); err == nil && damaged != nil {
				err = damaged
			}
		}()
	}
	ctx, visible, release := storage.BeginQueryResultProjectionContext(withMemory(ctx, r.candidates), s.searchReadEngine(ctx))
	defer release()
	now := currentHits{graph: graphStateOf(s.engine)}
	if len(ids) > 0 {
		if now, err = s.hitsNow(ctx, &own, r.graph, ids, nil); err != nil {
			return nil, nil, graph, 0, err
		}
	}
	if len(unread) < len(hits) {
		now.graph = now.graph.and(r.graph)
	}
	if own.hitNodeRead() == HitNodeWhole && now.nodes != nil {
		r.candidates.keep(ids, now.nodes) // a reranker may ask for them next
	}
	projection := newResultPropertyProjection(own.IncludeProperties, own.ExcludeProperties)
	nodes := make([]*storage.Node, len(hits))
	next := 0
	for _, index := range unread {
		hit := &hits[index]
		if hit.isRelationship() {
			// It was read when it was judged, and is returned with that image and its
			// matches. Whether it is a hit still is asked again.
			var edge *storage.Edge
			if edge, _, err = s.admittedRelationship(ctx, &own, storage.EdgeID(hit.ID)); err != nil {
				return nil, nil, graph, 0, err
			}
			still[index] = edge != nil
			continue
		}
		position := next
		next++
		if now.nodes == nil {
			still[index] = now.present[position]
			continue
		}
		node := visible.Node(now.nodes[position])
		if node == nil {
			continue
		}
		read := searchResultFromNode(hit.ID, node, projection)
		read.Score, read.Similarity, read.RRFScore, read.VectorRank, read.BM25Rank = hit.Score, hit.Similarity, hit.RRFScore, hit.VectorRank, hit.BM25Rank
		hits[index], nodes[index], still[index] = read, node, true
	}
	if matches {
		if err := r.matchFused(ctx, visible, start, hits, nodes, &own); err != nil {
			return nil, nil, graph, 0, err
		}
	}
	if scope != nil {
		err = scope.check(ctx)
	}
	return hits, still, now.graph, now.gone, err
}

// matchFused is matchResults for each question of the fusion.
func (r *ranking) matchFused(ctx context.Context, visible storage.QueryResultProjection, start int, hits []SearchResult, nodes []*storage.Node, opts *SearchOptions) error {
	groups := make(map[*hitMatchQuery][]int)
	var order []*hitMatchQuery
	for index := range hits {
		if nodes[index] == nil {
			continue
		}
		question := r.questions[start+index]
		if groups[question] == nil {
			order = append(order, question)
		}
		groups[question] = append(groups[question], index)
	}
	for _, question := range order {
		group := groups[question]
		results, read := make([]SearchResult, len(group)), make([]*storage.Node, len(group))
		for position, index := range group {
			results[position], read[position] = hits[index], nodes[index]
		}
		if err := r.service.matchResults(ctx, visible, results, read, *question, opts); err != nil {
			return err
		}
		for position, index := range group {
			hits[index] = results[position]
		}
	}
	return nil
}

// currentHits is what hitsNow has read.
type currentHits struct {
	// nodes are the images the hits are returned with, nil for one that is no hit any
	// more. When only their presence was asked for, nodes is nil and present says so.
	nodes   []*storage.Node
	present []bool
	// excluded are those that are there and that the filter does not admit now. It is nil
	// when the filter was not asked again.
	excluded []bool
	// graph is the state of the graph in which they are hits, and gone how many of the
	// others the next ranking would not name.
	graph graphState
	gone  int
}

// hitsNow reads the hits ids as far as opts ask, and decides which of them are hits still.
// judged is the state of the graph in which the filter admitted them; slots are their slots
// in the word index, when it found them.
//
// While that state lasts, a hit only has to be there, and what the search has read of it
// already is not read again. After a write the filter judges the very image that the hit is
// returned with.
func (s *Service) hitsNow(ctx context.Context, opts *SearchOptions, judged graphState, ids []storage.NodeID, slots []uint32) (now currentHits, err error) {
	if judged.unchanged(s.engine) {
		if now, err = s.readHits(ctx, opts, ids, slots); err != nil {
			return now, err
		}
		if !opts.filtersCandidates() || judged.unchanged(s.engine) {
			now.graph = judged
			return now, nil
		}
		// Written to while they were read: they need not be what the filter has seen.
	}
	graph := graphStateOf(s.engine)
	ctx = withMemory(ctx, &candidateMemory{}) // what is known of them may be of another state
	if opts.filtersCandidates() {
		now, err = s.judgeHits(ctx, opts, ids)
	} else {
		now, err = s.readHits(ctx, opts, ids, slots)
	}
	now.graph = graph
	return now, err
}

// readHits reads the hits ids as far as opts ask.
func (s *Service) readHits(ctx context.Context, opts *SearchOptions, ids []storage.NodeID, slots []uint32) (now currentHits, err error) {
	gone := &candidatesOf(ctx).gone
	before := gone.Load()
	seenOrphans := make(map[string]bool)
	if opts.hitsUnread || opts.hitNodeRead() == HitNodeIdentity {
		now.present, err = s.presentHits(ctx, ids, slots, seenOrphans)
	}
	if err == nil && now.present == nil {
		now.nodes, err = s.hitNodes(ctx, ids, opts.hitNodeRead(), opts.HitProperties, seenOrphans)
	}
	now.gone = int(gone.Load() - before)
	return now, err
}

// judgeHits reads the hits ids and lets the filter of opts judge each as it is read.
func (s *Service) judgeHits(ctx context.Context, opts *SearchOptions, ids []storage.NodeID) (now currentHits, err error) {
	identity := opts.hitsUnread || opts.hitNodeRead() == HitNodeIdentity
	narrow := !identity && opts.hitNodeRead() == HitNodeProperties
	read, properties := HitNodeWhole, []string(nil)
	if opts.Where == nil && (identity || narrow) {
		read, properties = HitNodeProperties, opts.filteredProperties(true)
		if narrow {
			properties = append(properties, opts.HitProperties...)
		}
	}
	nodes, err := s.readNodes(ctx, ids, read, properties)
	if err != nil {
		return now, err
	}
	types := wantedTypesLower(opts.Types)
	gone := &candidatesOf(ctx).gone
	seenOrphans := make(map[string]bool)
	now.excluded = make([]bool, len(ids))
	if identity {
		now.present = make([]bool, len(ids))
	}
	excluded := 0
	for index, node := range nodes {
		if err := hitCancellation(ctx, index); err != nil {
			return now, err
		}
		if node == nil {
			if err := ctx.Err(); err != nil {
				return now, err
			}
			_ = s.handleOrphanedEmbedding(ctx, string(ids[index]), storage.ErrNotFound, seenOrphans)
			continue
		}
		admitted, err := opts.admitsCandidate(ctx, node, types)
		if err != nil {
			return now, err
		}
		switch {
		case !admitted:
			nodes[index], now.excluded[index] = nil, true
			excluded++
		case identity:
			now.present[index] = true
		case narrow:
			nodes[index] = selectedNodeCopy(node, append([]string{}, opts.HitProperties...))
		}
	}
	if !identity {
		now.nodes = nodes
	}
	now.gone = excluded + int(gone.Load())
	return now, ctx.Err()
}

// stillAnswers is the answer cached for query and embedding when all its hits are hits still,
// and nil when the search has to be asked again. After a write it has the hits as they are now.
func (s *Service) stillAnswers(ctx context.Context, opts *SearchOptions, query string, embedding []float32, cached *SearchResponse) (*SearchResponse, error) {
	if len(cached.Results) == 0 || cached.origin.graph.unchanged(s.engine) {
		return cached, nil
	}
	ids := make([]storage.NodeID, len(cached.Results))
	for index := range cached.Results {
		ids[index] = cached.Results[index].NodeID
	}
	question := hitMatchQuery{text: query, embedding: embedding, hybrid: cached.byWords && cached.byVector}
	if !cached.byWords {
		question.text = ""
	}
	if !cached.byVector {
		question.embedding = nil
	}
	ranked := s.newRanking(ctx, opts, ids, question, func(index int, result *SearchResult) {
		known := &cached.Results[index]
		result.Score, result.Similarity, result.RRFScore, result.VectorRank, result.BM25Rank = known.Score, known.Similarity, known.RRFScore, known.VectorRank, known.BM25Rank
	})
	ranked.graph = cached.origin.graph
	results, graph, _, err := s.rankedResults(ctx, opts, ranked, 0, len(ids))
	if err != nil || len(results) < len(ids) {
		return nil, err
	}
	answer := *cached
	answer.Results, answer.origin = results, resultOrigin{service: s, graph: graph}
	return &answer, nil
}
