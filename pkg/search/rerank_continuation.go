package search

import (
	"context"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// stage2RerankCandidates builds the reranker's input: the first count results, in fused order.
func (s *Service) stage2RerankCandidates(ctx context.Context, query string, results []rrfResult, count int, opts *SearchOptions, seenOrphans map[string]bool) ([]RerankCandidate, error) {
	maxDocumentChars := effectiveRerankMaxChars(opts)
	candidates := make([]RerankCandidate, 0, count)
	for _, result := range results[:count] {
		candidate := RerankCandidate{ID: result.ID, Score: result.RRFScore}
		node, err := s.readHitNode(ctx, storage.NodeID(result.ID))
		if err != nil {
			return nil, err
		}
		if node == nil {
			_ = s.handleOrphanedEmbedding(ctx, result.ID, storage.ErrNotFound, seenOrphans)
			candidates = append(candidates, candidate)
			continue
		}
		if candidate.Content, err = s.rerankCandidateContent(ctx, node, result, query, maxDocumentChars); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, nil
}

// rerankWindows reranks the new hits of a continued search's step, in fused order, in windows
// of TopK, and hands each window's outcome to decide. The hits are the step's fused order -
// the chunked owner's outer RRF of every chunk's list, or a one-chunk query's own fused
// list. Every admitted chunk scores the same candidates before the window is decided.
//
// A window reports its complete eligible population (resultLimit 0) and the page applies
// Limit. maxResults, rankedLimit and MaxCandidateLimit decide admission and completion in
// continuationExecution.
func (s *Service) rerankWindows(ctx context.Context, query string, providerChunks []string, hits []SearchResult, opts *SearchOptions, bound *rerankBinding, decide func(window []SearchResult, outcome rerankOutcome)) error {
	// Repeated text has the same provider input and maximum score. Collapse
	// it once per step, without mutating the cached split used for fusion.
	if len(providerChunks) > 1 {
		seen := make(map[string]struct{}, len(providerChunks))
		distinct := make([]string, 0, len(providerChunks))
		for _, chunk := range providerChunks {
			if _, exists := seen[chunk]; !exists {
				seen[chunk] = struct{}{}
				distinct = append(distinct, chunk)
			}
		}
		providerChunks = distinct
	}
	maxChars := effectiveRerankMaxChars(opts)
	seenOrphans := make(map[string]bool)
	for window := range slices.Chunk(hits, effectiveRerankTopK(opts)) {
		candidates := make([]RerankCandidate, len(window))
		for index := range window {
			if err := ctx.Err(); err != nil {
				return err
			}
			hit := &window[index]
			candidates[index] = RerankCandidate{ID: searchResultID(*hit), Score: hit.Score}
			var err error
			if opts.Graph {
				// Preserve the mixed node/relationship text selection used by
				// non-cursor graph reranking, including relationship properties.
				candidates[index].Content, err = s.graphRerankContent(ctx, hit, query, maxChars)
			} else {
				candidates[index].Content, err = s.continuationRerankContent(ctx, hit, query, maxChars, seenOrphans)
			}
			if err != nil {
				return err
			}
		}
		outcome, err := s.runRerank(ctx, bound, query, candidates, rerankRunOptions{
			providerChunks: providerChunks,
			minScore:       opts.RerankMinScore,
		})
		if err != nil {
			return err
		}
		decide(window, outcome)
	}
	return ctx.Err()
}

// continuationRerankContent is the text a continuation window's reranker sees
// for one fused row. The row's node is the one its search already hydrated, so
// a delivered document isn't read and hydrated again just to build provider
// input; only a row without one (a projection that leaves properties out, or a
// caller provider that returns bare hits) is read from storage. A row whose
// node is gone has no text, and the window keeps it in fused order.
func (s *Service) continuationRerankContent(ctx context.Context, result *SearchResult, query string, maxChars int, seenOrphans map[string]bool) (string, error) {
	id := result.NodeID
	if id == "" {
		id = storage.NodeID(searchResultID(*result))
	}
	node := result.sourceNode
	if node == nil || len(node.Properties) == 0 {
		read, err := s.readHitNode(ctx, id)
		if err != nil {
			return "", err
		}
		if read == nil {
			_ = s.handleOrphanedEmbedding(ctx, string(id), storage.ErrNotFound, seenOrphans)
			return "", nil
		}
		node = read
	}
	return s.nodeRerankContent(ctx, result, node, id, query, maxChars)
}
