package search

import (
	"context"
	"unsafe"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// HitNodeRead is how much of each hit's node the caller of a search uses.
type HitNodeRead uint8

const (
	// HitNodeWhole fills every field SearchResult describes.
	HitNodeWhole HitNodeRead = iota
	// HitNodeProperties reads identity, labels, timestamps and the properties
	// SearchOptions.HitProperties names, and leaves the others out.
	HitNodeProperties
	// HitNodeIdentity leaves a result its IDs, scores and ranks. Storage still
	// decides whether each hit exists and is visible.
	HitNodeIdentity
)

// hitNodeRead is what the search reads of each hit's node. Matches are places
// in the hit's text, so finding them needs the whole node.
func (opts *SearchOptions) hitNodeRead() HitNodeRead {
	if !opts.SkipMatches {
		return HitNodeWhole
	}
	return opts.HitNodes
}

// hitCancellation is ctx's cancellation, asked at every 256th hit of a loop that
// reads, copies or builds something for each.
func hitCancellation(ctx context.Context, index int) error {
	if index&255 != 0 {
		return nil
	}
	return ctx.Err()
}

// enrichResults converts RRF results to SearchResult with full node data.
func (s *Service) enrichResults(ctx context.Context, rrfResults []rrfResult, opts *SearchOptions, seenOrphans map[string]bool, query hitMatchQuery) ([]SearchResult, error) {
	resultLimit := boundedResultLimit(len(rrfResults), opts.Limit)
	if resultLimit == 0 {
		return nil, nil
	}
	ids := make([]storage.NodeID, resultLimit)
	for index := 0; index < resultLimit; index++ {
		ids[index] = storage.NodeID(rrfResults[index].ID)
	}
	return s.hitResults(ctx, ids, nil, opts, seenOrphans, query, func(index int, result *SearchResult) {
		rrf := rrfResults[index]
		result.Score = rrf.RRFScore
		result.Similarity = rrf.OriginalScore
		result.RRFScore = rrf.RRFScore
		result.VectorRank = rrf.VectorRank
		result.BM25Rank = rrf.BM25Rank
	})
}

// hitResults is the results of the hits ids that exist and are visible, in the
// order of ids: score sets each one's scores and ranks before its matches are
// looked for. slots are the hits' slots in the word index, when it found them.
func (s *Service) hitResults(ctx context.Context, ids []storage.NodeID, slots []uint32, opts *SearchOptions, seenOrphans map[string]bool, query hitMatchQuery, score func(index int, result *SearchResult)) ([]SearchResult, error) {
	ctx, visible, release := storage.BeginQueryResultProjectionContext(ctx, s.searchReadEngine(ctx))
	defer release()
	if opts.hitNodeRead() == HitNodeIdentity {
		present, err := s.presentHits(ctx, ids, slots, seenOrphans)
		if err != nil {
			return nil, err
		}
		if present != nil {
			results := make([]SearchResult, 0, len(ids))
			for index, id := range ids {
				if err := hitCancellation(ctx, index); err != nil {
					return nil, err
				}
				if present[index] {
					results = append(results, SearchResult{ID: string(id), NodeID: id})
					score(index, &results[len(results)-1])
				}
			}
			return results, ctx.Err()
		}
	}
	nodes, err := s.hitNodes(ctx, ids, opts, seenOrphans)
	if err != nil {
		return nil, err
	}
	projection := newResultPropertyProjection(opts.IncludeProperties, opts.ExcludeProperties)
	results := make([]SearchResult, 0, len(ids))
	found := make([]*storage.Node, 0, len(ids))
	for index, node := range nodes {
		if err := hitCancellation(ctx, index); err != nil {
			return nil, err
		}
		node = visible.Node(node)
		if node == nil {
			continue
		}
		results = append(results, searchResultFromNode(string(ids[index]), node, projection))
		score(index, &results[len(results)-1])
		found = append(found, node)
	}
	if err := s.attachSearchMatches(ctx, results, found, query, opts); err != nil {
		return nil, err
	}
	if s.indexedScope(ctx) != nil || visible.Enabled() {
		for i := range results {
			results[i].Matches = visibleSearchMatches(results[i].Matches, found[i].Properties)
		}
	}
	return results, ctx.Err()
}

// enrichRankedDocuments is enrichIndexResults for one ranking of the word index,
// which names each document once.
func (s *Service) enrichRankedDocuments(ctx context.Context, ranked []indexResult, opts *SearchOptions, seenOrphans map[string]bool, query hitMatchQuery) ([]SearchResult, error) {
	resultLimit := boundedResultLimit(len(ranked), opts.Limit)
	if resultLimit == 0 {
		return nil, nil
	}
	ids, slots := make([]storage.NodeID, resultLimit), make([]uint32, resultLimit)
	for index := range ids {
		ids[index], slots[index] = storage.NodeID(ranked[index].ID), ranked[index].slot
	}
	return s.hitResults(ctx, ids, slots, opts, seenOrphans, query, func(index int, result *SearchResult) {
		result.Score = ranked[index].Score
		result.Similarity = ranked[index].Score
	})
}

// enrichIndexResults converts raw index results to SearchResult.
// Every result ID is already an owning node ID: vector results were decoded
// once at collapse, and fulltext document IDs are node IDs. Nothing here decodes.
func (s *Service) enrichIndexResults(ctx context.Context, indexResults []indexResult, opts *SearchOptions, seenOrphans map[string]bool, query hitMatchQuery) ([]SearchResult, error) {
	resultLimit := boundedResultLimit(len(indexResults), opts.Limit)
	if resultLimit == 0 {
		return nil, nil
	}
	ids := make([]storage.NodeID, 0, resultLimit)
	scores := make([]float64, 0, resultLimit)
	var seen map[string]struct{}
	for _, ir := range indexResults {
		if len(ids) >= resultLimit {
			break
		}

		nodeIDStr := ir.ID
		if seen != nil {
			if _, exists := seen[nodeIDStr]; exists {
				continue
			}
			seen[nodeIDStr] = struct{}{}
		} else {
			duplicate := false
			for _, id := range ids {
				if string(id) == nodeIDStr {
					duplicate = true
					break
				}
			}
			if duplicate {
				continue
			}
			if len(ids) >= 64 {
				seen = make(map[string]struct{}, len(ids)+1)
				for _, id := range ids {
					seen[string(id)] = struct{}{}
				}
				seen[nodeIDStr] = struct{}{}
			}
		}
		ids = append(ids, storage.NodeID(nodeIDStr))
		scores = append(scores, ir.Score)
	}
	return s.hitResults(ctx, ids, nil, opts, seenOrphans, query, func(index int, result *SearchResult) {
		result.Score = scores[index]
		result.Similarity = scores[index]
	})
}

// readHitSelection is selectHits for the nodes of the search's hits, or of the
// candidates of a filter. The profile counts the nodes storage returned, as for a
// batch of whole nodes: not those only remembered from an earlier read, and none
// of a read that failed.
func (s *Service) readHitSelection(ctx context.Context, selection storage.NodeSelection, visit func(position int, node *storage.Node)) (answered bool, err error) {
	var remembered []bool
	if recheck := selection.Recheck; recheck != nil {
		selection.Recheck = func(known []bool) {
			recheck(known)
			remembered = known
		}
	}
	read := int64(0)
	answered, err = selectHits(ctx, selection, func(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
		return storage.ReadNodeSelectionThrough(ctx, s.searchReadEngine(ctx), selection, visit)
	}, func(position int, node *storage.Node) {
		if remembered == nil || !remembered[position] {
			read++
		}
		visit(position, node)
	})
	if err != nil {
		read = 0
	}
	if answered && len(selection.IDs) > 0 {
		queryprofile.Access(ctx, queryprofile.KindNodeBatchByIDSeek, "").Add(read, 1)
	}
	return answered, err
}

// presentHits reports which of the hits ids still exist and are visible. A hit
// that is not is handled as an orphaned embedding, as hitNodes does. It returns
// nil when the engine cannot select, and the caller then reads whole nodes.
func (s *Service) presentHits(ctx context.Context, ids []storage.NodeID, slots []uint32, seenOrphans map[string]bool) ([]bool, error) {
	present := make([]bool, len(ids))
	selection := storage.NodeSelection{IDs: ids, Presence: true}
	if s.indexedScope(ctx) == nil {
		selection = s.presenceSelection(ids, slots)
	}
	answered, err := s.readHitSelection(ctx, selection, func(position int, _ *storage.Node) {
		present[position] = true
	})
	if !answered || err != nil {
		return nil, err
	}
	for index, id := range ids {
		if !present[index] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			_ = s.handleOrphanedEmbedding(ctx, string(id), storage.ErrNotFound, seenOrphans)
		}
	}
	return present, nil
}

// hitNodes reads the nodes of the hits ids, without their embeddings: whole, or
// with only the properties opts asks for. A missing node is nil, and handled as
// an orphan; a failed read invalidates the entire ranking.
func (s *Service) hitNodes(ctx context.Context, ids []storage.NodeID, opts *SearchOptions, seenOrphans map[string]bool) ([]*storage.Node, error) {
	nodes := make([]*storage.Node, len(ids))
	if opts.hitNodeRead() == HitNodeProperties {
		properties := opts.HitProperties
		if properties == nil {
			properties = []string{}
		}
		answered, err := s.readHitSelection(ctx, storage.NodeSelection{IDs: ids, Properties: properties}, func(position int, node *storage.Node) {
			nodes[position] = node
		})
		if err != nil {
			return nil, err
		}
		if answered {
			for index, id := range ids {
				if nodes[index] == nil {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					_ = s.handleOrphanedEmbedding(ctx, string(id), storage.ErrNotFound, seenOrphans)
				}
			}
			return nodes, nil
		}
	}
	if s.supportsBatchNodesWithoutEmbeddings() {
		batch, err := ReadHits(ctx, ids, s.batchGetNodesWithoutEmbeddings)
		if err != nil {
			return nil, err
		}
		for index, id := range ids {
			if nodes[index] = batch[id]; nodes[index] == nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				_ = s.handleOrphanedEmbedding(ctx, string(id), storage.ErrNotFound, seenOrphans)
			}
		}
		return nodes, nil
	}
	for index, id := range ids {
		node, err := s.readHitNode(ctx, id)
		if err != nil {
			return nil, err
		}
		if node == nil {
			_ = s.handleOrphanedEmbedding(ctx, string(id), storage.ErrNotFound, seenOrphans)
		}
		nodes[index] = node
	}
	return nodes, nil
}

// searchResultFromNode is the result of a hit on node: its identity,
// labels, projected properties, and the display fields read from them.
func searchResultFromNode(id string, node *storage.Node, projection resultPropertyProjection) SearchResult {
	result := SearchResult{
		ID:         id,
		NodeID:     node.ID,
		Labels:     node.Labels,
		Properties: projection.apply(node.Properties),
	}
	result.sourceNode = node
	if len(node.ChunkEmbeddings) > 0 || len(node.NamedEmbeddings) > 0 || len(projection.include) > 0 || len(projection.exclude) > 0 {
		// A fallback reader may return vectors; an explicit projection may leave
		// large excluded properties behind. Retain metadata without either payload.
		metadata := *node
		metadata.Properties = nil
		metadata.ChunkEmbeddings = nil
		metadata.NamedEmbeddings = nil
		result.sourceNode = &metadata
	}
	if t, ok := node.Properties["type"].(string); ok {
		result.Type = t
	}
	if title, ok := node.Properties["title"].(string); ok {
		result.Title = title
	}
	if desc, ok := node.Properties["description"].(string); ok {
		result.Description = desc
	}
	if content, ok := node.Properties["content"].(string); ok {
		result.ContentPreview = truncate(content, 200)
	} else if text, ok := node.Properties["text"].(string); ok {
		result.ContentPreview = truncate(text, 200)
	}
	return result
}

// MaterializedNode returns a detached logical node for a search hit. Preserve
// the source timestamps: later property-visibility checks must score the node
// that was read, rather than a reconstruction with a zero creation time.
// Managed vectors stay in storage; a user vector property remains a property.
// A database context supplies provenance only when the result has no source
// database, as with compact continuation results. Existing provenance wins.
func (result SearchResult) MaterializedNode(database ...string) *storage.Node {
	var node storage.Node
	if result.sourceNode != nil {
		node = *result.sourceNode
	}
	if node.RuntimeMetadata().Database == "" && len(database) > 0 {
		{
			metadata := node.RuntimeMetadata()
			metadata.Database = database[0]
			node.SetRuntimeMetadata(metadata)
		}
	}
	node.ID = result.NodeID
	if node.ID == "" {
		node.ID = storage.NodeID(result.ID)
	}
	node.Labels = result.Labels
	node.Properties = result.Properties
	node.ChunkEmbeddings = nil
	node.NamedEmbeddings = nil
	return storage.CopyNode(&node)
}

// MaterializedNodes is the MaterializedNode of every result. Nodes that only
// this response holds are handed over instead of copied.
func (r *SearchResponse) MaterializedNodes(ctx context.Context, database string) ([]*storage.Node, error) {
	nodes := make([]*storage.Node, len(r.Results))
	var identities []storage.Node
	for index := range r.Results {
		if err := hitCancellation(ctx, index); err != nil {
			return nil, err
		}
		result := &r.Results[index]
		switch {
		case result.sourceNode == nil && result.Labels == nil && result.Properties == nil:
			if identities == nil {
				identities = identityNodes(database, len(r.Results))
			}
			identities[index].ID = result.NodeID
			nodes[index] = &identities[index]
		case r.ownsNodes && result.sourceNode != nil:
			node := result.sourceNode
			node.ID, node.Labels, node.Properties = result.NodeID, result.Labels, result.Properties
			node.ChunkEmbeddings, node.NamedEmbeddings = nil, nil
			nodes[index] = node
		default:
			nodes[index] = result.MaterializedNode(database)
		}
	}
	return nodes, nil
}

// identityNodes is count nodes of database that hold no more than the ID the
// caller gives each. They share one allocation: rows are kept or dropped
// together.
func identityNodes(database string, count int) []storage.Node {
	var origin storage.Node
	origin.SetRuntimeMetadata(storage.NodeRuntimeMetadata{Database: database})
	nodes := make([]storage.Node, count)
	for index := range nodes {
		nodes[index] = origin
	}
	return nodes
}

func (result SearchResult) nodeMetadataBytes() int64 {
	if result.sourceNode == nil {
		return 0
	}
	return int64(unsafe.Sizeof(storage.Node{})) + util.EstimateValueBytes(result.sourceNode.EmbedMeta)
}
