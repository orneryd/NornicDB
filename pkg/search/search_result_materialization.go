package search

import (
	"context"
	"slices"
	"unsafe"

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

// ScoredPage is how many of count hits a caller can use that takes the first limit
// of them by score: all, when the scores are not in that order.
func ScoredPage(limit, count int, score func(index int) float64) int {
	if limit >= count {
		return count
	}
	for index := 1; index < count; index++ {
		if score(index) > score(index-1) {
			return count
		}
	}
	return limit
}

// presentHits reports which of the hits ids still exist and are visible. A hit
// that is not is handled as an orphaned embedding, as hitNodes does. It returns
// nil when the engine cannot select, and the caller then reads whole nodes.
func (s *Service) presentHits(ctx context.Context, ids []storage.NodeID, slots []uint32, seenOrphans map[string]bool) ([]bool, error) {
	// Those the filter has read are there.
	if candidates := candidatesOf(ctx); candidates.used() && !slices.ContainsFunc(ids, func(id storage.NodeID) bool { return candidates.admitted(id) == nil }) {
		return slices.Repeat([]bool{true}, len(ids)), ctx.Err()
	}
	selection := storage.NodeSelection{IDs: ids}
	if s.indexedScope(ctx) == nil {
		selection = s.presenceSelection(ids, slots)
	}
	present, answered, err := hitsPresent(ctx, s.searchReadEngine(ctx), selection)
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
// with only properties. What the search has read whole already is not read again. A
// missing node is nil, and handled as an orphan; a failed read invalidates the
// entire ranking.
func (s *Service) hitNodes(ctx context.Context, ids []storage.NodeID, read HitNodeRead, properties []string, seenOrphans map[string]bool) ([]*storage.Node, error) {
	if read == HitNodeIdentity {
		read = HitNodeWhole // an engine that cannot tell whether a node exists without reading it
	}
	// Without a candidate read before, missing is ids, and what is read is the answer.
	var nodes []*storage.Node
	var positions []int
	missing := ids
	if candidates := candidatesOf(ctx); candidates.used() {
		nodes, positions, missing = make([]*storage.Node, len(ids)), make([]int, 0, len(ids)), make([]storage.NodeID, 0, len(ids))
		selected := append([]string{}, properties...)
		for index, id := range ids {
			if decision := candidates.admitted(id); decision == nil || decision.node == nil {
				positions, missing = append(positions, index), append(missing, id)
			} else if nodes[index] = decision.node; read == HitNodeProperties {
				nodes[index] = selectedNodeCopy(decision.node, selected)
			}
		}
		if len(missing) == 0 {
			return nodes, ctx.Err()
		}
	}
	stored, err := s.readNodes(ctx, missing, read, properties)
	if err != nil {
		return nil, err
	}
	for index, id := range missing {
		if nodes != nil {
			nodes[positions[index]] = stored[index]
		}
		if stored[index] == nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			_ = s.handleOrphanedEmbedding(ctx, string(id), storage.ErrNotFound, seenOrphans)
		}
	}
	if nodes == nil {
		nodes = stored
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
