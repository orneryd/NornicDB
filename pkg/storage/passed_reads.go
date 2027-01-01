package storage

import (
	"context"
	"time"
)

// PassedReads is a store that a wrapper holds, with the further reads that callers ask
// of it by name (a type assertion). A wrapper that changes nothing of what a read
// returns embeds PassedReads instead of Engine: an embedded Engine has only the methods
// of that interface, and a caller that does not find an ability takes a slower way or
// gives another answer, without an error.
//
//	type countingEngine struct {
//		storage.PassedReads // reads as the store beneath, writes are counted below
//	}
//
// It has no write of data and no upkeep of a whole store. A new ability that such a wrapper has to
// pass on belongs here; TestStoreAbilitiesArePassedOnOrRefused (testing/storeabilities) finds
// one that is asked for and neither passed on nor refused with a reason.
//
// Each method does the duty of the way that a caller takes without it: the same nodes are
// hidden and the same database is read. What is asked about the versions of a node in time
// (TemporalCurrentNodeEngine, TemporalLookupEngine) would change answers, so it is not here:
// passed_on.go says how.
//
// Where the store beneath lacks an ability, the method answers as the caller would without it.
type PassedReads struct{ Engine }

var (
	_ QueryNodeReader                      = PassedReads{}
	_ NodeWithoutEmbeddingsReader          = PassedReads{}
	_ BatchNodeWithoutEmbeddingsReader     = PassedReads{}
	_ BatchNodeWithoutEmbeddingsCapability = PassedReads{}
	_ NodeEmbeddingMetaReader              = PassedReads{}
	_ ProjectedNodeReader                  = PassedReads{}
	_ ProjectedLabelNodeReader             = PassedReads{}
	_ NodeSelectionReader                  = PassedReads{}
	_ MVCCLatestEffectiveEngine            = PassedReads{}
)

// GetQueryNode reads a node as a query row holds it, else the full node.
func (p PassedReads) GetQueryNode(ctx context.Context, id NodeID) (*Node, error) {
	if reader, ok := p.Engine.(QueryNodeReader); ok {
		return reader.GetQueryNode(ctx, id)
	}
	return p.Engine.GetNode(ctx, id)
}

// GetNodeWithoutEmbeddings reads a node without its vectors, else drops them from the full
// node.
func (p PassedReads) GetNodeWithoutEmbeddings(ctx context.Context, id NodeID) (*Node, error) {
	if reader, ok := p.Engine.(NodeWithoutEmbeddingsReader); ok {
		return reader.GetNodeWithoutEmbeddings(ctx, id)
	}
	node, err := p.Engine.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	return copyNodeForStrippedRead(node, nil), nil
}

// BatchGetNodesWithoutEmbeddings does so for many nodes, or returns ErrNotImplemented.
func (p PassedReads) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error) {
	reader, ok := p.Engine.(BatchNodeWithoutEmbeddingsReader)
	if !ok {
		return nil, ErrNotImplemented
	}
	return reader.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

// BatchGetNodesWithoutEmbeddingsSupported reports what the store beneath can do, not that
// this method exists.
func (p PassedReads) BatchGetNodesWithoutEmbeddingsSupported() bool {
	return batchNodeWithoutEmbeddingsSupported(p.Engine)
}

// GetNodeEmbeddingMeta reads the metadata of a node's embedding without its vectors, of a node
// that a read may see: GetNodeEmbeddingMeta of the store gives that of a hidden one, too.
func (p PassedReads) GetNodeEmbeddingMeta(ctx context.Context, id NodeID) (map[string]any, error) {
	node, err := p.GetQueryNode(ctx, id)
	if err != nil {
		return nil, err
	}
	return EmbedMetaWithoutVectors(node), nil
}

// GetNodeProjected reads a node with the named properties only.
func (p PassedReads) GetNodeProjected(ctx context.Context, id NodeID, properties []string) (*Node, error) {
	return GetNodeProjectedThrough(ctx, p.Engine, id, properties)
}

// ReadNodeSelection reads many known nodes at once, or returns ErrNotImplemented.
func (p PassedReads) ReadNodeSelection(ctx context.Context, selection NodeSelection, visit func(position int, node *Node) error) error {
	return ReadNodeSelectionThrough(ctx, p.Engine, selection, visit)
}

// StreamNodesByLabelProjected streams a label from its index, or returns
// ErrNotImplemented. Without it a MATCH of one label scans the whole database (#561).
func (p PassedReads) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*Node) error) error {
	if reader, ok := p.Engine.(ProjectedLabelNodeReader); ok {
		return reader.StreamNodesByLabelProjected(ctx, label, properties, visit)
	}
	return ErrNotImplemented
}

// GetNodeLatestEffective returns the last version of a node that was in effect, else the
// node.
func (p PassedReads) GetNodeLatestEffective(ctx context.Context, id NodeID) (*Node, error) {
	if reader, ok := p.Engine.(MVCCLatestEffectiveEngine); ok {
		return reader.GetNodeLatestEffective(ctx, id)
	}
	return p.Engine.GetNode(ctx, id)
}

// GetEdgeLatestEffective does so for a relationship.
func (p PassedReads) GetEdgeLatestEffective(ctx context.Context, id EdgeID) (*Edge, error) {
	if reader, ok := p.Engine.(MVCCLatestEffectiveEngine); ok {
		return reader.GetEdgeLatestEffective(ctx, id)
	}
	return p.Engine.GetEdge(ctx, id)
}

// LastWriteTime is the time of the last write, zero when the store does not know it.
func (p PassedReads) LastWriteTime() time.Time {
	if clock, ok := p.Engine.(interface{ LastWriteTime() time.Time }); ok {
		return clock.LastWriteTime()
	}
	return time.Time{}
}

// RecordMaterializedAccess counts that a result has returned an entity, which the ON ACCESS
// rules of a promotion policy read. A store without such rules counts nothing.
func (p PassedReads) RecordMaterializedAccess(entityID string) {
	if recorder, ok := p.Engine.(interface{ RecordMaterializedAccess(string) }); ok {
		recorder.RecordMaterializedAccess(entityID)
	}
}
