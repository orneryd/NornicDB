package cypher

import (
	"context"
	"errors"
	"strings"

	"github.com/orneryd/nornicdb/internal/ctxsort"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// orderedNodeStream is one admitted ascending ordered read of a node
// pattern's property index whose nodes are visited as its consumer asks for
// them. Unlike the ordered window it carries no limit: the consumer decides
// how much of the order it needs, so a page over per-row lookups refills from
// later index groups instead of cutting its driver before the join.
type orderedNodeStream struct {
	pattern nodePatternInfo
	read    orderedIndexRead
}

// planOrderedNodeStream admits the ordered property-index stream of
// nodePattern sorted by orderExpr (one direct property of its variable).
// ok is false when no ordered stream applies, when a temporal viewport hides
// nodes the read would not check, or when the index population cannot be
// value-ordered; the caller then keeps the scan's own order.
func (e *StorageExecutor) planOrderedNodeStream(ctx context.Context, nodePattern nodePatternInfo, orderExpr string) (*orderedNodeStream, bool) {
	if e.fineGrainedGraph != nil || len(nodePattern.labels) == 0 {
		return nil, false
	}
	if _, viewport := TemporalViewportFromContext(ctx); viewport {
		return nil, false
	}
	// An explicit transaction's ordered read requires its index snapshot to
	// still be current, as the ordered window requires.
	if wrapper, transactional := e.storage.(*transactionStorageWrapper); transactional && wrapper.owner != nil {
		current, err := wrapper.tx.CurrentNodeIndexMatchesSnapshot(ctx)
		if err != nil || !current {
			return nil, false
		}
	}
	read, ok, err := e.admitOrderedIndexRead(ctx, nodePattern, "", orderExpr, indexOrderGeneral, false)
	if err != nil || !ok {
		return nil, false
	}
	// A descending read would start at the highest non-null key, but nodes
	// whose sort property is null sort first descending and are not in the
	// property index.
	if read.specs[0].descending {
		return nil, false
	}
	schema := orderedPropertyIndexSchema(e.storage)
	if schema == nil {
		return nil, false
	}
	// Certify that the index population is value-ordered before the page
	// trusts the stream: list and map keys make the ordered read unavailable,
	// and the rows must then keep the scan's order instead.
	if _, err := schema.PropertyIndexTopK(ctx, read.label, read.indexProperty, 1, false); err != nil {
		return nil, false
	}
	return &orderedNodeStream{pattern: nodePattern, read: read}, true
}

// visitOrderedNodeStream visits the nodes an ordered stream returns, in the
// stream's order: the property index's non-null groups ascending, then the
// nodes whose sort property is null (null sorts last ascending). One group's
// nodes are ordered by the complete sort specification and then node id, as
// collectIndexedOrderWindow orders a group. visit returning
// storage.ErrIterationStopped ends the stream without error.
func (e *StorageExecutor) visitOrderedNodeStream(ctx context.Context, stream *orderedNodeStream, visit func(*storage.Node) error) error {
	read, pattern := stream.read, stream.pattern
	schema := orderedPropertyIndexSchema(e.storage)
	if schema == nil {
		return e.visitOrderedNodeStreamByScan(ctx, stream, visit)
	}
	compareGroup := func(a, b *storage.Node) int {
		if cmp := e.compareNodeOrderSpecs(a, b, read.specs); cmp != 0 {
			return cmp
		}
		return strings.Compare(string(a.ID), string(b.ID))
	}
	hideSystemNodes := shouldHideSystemNodes(e.getStorage(ctx))
	stopped := false
	var visitErr error
	found, err := schema.VisitPropertyIndexGroupsInRange(ctx, read.label, read.indexProperty, false, read.bounds, func(ids []storage.NodeID) bool {
		group := make([]*storage.Node, 0, len(ids))
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				visitErr = err
				return false
			}
			node, err := e.getQueryNode(ctx, e.storage, id)
			if err != nil {
				visitErr = err
				return false
			}
			if node == nil || hideSystemNodes && isSystemNode(node) {
				continue
			}
			if !e.pipelineNodeMatchesPattern(ctx, node, pattern) {
				continue
			}
			group = append(group, node)
		}
		if len(group) > 1 {
			if err := ctxsort.Sort(ctx, group, compareGroup, false); err != nil {
				visitErr = err
				return false
			}
		}
		for _, node := range group {
			if err := visit(node); err != nil {
				if errors.Is(err, storage.ErrIterationStopped) {
					stopped = true
				} else {
					visitErr = err
				}
				return false
			}
		}
		return true
	})
	if stopped {
		return nil
	}
	if errors.Is(err, storage.ErrPropertyIndexValueOrderUnavailable) || err == nil && !found {
		// No row was visited: the snapshot refused before any callback. Order
		// the scan instead so the page may keep trusting the stream.
		return e.visitOrderedNodeStreamByScan(ctx, stream, visit)
	}
	if err != nil {
		return err
	}
	if visitErr != nil {
		return visitErr
	}
	return e.visitOrderedNodeStreamNullTail(ctx, stream, visit)
}

// visitOrderedNodeStreamNullTail visits the nodes whose sort property is null
// after the index's non-null groups: the property index omits null keys and
// null sorts last ascending.
func (e *StorageExecutor) visitOrderedNodeStreamNullTail(ctx context.Context, stream *orderedNodeStream, visit func(*storage.Node) error) error {
	read, pattern := stream.read, stream.pattern
	property := read.specs[0].propName
	err := e.visitNodesWithStreamingProjection(ctx, pattern.labels, pattern.properties, pattern.variable, "", rowBound{}, nil, func(node *storage.Node) error {
		if value, present := node.Properties[property]; present && value != nil {
			return nil
		}
		if !e.pipelineNodeMatchesPattern(ctx, node, pattern) {
			return nil
		}
		return visit(node)
	}, false)
	if errors.Is(err, storage.ErrIterationStopped) {
		return nil
	}
	return err
}

// visitOrderedNodeStreamByScan orders the pattern's label scan when the
// ordered index read cannot run. The rows still arrive in the page's order,
// at a complete scan's and sort's cost, so a page that admitted the ordered
// stream keeps a correct order.
func (e *StorageExecutor) visitOrderedNodeStreamByScan(ctx context.Context, stream *orderedNodeStream, visit func(*storage.Node) error) error {
	read, pattern := stream.read, stream.pattern
	var nodes []*storage.Node
	err := e.visitNodesWithStreamingProjection(ctx, pattern.labels, pattern.properties, pattern.variable, "", rowBound{}, nil, func(node *storage.Node) error {
		if !e.pipelineNodeMatchesPattern(ctx, node, pattern) {
			return nil
		}
		nodes = append(nodes, node)
		return nil
	}, false)
	if err != nil {
		return err
	}
	if len(nodes) > 1 {
		if err := ctxsort.Sort(ctx, nodes, func(a, b *storage.Node) int {
			if cmp := e.compareNodeOrderSpecs(a, b, read.specs); cmp != 0 {
				return cmp
			}
			return strings.Compare(string(a.ID), string(b.ID))
		}, false); err != nil {
			return err
		}
	}
	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(node); err != nil {
			if errors.Is(err, storage.ErrIterationStopped) {
				return nil
			}
			return err
		}
	}
	return nil
}
