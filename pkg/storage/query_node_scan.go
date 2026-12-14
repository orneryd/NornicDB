package storage

import (
	"context"
	"sync"
)

// A scan can re-enter the transaction while its callback runs without the
// transaction mutex. Borrow an independent visitor for each active scan;
// its bound callback is created once rather than for every options read.
type queryNodeScanVisitor struct {
	ctx      context.Context
	prefix   string
	strip    bool
	fn       func(*Node) error
	callback func(*Node) error
}

var queryNodeScanVisitors = sync.Pool{New: func() any {
	visitor := &queryNodeScanVisitor{}
	visitor.callback = visitor.visit
	return visitor
}}

func borrowQueryNodeScanVisitor(ctx context.Context, opts StreamNodesOptions, fn func(*Node) error) *queryNodeScanVisitor {
	visitor := queryNodeScanVisitors.Get().(*queryNodeScanVisitor)
	visitor.ctx, visitor.prefix, visitor.strip, visitor.fn = ctx, opts.Prefix, opts.StripEmbeddings, fn
	return visitor
}

func (visitor *queryNodeScanVisitor) visit(node *Node) error {
	if err := visitor.ctx.Err(); err != nil {
		return err
	}
	if !nodeIDInScope(node.ID, visitor.prefix) {
		return nil
	}
	if visitor.strip {
		node = copyNodeForStrippedRead(node, nil)
	}
	return visitor.fn(node)
}

func (visitor *queryNodeScanVisitor) release() {
	visitor.ctx, visitor.prefix, visitor.strip, visitor.fn = nil, "", false, nil
	queryNodeScanVisitors.Put(visitor)
}

// nodeScanOptions preserves the full, visible read used by existing private
// scan callers; options-driven query scans pass their complete contract.
func nodeScanOptions(options []StreamNodesOptions) StreamNodesOptions {
	if len(options) > 0 {
		return options[0]
	}
	return fullNodeStreamOptions("")
}

func (opts StreamNodesOptions) readVisibility() readVisibility {
	if opts.ApplyDecayFilter {
		return visibleRead
	}
	return storedRead
}

// scanDecodesFilter reports whether the scan's options carry a property filter,
// so a whole-node metadata fast path must yield to the scan decoder that
// applies it before the node is materialized.
func (opts StreamNodesOptions) scanDecodesFilter() bool {
	return opts.PropertyFilter != nil || len(opts.PropertyStringEquals) > 0
}

// keepsResidentNode applies the same property selection as the scan decoder.
// Equality guards inspect their required fields independently; the callback
// receives the requested projection, or its filter-only selection when present.
func (opts StreamNodesOptions) keepsResidentNode(node *Node) bool {
	for name, required := range opts.PropertyStringEquals {
		if value, stored := node.Properties[name]; stored {
			if text, isString := value.(string); !isString || text != required {
				return false
			}
		}
	}
	if opts.PropertyFilter == nil {
		return true
	}
	selection := opts.Projection
	if selection == nil && len(opts.PropertyFilterProjection) > 0 {
		selection = opts.PropertyFilterProjection
	}
	return opts.PropertyFilter((QueryResultProjection{}).NodeProperties(node, selection))
}

func (opts StreamNodesOptions) copyResidentNode(node *Node) *Node {
	return projectCachedNodeForRead(node, opts.Projection, opts.StripEmbeddings)
}
