package storage

import (
	"context"
	"slices"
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
	return opts.PropertyFilter != nil || opts.LabelPropertyFilter != nil || len(opts.PropertyStringEquals) > 0
}

// keepsResidentNode applies the same property selection as the scan decoder.
// Equality guards inspect their required fields independently; the callback
// receives the requested projection, or its filter-only selection when present.
func (opts StreamNodesOptions) keepsResidentNode(node *Node) bool {
	for name, required := range opts.PropertyStringEquals {
		if value, stored := node.Properties[name]; stored {
			if text, isString := value.(string); !isString || text != required {
				opts.observeResidentRejection(node)
				return false
			}
		}
	}
	if opts.PropertyFilter == nil && opts.LabelPropertyFilter == nil {
		return true
	}
	selection := opts.Projection
	if len(opts.PropertyFilterProjection) > 0 {
		selection = opts.PropertyFilterProjection
	}
	properties := (QueryResultProjection{}).NodeProperties(node, selection)
	if opts.LabelPropertyFilter != nil && !opts.LabelPropertyFilter(node, properties) {
		return false
	}
	if opts.PropertyFilter != nil && !opts.PropertyFilter(properties) {
		opts.observeResidentRejection(node)
		return false
	}
	return true
}

func (opts StreamNodesOptions) observeResidentRejection(node *Node) {
	if observe := opts.ObservePredicateRejection; observe != nil {
		observe(node.Labels)
	}
}

func (opts StreamNodesOptions) copyResidentNode(node *Node) *Node {
	return projectCachedNodeForRead(node, opts.Projection, opts.StripEmbeddings)
}

// copyNodeForStrippedRead keeps the number of inline chunks when a
// whole query row or a projection naming has_embedding drops the vectors
// (EmbedMetaWithoutVectors). Only the detached result may gain metadata, never
// the stored body or its cached image.
func copyNodeForStrippedRead(node *Node, properties []string) *Node {
	result := copyNodeWithoutEmbeddings(node)
	if node != nil && len(node.ChunkEmbeddings) > 0 && (properties == nil || slices.Contains(properties, hasEmbeddingProperty)) {
		result.ChunkEmbeddings = node.ChunkEmbeddings
		result.EmbedMeta = EmbedMetaWithoutVectors(result)
		result.ChunkEmbeddings = nil
	}
	return result
}

func projectCachedNodeForRead(node *Node, properties []string, stripEmbeddings bool) *Node {
	if node == nil {
		return nil
	}
	if properties == nil {
		if stripEmbeddings {
			return copyNodeForStrippedRead(node, nil)
		}
		return copyNode(node)
	}
	// Copy only returned fields, once. Labels and embedding metadata remain
	// part of a stripped result; vector payloads and omitted properties do not.
	source := *node
	source.Properties = nil
	var projected *Node
	if stripEmbeddings {
		projected = copyNodeForStrippedRead(&source, properties)
	} else {
		projected = copyNode(&source)
	}

	selected := make(map[string]any, len(properties))
	for _, property := range properties {
		if value, ok := node.Properties[property]; ok {
			selected[property], _ = ownRetainedValue(value)
		}
	}
	projected.takeSelection(selected, node)
	return projected
}
