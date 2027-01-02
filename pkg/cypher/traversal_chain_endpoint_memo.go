package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// traversalEndpointMemo shares only narrow, detached endpoint images within
// one fixed segment of a read-only traversal. Unchanged graph revisions make
// them reusable; transactions, temporal reads and custom policies are left
// with their authoritative read path.
type traversalEndpointMemo struct {
	store    storage.Engine
	revision uint64
	left     int64
	nodes    map[storage.NodeID]*storage.Node
}

func (e *StorageExecutor) newTraversalEndpointMemo(ctx context.Context) *traversalEndpointMemo {
	const byteLimit = 2 << 20
	if _, readOnly := statementReadsMetadata(ctx); !readOnly || e.queryPropertyDecayEnabled() {
		return nil
	}
	if viewport, _ := TemporalViewportFromContext(ctx); viewport.Enabled() {
		return nil
	}
	store := e.getStorage(ctx)
	if !storage.SupportsQueryNodeSelection(store) {
		return nil
	}
	revision, valid, err := storage.ReadGraphMutationVersion(store)
	if err != nil || !valid {
		return nil
	}
	return &traversalEndpointMemo{store: store, revision: revision, left: byteLimit, nodes: make(map[storage.NodeID]*storage.Node)}
}

func (m *traversalEndpointMemo) get(ctx context.Context, id storage.NodeID) *storage.Node {
	node := m.nodes[id]
	if node == nil || ctx.Err() != nil || !m.refresh() {
		return nil
	}
	return node
}

func (m *traversalEndpointMemo) refresh() bool {
	if m == nil || m.nodes == nil {
		return false
	}
	if current, valid, err := storage.ReadGraphMutationVersion(m.store); err != nil || !valid || current != m.revision {
		m.nodes, m.left = nil, 0
		return false
	}
	return true
}

func (m *traversalEndpointMemo) keep(id storage.NodeID, node *storage.Node) {
	if m.left <= 0 {
		return
	}
	bytes := storage.EstimateNodeReadCacheBytes(node)
	if bytes <= m.left {
		m.nodes[id] = node
		m.left -= bytes
	}
}

// All positions are fixed, so no later zero-length segment can alias an
// otherwise unused node into a binding with different property demand.
func traversalChainPropertyDemand(ctx context.Context, segments []TraversalSegment, where string, tail []pipelineClause) map[string][]string {
	patterns := make(map[string]nodePatternInfo, len(segments)+1)
	add := func(node nodePatternInfo) {
		if node.variable == "" {
			return
		}
		pattern := patterns[node.variable]
		pattern.variable = node.variable
		if len(node.properties) > 0 {
			if pattern.properties == nil {
				pattern.properties = make(map[string]interface{}, len(node.properties))
			}
			for key := range node.properties {
				pattern.properties[key] = nil
			}
		}
		patterns[node.variable] = pattern
	}
	for _, segment := range segments {
		hop := segment.Relationship
		if hop.VariableLength || hop.MinHops != 1 || hop.MaxHops != 1 {
			return nil
		}
		add(segment.FromNode)
		add(segment.ToNode)
	}
	demand := make(map[string][]string, len(patterns))
	for name, pattern := range patterns {
		demand[name] = traversalSourceProperties(ctx, pattern, where, tail, "")
	}
	return demand
}
