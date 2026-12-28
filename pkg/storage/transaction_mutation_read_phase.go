package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/util"
)

// MutationReadPhase owns projected read-visible OWN state at one logical read
// occurrence. It contains no committed snapshot images: an absent OWN entry
// means INHERIT from the comparison cut, not absence from the graph.
//
// Capture once at the logical source, not once per point lookup. Close the
// phase before its metadata budget ends. Native transaction close also clears
// its phases. A phase never freezes durable-operation coalescing.
type MutationReadPhase struct {
	mu             sync.Mutex
	owner          *BadgerTransaction
	previous, next *MutationReadPhase
	namespace      string
	nodes          map[NodeID]*Node
	edges          map[EdgeID]*Edge
	deletedNodes   map[NodeID]struct{}
	deletedEdges   map[EdgeID]struct{}
	connected      map[NodeID]*Node
	bytes          int64
	release        func(int64)
}

// CaptureMutationReadPhase captures the transaction's OWN image projections.
// Nil properties request the complete property image; an empty non-nil slice
// requests headers. Embedding vectors are not part of this query projection.
// Visibility-filtered engines retain complete properties for native visibility
// policy. Every touched OWN identity keeps its header even when its labels or
// type do not match a query, so it still shadows the committed candidate.
//
// reserve must reserve the reported retained bytes before allocation; release
// returns them exactly once on Close or native transaction close. Callbacks
// run under the native mutex and must not call the transaction. For example,
// a statement-owned metadata lease can supply its grow and give operations.
func (tx *BadgerTransaction) CaptureMutationReadPhase(ctx context.Context, nodeProperties, edgeProperties []string, reserve func(int64) error, release func(int64)) (*MutationReadPhase, error) {
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, err
	}
	if tx.engine.visibilityFiltered() {
		nodeProperties, edgeProperties = nil, nil
	}
	bytes := int64(unsafe.Sizeof(MutationReadPhase{}))
	bytes += mutationPhaseMapBytes[*Node](len(tx.pendingNodes)) + mutationPhaseMapBytes[*Edge](len(tx.pendingEdges)) + mutationPhaseMapBytes[struct{}](len(tx.deletedNodes)) + mutationPhaseMapBytes[struct{}](len(tx.deletedEdges)) + mutationPhaseMapBytes[*Node](len(tx.connectedDeletes))
	for _, node := range tx.pendingNodes {
		bytes += mutationPhaseNodeBytes(node, nodeProperties)
	}
	for _, edge := range tx.pendingEdges {
		bytes += mutationPhaseEdgeBytes(edge, edgeProperties)
	}
	for _, node := range tx.connectedDeletes {
		bytes += mutationPhaseNodeBytes(node, nodeProperties)
	}
	// Tombstone IDs get private backing: later OWN recreation may otherwise
	// remove the originating map key while this older phase still needs it.
	for id := range tx.deletedNodes {
		bytes += int64(len(id))
	}
	for id := range tx.deletedEdges {
		bytes += int64(len(id))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reserve != nil {
		if err := reserve(bytes); err != nil {
			// A refused metadata lease cannot leave a client free to publish
			// earlier writes after ignoring the observation failure.
			if cleanup := tx.abortMutationReadLocked(err); cleanup != nil {
				return nil, errors.Join(err, cleanup)
			}
			return nil, err
		}
	}
	phase := &MutationReadPhase{owner: tx, namespace: tx.namespace, bytes: bytes, release: release}
	if len(tx.pendingNodes) != 0 {
		phase.nodes = make(map[NodeID]*Node, len(tx.pendingNodes))
		for id, node := range tx.pendingNodes {
			phase.nodes[id] = mutationPhaseNode(node, nodeProperties)
		}
	}
	if len(tx.pendingEdges) != 0 {
		phase.edges = make(map[EdgeID]*Edge, len(tx.pendingEdges))
		for id, edge := range tx.pendingEdges {
			phase.edges[id] = mutationPhaseEdge(edge, edgeProperties)
		}
	}
	if len(tx.deletedNodes) != 0 {
		phase.deletedNodes = make(map[NodeID]struct{}, len(tx.deletedNodes))
		for id := range tx.deletedNodes {
			phase.deletedNodes[NodeID(strings.Clone(string(id)))] = struct{}{}
		}
	}
	if len(tx.deletedEdges) != 0 {
		phase.deletedEdges = make(map[EdgeID]struct{}, len(tx.deletedEdges))
		for id := range tx.deletedEdges {
			phase.deletedEdges[EdgeID(strings.Clone(string(id)))] = struct{}{}
		}
	}
	if len(tx.connectedDeletes) != 0 {
		phase.connected = make(map[NodeID]*Node, len(tx.connectedDeletes))
		for id, node := range tx.connectedDeletes {
			phase.connected[id] = mutationPhaseNode(node, nodeProperties)
		}
	}
	phase.next = tx.mutationReadPhases
	if phase.next != nil {
		phase.next.previous = phase
	}
	tx.mutationReadPhases = phase
	return phase, nil
}

// Close releases the phase's projected state. It is safe to call repeatedly,
// including after the originating transaction ends.
func (phase *MutationReadPhase) Close() {
	if phase == nil {
		return
	}
	phase.mu.Lock()
	owner := phase.owner
	phase.mu.Unlock()
	if owner == nil {
		return
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	phase.mu.Lock()
	defer phase.mu.Unlock()
	if phase.owner != owner {
		return
	}
	if phase.previous == nil {
		owner.mutationReadPhases = phase.next
	} else {
		phase.previous.next = phase.next
	}
	if phase.next != nil {
		phase.next.previous = phase.previous
	}
	phase.releaseLocked()
}

func (phase *MutationReadPhase) releaseLocked() {
	phase.owner = nil
	phase.previous, phase.next = nil, nil
	phase.nodes, phase.edges, phase.connected = nil, nil, nil
	phase.deletedNodes, phase.deletedEdges = nil, nil
	phase.namespace = ""
	if phase.release != nil {
		phase.release(phase.bytes)
	}
	phase.release, phase.bytes = nil, 0
}

func (tx *BadgerTransaction) closeMutationReadPhasesLocked() {
	for phase := tx.mutationReadPhases; phase != nil; {
		next := phase.next
		phase.mu.Lock()
		phase.releaseLocked()
		phase.mu.Unlock()
		phase = next
	}
	tx.mutationReadPhases = nil
}

// mutationPhaseMapBytes reserves shallow map backing using the actual value
// representation. String payloads are accounted by their owning image, or by
// the separately cloned tombstone key; they are not allocated by map assignment.
func mutationPhaseMapBytes[V any](entries int) int64 {
	if entries == 0 {
		return 0
	}
	var value V
	return 48 + int64(entries)*(int64(unsafe.Sizeof(NodeID("")))+int64(unsafe.Sizeof(value))+16) // header, key/value slots, bucket share
}

func mutationPhasePropertiesBytes(properties map[string]any, selected []string) int64 {
	if selected == nil {
		return 48 + estimateEntityPropertyBytes(properties, util.EstimateCacheValueBytes) + int64(len(properties))*16
	}
	bytes := int64(48 + len(selected)*48)
	for _, key := range selected {
		if value, found := properties[key]; found {
			bytes += int64(len(key)) + util.EstimateCacheValueBytes(value)
		}
	}
	return bytes
}

func mutationPhaseNodeBytes(node *Node, properties []string) int64 {
	if node == nil {
		return 0
	}
	image := *node
	image.Properties, image.ChunkEmbeddings, image.NamedEmbeddings = nil, nil, nil
	return EstimateNodeReadCacheBytes(&image) - 128 + int64(unsafe.Sizeof(Node{})) + int64(unsafe.Sizeof(nodeRuntime{})) + mutationPhasePropertiesBytes(node.Properties, properties)
}

func mutationPhaseEdgeBytes(edge *Edge, properties []string) int64 {
	if edge == nil {
		return 0
	}
	image := *edge
	image.Properties = nil
	return estimateEdgeBodyBytes(&image, util.EstimateCacheValueBytes) - 160 + int64(unsafe.Sizeof(Edge{})) + mutationPhasePropertiesBytes(edge.Properties, properties)
}

func mutationPhaseNode(node *Node, properties []string) *Node {
	if node == nil {
		return nil
	}
	image := *node
	// Keep namespace/visibility metadata, never an original query hand-out
	// or embedding mutation capability in the comparison execution.
	image.runtime = nil
	image.SetRuntimeMetadata(node.RuntimeMetadata())
	return projectCachedNodeForRead(&image, properties, true)
}

func mutationPhaseEdge(edge *Edge, properties []string) *Edge {
	if edge == nil {
		return nil
	}
	image := *edge
	image.handed = nil
	image.currentReadOrigin, image.writeOwnedReadOrigin = false, false
	if properties == nil {
		return copyEdge(&image)
	}
	image.Properties = nil
	result := copyEdge(&image)
	result.Properties = make(map[string]any, len(properties))
	for _, key := range properties {
		if value, found := edge.Properties[key]; found {
			result.Properties[key], _ = ownRetainedValue(value)
		}
	}
	return result
}
