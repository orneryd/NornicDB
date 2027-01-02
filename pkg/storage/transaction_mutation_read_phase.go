package storage

import (
	"context"
	"errors"
	"iter"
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
	operationCount int // staged operation positions survive coalescing until close
	nodeProperties []string
	edgeProperties []string
	nodes          mutationPhaseChanges[NodeID, *Node]
	edges          mutationPhaseChanges[EdgeID, *Edge]
	deletedNodes   mutationPhaseChanges[NodeID, struct{}]
	deletedEdges   mutationPhaseChanges[EdgeID, struct{}]
	connected      mutationPhaseChanges[NodeID, *Node]
	bytes          int64
	reserve        func(int64) error
	release        func(int64)
}

type mutationPhaseOverlay struct {
	nodes        map[NodeID]*Node
	edges        map[EdgeID]*Edge
	deletedNodes map[NodeID]struct{}
	deletedEdges map[EdgeID]struct{}
	connected    map[NodeID]*Node
}

// CaptureMutationReadPhase marks the transaction's current OWN state. Only
// overwritten entries need private projections before a comparison occurs;
// entries unchanged since capture still belong to the transaction.
// Nil properties request the complete property image; an empty non-nil slice
// requests headers. Embedding vectors are not part of this query projection.
// Visibility-filtered engines retain complete properties for native visibility
// policy. Every touched OWN identity keeps its header even when its labels or
// type do not match a query, so it still shadows the committed candidate.
//
// reserve must reserve the phase header and each retained prior image before
// allocation. A failed reservation aborts the transaction. release returns
// the retained bytes exactly once on phase or transaction close. Callbacks
// run under the native mutex and must not call the transaction.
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
	for _, properties := range [][]string{nodeProperties, edgeProperties} {
		bytes += int64(len(properties)) * int64(unsafe.Sizeof(""))
		for _, name := range properties {
			bytes += int64(len(name))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reserve != nil {
		if err := reserve(bytes); err != nil {
			return nil, errors.Join(err, tx.abortMutationReadLocked(err))
		}
	}
	phase := &MutationReadPhase{owner: tx, namespace: tx.namespace, operationCount: len(tx.operations), bytes: bytes, reserve: reserve, release: release}
	phase.nodeProperties = cloneMutationPhaseProperties(nodeProperties)
	phase.edgeProperties = cloneMutationPhaseProperties(edgeProperties)
	phase.next = tx.mutationReadPhases
	if phase.next != nil {
		phase.next.previous = phase
	}
	tx.mutationReadPhases = phase
	return phase, nil
}

func cloneMutationPhaseProperties(properties []string) []string {
	if properties == nil {
		return nil
	}
	names := make([]string, len(properties))
	for i, name := range properties {
		names[i] = strings.Clone(name)
	}
	return names
}

func (phase *MutationReadPhase) grow(bytes int64) error {
	if phase.reserve != nil {
		if err := phase.reserve(bytes); err != nil {
			return err
		}
	}
	phase.bytes += bytes
	return nil
}

// Each phase records the first image before a change to an identity. An
// absent entry is significant: it masks OWN state staged after capture,
// leaving the comparison cut's committed image in place.
type mutationPhaseChange[V any] struct {
	value   V
	present bool
}

type mutationPhaseChanges[K ~string, V any] map[K]mutationPhaseChange[V]

func rememberMutationPhaseChange[K ~string, V any](phase *MutationReadPhase, changes *mutationPhaseChanges[K, V], current map[K]V, id K, properties []string, size func(V, []string) int64, project func(V, []string) V) error {
	if _, remembered := (*changes)[id]; remembered {
		return nil
	}
	value, present := current[id]
	bytes := mutationPhaseMapBytes[mutationPhaseChange[V]](1) + int64(len(id))
	if *changes != nil {
		bytes -= 48 // the map header was charged with the first change
	}
	if present {
		bytes += size(value, properties)
	}
	if err := phase.grow(bytes); err != nil {
		return err
	}
	if *changes == nil {
		*changes = make(mutationPhaseChanges[K, V])
	}
	if present {
		value = project(value, properties)
	}
	(*changes)[K(strings.Clone(string(id)))] = mutationPhaseChange[V]{value: value, present: present}
	return nil
}

func mutationPhaseTombstoneBytes(struct{}, []string) int64 { return 0 }
func mutationPhaseTombstone(struct{}, []string) struct{}   { return struct{}{} }

func (tx *BadgerTransaction) beforeMutationPhaseNodeChangeLocked(id NodeID, createPosition int, deleting, changingDeferredDelete bool) error {
	if tx.mutationReadPhases == nil {
		return nil
	}
	_, alreadyDeleted := tx.deletedNodes[id]
	tombstoneChanged := deleting || alreadyDeleted
	for phase := tx.mutationReadPhases; phase != nil; phase = phase.next {
		// A CREATE after capture supplies its own absence proof. Coalesced
		// SETs keep the same CREATE position.
		if createPosition < phase.operationCount {
			if err := rememberMutationPhaseChange(phase, &phase.nodes, tx.pendingNodes, id, phase.nodeProperties, mutationPhaseNodeBytes, mutationPhaseNode); err != nil {
				return errors.Join(err, tx.abortMutationReadLocked(err))
			}
		} else if !tombstoneChanged && !changingDeferredDelete {
			break // older phases cannot see the CREATE either
		}
		if tombstoneChanged {
			if err := rememberMutationPhaseChange(phase, &phase.deletedNodes, tx.deletedNodes, id, nil, mutationPhaseTombstoneBytes, mutationPhaseTombstone); err != nil {
				return errors.Join(err, tx.abortMutationReadLocked(err))
			}
		}
		if changingDeferredDelete {
			if err := rememberMutationPhaseChange(phase, &phase.connected, tx.connectedDeletes, id, phase.nodeProperties, mutationPhaseNodeBytes, mutationPhaseNode); err != nil {
				return errors.Join(err, tx.abortMutationReadLocked(err))
			}
		}
	}
	return nil
}

func (tx *BadgerTransaction) beforeMutationPhaseNodeDeleteLocked(id NodeID, changingDeferredDelete bool) error {
	if tx.mutationReadPhases == nil {
		return nil
	}
	createPosition := -1
	if tx.pendingNodes[id] != nil {
		createPosition = tx.pendingCreateNodeOperationIndexLocked(id)
	}
	return tx.beforeMutationPhaseNodeChangeLocked(id, createPosition, true, changingDeferredDelete)
}

func (tx *BadgerTransaction) beforeMutationPhaseEdgeChangeLocked(id EdgeID, deleting bool) error {
	if tx.mutationReadPhases == nil {
		return nil
	}
	_, alreadyDeleted := tx.deletedEdges[id]
	for phase := tx.mutationReadPhases; phase != nil; phase = phase.next {
		if err := rememberMutationPhaseChange(phase, &phase.edges, tx.pendingEdges, id, phase.edgeProperties, mutationPhaseEdgeBytes, mutationPhaseEdge); err != nil {
			return errors.Join(err, tx.abortMutationReadLocked(err))
		}
		if deleting || alreadyDeleted {
			if err := rememberMutationPhaseChange(phase, &phase.deletedEdges, tx.deletedEdges, id, nil, mutationPhaseTombstoneBytes, mutationPhaseTombstone); err != nil {
				return errors.Join(err, tx.abortMutationReadLocked(err))
			}
		}
	}
	return nil
}

func mutationPhaseEntries[K ~string, V any](changes mutationPhaseChanges[K, V], current map[K]V, laterCreates map[K]struct{}) iter.Seq2[K, mutationPhaseChange[V]] {
	// Every emitted entry exists at this phase. Only entries taken from
	// changes carry a private, already-projected prior image.
	return func(yield func(K, mutationPhaseChange[V]) bool) {
		for id, value := range current {
			_, changed := changes[id]
			_, createdLater := laterCreates[id]
			if !changed && !createdLater && !yield(id, mutationPhaseChange[V]{value: value}) {
				return
			}
		}
		for id, change := range changes {
			if change.present && !yield(id, change) {
				return
			}
		}
	}
}

// materializeMutationPhaseMap borrows the projected historical entries and
// projects the unchanged ones before the comparison lets go of the owner lock.
func materializeMutationPhaseMap[K ~string, V any](ctx context.Context, changes mutationPhaseChanges[K, V], current map[K]V, laterCreates map[K]struct{}, properties []string, size func(V, []string) int64, project func(V, []string) V, reserve func(int64) error) (map[K]V, error) {
	entries := mutationPhaseEntries(changes, current, laterCreates)
	var count int
	var bytes int64
	for id, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		count++
		if !entry.present {
			bytes += int64(len(id)) + size(entry.value, properties)
		}
	}
	if count == 0 {
		return nil, nil
	}
	if err := reserve(bytes + mutationPhaseMapBytes[V](count)); err != nil {
		return nil, err
	}
	images := make(map[K]V, count)
	for id, entry := range entries {
		if entry.present {
			images[id] = entry.value
		} else {
			images[K(strings.Clone(string(id)))] = project(entry.value, properties)
		}
	}
	return images, ctx.Err()
}

func mutationPhaseLaterNodeCreates(ctx context.Context, operations []Operation, reserve func(int64) error) (map[NodeID]struct{}, error) {
	count := 0
	for i := range operations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if operations[i].Type == OpCreateNode {
			count++
		}
	}
	if count == 0 {
		return nil, nil
	}
	if err := reserve(mutationPhaseMapBytes[struct{}](count)); err != nil {
		return nil, err
	}
	creates := make(map[NodeID]struct{}, count)
	for i := range operations {
		if operations[i].Type == OpCreateNode {
			creates[operations[i].NodeID] = struct{}{}
		}
	}
	return creates, ctx.Err()
}

func (phase *MutationReadPhase) materializeLocked(ctx context.Context, reserve func(int64) error) (images mutationPhaseOverlay, err error) {
	tx := phase.owner
	laterCreates, err := mutationPhaseLaterNodeCreates(ctx, tx.operations[phase.operationCount:], reserve)
	if err != nil {
		return
	}
	images.nodes, err = materializeMutationPhaseMap(ctx, phase.nodes, tx.pendingNodes, laterCreates, phase.nodeProperties, mutationPhaseNodeBytes, mutationPhaseNode, reserve)
	if err != nil {
		return
	}
	images.edges, err = materializeMutationPhaseMap(ctx, phase.edges, tx.pendingEdges, nil, phase.edgeProperties, mutationPhaseEdgeBytes, mutationPhaseEdge, reserve)
	if err != nil {
		return
	}
	images.deletedNodes, err = materializeMutationPhaseMap(ctx, phase.deletedNodes, tx.deletedNodes, nil, nil, mutationPhaseTombstoneBytes, mutationPhaseTombstone, reserve)
	if err != nil {
		return
	}
	images.deletedEdges, err = materializeMutationPhaseMap(ctx, phase.deletedEdges, tx.deletedEdges, nil, nil, mutationPhaseTombstoneBytes, mutationPhaseTombstone, reserve)
	if err != nil {
		return
	}
	images.connected, err = materializeMutationPhaseMap(ctx, phase.connected, tx.connectedDeletes, nil, phase.nodeProperties, mutationPhaseNodeBytes, mutationPhaseNode, reserve)
	return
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
	phase.nodeProperties, phase.edgeProperties = nil, nil
	phase.namespace = ""
	if phase.release != nil {
		phase.release(phase.bytes)
	}
	phase.reserve, phase.release, phase.bytes = nil, nil, 0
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
	// or embedding mutation capability in the comparison execution. It stores
	// nothing, so no image of it says that it is whole.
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
	image.DeclareCut()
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
