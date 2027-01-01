package storage

import (
	"context"
	"strings"
	"unsafe"
)

// Entity IDs are independently allocated: a node and an edge may have the
// same string ID. A generic delete mutation submitted through Append
// deliberately hides both kinds; its mask lets a later write revive only its
// own kind.
type bufferedEntityKind uint8

const (
	bufferedNodeEntity bufferedEntityKind = 1 << iota
	bufferedEdgeEntity
)

type bufferedEntityState struct {
	node    *Node
	edge    *Edge
	found   bool
	deleted bool
}

// entityState is the single per-generation visibility owner. Typed commit
// tombstones and legacy generic deletes are resolved before the stored body.
func (b *CommitBuffer) entityState(kind bufferedEntityKind, id string, prefix ...[]bufferedCommit) bufferedEntityState {
	if len(prefix) != 0 {
		// A pinned active prefix is immutable. Its current maps may already
		// include later commits, so resolve the same entity at this older cut.
		for i := len(prefix[0]) - 1; i >= 0; i-- {
			operations := prefix[0][i].ops
			for j := len(operations) - 1; j >= 0; j-- {
				operation := &operations[j]
				if kind == bufferedNodeEntity {
					switch operation.Type {
					case OpCreateNode, OpUpdateNode:
						if operation.Node != nil && string(operation.Node.ID) == id {
							return bufferedEntityState{node: operation.Node, found: true}
						}
					case OpDeleteNode:
						if string(operation.NodeID) == id {
							return bufferedEntityState{found: true, deleted: true}
						}
					}
				} else {
					switch operation.Type {
					case OpCreateEdge, OpUpdateEdge:
						if operation.Edge != nil && string(operation.Edge.ID) == id {
							return bufferedEntityState{edge: operation.Edge, found: true}
						}
					case OpDeleteEdge:
						if string(operation.EdgeID) == id {
							return bufferedEntityState{found: true, deleted: true}
						}
					case OpDeleteNode:
						for _, edgeID := range operation.DeletedEdgeIDs {
							if string(edgeID) == id {
								return bufferedEntityState{found: true, deleted: true}
							}
						}
					}
				}
			}
		}
		return bufferedEntityState{}
	}
	if b.deletes[id]&kind != 0 {
		return bufferedEntityState{found: true, deleted: true}
	}
	if kind == bufferedNodeEntity {
		if _, deleted := b.deletedNodeIDs[NodeID(id)]; deleted {
			return bufferedEntityState{found: true, deleted: true}
		}
		if node, found := b.nodes[NodeID(id)]; found {
			return bufferedEntityState{node: node, found: true}
		}
	} else {
		if _, deleted := b.deletedEdgeIDs[EdgeID(id)]; deleted {
			return bufferedEntityState{found: true, deleted: true}
		}
		if edge, found := b.edges[EdgeID(id)]; found {
			return bufferedEntityState{edge: edge, found: true}
		}
	}
	return bufferedEntityState{}
}

// bufferedPrefixStates resolves every entity of an immutable commit prefix at
// once, each as entityState finds it in that prefix.
func bufferedPrefixStates(ctx context.Context, prefix []bufferedCommit) (map[mutationSourceKey]bufferedEntityState, error) {
	states := bufferedPrefixStateMap{values: make(map[mutationSourceKey]bufferedEntityState)}
	if err := states.apply(ctx, prefix); err != nil {
		return nil, err
	}
	return states.values, nil
}

// bufferedPrefixStateMap keeps the same visibility fold for ordinary prefix
// classification and a budgeted comparison cut. Only the latter supplies a
// reservation callback; the ordinary map keeps its original allocation path.
type bufferedPrefixStateMap struct {
	values  map[mutationSourceKey]bufferedEntityState
	reserve func(int64) error
	scope   string
}

func (states *bufferedPrefixStateMap) put(key mutationSourceKey, state bufferedEntityState) error {
	if states.scope != "" {
		var namespace string
		if key.kind == bufferedNodeEntity {
			namespace = namespaceForNodeID(NodeID(key.id))
		} else {
			namespace = namespaceForEdgeID(EdgeID(key.id))
		}
		if namespace != states.scope {
			return nil
		}
	}
	if states.reserve != nil {
		if _, exists := states.values[key]; !exists {
			bytes := int64(unsafe.Sizeof(key)+unsafe.Sizeof(state)) + 16
			if states.values == nil {
				bytes += 48
			}
			if err := states.reserve(bytes); err != nil {
				return err
			}
		}
	}
	if states.values == nil {
		states.values = make(map[mutationSourceKey]bufferedEntityState)
	}
	states.values[key] = state
	return nil
}

func (states *bufferedPrefixStateMap) apply(ctx context.Context, prefix []bufferedCommit) error {
	deleted := bufferedEntityState{found: true, deleted: true}
	var cancellation bulkReadCancellation
	for i := range prefix {
		for j := range prefix[i].ops {
			if err := cancellation.check(ctx); err != nil {
				return err
			}
			operation := &prefix[i].ops[j]
			var err error
			switch operation.Type {
			case OpCreateNode, OpUpdateNode:
				if operation.Node != nil {
					err = states.put(mutationSourceKey{kind: bufferedNodeEntity, id: string(operation.Node.ID)}, bufferedEntityState{node: operation.Node, found: true})
				}
			case OpCreateEdge, OpUpdateEdge:
				if operation.Edge != nil {
					err = states.put(mutationSourceKey{kind: bufferedEdgeEntity, id: string(operation.Edge.ID)}, bufferedEntityState{edge: operation.Edge, found: true})
				}
			case OpDeleteEdge:
				err = states.put(mutationSourceKey{kind: bufferedEdgeEntity, id: string(operation.EdgeID)}, deleted)
			case OpDeleteNode:
				err = states.put(mutationSourceKey{kind: bufferedNodeEntity, id: string(operation.NodeID)}, deleted)
				for _, id := range operation.DeletedEdgeIDs {
					if err != nil {
						break
					}
					err = states.put(mutationSourceKey{kind: bufferedEdgeEntity, id: string(id)}, deleted)
				}
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *CommitBuffer) clearEntityDeletion(kind bufferedEntityKind, id string) {
	if remaining := b.deletes[id] &^ kind; remaining != 0 {
		b.deletes[id] = remaining
	} else {
		delete(b.deletes, id)
	}
	if kind == bufferedNodeEntity {
		delete(b.deletedNodeIDs, NodeID(id))
	} else {
		delete(b.deletedEdgeIDs, EdgeID(id))
	}
}

func (b *CommitBuffer) deletedEntityIDs(ctx context.Context, kind bufferedEntityKind, visit func(string) bool) error {
	var work bulkReadCancellation
	if kind == bufferedNodeEntity {
		for id := range b.deletedNodeIDs {
			if err := work.check(ctx); err != nil {
				return err
			}
			if !visit(string(id)) {
				return ctx.Err()
			}
		}
	} else {
		for id := range b.deletedEdgeIDs {
			if err := work.check(ctx); err != nil {
				return err
			}
			if !visit(string(id)) {
				return ctx.Err()
			}
		}
	}
	for id, mask := range b.deletes {
		// Even deletion masks for the other entity kind consume iteration work.
		if err := work.check(ctx); err != nil {
			return err
		}
		if mask&kind != 0 && !visit(id) {
			return ctx.Err()
		}
	}
	return nil
}

// entityStateLocked resolves the first relevant state, newest generation
// first. All point, boolean and overlay readers use this same decision.
func (w *WriteBehindBuffer) entityStateLocked(kind bufferedEntityKind, id string, read ...bufferedReadVisibility) bufferedEntityState {
	if w == nil {
		return bufferedEntityState{}
	}
	state := w.queue.ActiveLocked().entityState(kind, id)
	if !state.found {
		for i := len(w.queue.DrainingLocked()) - 1; i >= 0; i-- {
			state = w.queue.DrainingLocked()[i].entityState(kind, id)
			if state.found {
				break
			}
		}
	}
	if !state.found || state.deleted || len(read) == 0 || read[0].visibility == storedRead || !read[0].engine.visibilityFiltered() {
		return state
	}
	policy := read[0]
	now := DecayScoringTime()
	if (state.node != nil && policy.engine.filterEntityByDecay(policy.visibility, state.node, now)) || (state.edge != nil && policy.engine.filterEntityByDecay(policy.visibility, state.edge, now)) {
		return bufferedEntityState{found: true, deleted: true}
	}
	return state
}

// visitEntityOverlayLocked resolves each candidate only once. Enumeration
// remains label/type/adjacency scoped; pure deletions participate even when
// their generation has no body or corresponding index entry.
//
// ctx is the read's own lifetime. Every candidate, touched ID and deletion
// mask this copy visits polls it, so a canceled read stops inside the copy
// rather than after the whole overlay has been materialised. A canceled copy
// reports the caller's own error and leaves no partial result to publish.
func (w *WriteBehindBuffer) visitEntityOverlayLocked(ctx context.Context, kind bufferedEntityKind, candidates func(*CommitBuffer, func(string) bool), visit func(string, bufferedEntityState), prefixes ...string) error {
	if w == nil {
		return nil
	}
	var cancel bulkReadCancellation
	var cancelErr error
	seen := make(map[string]struct{})
	emit := func(id string) bool {
		if cancelErr != nil {
			return false
		}
		if err := cancel.check(ctx); err != nil {
			cancelErr = err
			return false
		}
		if len(prefixes) > 0 && !strings.HasPrefix(id, prefixes[0]) {
			return true
		}
		if _, found := seen[id]; found {
			return true
		}
		seen[id] = struct{}{}
		state := w.entityStateLocked(kind, id)
		if state.found {
			visit(id, state)
		}
		return true
	}
	collect := func(buf *CommitBuffer) {
		candidates(buf, emit)
		if cancelErr == nil {
			cancelErr = buf.deletedEntityIDs(ctx, kind, emit)
		}
	}
	collect(w.queue.ActiveLocked())
	for i := len(w.queue.DrainingLocked()) - 1; i >= 0 && cancelErr == nil; i-- {
		collect(w.queue.DrainingLocked()[i])
	}
	if cancelErr != nil {
		return cancelErr
	}
	return ctx.Err()
}
