package storage

import (
	"context"
	"errors"
	"sync"
	"unsafe"
)

// MutationReadComparison is a scoped comparison cut owned by a real native
// transaction. It is not an EngineAlias: its reads differ from the live engine.
// Only WithMutationReadComparison constructs it. Do not retain the capability
// or a transaction borrowed from WithPhase after its callback returns.
type MutationReadComparison struct {
	mu          sync.Mutex
	owner       *BadgerTransaction
	reader      *BadgerTransaction
	buffered    map[mutationSourceKey]bufferedEntityState
	generations []*CommitBuffer
	reserve     func(int64) error
	release     func(int64)
	bytes       int64
	failure     error
}

// UsesMutationReadComparisonCut reports the immutable read mode of a borrowed
// comparison reader. Adapters use it to keep live degree/index shortcuts on
// the native captured-cut owners. It grants no new access or guard authority.
// The mode is fixed before the reader is published and survives its closure;
// every actual read still performs the normal lifecycle check.
func (tx *BadgerTransaction) UsesMutationReadComparisonCut() bool {
	return tx != nil && tx.comparisonRead
}

// WithMutationReadComparison pins one fresh committed cut, including the exact
// acknowledged write-behind prefix, for all WithPhase calls in visit. Each
// phase supplies only OWN state; committed images always come from this cut.
// The callback runs outside the originating transaction mutex. The query
// adapter must preserve its namespace/FGAC/visibility policy around the borrowed
// native reader and isolate comparison receipts from original native guards.
//
// reserve/release are the statement's metadata lease. A refused reservation or
// failed certification aborts the original transaction through Rollback, so an
// ignored error cannot later publish staged derived writes. Direct native read
// guards are not modified by this capability and still fail at COMMIT.
func (tx *BadgerTransaction) WithMutationReadComparison(ctx context.Context, reserve func(int64) error, release func(int64), visit func(*MutationReadComparison) error) (err error) {
	if visit == nil {
		return ErrInvalidData
	}
	if err = tx.mu.LockContext(ctx); err != nil {
		return err
	}
	if err = tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		tx.mu.Unlock()
		return err
	}
	engine, namespace := tx.engine, tx.namespace
	tx.mu.Unlock()
	if namespace == "" {
		return ErrInvalidData
	}
	defer func() {
		if err != nil {
			if cleanup := tx.abortMutationRead(err); cleanup != nil {
				err = errors.Join(err, cleanup)
			}
		}
	}()
	reader, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	if err != nil {
		return err
	}
	defer reader.Rollback()
	reader.comparisonRead = true
	if err = reader.SetNamespace(namespace); err != nil {
		return err
	}
	bytes := int64(unsafe.Sizeof(MutationReadComparison{}))
	if reserve != nil {
		if err = reserve(bytes); err != nil {
			return err
		}
	}
	comparison := &MutationReadComparison{owner: tx, reader: reader, reserve: reserve, release: release, bytes: bytes}
	var states bufferedPrefixStateMap
	defer func() {
		comparison.mu.Lock()
		defer comparison.mu.Unlock()
		if err == nil && comparison.failure != nil {
			err = comparison.failure
		}
		comparison.failure = nil
		// A failed prefix fold may still own a partial map before publication.
		// Drop that alias before the final generation pin can release its lease.
		states.values, states.reserve = nil, nil
		comparison.owner, comparison.reader, comparison.buffered = nil, nil, nil
		for _, generation := range comparison.generations {
			generation.releaseBeginPin()
		}
		comparison.generations = nil
		if comparison.release != nil {
			comparison.release(comparison.bytes)
		}
		comparison.bytes, comparison.reserve, comparison.release = 0, nil, nil
	}()
	states = bufferedPrefixStateMap{scope: namespace, reserve: func(bytes int64) error {
		if comparison.reserve != nil {
			if err := comparison.reserve(bytes); err != nil {
				return err
			}
		}
		comparison.bytes += bytes
		return nil
	}}
	if reader.beginPresence != nil {
		if err = comparison.pinBufferedPayloads(reader.beginPresence); err != nil {
			return err
		}
		err = reader.beginPresence.visitPinnedCommits(ctx, func(commit *bufferedCommit) error {
			return states.apply(ctx, []bufferedCommit{*commit})
		})
		if err != nil {
			return err
		}
	}
	comparison.buffered = states.values
	states.values = nil
	if err = ctx.Err(); err != nil {
		return err
	}
	return visit(comparison)
}

// WithPhase borrows the same native cut with phase's projected OWN overlay.
// A callback may read it, but cannot write or commit it. It must not recursively
// enter this comparison, close the phase, or use the original transaction.
// The phase lease stays held through the callback, so native close cannot free
// its charged data while the comparison still uses it.
func (comparison *MutationReadComparison) WithPhase(ctx context.Context, phase *MutationReadPhase, visit func(*BadgerTransaction) error) (err error) {
	if comparison == nil {
		return ErrInvalidData
	}
	comparison.mu.Lock()
	defer comparison.mu.Unlock()
	defer func() {
		if err != nil && comparison.failure == nil {
			comparison.failure = err
		}
	}()
	if comparison.failure != nil {
		return comparison.failure
	}
	if phase == nil || visit == nil {
		return ErrInvalidData
	}
	owner, reader := comparison.owner, comparison.reader
	if owner == nil || reader == nil {
		return ErrTransactionClosed
	}
	if err := owner.mu.LockContext(ctx); err != nil {
		return err
	}
	if err := owner.ensureOperationAllowedLocked(transactionRead); err != nil {
		owner.mu.Unlock()
		return err
	}
	phase.mu.Lock()
	if phase.owner != owner || phase.namespace != reader.namespace {
		phase.mu.Unlock()
		owner.mu.Unlock()
		return ErrInvalidData
	}
	var phaseBytes int64
	reservePhase := func(bytes int64) error {
		if comparison.reserve != nil {
			if err := comparison.reserve(bytes); err != nil {
				return err
			}
		}
		phaseBytes += bytes
		return nil
	}
	images, phaseErr := phase.materializeLocked(ctx, reservePhase)
	owner.mu.Unlock()
	defer func() {
		if err != nil {
			return
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
			return
		}
		owner.mu.Lock()
		err = owner.ensureOperationAllowedLocked(transactionRead)
		owner.mu.Unlock()
	}()
	defer phase.mu.Unlock()
	defer func() {
		if comparison.release != nil && phaseBytes != 0 {
			comparison.release(phaseBytes)
		}
	}()
	if phaseErr != nil {
		return phaseErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Account the maps before allocating them. Payloads are borrowed from
	// the held phase and the captured buffer prefix, not cloned per reader.
	nodes, edges, deletedNodes, deletedEdges := 0, 0, 0, 0
	for key, state := range comparison.buffered {
		if key.kind == bufferedNodeEntity {
			if state.deleted {
				deletedNodes++
			} else {
				nodes++
			}
		} else {
			if state.deleted {
				deletedEdges++
			} else {
				edges++
			}
		}
	}
	bytes := mutationPhaseMapBytes[*Node](nodes+len(images.nodes)) + mutationPhaseMapBytes[*Edge](edges+len(images.edges)) + mutationPhaseMapBytes[struct{}](deletedNodes+len(images.deletedNodes)) + mutationPhaseMapBytes[struct{}](deletedEdges+len(images.deletedEdges))
	bytes += int64(nodes)*(int64(unsafe.Sizeof(Node{}))+int64(unsafe.Sizeof(nodeRuntime{}))) + int64(edges)*int64(unsafe.Sizeof(Edge{}))
	if comparison.reserve != nil {
		if err := comparison.reserve(bytes); err != nil {
			return err
		}
	}
	defer func() {
		if comparison.release != nil {
			comparison.release(bytes)
		}
	}()
	reader.mu.Lock()
	if err := reader.ensureOperationAllowedLocked(transactionRead); err != nil {
		reader.mu.Unlock()
		return err
	}
	reader.clearSnapshotCachesLocked()
	reader.pendingIndex, reader.pendingAdjacency, reader.pendingBetween = nil, nil, nil
	if capacity := nodes + len(images.nodes); capacity != 0 {
		reader.pendingNodes = make(map[NodeID]*Node, capacity)
	} else {
		reader.pendingNodes = nil
	}
	if capacity := edges + len(images.edges); capacity != 0 {
		reader.pendingEdges = make(map[EdgeID]*Edge, capacity)
	} else {
		reader.pendingEdges = nil
	}
	if capacity := deletedNodes + len(images.deletedNodes); capacity != 0 {
		reader.deletedNodes = make(map[NodeID]struct{}, capacity)
	} else {
		reader.deletedNodes = nil
	}
	if capacity := deletedEdges + len(images.deletedEdges); capacity != 0 {
		reader.deletedEdges = make(map[EdgeID]struct{}, capacity)
	} else {
		reader.deletedEdges = nil
	}
	for key, state := range comparison.buffered {
		if key.kind == bufferedNodeEntity {
			id := NodeID(key.id)
			if state.deleted {
				reader.deletedNodes[id] = struct{}{}
			} else {
				image := *state.node
				image.runtime = nil
				image.SetRuntimeMetadata(state.node.RuntimeMetadata())
				reader.pendingNodes[id] = &image
			}
		} else {
			id := EdgeID(key.id)
			if state.deleted {
				reader.deletedEdges[id] = struct{}{}
			} else {
				image := *state.edge
				image.handed = nil
				image.currentReadOrigin, image.writeOwnedReadOrigin = false, false
				reader.pendingEdges[id] = &image
			}
		}
	}
	for id, node := range images.nodes {
		reader.pendingNodes[id] = node
		delete(reader.deletedNodes, id)
	}
	for id, edge := range images.edges {
		reader.pendingEdges[id] = edge
		delete(reader.deletedEdges, id)
	}
	for id := range images.deletedNodes {
		reader.deletedNodes[id] = struct{}{}
		delete(reader.pendingNodes, id)
	}
	for id := range images.deletedEdges {
		reader.deletedEdges[id] = struct{}{}
		delete(reader.pendingEdges, id)
	}
	reader.connectedDeletes = images.connected
	reader.mu.Unlock()
	var indexBytes int64
	defer func() {
		reader.mu.Lock()
		reader.clearSnapshotCachesLocked()
		reader.pendingNodes, reader.pendingEdges = nil, nil
		reader.deletedNodes, reader.deletedEdges, reader.connectedDeletes = nil, nil, nil
		reader.pendingIndex, reader.pendingAdjacency, reader.pendingBetween = nil, nil, nil
		reader.mu.Unlock()
		if comparison.release != nil {
			comparison.release(indexBytes)
		}
	}()
	// Install the canonical pending-edge indexes under the same scoped lease.
	// Otherwise their first lazy read would retain uncharged map backing.
	reader.mu.Lock()
	var indexErr error
	indexBytes, indexErr = comparison.preparePendingIndexesLocked(ctx, reader)
	reader.mu.Unlock()
	if indexErr != nil {
		return indexErr
	}
	err = visit(reader)
	if err == nil {
		reader.mu.Lock()
		err = reader.ensureOperationAllowedLocked(transactionRead)
		reader.mu.Unlock()
	}
	return err
}

// readsLiveWriteBehindLocked is the existing read-committed buffer policy,
// except for a comparison reader whose acknowledged prefix is already pinned
// and merged through its canonical pending overlay. Ordinary readers retain
// their existing semantics.
func (tx *BadgerTransaction) readsLiveWriteBehindLocked() bool {
	return tx.engine != nil && tx.engine.writeBehind != nil && !tx.comparisonRead
}

// preparePendingIndexesLocked uses the ordinary index insertion owners after
// reserving each new map/header/entry. Its payloads borrow the held OWN phase
// or committed prefix. The caller releases even a partially constructed index.
func (comparison *MutationReadComparison) preparePendingIndexesLocked(ctx context.Context, reader *BadgerTransaction) (bytes int64, err error) {
	if len(reader.pendingEdges) == 0 {
		return 0, nil
	}
	reserve := func(n int64) error {
		if comparison.reserve != nil {
			if err := comparison.reserve(n); err != nil {
				return err
			}
		}
		bytes += n
		return nil
	}
	if err := reserve(2 * 48); err != nil {
		return bytes, err
	}
	reader.pendingAdjacency = make(map[NodeID]map[EdgeID]*Edge)
	reader.pendingBetween = make(map[pendingBetweenKey]map[EdgeID]*Edge)
	for _, edge := range reader.pendingEdges {
		if err := ctx.Err(); err != nil {
			return bytes, err
		}
		if edge == nil {
			continue
		}
		var need int64
		for i, id := range [...]NodeID{edge.StartNode, edge.EndNode} {
			if i == 1 && edge.StartNode == edge.EndNode {
				continue
			}
			entries := reader.pendingAdjacency[id]
			if entries == nil {
				need += 48 + 16 + 8 + 16
			}
			if _, exists := entries[edge.ID]; !exists {
				need += 16 + 8 + 16
			}
		}
		entries := reader.pendingBetween[pendingEdgeBetweenKey(edge)]
		if entries == nil {
			need += 48 + int64(unsafe.Sizeof(pendingBetweenKey{})) + 8 + 16
		}
		if _, exists := entries[edge.ID]; !exists {
			need += 16 + 8 + 16
		}
		if err := reserve(need); err != nil {
			return bytes, err
		}
		indexPendingEdge(reader.pendingAdjacency, edge)
		indexPendingBetween(reader.pendingBetween, edge)
	}
	return bytes, nil
}

// pinBufferedPayloads keeps the existing producer memory leases alive even if
// engine shutdown releases the reader's registered begin presence. The held
// generations own the immutable bodies; this comparison owns only its maps and
// pointer backing. All pins return through the canonical retirement owner.
func (comparison *MutationReadComparison) pinBufferedPayloads(presence *transactionBeginPresence) error {
	presence.mu.RLock()
	defer presence.mu.RUnlock()
	if presence.released {
		return ErrStorageClosed
	}
	count := 1 + len(presence.draining)
	bytes := int64(count) * int64(unsafe.Sizeof((*CommitBuffer)(nil)))
	if comparison.reserve != nil {
		if err := comparison.reserve(bytes); err != nil {
			return err
		}
	}
	comparison.bytes += bytes
	comparison.generations = make([]*CommitBuffer, 0, count)
	presence.active.beginPins.Add(1)
	comparison.generations = append(comparison.generations, presence.active)
	for _, generation := range presence.draining {
		generation.beginPins.Add(1)
		comparison.generations = append(comparison.generations, generation)
	}
	return nil
}
