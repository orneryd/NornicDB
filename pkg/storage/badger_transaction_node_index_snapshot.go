package storage

import (
	"context"
	"slices"
)

// CurrentNodeIndexMatchesSnapshot reports whether current node postings still
// describe this transaction's read view. Callers must check again after an
// index read: a peer may commit while the posting is being acquired. The
// write-behind read-committed view follows current state, like derived counts.
func (tx *BadgerTransaction) CurrentNodeIndexMatchesSnapshot(ctx context.Context) (bool, error) {
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return false, err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return false, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return false, err
	}
	if err := tx.engine.pendingNamespaceConflict(""); err != nil {
		return false, err
	}
	if tx.engine.writeBehind != nil {
		return tx.committedCountersDescribeRowsLocked(), nil
	}
	if tx.namespace == "" || tx.readTS.IsZero() || !tx.indexReadVersionAtPinnedCut() ||
		!tx.badgerReadHeld || tx.engine.visibilityFiltered() {
		return false, nil
	}
	if tx.inflightAtBegin != nil {
		proven, err := tx.inflightNodeIndexCurrentLocked(ctx)
		if err != nil || !proven {
			return false, err
		}
	}
	state := &tx.engine.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	floor := max(state.indexPrunedThrough, state.indexUncertainThrough)
	if tx.badgerReadTs < floor {
		return false, nil
	}
	// Only node body changes invalidate node postings. Relationship commits
	// leave this check untouched even when they coarsen the bounded cache
	// revocation floors.
	return !state.hasNodeChangeAfterLocked(tx.badgerReadTs, tx.namespace), nil
}

// An overlapping reservation does not necessarily make the current index
// different from BEGIN's physical cut. After publication, it describes that
// cut if every reserved entity head was already in the pinned Badger view.
// A reservation still publishing, an absent pinned head, or a forgotten
// physical scope keeps the scan fallback. Caller holds tx.mu.
func (tx *BadgerTransaction) inflightNodeIndexCurrentLocked(ctx context.Context) (bool, error) {
	if tx.inflightIndexPinnedProven {
		return true, nil
	}
	required := make(map[uint64]struct{})
	reservations := &tx.engine.mvccReservations
	reservations.mu.Lock()
	for _, entry := range tx.inflightAtBegin.entries {
		if entry.namespace != tx.namespace {
			continue
		}
		if _, pending := reservations.at[entry]; pending {
			reservations.mu.Unlock()
			return false, nil
		}
		required[entry.sequence] = struct{}{}
	}
	reservations.mu.Unlock()
	if len(required) == 0 {
		tx.inflightIndexPinnedProven = true
		tx.clearInflightIndexNegativeLocked()
		return true, nil
	}
	nodes, edges, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes|indexChangeEdges)
	if err != nil || !complete {
		return false, err
	}
	if tx.snapshotTx == nil {
		return false, nil
	}
	requiredSequences := sortedReservationSequences(required)
	if tx.inflightIndexNegativeMatchesLocked(requiredSequences, true) {
		return false, nil
	}
	err = tx.removePinnedIndexReservations(ctx, nodes, edges, required, true)
	if err == nil && len(required) == 0 {
		tx.inflightIndexPinnedProven = true
		tx.clearInflightIndexNegativeLocked()
		return true, nil
	}
	if err == nil {
		tx.rememberInflightIndexNegativeLocked(requiredSequences, true)
	}
	return false, err
}

func sortedReservationSequences(required map[uint64]struct{}) []uint64 {
	sequences := make([]uint64, 0, len(required))
	for sequence := range required {
		sequences = append(sequences, sequence)
	}
	slices.Sort(sequences)
	return sequences
}

// A negative proof is immutable only for the exact complete candidate scope
// and reserved sequence set whose pinned heads were inspected. The scope stamp
// is the snapshotIndexChanges cache stamp; a late lower-timestamp publication
// advances its family generation and invalidates this proof.
func (tx *BadgerTransaction) inflightIndexNegativeMatchesLocked(required []uint64, visibleOnly bool) bool {
	if !tx.inflightIndexNegativeValid || tx.snapshotTx == nil {
		return false
	}
	return tx.inflightIndexNegativeVisibleOnly == visibleOnly &&
		tx.inflightIndexNegativeAll == tx.indexDeltaAll &&
		tx.inflightIndexNegativeNodeGeneration == tx.indexDeltaNodeGeneration &&
		tx.inflightIndexNegativeEdgeGeneration == tx.indexDeltaEdgeGeneration &&
		tx.inflightIndexNegativeReadTs == tx.indexDeltaReadTs &&
		tx.inflightIndexNegativeKind == tx.indexDeltaKind &&
		slices.Equal(tx.inflightIndexNegativeRequired, required)
}

func (tx *BadgerTransaction) rememberInflightIndexNegativeLocked(required []uint64, visibleOnly bool) {
	tx.inflightIndexNegativeValid = true
	tx.inflightIndexNegativeVisibleOnly = visibleOnly
	tx.inflightIndexNegativeAll = tx.indexDeltaAll
	tx.inflightIndexNegativeNodeGeneration = tx.indexDeltaNodeGeneration
	tx.inflightIndexNegativeEdgeGeneration = tx.indexDeltaEdgeGeneration
	tx.inflightIndexNegativeReadTs = tx.indexDeltaReadTs
	tx.inflightIndexNegativeKind = tx.indexDeltaKind
	tx.inflightIndexNegativeRequired = append(tx.inflightIndexNegativeRequired[:0], required...)
}

func (tx *BadgerTransaction) clearInflightIndexNegativeLocked() {
	tx.inflightIndexNegativeValid = false
	tx.inflightIndexNegativeRequired = nil
}

// nodeCandidatesSinceSnapshot is the one admission, locking and change-scope
// owner for the node-candidate public wrappers. writeCandidates selects the
// explicit writer's complete latest label population alternative when that
// population is smaller than the retained changed identities. With
// writeCandidates false the original retained changed-ID contract is
// preserved unchanged, including relabel-out and deleted identities.
func (tx *BadgerTransaction) nodeCandidatesSinceSnapshot(ctx context.Context, label string, writeCandidates bool) ([]NodeID, bool, error) {
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return nil, false, err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, false, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, false, err
	}
	if err := tx.engine.pendingNamespaceConflict(""); err != nil {
		return nil, false, err
	}
	if tx.engine.writeBehind != nil || tx.namespace == "" || tx.readTS.IsZero() ||
		!tx.indexReadVersionAtPinnedCut() || !tx.badgerReadHeld || tx.engine.visibilityFiltered() {
		return nil, false, nil
	}
	if label != "" && tx.inflightAtBegin == nil {
		state := &tx.engine.durableCaches
		state.mu.Lock()
		unchanged := state.semanticLabelVersion(tx.namespace, label).floor <= tx.badgerReadTs
		if unchanged {
			state.mu.Unlock()
			return nil, true, ctx.Err()
		}
		if !writeCandidates {
			state.mu.Unlock()
		} else {
			floor := max(state.indexPrunedThrough, state.indexUncertainThrough)
			if tx.badgerReadTs < floor {
				state.mu.Unlock()
				return nil, false, nil
			}
			limit := len(state.indexNodes)
			generation := state.indexNodesGeneration
			state.mu.Unlock()
			skipProbe := tx.indexRepairCurrentLabel == label && tx.indexRepairCurrentLabelGen == generation &&
				tx.indexRepairCurrentLabelMin > int64(limit)
			if limit > 0 && !skipProbe {
				candidates, small, err := tx.currentLabelCandidateIDs(ctx, label, limit)
				if err != nil {
					return nil, false, err
				}
				if small && len(candidates) < limit {
					return candidates, true, ctx.Err()
				}
				if !small {
					if tx.indexRepairCurrentLabel != label || tx.indexRepairCurrentLabelGen != generation {
						tx.indexRepairCurrentLabel = label
						tx.indexRepairCurrentLabelGen = generation
						tx.indexRepairCurrentLabelMin = 0
					}
					if bound := int64(limit) + 1; bound > tx.indexRepairCurrentLabelMin {
						tx.indexRepairCurrentLabelMin = bound
					}
				}
			}
		}
	}
	nodes, _, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes)
	return nodes, complete, err
}

// CurrentNodeChangesSinceSnapshot returns the retained physical node IDs
// changed since this transaction's pinned read cut, including relabel-out and
// deleted identities. An unchanged label needs no probes. When the retained
// change scope is missing for this cut, complete is false and callers must
// scan instead. IDs include the namespace prefix and may contain unrelated
// labels.
func (tx *BadgerTransaction) CurrentNodeChangesSinceSnapshot(ctx context.Context, label string) ([]NodeID, bool, error) {
	return tx.nodeCandidatesSinceSnapshot(ctx, label, false)
}

// CurrentNodeWriteCandidatesSinceSnapshot returns a complete candidate
// superset of node IDs for an explicit writer's current target discovery. An
// unchanged label needs no probes. When the complete latest label population
// is smaller than the retained changed identities, that population supplies
// the candidates without scanning unrelated churn; otherwise retained changed
// IDs preserve the exact prior superset. When the retained change scope is
// missing for this cut, complete is false and callers must scan instead. IDs
// include the namespace prefix and may contain unrelated labels when the
// changed-ID alternative wins.
func (tx *BadgerTransaction) CurrentNodeWriteCandidatesSinceSnapshot(ctx context.Context, label string) ([]NodeID, bool, error) {
	return tx.nodeCandidatesSinceSnapshot(ctx, label, true)
}
