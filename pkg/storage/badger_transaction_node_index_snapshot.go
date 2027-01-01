package storage

import "context"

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
	if tx.readsLiveWriteBehindLocked() {
		return tx.committedCountersDescribeRowsLocked(), nil
	}
	if tx.namespace == "" || tx.readTS.IsZero() || !tx.indexReadVersionAtPinnedCut() ||
		!tx.badgerReadHeld || !tx.indexHold.active() || tx.engine.visibilityFiltered() {
		return false, nil
	}
	if tx.cutExcludesReservationLocked() || len(tx.nodesAheadOfIndexesLocked()) != 0 {
		return false, nil
	}
	if unpublished, err := tx.unpublishedCommitsLocked(ctx); err != nil || unpublished != nil {
		return false, err
	}
	// Only node commits invalidate node postings. Relationship commits leave
	// this check untouched even when they coarsen the bounded cache
	// revocation floors.
	return tx.indexScopeKnownLocked() && !tx.indexesChangedSinceCutLocked(), nil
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
	if tx.readsLiveWriteBehindLocked() || tx.namespace == "" || tx.readTS.IsZero() ||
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
