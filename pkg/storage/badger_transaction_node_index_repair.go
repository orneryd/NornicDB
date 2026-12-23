package storage

import (
	"context"
	"errors"
)

const (
	maxIndexRepairCachedBytes = 16 << 20
	// Account for map buckets, the key and pointer, and object overhead in
	// addition to the projected body's estimated retained bytes. A smaller
	// charge undercounted the post-GC heap by about 264 bytes per small node
	// in the pinned-repair workload. The byte budget bounds sparse
	// one-property repairs without an arbitrary node cap.
	indexRepairEntryOverhead = 512
)

// ReconcileNodeIndexCandidates repairs a current equality posting for this
// transaction's pinned view. The durable cache scope records every node body
// changed after the physical cut before its index posting is published. A
// changed node is checked through the pinned, projected MVCC reader; ordinary
// candidates remain on the index path. complete is false when the bounded
// scope has forgotten changed IDs, so the caller must use its label scan.
//
// When the pinned label's complete snapshot population is at most half the
// retained changed-identity bound, that population is the cheaper exact
// source: it evaluates only the queried label and never scans unrelated
// committed churn. Otherwise the changed-ID population is the smaller path
// and the repair stays proportional to it. Neither path truncates its
// candidate set.
func (tx *BadgerTransaction) ReconcileNodeIndexCandidates(ctx context.Context, ids []NodeID, label string, properties []string, values []interface{}) ([]NodeID, bool, error) {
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
	if tx.engine.writeBehind != nil {
		return ids, true, nil // its reads follow the current state
	}
	if tx.namespace == "" || tx.readTS.IsZero() || !tx.indexReadVersionAtPinnedCut() || tx.readTS.CommitSequence >= maxMVCCCommitSequence ||
		!tx.badgerReadHeld || tx.engine.visibilityFiltered() {
		return nil, false, nil
	}
	state := &tx.engine.durableCaches
	state.mu.Lock()
	floor := max(state.indexPrunedThrough, state.indexUncertainThrough)
	if tx.badgerReadTs < floor {
		state.mu.Unlock()
		return nil, false, nil
	}
	inflight := tx.inflightAtBegin != nil
	if !inflight && state.indexNodesLatest <= tx.badgerReadTs {
		state.mu.Unlock()
		return ids, true, ctx.Err()
	}
	candidateBound := len(state.indexNodes)
	nodesGeneration := state.indexNodesGeneration
	if tx.indexDeltaValid && tx.indexDeltaAll == floor && tx.indexDeltaNodeGeneration == nodesGeneration &&
		tx.indexDeltaReadTs == tx.badgerReadTs && tx.indexDeltaKind == uint8(indexChangeNodes) {
		candidateBound = len(tx.indexDeltaNodes)
	}
	state.mu.Unlock()
	// The repair's physical change scope can be the same for hundreds of
	// equality seeks in one transaction. Its pinned historical images cannot
	// change, but the queried property can. Cache only one projected property
	// at a time and bound retained images so wide properties do not turn an
	// indexed read into an unbounded transaction allocation.
	cacheProperty := ""
	if len(properties) == 1 {
		cacheProperty = properties[0]
		if tx.indexRepairProperty != cacheProperty {
			tx.releaseIndexRepairLabelPopulationLocked()
			tx.indexRepairProperty = cacheProperty
			tx.indexRepairNodes = nil
			tx.indexRepairBytes = 0
		}
	}
	// Probe the pinned label population before materializing the namespace
	// change slice. When the label is smaller, a read unrelated to churn never
	// pays to collect or sort those changed identities. If the probe exceeds
	// the bound, the complete changed-ID repair below is the smaller path.
	// A label path enumerates identities and tests actual property values;
	// a changed-set path can reuse cheap cached absences. Require a two-to-one
	// population advantage before replacing that already-warm repair path.
	labelBound := candidateBound / 2
	if label != "" && labelBound > 0 {
		skipProbe := tx.indexRepairSnapshotLabel == label && tx.indexRepairSnapshotLabelMin > int64(labelBound)
		if !skipProbe {
			labelCandidates, small, err := tx.snapshotLabelCandidateIDs(ctx, label, labelBound)
			if err != nil {
				return nil, false, err
			}
			if small {
				// A physical cut may contain a BEGIN-overlapping publication
				// whose logical version is excluded. Its new label posting can
				// have retired the old one; restore those historical identities
				// before treating this label population as complete.
				historical, complete, err := tx.snapshotLabelHistoryCandidatesLocked(ctx, label)
				if err != nil {
					return nil, false, err
				}
				if complete {
					labelCandidates = append(labelCandidates, historical...)
					return tx.reconcileNodeIndexFromSnapshotLabelLocked(ctx, ids, labelCandidates, label, properties, values, cacheProperty)
				}
				// The physical label probe succeeded but the historical scope
				// declined completeness. Fall through to the changed-ID path
				// without recording a label decline bound.
			} else {
				if tx.indexRepairSnapshotLabel != label {
					tx.indexRepairSnapshotLabel = label
					tx.indexRepairSnapshotLabelMin = 0
				}
				if bound := int64(labelBound) + 1; bound > tx.indexRepairSnapshotLabelMin {
					tx.indexRepairSnapshotLabelMin = bound
				}
			}
		}
	}
	changed, _, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes)
	if err != nil || !complete {
		return nil, complete, err
	}
	if len(changed) == 0 {
		return ids, true, ctx.Err()
	}
	matched, changedSet, err := tx.repairNodeIndexBatchLocked(ctx, changed, label, properties, values, cacheProperty, true)
	if err != nil {
		return nil, false, err
	}
	result := make([]NodeID, 0, len(ids))
	seen := make(map[NodeID]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if matches, changed := changedSet[id]; changed && !matches {
			continue
		}
		if _, duplicate := seen[id]; !duplicate {
			result = append(result, id)
			seen[id] = struct{}{}
		}
	}
	for _, id := range matched {
		if _, present := seen[id]; !present {
			result = append(result, id)
		}
	}
	return result, true, ctx.Err()
}

// clearIndexRepairLabelProbesLocked drops label probe lower bounds when the
// transaction's snapshot changes or closes.
func (tx *BadgerTransaction) clearIndexRepairLabelProbesLocked() {
	tx.releaseIndexRepairLabelPopulationLocked()
	tx.indexRepairLabelHistory = nil
	tx.indexRepairSnapshotLabel = ""
	tx.indexRepairSnapshotLabelMin = 0
	tx.indexRepairCurrentLabel = ""
	tx.indexRepairCurrentLabelGen = 0
	tx.indexRepairCurrentLabelMin = 0
}

// reconcileNodeIndexFromSnapshotLabelLocked evaluates the complete pinned
// label population. A node whose transaction read rule is last-committed
// (a promoted write lock or locked endpoint) can match under a label it did
// not carry at the cut, so those few IDs join the exact snapshot population.
// Matching input IDs for the transaction's own staged nodes are preserved
// from the incoming posting; arbitrary incoming peer-created IDs stay
// invisible at the pinned cut.
func (tx *BadgerTransaction) reconcileNodeIndexFromSnapshotLabelLocked(ctx context.Context, ids []NodeID, candidates []NodeID, label string, properties []string, values []interface{}, cacheProperty string) ([]NodeID, bool, error) {
	candidates = append(candidates, tx.promotedNodeReadIDsLocked()...)
	matches, _, err := tx.repairNodeIndexBatchLocked(ctx, candidates, label, properties, values, cacheProperty, false)
	if err != nil {
		return nil, false, err
	}
	if len(ids) == 0 || len(tx.pendingNodes) == 0 {
		return matches, true, ctx.Err()
	}
	seen := make(map[NodeID]struct{}, len(matches)+len(ids))
	for _, id := range matches {
		seen[id] = struct{}{}
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if _, present := seen[id]; present {
			continue
		}
		pending := tx.pendingNodes[id]
		if pending == nil {
			continue
		}
		matched, err := compositeNodeMatches(ctx, pending, label, properties, values)
		if err != nil {
			return nil, false, err
		}
		if matched {
			matches = append(matches, id)
			seen[id] = struct{}{}
		}
	}
	return matches, true, ctx.Err()
}

// repairNodeIndexBatchLocked is the one projected repair owner for both
// changed-identity and complete-label populations. Keeping the hot cache loop
// in one batch avoids an extra method call for every cached absence. Sparse
// label seeks retain matches only, rather than a map entry for every miss.
func (tx *BadgerTransaction) repairNodeIndexBatchLocked(ctx context.Context, candidates []NodeID, label string, properties []string, values []interface{}, cacheProperty string, keepMisses bool) ([]NodeID, map[NodeID]bool, error) {
	var matches []NodeID
	var flags map[NodeID]bool
	if keepMisses {
		flags = make(map[NodeID]bool, len(candidates))
	}
	for _, id := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		var node *Node
		var err error
		cached := false
		cacheable := cacheProperty != "" && !tx.readsNodeLastCommittedLocked(id)
		if cacheable {
			node, cached = tx.indexRepairNodes[id]
		}
		if !cached {
			node, err = tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
			if (err == nil || errors.Is(err, ErrNotFound)) && cacheable {
				bytes := int64(len(id)) + EstimateNodeReadCacheBytes(node) + indexRepairEntryOverhead
				if tx.indexRepairBytes+bytes <= maxIndexRepairCachedBytes {
					if tx.indexRepairNodes == nil {
						tx.indexRepairNodes = make(map[NodeID]*Node)
					}
					tx.indexRepairNodes[id] = node
					tx.indexRepairBytes += bytes
				}
			}
		}
		if errors.Is(err, ErrNotFound) || cached && node == nil {
			if keepMisses {
				flags[id] = false
			}
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		matched, err := compositeNodeMatches(ctx, node, label, properties, values)
		if err != nil {
			return nil, nil, err
		}
		if matched && !flags[id] {
			matches = append(matches, id)
		}
		if matched || keepMisses {
			if flags == nil {
				flags = make(map[NodeID]bool)
			}
			flags[id] = matched
		}
	}
	return matches, flags, ctx.Err()
}

// promotedNodeReadIDsLocked names the nodes this transaction resolves as last
// committed instead of at its pinned cut. There are normally zero or very few.
func (tx *BadgerTransaction) promotedNodeReadIDsLocked() []NodeID {
	if tx.entityLocks.latest == 0 && len(tx.entityLocks.endpoints) == 0 && len(tx.entityLocks.newEndpoints) == 0 {
		return nil
	}
	var ids []NodeID
	seen := make(map[NodeID]struct{})
	add := func(id NodeID) {
		if id == "" {
			return
		}
		if _, present := seen[id]; present {
			return
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	for i := range tx.entityLocks.held {
		held := &tx.entityLocks.held[i]
		if held.latest && held.request.key.entityKind == nodeWriteLockKind {
			add(NodeID(held.request.key.entityID))
		}
	}
	for id := range tx.entityLocks.endpoints {
		add(id)
	}
	for id := range tx.entityLocks.newEndpoints {
		add(id)
	}
	return ids
}
