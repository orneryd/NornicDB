package storage

import (
	"context"
	"errors"
	"strings"
)

// LookupEdgesByPropertyEquality answers a relationship-property equality lookup
// inside the transaction: the index's committed postings merged with the
// transaction's own pending relationship writes and minus its deletions, so a
// match sees the same relationships this transaction's GetEdgesByType returns.
// handled is false when the committed index cannot answer the lookup, and the
// caller keeps its complete scan.
func (tx *BadgerTransaction) LookupEdgesByPropertyEquality(ctx context.Context, relationshipType string, properties []string, values []interface{}) ([]*Edge, bool, error) {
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
	if tx.readsLiveWriteBehindLocked() || tx.namespace == "" || tx.readTS.IsZero() || !tx.indexReadVersionAtPinnedCut() || tx.readTS.CommitSequence >= maxMVCCCommitSequence ||
		!tx.badgerReadHeld || tx.engine.visibilityFiltered() {
		return nil, false, nil
	}
	unchanged := tx.relationshipSnapshotCurrentLocked()
	ids, handled, err := tx.engine.lookupEdgeIDsByPropertyEquality(ctx, tx.namespace, relationshipType, properties, values, "", "")
	if err != nil || !handled {
		return nil, handled, err
	}
	// Capture changed IDs after the index copied its postings. A peer that
	// retired a historical posting before that copy is included here. A peer
	// publishing afterwards cannot alter the copied IDs. The physical cache
	// scope is installed before the new postings become visible.
	var changed []EdgeID
	if !unchanged || !tx.relationshipSnapshotCurrentLocked() {
		_, changes, complete, err := tx.snapshotIndexChanges(ctx, indexChangeEdges)
		if err != nil || !complete {
			return nil, complete, err
		}
		changed = changes
	}
	if len(changed) > 0 {
		seen := make(map[EdgeID]struct{}, len(ids)+len(changed))
		for _, id := range ids {
			seen[EdgeID(id)] = struct{}{}
		}
		for _, id := range changed {
			if _, exists := seen[id]; !exists {
				ids = append(ids, NodeID(id))
				seen[id] = struct{}{}
			}
		}
	}
	committed := make([]*Edge, 0, len(ids))
	prefix := tx.namespace + ":"
	for _, candidate := range ids {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		id := EdgeID(candidate)
		if !strings.HasPrefix(string(id), prefix) {
			continue
		}
		edge, err := tx.getCommittedEdgeReadLocked(ctx, id, visibleRead)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if relationshipEdgeCarriesValues(edge, relationshipType, properties, values) {
			committed = append(committed, edge)
		}
	}
	tx.observed = true
	edges, err := tx.mergePendingEdgesLocked(ctx, committed, func(edge *Edge) bool {
		return relationshipEdgeCarriesValues(edge, relationshipType, properties, values)
	})
	if err != nil {
		return nil, false, err
	}
	return edges, true, nil
}

// relationshipSnapshotCurrentLocked allows node-only commits beyond BEGIN.
// Reuse the durable cache publication scope: it observes relationship images,
// cascades and raw maintenance, before the native timestamp can become visible.
// Unknown writes invalidate the proof. Check on both sides of the lookup
// because a concurrent relationship commit can change the postings or read-back.
func (tx *BadgerTransaction) relationshipSnapshotCurrentLocked() bool {
	if tx.inflightAtBegin != nil || tx.namespace == "" || tx.readTS.IsZero() || !tx.indexReadVersionAtPinnedCut() || tx.readTS.CommitSequence >= maxMVCCCommitSequence || !tx.badgerReadHeld || tx.engine.visibilityFiltered() {
		return false
	}
	state := &tx.engine.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.relationshipFloor <= tx.badgerReadTs
}
