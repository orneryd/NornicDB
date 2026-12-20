package storage

import (
	"context"
	"errors"
)

// ReconcileNodeIndexCandidates repairs a current equality posting for this
// transaction's pinned view. The durable cache scope records every node body
// changed after the physical cut before its index posting is published. A
// changed node is checked through the pinned, projected MVCC reader; ordinary
// candidates remain on the index path. complete is false when the bounded
// scope has forgotten changed IDs, so the caller must use its label scan.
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
	changed, _, complete, err := tx.snapshotIndexChanges(ctx)
	if err != nil || !complete {
		return nil, complete, err
	}
	if len(changed) == 0 {
		return ids, true, ctx.Err()
	}
	changedSet := make(map[NodeID]bool, len(changed))
	for _, id := range changed {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		node, err := tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
		if errors.Is(err, ErrNotFound) {
			changedSet[id] = false
			continue
		}
		if err != nil {
			return nil, false, err
		}
		matches, err := compositeNodeMatches(ctx, node, label, properties, values)
		if err != nil {
			return nil, false, err
		}
		changedSet[id] = matches
	}
	result := make([]NodeID, 0, len(ids)+len(changed))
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
	for _, id := range changed {
		if changedSet[id] {
			if _, present := seen[id]; !present {
				result = append(result, id)
			}
		}
	}
	return result, true, ctx.Err()
}
