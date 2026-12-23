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
	changed, _, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes)
	if err != nil || !complete {
		return nil, complete, err
	}
	if len(changed) == 0 {
		return ids, true, ctx.Err()
	}
	// The repair's physical change scope can be the same for hundreds of
	// equality seeks in one transaction. Its pinned historical images cannot
	// change, but the queried property can. Cache only one projected property
	// at a time and bound retained images so wide properties do not turn an
	// indexed read into an unbounded transaction allocation.
	cacheProperty := ""
	if len(properties) == 1 {
		cacheProperty = properties[0]
		if tx.indexRepairProperty != cacheProperty {
			tx.indexRepairProperty = cacheProperty
			tx.indexRepairNodes = nil
			tx.indexRepairBytes = 0
		}
	}
	changedSet := make(map[NodeID]bool, len(changed))
	for _, id := range changed {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		var node *Node
		var err error
		cached := false
		// A write lock can promote this one node to last-committed reads
		// after an earlier seek cached its pinned image. It must bypass that
		// image so the lookup follows the same read rule as GetNode.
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
		if errors.Is(err, ErrNotFound) {
			changedSet[id] = false
			continue
		}
		if cached && node == nil {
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
