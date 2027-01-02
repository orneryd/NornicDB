package storage

import (
	"cmp"
	"context"

	"github.com/orneryd/nornicdb/internal/ctxsort"
)

// TransactionEqualityLookup exposes complete candidates from a transaction's
// pinned label population. False asks the caller to use its normal scan (for
// read-committed views, unkeyable values or populations outside the cache bound).
// Callers still apply their language's complete property/label predicate.
type TransactionEqualityLookup interface {
	LookupNodesByEquality(ctx context.Context, label string, properties map[string]interface{}) ([]*Node, bool, error)
}

type snapshotEqualityPopulation struct {
	index *pendingNodeIndex
	nodes map[NodeID]*Node
}

// LookupNodesByEquality reuses the pinned label reader and the existing
// equality-key index. Only matching candidates escape as copies. Transaction
// writes shadow committed IDs and join through the live pending-node index.
func (tx *BadgerTransaction) LookupNodesByEquality(ctx context.Context, label string, properties map[string]interface{}) ([]*Node, bool, error) {
	nodes, complete, err := tx.lookupNodesByEquality(ctx, label, properties)
	if len(nodes) != 0 {
		tx.mu.Lock()
		defer tx.mu.Unlock()
		for _, node := range nodes {
			tx.markWriteOwnedReadOriginLocked(node)
			if err := tx.noteDeliveredLocked(ctx, node, nil, false); err != nil {
				return nil, false, err
			}
		}
	}
	return nodes, complete, err
}

func (tx *BadgerTransaction) lookupNodesByEquality(ctx context.Context, label string, properties map[string]interface{}) ([]*Node, bool, error) {
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, false, err
	}
	defer tx.mu.Unlock()
	var cancellation bulkReadCancellation
	nowNanos := DecayScoringTime()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, false, err
	}
	if tx.namespace == "" {
		if err := tx.engine.pendingNamespaceConflict(""); err != nil {
			return nil, false, err
		}
	}

	// Comparison reads use the canonical pinned scan without retaining a
	// transaction-local population/index beyond the scoped metadata lease.
	if tx.comparisonRead || tx.snapshotTx == nil || tx.readTS.IsZero() || tx.readsLiveWriteBehindLocked() || len(properties) == 0 {
		return nil, false, nil
	}
	matches := func(node *Node) bool {
		if !hasLabel(node.Labels, label) {
			return false
		}
		for property, value := range properties {
			expected, ok := transactionEqualityKey(value)
			if !ok {
				continue
			}
			actual, ok := transactionEqualityKey(node.Properties[property])
			if !ok || actual != expected {
				return false
			}
		}
		return true
	}
	var refreshedMatches []*Node
	overlayErr := visitRefreshedWriteOwnedReadImagesLocked(ctx, tx.pendingNodes, tx.deletedNodes, &tx.entityLocks.readImages.nodeMetadata, &tx.entityLocks, nodeWriteLockKind, func(ctx context.Context, id NodeID) (*Node, error) {
		return tx.engine.readNodeMetadata(ctx, id, storedRead, nodeItemQueryMetadata)
	}, func(_ NodeID, node *Node) {
		if matches(node) && !tx.engine.filterEntityByDecay(visibleRead, node, nowNanos) {
			refreshedMatches = append(refreshedMatches, copyNode(node))
		}
	})
	if overlayErr != nil {
		return nil, false, overlayErr
	}
	key := snapshotLabelCacheKey{projectionKey: label}
	population := tx.snapshotEquality[key]
	if population != nil && population.index == nil {
		return nil, false, nil
	}
	if population == nil {
		if len(tx.snapshotEquality) >= maxSnapshotProjectedLabelStreams {
			return nil, false, nil
		}
		// Use the same pinned physical label reader as label streaming, but
		// retain only a bounded population. A large/embedded population answers
		// this first probe while scanning, then declines future cached probes.
		population = &snapshotEqualityPopulation{nodes: make(map[NodeID]*Node)}
		var first []*Node
		retainedBytes := 0
		cacheable := true
		keyable := false
		for _, value := range properties {
			if err := cancellation.check(ctx); err != nil {
				return nil, false, err
			}
			if _, ok := transactionEqualityKey(value); ok {
				keyable = true
				break
			}
		}
		if !keyable {
			return nil, false, nil
		}

		// Retain physical membership, then apply the live visibility owner at
		// delivery. A suppressed member may become visible again without any
		// change to the pinned data snapshot. The scan and candidate preparation
		// share the statement lifetime.
		err := tx.engine.streamNodesByLabelFromPhysicalSnapshotAfterRead(ctx, tx.labelScanScopeLocked(), label, tx.withSnapshotViewLocked, nil, "", storedRead, func(node *Node) error {
			if cacheable {
				bytes, ok := snapshotLabelPrefixNodeBytes(node)
				if !ok || len(population.nodes) >= maxSnapshotNodeLabelCacheNodes || bytes > maxSnapshotLabelPrefixBytes-retainedBytes {
					// A population the cache cannot hold is refused, not failed:
					// this probe answers and later ones decline it.
					cacheable = false
					population.nodes = nil
				} else {
					// A sidecar-bearing node must be re-read so embedding
					// hydration runs; the probe is this snapshot's own answer and
					// a probe it cannot answer is a read failure.
					sidecar, probeErr := tx.nodeHasEmbeddingSidecar(ctx, tx.snapshotTx, node.ID)
					if probeErr != nil {
						return probeErr
					}
					if sidecar {
						cacheable = false
						population.nodes = nil
					} else {
						population.nodes[node.ID] = node
						retainedBytes += bytes
					}
				}
			}
			if !tx.committedNodeSupersededLocked(node.ID) && !tx.readsLatestLocked(bufferedNodeEntity, string(node.ID)) && !tx.engine.filterEntityByDecay(visibleRead, node, nowNanos) && matches(node) {
				first = append(first, copyNode(node))
			}
			return nil
		})
		if err != nil {
			return nil, false, err
		}
		if tx.snapshotEquality == nil {
			tx.snapshotEquality = make(map[snapshotLabelCacheKey]*snapshotEqualityPopulation)
		}

		if !cacheable {
			for id, node := range tx.pendingNodes {
				if err := cancellation.check(ctx); err != nil {
					return nil, false, err
				}
				if _, deleted := tx.deletedNodes[id]; !deleted && !tx.engine.filterEntityByDecay(visibleRead, node, nowNanos) && matches(node) {
					first = append(first, copyNode(node))
				}
			}
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
			tx.snapshotEquality[key] = population
			return append(first, refreshedMatches...), true, nil
		}
		population.index = newPendingNodeIndex()
		for _, node := range population.nodes {
			if err := cancellation.check(ctx); err != nil {
				return nil, false, err
			}
			population.index.add(node)
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		tx.snapshotEquality[key] = population
	}
	names := make([]string, 0, len(properties))
	for name := range properties {
		if err := cancellation.check(ctx); err != nil {
			return nil, false, err
		}
		names = append(names, name)
	}
	if err := ctxsort.Sort(ctx, names, cmp.Compare[string], false); err != nil {
		return nil, false, err
	}
	var committed, pending []NodeID
	found := false
	for _, property := range names {
		if err := cancellation.check(ctx); err != nil {
			return nil, false, err
		}
		value, ok := transactionEqualityKey(properties[property])
		if !ok {
			continue
		}
		if _, tracked := population.index.tracked[label][property]; !tracked && len(population.index.tracked[label]) >= maxSnapshotProjectedLabelStreams {
			continue
		}
		if err := population.index.track(ctx, label, property, func(id NodeID) *Node { return population.nodes[id] }); err != nil {
			return nil, false, err
		}
		ids := population.index.byValue[pendingValueKey{label: label, property: property, value: value}]
		staged, err := tx.pendingValueMatchesLocked(ctx, label, property, value)
		if err != nil {
			return nil, false, err
		}
		if !found || len(ids)+len(staged) < len(committed)+len(pending) {
			committed, pending, found = ids, staged, true
		}
	}
	if !found {
		return nil, false, nil
	}
	result := make([]*Node, 0, len(committed)+len(pending)+len(refreshedMatches))
	for _, id := range committed {
		if err := cancellation.check(ctx); err != nil {
			return nil, false, err
		}
		if tx.committedNodeSupersededLocked(id) || tx.readsLatestLocked(bufferedNodeEntity, string(id)) || tx.engine.filterEntityByDecay(visibleRead, population.nodes[id], nowNanos) {
			continue
		}
		result = append(result, copyNode(population.nodes[id]))
	}
	for _, id := range pending {
		if err := cancellation.check(ctx); err != nil {
			return nil, false, err
		}
		if _, deleted := tx.deletedNodes[id]; !deleted && !tx.engine.filterEntityByDecay(visibleRead, tx.pendingNodes[id], nowNanos) {
			result = append(result, copyNode(tx.pendingNodes[id]))
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	return append(result, refreshedMatches...), true, nil
}

// transactionEqualityKey limits pruning to scalar keys whose equality agrees
// with Cypher. Comparable temporal structs and composite values may have a
// different language equality contract, so the caller must evaluate them.
func transactionEqualityKey(value interface{}) (interface{}, bool) {
	switch value.(type) {
	case string, bool:
		return value, true
	default:
		return numericIndexKey(value)
	}
}
