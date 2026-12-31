package storage

import "context"

// Equality-index entry maintenance: the one owner of how a node is moved
// between the entries of a CompositeIndex.
//
// Every node write moves the node from its old entries to its new ones with
// ReplaceNode, under one hold of idx.mu. A reader therefore sees either the
// old entries or the new ones, never neither: removing and re-inserting in two
// lock sections let a concurrent seek miss a node whose key never changed.
// An entry whose key is unchanged is never removed.
//
// IndexNode and RemoveNode remain the one-sided entry points for maintenance
// that has only one side (filing a value an index build or backfill carries
// directly, and removing an entry with no replacement image); a write that has
// both images uses ReplaceNode so the shared keys stay in place.

// ReplaceNode moves a node from the entries of oldProperties to those of
// newProperties atomically for readers. Nil properties file nothing: pass nil
// old properties for a node the index did not cover, and nil new properties
// for one it no longer covers. Entries both sides share stay in place; the new
// entries are always (re)filed, so a node missing from the index is repaired.
//
// ctx is the lifetime of the write that moved the node: idx.mu admission and
// every canonical key of both sides are prepared before the first posting
// changes, so a cancelled or failed preparation moves nothing and leaves the
// values, full and prefix populations, dirty flag and fill state untouched.
func (idx *CompositeIndex) ReplaceNode(ctx context.Context, nodeID NodeID, oldProperties, newProperties map[string]interface{}) error {
	return idx.replaceNode(ctx, nodeID, oldProperties, newProperties, nodeIndexChanges{})
}

// replaceNode is ReplaceNode for a published commit. changes keeps what the
// commit alters for the open transactions that are older than it.
func (idx *CompositeIndex) replaceNode(ctx context.Context, nodeID NodeID, oldProperties, newProperties map[string]interface{}, changes nodeIndexChanges) error {
	if err := idx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer idx.mu.Unlock()
	var oldKeys, newKeys preparedCompositeNodeKeys
	if err := idx.prepareNodeKeys(ctx, oldProperties, &oldKeys); err != nil {
		return err
	}
	if err := idx.prepareNodeKeys(ctx, newProperties, &newKeys); err != nil {
		return err
	}

	if len(idx.Properties) > 1 {
		idx.compositeOrderMutationLocked(nodeID, &oldKeys, &newKeys, oldProperties, newProperties)
	}
	if changes.history == nil {
		idx.moveNodeKeysLocked(nodeID, &oldKeys, &newKeys)
		return nil
	}
	listed := idx.listedLocked(&newKeys)
	idx.moveNodeKeysLocked(nodeID, &oldKeys, &newKeys)
	changes.note(idx, nodeID, &oldKeys, &newKeys, idx.listedLocked(&newKeys) > listed)
	return nil
}

// moveNodeKeysLocked is ReplaceNode's change of the postings, after both sides'
// keys are prepared. The caller holds idx.mu.
func (idx *CompositeIndex) moveNodeKeysLocked(nodeID NodeID, oldKeys, newKeys *preparedCompositeNodeKeys) {
	if len(idx.Properties) == 1 {
		if oldKeys.hasValue && (!newKeys.hasValue || oldKeys.value != newKeys.value) {
			idx.unfileValueLocked(nodeID, oldKeys.value)
		}
		if newKeys.hasValue {
			idx.fileValueLocked(nodeID, newKeys.value)
		}
		return
	}

	// Prefixes the two sides share are the same entries on both sides, and so
	// is the full key of two complete key sets whose every value matches.
	shared := 0
	for shared < oldKeys.prefixCount && shared < newKeys.prefixCount &&
		preparedPrefixHash(oldKeys, shared) == preparedPrefixHash(newKeys, shared) {
		shared++
	}
	idx.removeNodeKeysLocked(nodeID, oldKeys, shared)
	idx.applyNodeKeysLocked(nodeID, newKeys)
}

// preparedPrefixHash is the i-th prepared leading-prefix key hash: the fixed
// slots first, then the overflow of an index with more properties than them.
func preparedPrefixHash(keys *preparedCompositeNodeKeys, i int) string {
	if i < len(keys.prefixHashes) {
		return keys.prefixHashes[i]
	}
	return keys.prefixOverflow[i-len(keys.prefixHashes)]
}

// Keep small (especially unique) postings slice-only. The original slice
// remains authoritative for lookup order, including after a schema clone.
const sharedPostingThreshold = 64

// fileValueLocked files nodeID under an arity-1 key. The caller holds idx.mu.
func (idx *CompositeIndex) fileValueLocked(nodeID NodeID, valueKey interface{}) {
	if idx.values == nil {
		idx.values = make(map[interface{}][]NodeID)
	}
	before, filed := filePosting(idx.values, &idx.sharedValues, valueKey, nodeID)
	if filed {
		idx.orderedRevision++
	}
	if before == 0 {
		idx.noteKeyChangeLocked(valueKey, true)
	}
}

// filePosting adds nodeID to the end of key's posting unless it is in it, and
// returns the length the posting had. Filing into a posting that has reached
// sharedPostingThreshold asks its set in shared instead of every node in it.
func filePosting[Key comparable](postings map[Key][]NodeID, shared *map[Key]map[NodeID]struct{}, key Key, nodeID NodeID) (before int, filed bool) {
	ids := postings[key]
	members := (*shared)[key]
	if members == nil {
		if len(ids) < sharedPostingThreshold {
			updated := appendUnique(ids, nodeID)
			postings[key] = updated
			return len(ids), len(updated) != len(ids)
		}
		members = make(map[NodeID]struct{}, len(ids))
		for _, id := range ids {
			members[id] = struct{}{}
		}
		if *shared == nil {
			*shared = make(map[Key]map[NodeID]struct{})
		}
		(*shared)[key] = members
	}
	if _, present := members[nodeID]; present {
		return len(ids), false
	}
	postings[key] = append(ids, nodeID)
	members[nodeID] = struct{}{}
	return len(ids), true
}

// unfileValueLocked removes nodeID from an arity-1 key. The caller holds idx.mu.
func (idx *CompositeIndex) unfileValueLocked(nodeID NodeID, valueKey interface{}) {
	unfiled, emptied := unfilePosting(idx.values, idx.sharedValues, valueKey, nodeID)
	if unfiled {
		idx.orderedRevision++
	}
	if emptied {
		idx.noteKeyChangeLocked(valueKey, false)
	}
}

// unfilePosting removes nodeID from key's posting and from its set in shared,
// and deletes a posting that is left empty.
func unfilePosting[Key comparable](postings map[Key][]NodeID, shared map[Key]map[NodeID]struct{}, key Key, nodeID NodeID) (unfiled, emptied bool) {
	ids, exists := postings[key]
	if !exists {
		return false, false
	}
	previous := len(ids)
	ids = removeNodeID(ids, nodeID)
	if members := shared[key]; members != nil {
		delete(members, nodeID)
		// Avoid rebuilding the set when occupancy fluctuates near promotion.
		if len(ids) < sharedPostingThreshold/2 {
			delete(shared, key)
		}
	}
	if len(ids) == 0 {
		delete(postings, key)
	} else {
		postings[key] = ids
	}
	return len(ids) < previous, len(ids) == 0
}
