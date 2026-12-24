package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
)

const (
	indexRepairDeltaSourceChanged = "changed"
	indexRepairDeltaSourceLabel   = "label"
)

// indexRepairKeyDeltaScope is the typed identity of the exact candidate
// population a key delta evaluates. It replaces formatted hot-path stamps.
// Changed-identity deltas are keyed to the queried label's semantic
// publication version, so unrelated commits do not invalidate them; BEGIN
// overlap retains the existing global generation owner. Label-population
// deltas are keyed to their immutable pinned membership and history owners.
type indexRepairKeyDeltaScope struct {
	all              uint64
	readTs           uint64
	nodeGeneration   uint64
	label            indexLabelVersion
	population       *indexRepairLabelPopulation
	history          *indexRepairLabelHistory
	inflightUnproven bool
}

// indexRepairKeyDelta is the transaction-local, key-selective projection of
// the pinned repair candidate population. It maps one canonical equality key
// of the queried label/properties to the candidate node IDs carrying that key.
type indexRepairKeyDelta struct {
	label      string
	properties []string
	source     string
	scope      indexRepairKeyDeltaScope
	// changed retains the immutable complete changed identity population from
	// the snapshot that built this delta. Reusing it through the label's
	// semantic scope avoids re-collecting and sorting the global node scope
	// while preserving incoming-posting filtering and promoted-ID handling.
	changed []NodeID
	buckets map[[32]byte][]NodeID
}

func estimateIndexRepairDeltaBytes(delta *indexRepairKeyDelta) int64 {
	if delta == nil {
		return 0
	}
	bytes := int64(160 + len(delta.label) + len(delta.source))
	for _, property := range delta.properties {
		bytes += int64(16 + len(property))
	}
	if len(delta.changed) > 0 {
		bytes += int64(cap(delta.changed)) * 16
		for _, id := range delta.changed {
			bytes += int64(len(id))
		}
	}
	for _, ids := range delta.buckets {
		bytes += 64 + int64(cap(ids))*16
		for _, id := range ids {
			bytes += int64(len(id))
		}
	}
	return bytes
}

func (tx *BadgerTransaction) releaseIndexRepairDeltaLocked() {
	delta := tx.indexRepairDelta
	if delta == nil {
		return
	}
	tx.indexRepairBytes -= estimateIndexRepairDeltaBytes(delta)
	if tx.indexRepairBytes < 0 {
		tx.indexRepairBytes = 0
	}
	tx.indexRepairDelta = nil
}

func (tx *BadgerTransaction) evictIndexRepairNodeImagesLocked(need int64) {
	if need <= 0 || len(tx.indexRepairNodes) == 0 {
		return
	}
	for id, node := range tx.indexRepairNodes {
		if need <= 0 {
			break
		}
		delete(tx.indexRepairNodes, id)
		bytes := int64(len(id)) + EstimateNodeReadCacheBytes(node) + indexRepairEntryOverhead
		tx.indexRepairBytes -= bytes
		if tx.indexRepairBytes < 0 {
			tx.indexRepairBytes = 0
		}
		need -= bytes
	}
	if len(tx.indexRepairNodes) == 0 {
		tx.indexRepairNodes = nil
	}
}

func decodeIndexRepairHash(hash string) ([32]byte, bool) {
	var decoded [32]byte
	if len(hash) != hex.EncodedLen(len(decoded)) {
		return decoded, false
	}
	if _, err := hex.Decode(decoded[:], []byte(hash)); err != nil {
		return decoded, false
	}
	return decoded, true
}

func indexRepairLookupKeyHash(ctx context.Context, values []interface{}) ([32]byte, bool, error) {
	if len(values) == 0 {
		return [32]byte{}, false, nil
	}
	canonical, ok, err := compositeLookupKeyValues(ctx, values)
	if err != nil || !ok {
		return [32]byte{}, false, err
	}
	for _, value := range canonical {
		if !reflexiveIndexKey(value) {
			return [32]byte{}, false, nil
		}
	}
	key, err := NewCompositeKey(ctx, canonical...)
	if err != nil {
		return [32]byte{}, false, err
	}
	decoded, ok := decodeIndexRepairHash(key.Hash)
	return decoded, ok, nil
}

func indexRepairNodeKeyHash(ctx context.Context, node *Node, properties []string) ([32]byte, bool, error) {
	if node == nil || len(properties) == 0 {
		return [32]byte{}, false, nil
	}
	var fixed [8]interface{}
	canonical := fixed[:0]
	if len(properties) > len(fixed) {
		canonical = make([]interface{}, 0, len(properties))
	}
	for _, property := range properties {
		if err := ctx.Err(); err != nil {
			return [32]byte{}, false, err
		}
		value, exists := node.Properties[property]
		if !exists {
			return [32]byte{}, false, nil
		}
		key, ok, err := indexValueKey(ctx, value)
		if err != nil {
			return [32]byte{}, false, err
		}
		if !ok || !reflexiveIndexKey(key) {
			return [32]byte{}, false, nil
		}
		canonical = append(canonical, key)
	}
	key, err := NewCompositeKey(ctx, canonical...)
	if err != nil {
		return [32]byte{}, false, err
	}
	decoded, ok := decodeIndexRepairHash(key.Hash)
	return decoded, ok, nil
}

func indexRepairDeltaReusable(delta *indexRepairKeyDelta, label string, properties []string, source string, scope indexRepairKeyDeltaScope) bool {
	return delta != nil && delta.source == source && delta.scope == scope &&
		delta.label == label && slices.Equal(delta.properties, properties)
}

func (tx *BadgerTransaction) loadIndexRepairProjectedNodeLocked(ctx context.Context, id NodeID, properties []string, cacheProperty string) (*Node, bool, error) {
	cacheable := cacheProperty != "" && !tx.readsNodeLastCommittedLocked(id)
	if cacheable {
		if node, cached := tx.indexRepairNodes[id]; cached {
			if node == nil {
				return nil, false, nil
			}
			return node, true, nil
		}
	}
	runIndexRepairProjectedReadHook(id)
	node, err := tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, false, err
	}
	if err == nil || errors.Is(err, ErrNotFound) {
		if cacheable {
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
	if errors.Is(err, ErrNotFound) || node == nil {
		return nil, false, nil
	}
	return node, true, nil
}

// buildIndexRepairKeyDeltaLocked evaluates the candidate population once and
// buckets its pinned matching values. The image cache keeps its existing
// lower-priority budget: the delta is charged first and projected images are
// evicted if necessary, so a projected-cache overflow cannot force every
// following key back through all changed bodies.
func (tx *BadgerTransaction) buildIndexRepairKeyDeltaLocked(
	ctx context.Context,
	candidates []NodeID,
	label string,
	properties []string,
	source, cacheProperty string,
	scope indexRepairKeyDeltaScope,
	queryHash [32]byte,
	dedupe bool,
) (*indexRepairKeyDelta, []NodeID, error) {
	delta := &indexRepairKeyDelta{
		label:      label,
		properties: append([]string(nil), properties...),
		source:     source,
		scope:      scope,
	}
	if source == indexRepairDeltaSourceChanged {
		delta.changed = candidates
	}
	var seen map[NodeID]struct{}
	if dedupe {
		seen = make(map[NodeID]struct{}, len(candidates))
	}
	var current []NodeID
	retain := true
	var approximateBytes int64
	for _, id := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		runIndexRepairCandidateHook(id)
		if dedupe {
			if _, duplicate := seen[id]; duplicate {
				continue
			}
			seen[id] = struct{}{}
		}
		if tx.readsNodeLastCommittedLocked(id) {
			continue
		}
		node, present, err := tx.loadIndexRepairProjectedNodeLocked(ctx, id, properties, cacheProperty)
		if err != nil {
			return nil, nil, err
		}
		if !present || label != "" && !hasLabel(node.Labels, label) {
			continue
		}
		hash, ok, err := indexRepairNodeKeyHash(ctx, node, properties)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			continue
		}
		if hash == queryHash {
			current = append(current, id)
		}
		if retain {
			if delta.buckets == nil {
				delta.buckets = make(map[[32]byte][]NodeID)
			}
			ids := delta.buckets[hash]
			if len(ids) == 0 {
				approximateBytes += 64
			}
			ids = append(ids, id)
			delta.buckets[hash] = ids
			approximateBytes += int64(len(id)) + 16
			if approximateBytes > int64(maxIndexRepairCachedBytes) {
				retain = false
				delta.buckets = nil
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if !retain {
		return nil, current, nil
	}
	bytes := estimateIndexRepairDeltaBytes(delta)
	if bytes > int64(maxIndexRepairCachedBytes) {
		return nil, current, nil
	}
	if tx.indexRepairBytes+bytes > int64(maxIndexRepairCachedBytes) {
		tx.evictIndexRepairNodeImagesLocked(tx.indexRepairBytes + bytes - int64(maxIndexRepairCachedBytes))
	}
	if tx.indexRepairBytes+bytes > int64(maxIndexRepairCachedBytes) {
		return nil, current, nil
	}
	tx.indexRepairDelta = delta
	tx.indexRepairBytes += bytes
	return delta, current, nil
}

func indexRepairSortedContains(ids []NodeID, target NodeID) bool {
	_, found := slices.BinarySearch(ids, target)
	return found
}

func mergeIndexRepairSorted(left, right []NodeID) []NodeID {
	if len(right) == 0 {
		return left
	}
	if len(left) == 0 {
		return right
	}
	merged := make([]NodeID, 0, len(left)+len(right))
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		switch {
		case left[i] < right[j]:
			merged = append(merged, left[i])
			i++
		case right[j] < left[i]:
			merged = append(merged, right[j])
			j++
		default:
			merged = append(merged, left[i])
			i++
			j++
		}
	}
	merged = append(merged, left[i:]...)
	merged = append(merged, right[j:]...)
	return merged
}

func (tx *BadgerTransaction) repairChangedIndexBatchLocked(ctx context.Context, ids, changed []NodeID, label string, properties []string, values []interface{}, cacheProperty string) ([]NodeID, error) {
	matched, changedSet, err := tx.repairNodeIndexBatchLocked(ctx, changed, label, properties, values, cacheProperty, true)
	if err != nil {
		return nil, err
	}
	result := make([]NodeID, 0, len(ids))
	seen := make(map[NodeID]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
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
	return result, nil
}

func (tx *BadgerTransaction) reconcileNodeIndexFromChangedDeltaLocked(
	ctx context.Context,
	ids, changed []NodeID,
	label string,
	properties []string,
	values []interface{},
	cacheProperty string,
	scope indexRepairKeyDeltaScope,
) ([]NodeID, error) {
	n := len(values)
	if n == 0 || n > len(properties) {
		return tx.repairChangedIndexBatchLocked(ctx, ids, changed, label, properties, values, cacheProperty)
	}
	queryHash, hashable, err := indexRepairLookupKeyHash(ctx, values)
	if err != nil {
		return nil, err
	}
	if !hashable {
		return tx.repairChangedIndexBatchLocked(ctx, ids, changed, label, properties, values, cacheProperty)
	}
	props := properties[:n]
	var matched []NodeID
	delta := tx.indexRepairDelta
	if indexRepairDeltaReusable(delta, label, props, indexRepairDeltaSourceChanged, scope) {
		matched = delta.buckets[queryHash]
	} else {
		if delta != nil {
			tx.releaseIndexRepairDeltaLocked()
		}
		built, current, err := tx.buildIndexRepairKeyDeltaLocked(
			ctx, changed, label, props, indexRepairDeltaSourceChanged, cacheProperty, scope, queryHash, false)
		if err != nil {
			return nil, err
		}
		if built != nil {
			matched = built.buckets[queryHash]
		} else {
			matched = current
		}
	}
	return tx.finishChangedIndexDeltaLocked(ctx, ids, changed, label, properties, values, cacheProperty, matched)
}

// finishChangedIndexDeltaLocked applies promoted-node handling and incoming
// posting filtering to an already evaluated changed-ID match set. changed is
// the complete retained population the delta was built from, never a newer
// unrelated global collection.
func (tx *BadgerTransaction) finishChangedIndexDeltaLocked(
	ctx context.Context,
	ids, changed []NodeID,
	label string,
	properties []string,
	values []interface{},
	cacheProperty string,
	matched []NodeID,
) ([]NodeID, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	promoted := tx.promotedNodeReadIDsLocked()
	if len(promoted) > 0 {
		filtered := make([]NodeID, 0, len(matched))
		for _, id := range matched {
			if !tx.readsNodeLastCommittedLocked(id) {
				filtered = append(filtered, id)
			}
		}
		matched = filtered
		var promotedChanged []NodeID
		for _, id := range promoted {
			if indexRepairSortedContains(changed, id) {
				promotedChanged = append(promotedChanged, id)
			}
		}
		if len(promotedChanged) > 0 {
			direct, _, err := tx.repairNodeIndexBatchLocked(ctx, promotedChanged, label, properties, values, cacheProperty, false)
			if err != nil {
				return nil, err
			}
			if len(direct) > 0 {
				slices.Sort(direct)
				matched = mergeIndexRepairSorted(matched, direct)
			}
		}
	}
	matchedContains := func(id NodeID) bool {
		if len(matched) == 0 {
			return false
		}
		return indexRepairSortedContains(matched, id)
	}
	result := make([]NodeID, 0, len(ids))
	seen := make(map[NodeID]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if indexRepairSortedContains(changed, id) && !matchedContains(id) {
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
	return result, ctx.Err()
}

// reusedChangedIndexDeltaMatchLocked reuses the complete retained changed-ID
// population through the current semantic label proof before a global scope
// collection. It samples the durable state under its lock so a relevant
// publication after the initial probe forces the normal rebuilt path. BEGIN
// overlap and unnamed-label repairs keep their existing exact global owner.
func (tx *BadgerTransaction) reusedChangedIndexDeltaMatchLocked(
	ctx context.Context,
	label string,
	properties []string,
	values []interface{},
) ([]NodeID, []NodeID, bool, error) {
	if tx.inflightAtBegin != nil || label == "" || tx.indexRepairDelta == nil {
		return nil, nil, false, nil
	}
	n := len(values)
	if n == 0 || n > len(properties) {
		return nil, nil, false, nil
	}
	props := properties[:n]
	state := &tx.engine.durableCaches
	state.mu.Lock()
	floor := max(state.indexPrunedThrough, state.indexUncertainThrough)
	if tx.badgerReadTs < floor {
		state.mu.Unlock()
		return nil, nil, false, nil
	}
	version := state.semanticLabelVersion(tx.namespace, label)
	state.mu.Unlock()
	scope := indexRepairKeyDeltaScope{all: floor, readTs: tx.badgerReadTs, label: version}
	delta := tx.indexRepairDelta
	if delta == nil || delta.source != indexRepairDeltaSourceChanged ||
		!indexRepairDeltaReusable(delta, label, props, indexRepairDeltaSourceChanged, scope) ||
		len(delta.changed) == 0 {
		return nil, nil, false, nil
	}
	queryHash, hashable, err := indexRepairLookupKeyHash(ctx, values)
	if err != nil || !hashable {
		return nil, nil, false, err
	}
	return delta.buckets[queryHash], delta.changed, true, nil
}

func (tx *BadgerTransaction) reconcileNodeIndexFromSnapshotLabelDeltaLocked(
	ctx context.Context,
	ids, candidates []NodeID,
	label string,
	properties []string,
	values []interface{},
	cacheProperty string,
	scope indexRepairKeyDeltaScope,
) ([]NodeID, bool, error) {
	n := len(values)
	var matches []NodeID
	useDelta := false
	if n > 0 && n <= len(properties) {
		queryHash, hashable, err := indexRepairLookupKeyHash(ctx, values)
		if err != nil {
			return nil, false, err
		}
		if hashable {
			props := properties[:n]
			delta := tx.indexRepairDelta
			var baseMatches []NodeID
			if indexRepairDeltaReusable(delta, label, props, indexRepairDeltaSourceLabel, scope) {
				baseMatches = delta.buckets[queryHash]
			} else {
				if delta != nil {
					tx.releaseIndexRepairDeltaLocked()
				}
				built, current, err := tx.buildIndexRepairKeyDeltaLocked(
					ctx, candidates, label, props, indexRepairDeltaSourceLabel, cacheProperty, scope, queryHash, true)
				if err != nil {
					return nil, false, err
				}
				if built != nil {
					baseMatches = built.buckets[queryHash]
				} else {
					baseMatches = current
				}
			}
			promoted := tx.promotedNodeReadIDsLocked()
			if len(promoted) == 0 {
				matches = slices.Clone(baseMatches)
			} else {
				filtered := make([]NodeID, 0, len(baseMatches))
				for _, id := range baseMatches {
					if !tx.readsNodeLastCommittedLocked(id) {
						filtered = append(filtered, id)
					}
				}
				direct, _, err := tx.repairNodeIndexBatchLocked(ctx, promoted, label, properties, values, cacheProperty, false)
				if err != nil {
					return nil, false, err
				}
				matches = append(filtered, direct...)
			}
			useDelta = true
		}
	}
	if !useDelta {
		promoted := tx.promotedNodeReadIDsLocked()
		all := make([]NodeID, 0, len(candidates)+len(promoted))
		all = append(all, candidates...)
		all = append(all, promoted...)
		var err error
		matches, _, err = tx.repairNodeIndexBatchLocked(ctx, all, label, properties, values, cacheProperty, false)
		if err != nil {
			return nil, false, err
		}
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

// filterIndexRepairUnchangedLabelInputLocked applies the transaction's own
// staged-node input contract when the queried label has no committed changes
// after the pinned cut. Committed postings remain the proof; only incoming
// IDs naming own staged/deleted nodes need their pending or pinned image
// checked.
func (tx *BadgerTransaction) filterIndexRepairUnchangedLabelInputLocked(
	ctx context.Context,
	ids []NodeID,
	label string,
	properties []string,
	values []interface{},
) ([]NodeID, error) {
	if len(ids) == 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return ids, nil
	}
	if len(tx.pendingNodes) == 0 && len(tx.deletedNodes) == 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return ids, nil
	}
	overlap := false
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, pending := tx.pendingNodes[id]; pending {
			overlap = true
			break
		}
		if _, deleted := tx.deletedNodes[id]; deleted {
			overlap = true
			break
		}
	}
	if !overlap {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return ids, nil
	}
	result := make([]NodeID, 0, len(ids))
	seen := make(map[NodeID]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, duplicate := seen[id]; duplicate {
			continue
		}
		kept := true
		if pending := tx.pendingNodes[id]; pending != nil {
			matched, err := compositeNodeMatches(ctx, pending, label, properties, values)
			if err != nil {
				return nil, err
			}
			if matched {
				kept = true
			} else {
				kept = false
				runIndexRepairProjectedReadHook(id)
				node, committedErr := tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
				if committedErr == nil {
					committedMatch, err := compositeNodeMatches(ctx, node, label, properties, values)
					if err != nil {
						return nil, err
					}
					kept = committedMatch
				} else if !errors.Is(committedErr, ErrNotFound) {
					return nil, committedErr
				}
			}
		} else if _, deleted := tx.deletedNodes[id]; deleted {
			kept = false
			runIndexRepairProjectedReadHook(id)
			node, committedErr := tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
			if committedErr == nil {
				committedMatch, err := compositeNodeMatches(ctx, node, label, properties, values)
				if err != nil {
					return nil, err
				}
				kept = committedMatch
			} else if !errors.Is(committedErr, ErrNotFound) {
				return nil, committedErr
			}
		}
		if kept {
			result = append(result, id)
			seen[id] = struct{}{}
		}
	}
	return result, ctx.Err()
}
