package storage

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/internal/ctxsort"
)

// propertyIndexRead distinguishes the exact bound filtering of ordered ID APIs
// from group visitation's conservative binary-search bounds. limit<0 snapshots
// every group; a finite limit stops after the group that crosses it. A finite
// limit then truncates the IDs to the limit (PropertyIndexTopK), unless
// keepBoundaryGroup asks for every captured group whole (windowed visits, whose
// caller continues after the last delivered group's key when its filter does
// not fill the page).
type propertyIndexReadMode uint8

const (
	indexValueOrder propertyIndexReadMode = iota
	indexNonNilCandidates
)

type propertyIndexRead struct {
	mode               propertyIndexReadMode
	descending         bool
	limit              int
	bounds             PropertyIndexBounds
	exactBounds        bool
	keepBoundaryGroup  bool
	afterKey           interface{}
	hasAfter           bool
	expectedVersion    propertyIndexVersion
	hasExpectedVersion bool
}

// propertyIndexVersion identifies the committed and pending membership state
// captured by one bounded window. An index replacement changes the pointer.
type propertyIndexVersion struct {
	index           *PropertyIndex
	indexRevision   uint64
	pending         *pendingNodeIndex
	pendingRevision uint64
}

type propertyIndexSnapshot struct {
	version   propertyIndexVersion
	ids       []NodeID
	groupEnds []int
	// groupKeys holds one key of each delivered group when keepBoundaryGroup
	// asks for it, so a windowed visit can report where it stopped.
	groupKeys []interface{}
	// complete reports that the captured groups cover every key the request
	// allows. It is false only when a finite limit stopped the capture before a
	// remaining key; a capture without a limit is always complete.
	complete bool
}

// readPropertyIndexSnapshot is the one ordered membership snapshot owner.
// The attached pending source remains stable through the index capture. All
// schema, pending and index leases end before owned-ID sorting and callbacks.
func (sm *SchemaManager) readPropertyIndexSnapshot(ctx context.Context, label, property string, request propertyIndexRead) (snapshot propertyIndexSnapshot, exists bool, err error) {
	err = func() error {
		if err := sm.mu.RLockContext(ctx); err != nil {
			return err
		}
		idx, found, err := sm.seekablePropertyIndexLocked(ctx, label, property)
		sm.mu.RUnlock()
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
		view, source, err := sm.beginPendingRead(ctx)
		if err != nil {
			return err
		}
		defer endPendingRead(source)
		if request.mode == indexNonNilCandidates {
			if err := idx.mu.RLockContext(ctx); err != nil {
				return err
			}
		} else if err := idx.rLockWithFreshKeys(ctx); err != nil {
			return err
		}
		defer idx.mu.RUnlock()
		exists = true
		version := propertyIndexVersion{
			index:           idx,
			indexRevision:   idx.orderedRevision,
			pending:         view.index,
			pendingRevision: view.propertyRevision(idx.Label, property),
		}
		if request.hasExpectedVersion && request.expectedVersion != version {
			return ErrPropertyIndexWindowChanged
		}
		snapshot, err = idx.snapshotPropertyIndexLocked(ctx, view, property, request)
		if err == nil {
			snapshot.version = version
		}
		return err
	}()
	if err != nil {
		return propertyIndexSnapshot{}, exists, err
	}
	start := 0
	for _, end := range snapshot.groupEnds {
		if err := ctxsort.Sort(ctx, snapshot.ids[start:end], func(a, b NodeID) int { return strings.Compare(string(a), string(b)) }, false); err != nil {
			return propertyIndexSnapshot{}, exists, err
		}
		start = end
	}
	if err := ctx.Err(); err != nil {
		return propertyIndexSnapshot{}, exists, err
	}
	if request.limit >= 0 && len(snapshot.ids) > request.limit && !request.keepBoundaryGroup {
		snapshot.ids = snapshot.ids[:request.limit]
		for i, end := range snapshot.groupEnds {
			if end >= request.limit {
				snapshot.groupEnds[i] = request.limit
				snapshot.groupEnds = snapshot.groupEnds[:i+1]
				break
			}
		}
	}
	return snapshot, exists, nil
}

// skipIndexKeysAfter drops the keys of a sorted view that do not follow the
// continuation key in visit order. A seekable view is ordered by
// compareSchemaIndexValues throughout, so the shared key search finds the
// continuation; unorderable views cannot be searched (propertyIndexKeyRange
// never narrows them either) and scan in visit order.
func skipIndexKeysAfter(keys []interface{}, after interface{}, descending, seekable bool) []interface{} {
	if len(keys) == 0 || after == nil {
		return keys
	}
	if seekable {
		if descending {
			return keys[:propertyIndexKeyPosition(keys, after, true)]
		}
		return keys[propertyIndexKeyPosition(keys, after, false):]
	}
	if descending {
		end := len(keys)
		for end > 0 && compareSchemaIndexValues(keys[end-1], after) >= 0 {
			end--
		}
		return keys[:end]
	}
	start := 0
	for start < len(keys) && compareSchemaIndexValues(keys[start], after) <= 0 {
		start++
	}
	return keys[start:]
}

// walkPropertyIndexKeyGroups visits the equal-valued key groups of the sorted
// key views (committed index keys and pending-only keys) in request order. more
// reports whether keys remain after the delivered group, and group is valid
// only during its callback. The returned keys of a group stay in ascending
// order; a group's member order does not matter because its IDs are sorted by
// identity afterwards.
func walkPropertyIndexKeyGroups(ctx context.Context, committed, pendingOnly []interface{}, descending bool, visit func(group []interface{}, more bool) (bool, error)) error {
	ci, pi := 0, 0
	step := 1
	if descending {
		ci, pi = len(committed)-1, len(pendingOnly)-1
		step = -1
	}
	inOrder := func(a, b interface{}) int {
		order := compareSchemaIndexValues(a, b)
		if descending {
			return -order
		}
		return order
	}
	validCommitted := func() bool { return ci >= 0 && ci < len(committed) }
	validPending := func() bool { return pi >= 0 && pi < len(pendingOnly) }
	keyRun := func(keys []interface{}, start, end int) []interface{} {
		if step > 0 {
			return keys[start:end]
		}
		return keys[end+1 : start+1]
	}
	var combined []interface{}
	for validCommitted() || validPending() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var head interface{}
		switch {
		case validCommitted() && validPending():
			if inOrder(committed[ci], pendingOnly[pi]) <= 0 {
				head = committed[ci]
			} else {
				head = pendingOnly[pi]
			}
		case validCommitted():
			head = committed[ci]
		default:
			head = pendingOnly[pi]
		}
		startC, startP := ci, pi
		for validCommitted() && compareSchemaIndexValues(committed[ci], head) == 0 {
			ci += step
		}
		for validPending() && compareSchemaIndexValues(pendingOnly[pi], head) == 0 {
			pi += step
		}
		var group []interface{}
		switch {
		case pi == startP:
			group = keyRun(committed, startC, ci)
		case ci == startC:
			group = keyRun(pendingOnly, startP, pi)
		default:
			combined = append(combined[:0], keyRun(committed, startC, ci)...)
			combined = append(combined, keyRun(pendingOnly, startP, pi)...)
			group = combined
		}
		keepGoing, err := visit(group, validCommitted() || validPending())
		if err != nil {
			return err
		}
		if !keepGoing {
			return nil
		}
	}
	return nil
}

// snapshotPropertyIndexLocked merges memberships using the same pending view
// as equality seeks. It returns privately owned IDs; no external callback runs
// with any read lease held. Caller owns an index reader and pending lease;
// value-order mode additionally requires a fresh sorted-key cache.
func (idx *PropertyIndex) snapshotPropertyIndexLocked(ctx context.Context, view pendingWriteView, property string, request propertyIndexRead) (propertyIndexSnapshot, error) {
	pending, err := view.propertyEntries(ctx, idx.Label, property)
	if err != nil {
		return propertyIndexSnapshot{}, err
	}
	// keys is candidate mode's single unordered population. Value-order mode
	// keeps its two ascending sorted key views instead: the index's committed
	// keys within bounds and the pending-only keys within bounds. A finite
	// limit walks them lazily, so it copies only the groups it visits rather
	// than every key after the bound (N152-656, N152-919).
	var keys, committed, pendingOnly []interface{}
	seekable := false
	if request.mode == indexNonNilCandidates {
		keys = make([]interface{}, 0, len(idx.values))
		for key, ids := range idx.values {
			if err := ctx.Err(); err != nil {
				return propertyIndexSnapshot{}, err
			}
			if key != nil && len(ids) > 0 {
				keys = append(keys, key)
			}
		}
		for key := range pending {
			if err := ctx.Err(); err != nil {
				return propertyIndexSnapshot{}, err
			}
			if key != nil && len(idx.values[key]) == 0 {
				keys = append(keys, key)
			}
		}
	} else {
		// Exact numeric/string bounds exclude noncomparable memberships. Other
		// ordered reads must decline before any callback, not sort key text.
		exactScalarBounds := request.exactBounds && request.bounds.bounded()
		if !exactScalarBounds {
			if idx.sortedKeyKinds.unordered {
				for key, ids := range idx.values {
					if err := ctx.Err(); err != nil {
						return propertyIndexSnapshot{}, err
					}
					if !unorderedIndexMembership(key) {
						continue
					}
					for _, id := range ids {
						if err := ctx.Err(); err != nil {
							return propertyIndexSnapshot{}, err
						}
						if view.keep(id) {
							return propertyIndexSnapshot{}, ErrPropertyIndexValueOrderUnavailable
						}
					}
				}
			}
			for key, ids := range pending {
				if err := ctx.Err(); err != nil {
					return propertyIndexSnapshot{}, err
				}
				if len(ids) > 0 && unorderedIndexMembership(key) {
					return propertyIndexSnapshot{}, ErrPropertyIndexValueOrderUnavailable
				}
			}
		}
		if len(pending) == 0 {
			committed, _, err = idx.sortedKeyRangeLocked(ctx, request.bounds)
			if err != nil {
				return propertyIndexSnapshot{}, err
			}
			kinds := idx.sortedKeyKinds
			seekable = kinds.hasKeys && (kinds.strings || kinds.numbers)
		} else {
			cached, kinds, err := idx.sortedKeysViewLocked(ctx)
			if err != nil {
				return propertyIndexSnapshot{}, err
			}
			pendingOnly = make([]interface{}, 0, len(pending))
			for key := range pending {
				if err := ctx.Err(); err != nil {
					return propertyIndexSnapshot{}, err
				}
				if key == nil || unorderedIndexMembership(key) || len(idx.values[key]) > 0 {
					continue
				}
				pendingOnly = append(pendingOnly, key)
				isString, isNumber := indexValueKinds(key)
				kinds.strings = kinds.strings && isString
				kinds.numbers = kinds.numbers && isNumber
			}
			kinds.hasKeys = len(cached) > 0 || len(pendingOnly) > 0
			if err := ctxsort.Sort(ctx, pendingOnly, compareSchemaIndexValues, false); err != nil {
				return propertyIndexSnapshot{}, err
			}
			seekable = kinds.hasKeys && (kinds.strings || kinds.numbers)
			// Narrowing each sorted view by the shared kinds selects the same
			// keys as narrowing their union: seekable kinds order every key.
			if committed, _, err = propertyIndexKeyRange(ctx, cached, kinds, request.bounds); err != nil {
				return propertyIndexSnapshot{}, err
			}
			if pendingOnly, _, err = propertyIndexKeyRange(ctx, pendingOnly, kinds, request.bounds); err != nil {
				return propertyIndexSnapshot{}, err
			}
		}
		if request.hasAfter {
			committed = skipIndexKeysAfter(committed, request.afterKey, request.descending, seekable)
			pendingOnly = skipIndexKeysAfter(pendingOnly, request.afterKey, request.descending, seekable)
		}
	}
	capacity := 0
	groupCapacity := 0
	if request.mode == indexNonNilCandidates {
		for _, key := range keys {
			if err := ctx.Err(); err != nil {
				return propertyIndexSnapshot{}, err
			}
			capacity += len(idx.values[key]) + len(pending[key])
		}
	} else {
		groupCapacity = len(committed) + len(pendingOnly)
		if request.limit >= 0 {
			groupCapacity = min(groupCapacity, request.limit)
		} else {
			for _, key := range committed {
				if err := ctx.Err(); err != nil {
					return propertyIndexSnapshot{}, err
				}
				capacity += len(idx.values[key]) + len(pending[key])
			}
			for _, key := range pendingOnly {
				if err := ctx.Err(); err != nil {
					return propertyIndexSnapshot{}, err
				}
				capacity += len(idx.values[key]) + len(pending[key])
			}
		}
	}
	snapshot := propertyIndexSnapshot{groupEnds: make([]int, 0, groupCapacity)}
	if request.groupKeysNeeded() {
		snapshot.groupKeys = make([]interface{}, 0, groupCapacity)
	}
	sized := request.mode == indexNonNilCandidates || request.limit < 0
	if sized {
		snapshot.ids = make([]NodeID, 0, capacity)
	}
	appendGroup := func(group []interface{}) error {
		if !sized {
			// A finite window reserves the complete first group it delivers, so
			// an oversized boundary tie does not grow from the page size.
			size := 0
			for _, key := range group {
				size += len(idx.values[key]) + len(pending[key])
			}
			if size < request.limit {
				size = request.limit
			}
			snapshot.ids = make([]NodeID, 0, size)
			sized = true
		}
		start := len(snapshot.ids)
		for _, key := range group {
			if err := ctx.Err(); err != nil {
				return err
			}
			if request.exactBounds && request.bounds.bounded() && !request.bounds.contains(key) {
				continue
			}
			if view.owner == nil {
				var err error
				snapshot.ids, err = appendIndexNodeIDs(ctx, snapshot.ids, idx.values[key])
				if err != nil {
					return err
				}
			} else {
				for _, id := range idx.values[key] {
					if err := ctx.Err(); err != nil {
						return err
					}
					if view.keep(id) {
						snapshot.ids = append(snapshot.ids, id)
					}
				}
			}
			for _, id := range pending[key] {
				if err := ctx.Err(); err != nil {
					return err
				}
				snapshot.ids = append(snapshot.ids, id)
			}
		}
		if request.mode != indexNonNilCandidates && len(snapshot.ids) > start {
			snapshot.groupEnds = append(snapshot.groupEnds, len(snapshot.ids))
			if request.groupKeysNeeded() {
				snapshot.groupKeys = append(snapshot.groupKeys, group[0])
			}
		}
		return nil
	}
	if request.mode == indexNonNilCandidates {
		if err := appendGroup(keys); err != nil {
			return propertyIndexSnapshot{}, err
		}
		if err := ctx.Err(); err != nil {
			return propertyIndexSnapshot{}, err
		}
		snapshot.complete = true
		return snapshot, nil
	}
	snapshot.complete = true
	err = walkPropertyIndexKeyGroups(ctx, committed, pendingOnly, request.descending, func(group []interface{}, more bool) (bool, error) {
		if err := appendGroup(group); err != nil {
			return false, err
		}
		if request.limit >= 0 && len(snapshot.ids) >= request.limit {
			snapshot.complete = !more
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return propertyIndexSnapshot{}, err
	}
	if err := ctx.Err(); err != nil {
		return propertyIndexSnapshot{}, err
	}
	if snapshot.ids == nil {
		snapshot.ids = []NodeID{}
	}
	return snapshot, nil
}

// groupKeysNeeded reports whether the caller needs the delivered groups' keys
// to report where a windowed visit stopped.
func (request propertyIndexRead) groupKeysNeeded() bool {
	return request.keepBoundaryGroup
}
