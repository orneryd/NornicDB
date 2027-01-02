package storage

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/internal/ctxsort"
	"github.com/orneryd/nornicdb/pkg/util"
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
	// listed is how many entries the windows before this one have captured.
	listed int
	// tx is the transaction whose view is read (PropertyIndexView), nil for the
	// committed entries.
	tx *transactionIndexEntries
	// unordered is a read whose caller does not rely on the order.
	unordered bool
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
//
// The index's sorted key list is built with no lease held, because writes wait
// for them. A read has it built at most once and then takes its snapshot with
// what has changed since, so writers cannot make it start over (#1693). An index
// that was dropped before the capture has missed writes, so the index is looked
// up once more afterwards.
func (sm *SchemaManager) readPropertyIndexSnapshot(ctx context.Context, label, property string, request propertyIndexRead) (snapshot propertyIndexSnapshot, exists bool, err error) {
	var built, captured *PropertyIndex // the index whose list was built, and the one the snapshot is of
	for {
		if err := sm.mu.RLockContext(ctx); err != nil {
			return propertyIndexSnapshot{}, false, err
		}
		idx, found, err := sm.seekablePropertyIndexLocked(ctx, label, property)
		sm.mu.RUnlock()
		if err != nil || !found {
			return propertyIndexSnapshot{}, false, err
		}
		if idx == captured {
			break
		}
		if request.tx != nil {
			if err := request.tx.prepare(ctx, idx); err != nil {
				return propertyIndexSnapshot{}, false, err
			}
		}
		var needsList bool
		snapshot, needsList, err = sm.capturePropertyIndex(ctx, idx, property, request, built == idx)
		if err != nil {
			return propertyIndexSnapshot{}, true, err
		}
		if !needsList {
			captured = idx
			continue
		}
		built, captured = idx, nil
		if err := idx.refreshSortedKeys(ctx); err != nil {
			return propertyIndexSnapshot{}, true, err
		}
	}
	if !request.tx.certain(captured) {
		return propertyIndexSnapshot{}, false, errTransactionIndexEntriesUnknown
	}
	exists = true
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
// continuation key in visit order.
func skipIndexKeysAfter(keys []interface{}, after interface{}, descending bool) []interface{} {
	if descending {
		return keys[:propertyIndexKeyPosition(keys, after, true)]
	}
	return keys[propertyIndexKeyPosition(keys, after, false):]
}

// capturePropertyIndex takes the snapshot under the pending lease and idx.mu. It
// reports needsList instead if an ordered read must have the sorted key list
// built first. After that (built) the read uses the list with however many keys
// have changed since.
func (sm *SchemaManager) capturePropertyIndex(ctx context.Context, idx *PropertyIndex, property string, request propertyIndexRead, built bool) (snapshot propertyIndexSnapshot, needsList bool, err error) {
	view, source, err := sm.beginPendingRead(ctx)
	if err != nil {
		return propertyIndexSnapshot{}, false, err
	}
	defer endPendingRead(source)
	if built {
		// Waiting writers keep a reader out. One whose list was built takes its
		// turn among them instead and turns the hold into a read hold.
		if err := idx.mu.LockContext(ctx); err != nil {
			return propertyIndexSnapshot{}, false, err
		}
		idx.mu.downgrade()
	} else if err := idx.mu.RLockContext(ctx); err != nil {
		return propertyIndexSnapshot{}, false, err
	}
	defer idx.mu.RUnlock()
	corrected := false
	if request.tx != nil {
		if err := request.tx.open(ctx, idx); err != nil {
			return propertyIndexSnapshot{}, false, err
		}
		corrected = request.tx.corrected
	}
	version := propertyIndexVersion{index: idx}
	if corrected {
		// What a snapshot sees does not change with what is committed or
		// buffered after it.
		view = pendingWriteView{}
	} else {
		version.indexRevision = idx.orderedRevision
		version.pending, version.pendingRevision = view.index, view.propertyRevision(idx.Label, property)
	}
	if request.hasExpectedVersion && request.expectedVersion != version {
		return propertyIndexSnapshot{}, false, ErrPropertyIndexWindowChanged
	}
	usable := idx.sortedKeysCurrentLocked() || built && idx.hasSortedKeysLocked()
	if request.mode != indexNonNilCandidates && !usable {
		return propertyIndexSnapshot{}, true, nil
	}
	snapshot, err = idx.snapshotPropertyIndexLocked(ctx, view, property, request)
	snapshot.version = version
	return snapshot, false, err
}

// walkPropertyIndexKeyGroups visits the equal-valued key groups of sorted key
// views in request order. more reports whether keys remain after the delivered
// group, and group is valid only during its callback. The order of a group's
// keys does not matter because their IDs are sorted by identity afterwards.
func walkPropertyIndexKeyGroups(ctx context.Context, views [][]interface{}, descending bool, visit func(group []interface{}, more bool) (bool, error)) error {
	var group []interface{}
	var cancellation bulkReadCancellation
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var head interface{}
		for _, view := range views {
			if len(view) == 0 {
				continue
			}
			next := view[0]
			if descending {
				next = view[len(view)-1]
			}
			if head != nil {
				if order := compareSchemaIndexValues(next, head); order == 0 || (order < 0) == descending {
					continue
				}
			}
			head = next
		}
		if head == nil {
			return nil
		}
		group = group[:0]
		more := false
		for i, view := range views {
			for len(view) > 0 {
				if err := cancellation.check(ctx); err != nil {
					return err
				}
				at := 0
				if descending {
					at = len(view) - 1
				}
				if key := view[at]; key != head && compareSchemaIndexValues(key, head) != 0 {
					more = true
					break
				}
				group = append(group, view[at])
				if descending {
					view = view[:at]
				} else {
					view = view[1:]
				}
			}
			views[i] = view
		}
		if keepGoing, err := visit(group, more); err != nil || !keepGoing {
			return err
		}
	}
}

// snapshotPropertyIndexLocked merges memberships using the same pending view
// as equality seeks, and what a transaction sees otherwise (request.tx) in the
// same way. It returns privately owned IDs; no external callback runs with any
// read lease held. Caller owns an index reader and pending lease; value-order
// mode additionally requires the sorted key list.
func (idx *PropertyIndex) snapshotPropertyIndexLocked(ctx context.Context, view pendingWriteView, property string, request propertyIndexRead) (propertyIndexSnapshot, error) {
	pending, err := view.propertyEntries(ctx, idx.Label, property)
	if err != nil {
		return propertyIndexSnapshot{}, err
	}
	keep, corrected := view.keep, request.tx != nil && request.tx.corrected
	if corrected {
		keep = request.tx.keep // and view is empty
		if pending, err = request.tx.addTo(ctx, pending, idx, request.bounds); err != nil {
			return propertyIndexSnapshot{}, err
		}
	}
	// keys is candidate mode's single unordered population. Value-order mode
	// keeps ascending sorted key views instead, each within bounds: the
	// index's sorted list, the committed keys noted beside it and the
	// pending-only keys. A finite limit walks them lazily, so it copies only
	// the groups it visits rather than every key after the bound (N152-656,
	// N152-919).
	var keys []interface{}
	var views [][]interface{}
	if request.mode == indexNonNilCandidates {
		if request.tx.exceeds(len(idx.values)) {
			return propertyIndexSnapshot{}, errTransactionIndexEntriesUnknown
		}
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
			// The list and its changes make up all keys but the unorderable ones.
			if len(idx.values) > len(idx.sortedNonNilKeys)-len(idx.keyChanges.removed)+idx.keyChanges.added.count {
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
						if keep(id) {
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
		pendingOnly := make([]interface{}, 0, len(pending))
		for key := range pending {
			if err := ctx.Err(); err != nil {
				return propertyIndexSnapshot{}, err
			}
			if key == nil || unorderedIndexMembership(key) || len(idx.values[key]) > 0 {
				continue
			}
			// A removed key that is still in the list brings its pending nodes.
			if _, listed := idx.keyChanges.removed[key]; listed {
				continue
			}
			pendingOnly = append(pendingOnly, key)
		}
		if err := ctxsort.Sort(ctx, pendingOnly, compareSchemaIndexValues, false); err != nil {
			return propertyIndexSnapshot{}, err
		}
		views = [][]interface{}{idx.sortedNonNilKeys, idx.keyChanges.added.keys(), pendingOnly}
		for i, view := range views {
			if view, err = propertyIndexKeyRange(ctx, view, request.bounds); err != nil {
				return propertyIndexSnapshot{}, err
			}
			if request.hasAfter {
				view = skipIndexKeysAfter(view, request.afterKey, request.descending)
			}
			views[i] = view
		}
		// Keys that lost their nodes must not count as groups that remain: take
		// those the visit reaches last off the list. It passes the others.
		for list := views[0]; len(list) > 0; list = views[0] {
			if err := ctx.Err(); err != nil {
				return propertyIndexSnapshot{}, err
			}
			last, rest := list[len(list)-1], list[:len(list)-1]
			if request.descending {
				last, rest = list[0], list[1:]
			}
			if _, gone := idx.keyChanges.removed[last]; !gone || len(pending[last]) > 0 {
				break
			}
			views[0] = rest
		}
	}
	capacity := 0
	groupCapacity := 0
	if request.mode == indexNonNilCandidates {
		for _, key := range keys {
			if err := ctx.Err(); err != nil {
				return propertyIndexSnapshot{}, err
			}
			if capacity += len(idx.values[key]) + len(pending[key]); request.tx.exceeds(capacity) {
				return propertyIndexSnapshot{}, errTransactionIndexEntriesUnknown
			}
		}
	} else {
		for _, view := range views {
			groupCapacity += len(view)
			if request.limit >= 0 {
				continue
			}
			for _, key := range view {
				if err := ctx.Err(); err != nil {
					return propertyIndexSnapshot{}, err
				}
				if capacity += len(idx.values[key]) + len(pending[key]); request.tx.exceeds(capacity) {
					return propertyIndexSnapshot{}, errTransactionIndexEntriesUnknown
				}
			}
		}
		if request.limit >= 0 {
			groupCapacity = min(groupCapacity, request.limit)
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
			snapshot.ids = make([]NodeID, 0, max(size, util.LimitCap(request.limit)))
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
			if view.owner == nil && !corrected {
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
					if keep(id) {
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
	err = walkPropertyIndexKeyGroups(ctx, views, request.descending, func(group []interface{}, more bool) (bool, error) {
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
