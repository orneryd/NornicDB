package storage

import (
	"context"
	"errors"
)

// ErrPropertyIndexWindowChanged means an ordered posting changed between
// bounded windows. The caller must discard its partial result and restart
// from one complete index snapshot to avoid missing a moved entry.
var ErrPropertyIndexWindowChanged = errors.New("property index changed between windows")

// VisitPropertyIndexGroups visits non-null property-index entries in key order.
// Each callback receives the complete group of IDs whose keys compare equally,
// including differently typed numeric keys. Returning false stops the visit.
// IDs within a group are ordered by node identity. The callback runs without
// schema/index locks so it can read nodes or perform index operations safely.
// The return value reports whether the index exists, even when it is empty.
// Unorderable memberships return ErrPropertyIndexValueOrderUnavailable before
// any callback; candidate planners can then order actual values themselves.
//
// Query planners use this to finish a primary-key tie before selecting a page
// by secondary ORDER BY keys. For example, a title index must visit every node
// with the boundary title before choosing the smallest timestamp/ID tuple.
func (sm *SchemaManager) VisitPropertyIndexGroups(ctx context.Context, label, property string, descending bool, visit func([]NodeID) bool) (bool, error) {
	return sm.VisitPropertyIndexGroupsInRange(ctx, label, property, descending, PropertyIndexBounds{}, visit)
}

// VisitPropertyIndexGroupsInRange is VisitPropertyIndexGroups starting and
// ending at bounds: groups whose keys fall outside them are skipped without
// being read, found by binary search (propertyIndexKeyRange). Bounds only skip
// groups that can't match; the caller still tests every visited node.
// ORDER BY … LIMIT under a range or keyset predicate (WHERE n.t > $last …)
// starts at the bound instead of reading the whole index before it (#939).
func (sm *SchemaManager) VisitPropertyIndexGroupsInRange(ctx context.Context, label, property string, descending bool, bounds PropertyIndexBounds, visit func([]NodeID) bool) (bool, error) {
	return sm.PropertyIndexes().VisitGroups(ctx, label, property, descending, bounds, visit)
}

// VisitGroups is VisitPropertyIndexGroupsInRange for the view.
func (v PropertyIndexView) VisitGroups(ctx context.Context, label, property string, descending bool, bounds PropertyIndexBounds, visit func([]NodeID) bool) (bool, error) {
	exists, _, err := v.VisitGroupsWindow(ctx, label, property, descending, bounds, -1, PropertyIndexGroupContinuation{}, visit)
	return exists, err
}

// PropertyIndexGroupContinuation is where a windowed group visit stopped: the
// key value of the last group it delivered. Its zero value starts at the first
// group in visit order. Complete reports that no group remains to visit.
type PropertyIndexGroupContinuation struct {
	key     interface{}
	version propertyIndexVersion
	listed  int // the entries that the windows so far have captured
}

// Complete reports that the visit has no remaining groups to deliver.
func (c PropertyIndexGroupContinuation) Complete() bool {
	return c.key == nil
}

// VisitPropertyIndexGroupsWindow is VisitPropertyIndexGroupsInRange capturing
// only the groups that fit limit index entries: the group that crosses limit
// is delivered whole, so a caller that orders tied rows by secondary keys still
// sees the complete boundary tie. after continues a previous window: every
// group at or before that continuation in visit order is skipped, so a
// continued page neither copies nor delivers an entry twice. The returned
// continuation is Complete when the call delivers every group remaining in
// bounds; otherwise pass it as after to continue the visit. A limit <= 0
// captures every remaining group and always returns a Complete continuation.
//
// The window is captured before any callback runs and the callback runs
// without schema/index locks. A mutation between windows invalidates the
// continuation rather than silently skipping a moved entry. Without such a
// mutation, a page copies only the entries it examines (N152-656, N152-919).
func (sm *SchemaManager) VisitPropertyIndexGroupsWindow(ctx context.Context, label, property string, descending bool, bounds PropertyIndexBounds, limit int, after PropertyIndexGroupContinuation, visit func([]NodeID) bool) (exists bool, next PropertyIndexGroupContinuation, err error) {
	return sm.PropertyIndexes().VisitGroupsWindow(ctx, label, property, descending, bounds, limit, after, visit)
}

// VisitGroupsWindow is VisitPropertyIndexGroupsWindow for the view. At a
// transaction's snapshot no later commit invalidates a continuation.
func (v PropertyIndexView) VisitGroupsWindow(ctx context.Context, label, property string, descending bool, bounds PropertyIndexBounds, limit int, after PropertyIndexGroupContinuation, visit func([]NodeID) bool) (exists bool, next PropertyIndexGroupContinuation, err error) {
	request := propertyIndexRead{
		descending:         descending,
		limit:              limit,
		bounds:             bounds,
		keepBoundaryGroup:  limit > 0,
		afterKey:           after.key,
		hasAfter:           !after.Complete(),
		expectedVersion:    after.version,
		hasExpectedVersion: !after.Complete(),
		listed:             after.listed,
	}
	if limit <= 0 {
		request.limit = -1
		request.keepBoundaryGroup = false
	}
	snapshot, exists, err := v.read(ctx, label, property, request)
	if err != nil {
		return false, PropertyIndexGroupContinuation{}, err
	}
	if !exists {
		return false, PropertyIndexGroupContinuation{}, nil
	}
	start := 0
	for i, end := range snapshot.groupEnds {
		if err := ctx.Err(); err != nil {
			return false, PropertyIndexGroupContinuation{}, err
		}
		stopped := !visit(snapshot.ids[start:end])
		if stopped || i == len(snapshot.groupEnds)-1 {
			if request.limit < 0 || snapshot.complete && i == len(snapshot.groupEnds)-1 {
				return true, PropertyIndexGroupContinuation{}, ctx.Err()
			}
			return true, PropertyIndexGroupContinuation{key: snapshot.groupKeys[i], version: snapshot.version, listed: after.listed + end}, ctx.Err()
		}
		start = end
	}
	if request.limit < 0 || snapshot.complete {
		return true, PropertyIndexGroupContinuation{}, ctx.Err()
	}
	// Captured groups were all delivered but the range continues past them:
	// only a limit stop can leave no delivered group, and that delivers at
	// least the crossing group, so groupKeys has an entry here.
	return true, PropertyIndexGroupContinuation{key: snapshot.groupKeys[len(snapshot.groupKeys)-1], version: snapshot.version, listed: after.listed + len(snapshot.ids)}, ctx.Err()
}
