package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func collectWindowGroups(t *testing.T, sm *SchemaManager, descending bool, bounds PropertyIndexBounds, limit int, after PropertyIndexGroupContinuation) (exists bool, next PropertyIndexGroupContinuation, groups [][]NodeID) {
	t.Helper()
	exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", descending, bounds, limit, after, func(ids []NodeID) bool {
		groups = append(groups, append([]NodeID(nil), ids...))
		return true
	})
	require.NoError(t, err)
	return exists, next, groups
}

// TestVisitPropertyIndexGroupsWindowCompletesBoundaryGroups: a finite window
// stops after the group that crosses its limit and delivers that group whole
// in both directions, reporting whether groups remain beyond it.
func TestVisitPropertyIndexGroupsWindowCompletesBoundaryGroups(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
	// One clock time of two days is two keys that sort alike.
	clock := func(day, hour int) interface{} {
		return indexOrderTestTemporal{"local-time", time.Date(2026, 1, day, hour, 0, 0, 0, time.UTC)}
	}
	for _, entry := range []struct {
		id    NodeID
		value interface{}
	}{
		{"a", clock(3, 9)}, {"b", clock(1, 10)}, {"c", clock(2, 10)}, {"d", clock(1, 11)}, {"null", nil},
	} {
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", entry.id, entry.value))
	}
	for _, test := range []struct {
		name       string
		descending bool
		limit      int
		complete   bool
		want       [][]NodeID
	}{
		{"first group", false, 1, false, [][]NodeID{{"a"}}},
		{"crossing group whole", false, 2, false, [][]NodeID{{"a"}, {"b", "c"}}},
		{"exact entries", false, 3, false, [][]NodeID{{"a"}, {"b", "c"}}},
		{"whole range", false, 4, true, [][]NodeID{{"a"}, {"b", "c"}, {"d"}}},
		{"unbounded", false, -1, true, [][]NodeID{{"a"}, {"b", "c"}, {"d"}}},
		{"descending crossing group whole", true, 2, false, [][]NodeID{{"d"}, {"b", "c"}}},
		{"descending whole range", true, 4, true, [][]NodeID{{"d"}, {"b", "c"}, {"a"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			exists, next, groups := collectWindowGroups(t, sm, test.descending, PropertyIndexBounds{}, test.limit, PropertyIndexGroupContinuation{})
			require.True(t, exists)
			require.Equal(t, test.complete, next.Complete())
			require.Equal(t, test.want, groups)
			// VisitPropertyIndexGroupsInRange still reads every group.
			var all [][]NodeID
			exists, err := sm.VisitPropertyIndexGroupsInRange(t.Context(), "Item", "rank", test.descending, PropertyIndexBounds{}, func(ids []NodeID) bool {
				all = append(all, append([]NodeID(nil), ids...))
				return true
			})
			require.NoError(t, err)
			require.True(t, exists)
			wantAll := [][]NodeID{{"a"}, {"b", "c"}, {"d"}}
			if test.descending {
				wantAll = [][]NodeID{{"d"}, {"b", "c"}, {"a"}}
			}
			require.Equal(t, wantAll, all)
		})
	}

	// A continuation delivers the groups after the one it names, without
	// repeating that group, and the final continuation is Complete.
	var paged [][]NodeID
	after := PropertyIndexGroupContinuation{}
	for steps := 0; ; steps++ {
		require.Less(t, steps, 10, "continuation must advance")
		exists, next, groups := collectWindowGroups(t, sm, false, PropertyIndexBounds{}, 1, after)
		require.True(t, exists)
		paged = append(paged, groups...)
		if next.Complete() {
			break
		}
		after = next
	}
	require.Equal(t, [][]NodeID{{"a"}, {"b", "c"}, {"d"}}, paged)

	// A visitor that stops inside a captured window leaves a continuation
	// after the group it saw; continuing delivers only the groups that follow.
	var first [][]NodeID
	exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 10, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
		first = append(first, append([]NodeID(nil), ids...))
		return false
	})
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, [][]NodeID{{"a"}}, first)
	require.False(t, next.Complete())
	exists, next, rest := collectWindowGroups(t, sm, false, PropertyIndexBounds{}, 10, next)
	require.True(t, exists)
	require.Equal(t, [][]NodeID{{"b", "c"}, {"d"}}, rest)
	require.True(t, next.Complete())
	// Stopping at the last group of a complete capture leaves nothing to continue.
	var upToLast [][]NodeID
	exists, next, err = sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 10, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
		upToLast = append(upToLast, append([]NodeID(nil), ids...))
		return len(upToLast) < 3
	})
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, [][]NodeID{{"a"}, {"b", "c"}, {"d"}}, upToLast)
	require.True(t, next.Complete(), "stopping at the last captured group leaves no continuation")

	// Bounds narrow the window: it starts at the first group within them.
	numeric := NewSchemaManager()
	require.NoError(t, numeric.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
	for i, id := range []NodeID{"a", "b", "c"} {
		require.NoError(t, numeric.PropertyIndexInsert("Item", "rank", id, int64(i+1)))
	}
	for _, descending := range []bool{false, true} {
		var groups [][]NodeID
		exists, next, err := numeric.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", descending,
			PropertyIndexBounds{Lower: int64(2), HasLower: true, LowerInclusive: true}, 1, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
				groups = append(groups, append([]NodeID(nil), ids...))
				return false
			})
		require.NoError(t, err)
		require.True(t, exists)
		require.False(t, next.Complete(), "a visitor stop before the last group leaves a continuation")
		wantFirst := []NodeID{"b"}
		if descending {
			wantFirst = []NodeID{"c"}
		}
		require.Equal(t, [][]NodeID{wantFirst}, groups)
	}
	// A missing index reports no index and a Complete continuation.
	exists, next, err = sm.VisitPropertyIndexGroupsWindow(t.Context(), "Missing", "rank", false, PropertyIndexBounds{}, 1, PropertyIndexGroupContinuation{}, func([]NodeID) bool { return true })
	require.NoError(t, err)
	require.False(t, exists)
	require.True(t, next.Complete())
}

// TestVisitPropertyIndexGroupsWindowSnapshotsBeforeCallbacks: a window is
// captured before any callback runs, so index and pending mutations during a
// callback cannot move an ID into a group that has yet to be visited, and the
// callback runs without schema, pending or index locks.
func TestVisitPropertyIndexGroupsWindowSnapshotsBeforeCallbacks(t *testing.T) {
	t.Run("committed index mutation", func(t *testing.T) {
		sm := NewSchemaManager()
		require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
		for _, entry := range []struct {
			id    NodeID
			value int64
		}{{"x", 1}, {"y", 2}, {"z", 3}} {
			require.NoError(t, sm.PropertyIndexInsert("Item", "rank", entry.id, entry.value))
		}
		var visited []NodeID
		group := 0
		exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 10, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
			visited = append(visited, ids...)
			if group == 0 {
				require.NoError(t, sm.PropertyIndexDelete("Item", "rank", "x", int64(1)))
				require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "x", int64(2)))
			}
			group++
			return true
		})
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, []NodeID{"x", "y", "z"}, visited)
		require.True(t, next.Complete())
	})

	t.Run("pending mutation and released leases", func(t *testing.T) {
		sm := NewSchemaManager()
		require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "test:one", int64(1)))
		w := &WriteBehindBuffer{active: newCommitBuffer()}
		sm.attachPendingWrites(w, "test")
		w.AppendCommit(bufferedCommit{ops: []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:two", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": int64(2)}}}}})
		idx, exists, err := sm.GetPropertyIndex(t.Context(), "Item", "rank")
		require.NoError(t, err)
		require.True(t, exists)
		var groups [][]NodeID
		exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 10, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
			for _, mu := range []*contextRWMutex{&sm.mu, &w.mu, &idx.mu} {
				acquired := mu.TryLock()
				if acquired {
					mu.Unlock()
				}
				require.True(t, acquired, "callback cannot retain schema, pending, or index reader")
			}
			groups = append(groups, append([]NodeID(nil), ids...))
			if len(groups) == 1 {
				w.AppendCommit(bufferedCommit{ops: []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:three", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": int64(3)}}}}})
			}
			return true
		})
		require.NoError(t, err)
		require.True(t, exists)
		require.True(t, next.Complete())
		require.Equal(t, [][]NodeID{{"test:one"}, {"test:two"}}, groups, "membership was captured before callback mutation")
	})

	t.Run("pending entries merge in key order through the window", func(t *testing.T) {
		sm := NewSchemaManager()
		require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
		for _, entry := range []struct {
			id    NodeID
			value int64
		}{{"test:committed-1", 1}, {"test:committed-3", 3}, {"test:committed-5", 5}} {
			require.NoError(t, sm.PropertyIndexInsert("Item", "rank", entry.id, entry.value))
		}
		w := &WriteBehindBuffer{active: newCommitBuffer()}
		sm.attachPendingWrites(w, "test")
		w.AppendCommit(bufferedCommit{ops: []Operation{
			{Type: OpCreateNode, Node: &Node{ID: "test:pending-2", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": int64(2)}}},
			{Type: OpCreateNode, Node: &Node{ID: "test:pending-4", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": int64(4)}}},
		}})
		for _, test := range []struct {
			limit    int
			complete bool
			want     [][]NodeID
		}{
			{2, false, [][]NodeID{{"test:committed-1"}, {"test:pending-2"}}},
			{4, false, [][]NodeID{{"test:committed-1"}, {"test:pending-2"}, {"test:committed-3"}, {"test:pending-4"}}},
			{5, true, [][]NodeID{{"test:committed-1"}, {"test:pending-2"}, {"test:committed-3"}, {"test:pending-4"}, {"test:committed-5"}}},
		} {
			exists, next, groups := collectWindowGroups(t, sm, false, PropertyIndexBounds{}, test.limit, PropertyIndexGroupContinuation{})
			require.True(t, exists)
			require.Equal(t, test.complete, next.Complete())
			require.Equal(t, test.want, groups)
		}
		var paged [][]NodeID
		after := PropertyIndexGroupContinuation{}
		for steps := 0; ; steps++ {
			require.Less(t, steps, 10, "continuation must advance")
			exists, next, groups := collectWindowGroups(t, sm, false, PropertyIndexBounds{}, 1, after)
			require.True(t, exists)
			paged = append(paged, groups...)
			if next.Complete() {
				break
			}
			after = next
		}
		require.Equal(t, [][]NodeID{{"test:committed-1"}, {"test:pending-2"}, {"test:committed-3"}, {"test:pending-4"}, {"test:committed-5"}}, paged)
	})
}

// TestVisitPropertyIndexGroupsWindowCopiesOnlyWindow: a finite window copies
// only the groups it delivers. The captured index work stays far below the
// entries after the bound, so a context that cancels after a small poll budget
// completes unharmed (N152-656, N152-919).
func TestVisitPropertyIndexGroupsWindowCopiesOnlyWindow(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
	const count = 4096
	for i := range count {
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", NodeID(fmt.Sprintf("test:n%04d", i)), int64(i)))
	}
	// Warm the sorted-key cache, which is built once for the index.
	var warmed int
	exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 1, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
		warmed += len(ids)
		return true
	})
	require.NoError(t, err)
	require.True(t, exists)
	require.False(t, next.Complete())
	require.Equal(t, 1, warmed)

	bounds := PropertyIndexBounds{Lower: int64(2048), HasLower: true}
	ctx := newIndexPollCancelContext(t, 1000)
	var groups [][]NodeID
	exists, next, err = sm.VisitPropertyIndexGroupsWindow(ctx, "Item", "rank", false, bounds, 3, PropertyIndexGroupContinuation{}, func(ids []NodeID) bool {
		groups = append(groups, append([]NodeID(nil), ids...))
		return true
	})
	require.NoError(t, err)
	require.True(t, exists)
	require.False(t, next.Complete())
	require.Equal(t, [][]NodeID{{"test:n2049"}, {"test:n2050"}, {"test:n2051"}}, groups)

	// Continuing from that position copies only the next window's groups,
	// again far below the entries after the bound.
	ctx = newIndexPollCancelContext(t, 1000)
	var continued [][]NodeID
	exists, next, err = sm.VisitPropertyIndexGroupsWindow(ctx, "Item", "rank", false, bounds, 2, next, func(ids []NodeID) bool {
		continued = append(continued, append([]NodeID(nil), ids...))
		return true
	})
	require.NoError(t, err)
	require.True(t, exists)
	require.False(t, next.Complete())
	require.Equal(t, [][]NodeID{{"test:n2052"}, {"test:n2053"}}, continued)

	// The final window reports completion once no key remains after it.
	tail := PropertyIndexBounds{Lower: int64(count - 4), HasLower: true}
	exists, next, err = sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, tail, 2, PropertyIndexGroupContinuation{}, func([]NodeID) bool { return true })
	require.NoError(t, err)
	require.True(t, exists)
	require.False(t, next.Complete())
	exists, next, err = sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, tail, 2, next, func([]NodeID) bool { return true })
	require.NoError(t, err)
	require.True(t, exists)
	require.True(t, next.Complete())
}

// TestVisitPropertyIndexGroupsWindowCancellation: a cancelled read returns the
// cancellation before any callback and a retry delivers the window.
func TestVisitPropertyIndexGroupsWindowCancellation(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("rank_window", "Item", []string{"rank"}))
	for i := range 64 {
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", NodeID(fmt.Sprintf("test:n%02d", i)), int64(i)))
	}
	ctx := newIndexPollCancelContext(t, 1)
	called := false
	_, _, err := sm.VisitPropertyIndexGroupsWindow(ctx, "Item", "rank", false, PropertyIndexBounds{}, 2, PropertyIndexGroupContinuation{}, func([]NodeID) bool {
		called = true
		return true
	})
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, called, "no callback may see a partially prepared window")
	var groups int
	exists, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", false, PropertyIndexBounds{}, 2, PropertyIndexGroupContinuation{}, func([]NodeID) bool {
		groups++
		return true
	})
	require.NoError(t, err)
	require.True(t, exists)
	require.False(t, next.Complete())
	require.Equal(t, 2, groups)
}
