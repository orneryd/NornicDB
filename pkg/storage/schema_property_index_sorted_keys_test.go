package storage

import (
	"fmt"
	"maps"
	"math"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// sortedKeyTestKey is one of n different keys, some of which compare equal: one
// instant in time zones of the same offset.
func sortedKeyTestKey(n int) interface{} {
	key, _ := temporalIndexKeyOf(time.Unix(int64(n/3), 0).In(time.FixedZone(fmt.Sprintf("zone%d", n%3), 0)))
	key.text = fmt.Sprint(n)
	return key
}

func requireSortedKeys(t *testing.T, want map[interface{}]bool, keys []interface{}) {
	t.Helper()
	require.True(t, slices.IsSortedFunc(keys, compareIndexKeys))
	require.Len(t, keys, len(want))
	for _, key := range keys {
		require.True(t, want[key], "%v", key)
	}
}

// TestEveryIndexKeyHasOnePlace: the list's order agrees with the order of the
// values, tells every two keys apart, and has no contradiction.
func TestEveryIndexKeyHasOnePlace(t *testing.T) {
	probe := &orderProbe{}
	keys := []interface{}{int64(1)<<53 + 1, 2.0, 10.0, "10", "2", "2b", false, true, nanIndexKey{}, probe.key(1), probe.key(2),
		indexOrderTestTyped{"uuid", "k000001"}, indexOrderTestTyped{"", "k000001"}}
	for i := range 6 {
		keys = append(keys, sortedKeyTestKey(i), orderProbeKey{probe: probe, text: "k000001", id: i + 1})
		for _, kind := range []string{"local-time", "date", "time", "a kind of its own"} {
			at := time.Date(2026, 1, 1+i%2, 10, 0, 0, i%3, time.FixedZone("", i/3*3600))
			key, _ := temporalIndexKeyOf(indexOrderTestTemporal{kind, at})
			keys = append(keys, key)
		}
	}
	for _, a := range keys {
		for _, b := range keys {
			order := compareIndexKeys(a, b)
			require.Equal(t, a == b, order == 0, "%#v and %#v", a, b)
			require.Equal(t, -order, compareIndexKeys(b, a), "%#v and %#v", a, b)
			if values := compareSchemaIndexValues(a, b); values != 0 {
				require.Equal(t, values, order)
			}
			for _, c := range keys {
				if order < 0 && compareIndexKeys(b, c) < 0 && compareIndexKeys(a, c) >= 0 {
					t.Fatalf("%#v < %#v < %#v, but the first is not before the last", a, b, c)
				}
			}
		}
	}
}

// TestKeysThatSortAlikeCostNoMore changes many different keys of one place in the
// value order. To find one of them must not mean to go through the others.
func TestKeysThatSortAlikeCostNoMore(t *testing.T) {
	const keys = 4100
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	probe := &orderProbe{}
	change := func(file bool) func() {
		return func() {
			for i := range keys {
				image := map[string]interface{}{"rank": orderProbeKey{probe: probe, text: "alike", id: i * 7 % keys}}
				before, after := image, map[string]interface{}(nil)
				if file {
					before, after = after, before
				}
				require.NoError(t, idx.ReplaceNode(t.Context(), orderProbeNode(i), before, after))
			}
		}
	}
	read := func(want int) func() {
		return func() {
			require.Len(t, checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false)), want)
		}
	}
	read(0)()
	for _, step := range []struct {
		name string
		run  func()
	}{
		{"file beside the list", change(true)},
		{"take out again", change(false)},
		{"file once more", change(true)},
		{"merge the filed keys", read(keys)},
		{"remove from the list", change(false)},
		{"merge the removed keys", read(0)},
	} {
		probe.comparisons.Store(0)
		step.run()
		require.Less(t, probe.comparisons.Load(), int64(keys*64), step.name)
	}
}

// TestSortedKeyPiecesStayInOrder adds and takes out keys in random and in rising
// order, from none to many pieces and back.
func TestSortedKeyPiecesStayInOrder(t *testing.T) {
	random := rand.New(rand.NewSource(1055))
	var pieces sortedKeyPieces
	held := map[interface{}]bool{}
	for step := range 30000 {
		key := sortedKeyTestKey(random.Intn(9000))
		if step < 3000 {
			key = sortedKeyTestKey(step)
		}
		if held[key] || step > 20000 {
			require.Equal(t, held[key], pieces.take(key))
			delete(held, key)
		} else {
			pieces.add(key)
			held[key] = true
		}
		if step%997 == 0 {
			requireSortedKeys(t, held, pieces.keys())
			require.Equal(t, len(held), pieces.count)
			for _, piece := range pieces.pieces {
				require.NotEmpty(t, piece)
				require.LessOrEqual(t, len(piece), sortedKeyPieceLimit)
			}
		}
	}
}

// TestNearlyEmptyPiecesAreMerged files many keys and takes nearly all of them out
// again. The few notes that remain must not keep all the pieces.
func TestNearlyEmptyPiecesAreMerged(t *testing.T) {
	const pieces = sortedKeyPieceCountLimit + 1
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	read := func() []NodeID {
		return checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false))
	}
	require.Empty(t, read())
	var kept []NodeID
	for i := range pieces * sortedKeyPieceLimit {
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", orderProbeNode(i), int64(i)))
		if i%sortedKeyPieceLimit == 0 {
			kept = append(kept, orderProbeNode(i))
		}
	}
	for i := range pieces * sortedKeyPieceLimit {
		if i%sortedKeyPieceLimit != 0 {
			require.NoError(t, idx.ReplaceNode(t.Context(), orderProbeNode(i), map[string]interface{}{"rank": int64(i)}, nil))
		}
	}
	require.Equal(t, pieces, idx.keyChanges.added.count)
	require.Len(t, idx.keyChanges.added.pieces, pieces)
	require.Equal(t, kept, read())
	require.Empty(t, idx.keyChanges.added.pieces, "the ordered read merged them")
	require.Len(t, idx.sortedNonNilKeys, pieces)

	require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "test:new", int64(-1)))
	require.Equal(t, append([]NodeID{"test:new"}, kept...), read())
	require.Len(t, idx.keyChanges.added.pieces, 1, "few pieces are walked beside the list")
}

// TestSortedKeyNotesAreOnlyTheDifference builds the list again and again while
// keys come, go and come back, and compares the notes with what differs.
func TestSortedKeyNotesAreOnlyTheDifference(t *testing.T) {
	random := rand.New(rand.NewSource(1055))
	idx := &PropertyIndex{Properties: []string{"rank"}}
	live := map[interface{}]bool{}
	change := func(limit int) {
		key := sortedKeyTestKey(random.Intn(limit))
		if live[key] {
			idx.unfileValueLocked("n", key)
			delete(live, key)
		} else {
			idx.fileValueLocked("n", filingKey{key: key})
			live[key] = true
		}
	}
	differs := func(changes *sortedKeyChanges, list map[interface{}]bool) {
		t.Helper()
		added, removed := 0, 0
		for key := range live {
			if !list[key] {
				added++
			}
		}
		for key := range list {
			if !live[key] {
				removed++
			}
		}
		require.Equal(t, added, changes.added.count)
		require.Len(t, changes.removed, removed)
	}
	for round := range 12 {
		require.NoError(t, idx.refreshSortedKeys(t.Context()))
		list := map[interface{}]bool{}
		for _, key := range idx.sortedNonNilKeys {
			list[key] = true
		}
		for range []int{0, 1, 900, 5000}[round%4] {
			change(4000)
		}
		differs(&idx.keyChanges, list)
		// What changes during a build is noted for its result alone.
		build, atBuild := &sortedKeyBuild{}, map[interface{}]bool{}
		for key := range live {
			atBuild[key] = true
		}
		idx.keyBuild = build
		for range 700 {
			change(300)
		}
		differs(&build.changes, atBuild)
		idx.keyBuild = nil
	}
	merged, err := mergeSortedIndexKeys(t.Context(), idx.sortedNonNilKeys, idx.keyChanges.added.keys(), slices.Collect(maps.Keys(idx.keyChanges.removed)))
	require.NoError(t, err)
	requireSortedKeys(t, live, merged)
}

// TestOrderedReadBuildsItsListOnce changes more keys during a read's build than
// a read walks beside the list. The read must go on with the list it has built.
func TestOrderedReadBuildsItsListOnce(t *testing.T) {
	const during = 70000
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	probe := &orderProbe{}
	probe.fill(t, sm, 0, 16)
	gate, read := startHeldRead(t, t.Context(), sm, probe)
	idx.mu.Lock()
	for i := range during {
		idx.fileValueLocked("test:first", filingKey{key: int64(-i)})
	}
	idx.mu.Unlock()
	probe.open(gate)
	require.Equal(t, orderedReadOutcome{ids: []NodeID{"test:first", "test:first"}}, awaitedRead(t, read))
	require.Len(t, idx.sortedNonNilKeys, 16, "the read's own list")
	require.Equal(t, during, idx.keyChanges.added.count)
}

// TestSortedKeyListHoldsNothingElse: keys the list does not take must not stay
// reachable behind it.
func TestSortedKeyListHoldsNothingElse(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	for i := range 1000 {
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", NodeID(fmt.Sprint(i)), []interface{}{int64(i)}))
	}
	require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "text", "a"))
	require.NoError(t, idx.refreshSortedKeys(t.Context()))
	require.Equal(t, []interface{}{"a"}, idx.sortedNonNilKeys)
	require.Equal(t, 1, cap(idx.sortedNonNilKeys))
}

// TestNaNIsOneKeyOfTheList: NaN once compared equal to every number, so that
// finding a key beside it meant reading through the list.
func TestNaNIsOneKeyOfTheList(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	for i := range 2000 {
		require.NoError(t, idx.ReplaceNode(t.Context(), NodeID(fmt.Sprintf("test:n%04d", i)), nil, map[string]interface{}{"rank": math.NaN()}))
	}
	require.Len(t, checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false)), 2000)
	require.Equal(t, []interface{}{nanIndexKey{}}, idx.sortedNonNilKeys)
}
