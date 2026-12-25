package storage

// An ordered read after a changed index key: it must not sort every key again,
// no write may wait while the index's keys are sorted, and the result must be the one a
// newly sorted index gives. These tests use only the read and write entry
// points, so they also run on a build that sorts under the index lock.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testlatch"
	"github.com/stretchr/testify/require"
)

// orderProbe watches the key comparisons of an index. Keys of a type of their
// own are compared by their text, so each comparison asks both for it: String
// counts them and can hold the reader that compares.
type orderProbe struct {
	comparisons atomic.Int64
	gate        atomic.Pointer[orderProbeGate]
}

type orderProbeGate struct {
	reached *testlatch.Latch
	release *testlatch.Latch
}

type orderProbeKey struct {
	probe *orderProbe
	text  string
	id    int // tells keys of one text apart
}

func (k orderProbeKey) String() string {
	k.probe.comparisons.Add(1)
	if gate := k.probe.gate.Load(); gate != nil {
		gate.reached.Release()
		gate.release.Wait()
	}
	return k.text
}

// hold makes the next comparison wait until the returned gate is released.
func (p *orderProbe) hold(t *testing.T) *orderProbeGate {
	t.Helper()
	gate := &orderProbeGate{reached: testlatch.New(), release: testlatch.New()}
	p.gate.Store(gate)
	t.Cleanup(gate.release.Release)
	return gate
}

func (p *orderProbe) open(gate *orderProbeGate) {
	p.gate.Store(nil)
	gate.release.Release()
}

func (p *orderProbe) key(i int) orderProbeKey {
	return orderProbeKey{probe: p, text: fmt.Sprintf("k%06d", i)}
}

func orderProbeNode(i int) NodeID { return NodeID(fmt.Sprintf("test:n%06d", i)) }

func (p *orderProbe) fill(t testing.TB, sm *SchemaManager, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		require.NoError(t, sm.PropertyIndexInsert("Item", "rank", orderProbeNode(i), p.key(i)))
	}
}

// orderedReadOutcome is what a gated ordered read returned.
type orderedReadOutcome struct {
	ids []NodeID
	err error
}

// startHeldRead starts an ordered read of the first two nodes and returns once
// it compares keys, which it then does not go on with until probe.open.
func startHeldRead(t *testing.T, ctx context.Context, sm *SchemaManager, probe *orderProbe) (*orderProbeGate, <-chan orderedReadOutcome) {
	t.Helper()
	gate := probe.hold(t)
	outcome := make(chan orderedReadOutcome, 1)
	go func() {
		ids, err := sm.PropertyIndexTopK(ctx, "Item", "rank", 2, false)
		outcome <- orderedReadOutcome{ids, err}
	}()
	awaitedSignal(t, gate.reached.Done(), "the ordered read compared no keys")
	return gate, outcome
}

func awaitedRead(t *testing.T, outcome <-chan orderedReadOutcome) orderedReadOutcome {
	t.Helper()
	select {
	case result := <-outcome:
		return result
	case <-time.After(30 * time.Second):
		t.Fatal("the ordered read did not return")
		return orderedReadOutcome{}
	}
}

// TestWritesAreAnsweredWhileAnOrderedReadSortsKeys holds an ordered read at its
// first comparison and writes. The write must be answered, and the read, which
// goes on after it, must return it.
func TestWritesAreAnsweredWhileAnOrderedReadSortsKeys(t *testing.T) {
	const keys = 64
	newNode := func(id NodeID, rank interface{}) *Node {
		return &Node{ID: id, Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": rank}}
	}
	for _, stage := range []struct {
		name    string
		prepare func(*testing.T, *SchemaManager, *orderProbe)
	}{
		{"first ordered read", func(*testing.T, *SchemaManager, *orderProbe) {}},
		{"after many changed keys", func(t *testing.T, sm *SchemaManager, probe *orderProbe) {
			checkedIndexRead[[]NodeID](t)(sm.PropertyIndexTopK(t.Context(), "Item", "rank", 2, false))
			probe.fill(t, sm, keys, 4000)
		}},
	} {
		for _, write := range []struct {
			name string
			want []NodeID // the first two nodes after the write
			run  func(context.Context, *BadgerEngine, *WriteBehindBuffer) error
		}{
			{"new indexed value", []NodeID{"test:new", "test:n000000"}, func(ctx context.Context, engine *BadgerEngine, _ *WriteBehindBuffer) error {
				_, err := engine.CreateNode(ctx, newNode("test:new", "a"))
				return err
			}},
			{"no indexed value", []NodeID{"test:n000000", "test:n000001"}, func(ctx context.Context, engine *BadgerEngine, _ *WriteBehindBuffer) error {
				return engine.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:plain", Labels: []string{"Item"}, Properties: map[string]interface{}{"state": "done"}}})
			}},
			{"write-behind commit", []NodeID{"test:new", "test:n000000"}, func(_ context.Context, _ *BadgerEngine, buffer *WriteBehindBuffer) error {
				buffer.AppendCommit(bufferedCommit{ops: []Operation{{Type: OpCreateNode, Node: newNode("test:new", "a")}}})
				return nil
			}},
		} {
			t.Run(stage.name+"/"+write.name, func(t *testing.T) {
				engine := createTestBadgerEngine(t)
				sm := engine.GetSchemaForNamespace("test")
				require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
				_, err := engine.CreateNode(t.Context(), &Node{ID: "test:plain", Labels: []string{"Item"}, Properties: map[string]interface{}{"state": "new"}})
				require.NoError(t, err)
				buffer := &WriteBehindBuffer{active: newCommitBuffer()}
				sm.attachPendingWrites(buffer, "test")
				probe := &orderProbe{}
				probe.fill(t, sm, 0, keys)
				stage.prepare(t, sm, probe)

				gate, read := startHeldRead(t, t.Context(), sm, probe)
				written := make(chan error, 1)
				go func() { written <- write.run(context.WithoutCancel(t.Context()), engine, buffer) }()
				select {
				case err := <-written:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Error("the write waited while the ordered read sorted the keys")
					probe.open(gate)
					require.NoError(t, <-written)
				}
				probe.open(gate)
				result := awaitedRead(t, read)
				require.NoError(t, result.err)
				if !t.Failed() {
					require.Equal(t, write.want, result.ids, "the read that was sorting sees the write that ended before it")
				}
				ids := checkedIndexRead[[]NodeID](t)(sm.PropertyIndexTopK(t.Context(), "Item", "rank", 2, false))
				require.Equal(t, write.want, ids, "a read after the write sees it")
			})
		}
	}
}

// TestIndexDroppedDuringAnOrderedRead drops the index while an ordered read
// sorts its keys, and commits a node that the dropped index no longer learns of.
// The read must not answer from it: it finds no index, or the new one.
func TestIndexDroppedDuringAnOrderedRead(t *testing.T) {
	for _, again := range []bool{false, true} {
		t.Run(fmt.Sprintf("created again %v", again), func(t *testing.T) {
			engine := createTestBadgerEngine(t)
			sm := engine.GetSchemaForNamespace("test")
			require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
			probe := &orderProbe{}
			probe.fill(t, sm, 0, 64)
			gate := probe.hold(t)
			type outcome struct {
				groups [][]NodeID
				exists bool
				err    error
			}
			read := make(chan outcome, 1)
			go func() {
				var result outcome
				result.exists, result.err = sm.VisitPropertyIndexGroups(t.Context(), "Item", "rank", false, func(ids []NodeID) bool {
					result.groups = append(result.groups, ids)
					return true
				})
				read <- result
			}()
			awaitedSignal(t, gate.reached.Done(), "the ordered read compared no keys")
			require.NoError(t, sm.DropIndex("item_rank"))
			_, err := engine.CreateNode(t.Context(), &Node{ID: "test:new", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": "a"}})
			require.NoError(t, err)
			if again {
				require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
				require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "test:new", "a"))
			}
			probe.open(gate)
			select {
			case result := <-read:
				require.NoError(t, result.err)
				require.Equal(t, again, result.exists)
				if again {
					require.Equal(t, [][]NodeID{{"test:new"}}, result.groups)
				} else {
					require.Empty(t, result.groups)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("the ordered read did not return")
			}
		})
	}
}

func TestOrderedReadAfterAChangedKeyDoesNotSortEveryKey(t *testing.T) {
	const keys = 8192
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	probe := &orderProbe{}
	probe.fill(t, sm, 0, keys)
	idx, ok := sm.GetCompositeIndex("item_rank")
	require.True(t, ok)
	// read returns the first and the last nodes and the comparisons it and the
	// change before it made.
	read := func() (first, last []NodeID, comparisons int64) {
		first = checkedIndexRead[[]NodeID](t)(sm.PropertyIndexTopK(t.Context(), "Item", "rank", 3, false))
		last = checkedIndexRead[[]NodeID](t)(sm.PropertyIndexTopK(t.Context(), "Item", "rank", 3, true))
		return first, last, probe.comparisons.Swap(0)
	}
	nodes := func(numbers ...int) (ids []NodeID) {
		for _, i := range numbers {
			ids = append(ids, orderProbeNode(i))
		}
		return ids
	}
	rank := func(key interface{}) map[string]interface{} { return map[string]interface{}{"rank": key} }

	_, _, full := read()
	require.Greater(t, full, int64(keys), "the first ordered read sorts every key")
	for _, change := range []struct {
		name        string
		run         func() error
		first, last []NodeID
	}{
		{"a key added at the end", func() error { return sm.PropertyIndexInsert("Item", "rank", orderProbeNode(keys), probe.key(keys)) }, nodes(0, 1, 2), nodes(keys, keys-1, keys-2)},
		{"the first key removed", func() error { return idx.ReplaceNode(t.Context(), orderProbeNode(0), rank(probe.key(0)), nil) }, nodes(1, 2, 3), nodes(keys, keys-1, keys-2)},
		{"a key moved", func() error {
			return idx.ReplaceNode(t.Context(), orderProbeNode(1), rank(probe.key(1)), rank(probe.key(keys+1)))
		}, nodes(2, 3, 4), nodes(1, keys, keys-1)},
		{"a removed key filed again", func() error { return sm.PropertyIndexInsert("Item", "rank", orderProbeNode(0), probe.key(0)) }, nodes(0, 2, 3), nodes(1, keys, keys-1)},
		{"no key changed", func() error { return nil }, nodes(0, 2, 3), nodes(1, keys, keys-1)},
	} {
		require.NoError(t, change.run())
		first, last, comparisons := read()
		require.Equal(t, change.first, first, change.name)
		require.Equal(t, change.last, last, change.name)
		require.Less(t, comparisons, int64(200), "%s: the read compared as if it sorted all %d keys", change.name, keys)
	}

	// Many changed keys are sorted on their own and merged.
	probe.fill(t, sm, keys+2, keys+2+keys/4)
	_, last, comparisons := read()
	require.Equal(t, nodes(keys+1+keys/4), last[:1])
	require.Less(t, comparisons, full/2, "a quarter more keys costs less than half a full sort")
}

func TestCanceledOrderedReadLeavesTheIndexReadable(t *testing.T) {
	for _, stage := range []struct {
		name string
		keys int
	}{{"first ordered read", 0}, {"after many changed keys", 4000}} {
		t.Run(stage.name, func(t *testing.T) {
			sm := NewSchemaManager()
			require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
			probe := &orderProbe{}
			probe.fill(t, sm, 0, 512)
			if stage.keys > 0 {
				checkedIndexRead[[]NodeID](t)(sm.PropertyIndexTopK(t.Context(), "Item", "rank", 2, false))
				probe.fill(t, sm, 512, stage.keys)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			gate, read := startHeldRead(t, ctx, sm, probe)
			cancel()
			probe.open(gate)
			result := awaitedRead(t, read)
			require.ErrorIs(t, result.err, context.Canceled)
			require.Empty(t, result.ids)

			require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "test:new", "a"))
			ids := checkedIndexRead[[]NodeID](t)(sm.PropertyIndexTopK(t.Context(), "Item", "rank", 2, false))
			require.Equal(t, []NodeID{"test:new", "test:n000000"}, ids)
			all := checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false))
			require.Len(t, all, 1+max(512, stage.keys))
		})
	}
}

// TestIndexRebuildDuringAnOrderedReadKeepsNoOldKeys empties and refills the
// index from the stored nodes, as a restore does, while an ordered read sorts
// the keys it held before.
func TestIndexRebuildDuringAnOrderedReadKeepsNoOldKeys(t *testing.T) {
	engine := createTestBadgerEngine(t)
	sm := engine.GetSchemaForNamespace("test")
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:stored", Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": "stored"}})
	require.NoError(t, err)
	probe := &orderProbe{}
	probe.fill(t, sm, 0, 64) // index entries without a stored node
	gate, read := startHeldRead(t, t.Context(), sm, probe)
	rebuilt := make(chan error, 1)
	go func() { rebuilt <- engine.rebuildUniqueConstraintValues("test", sm) }()
	select {
	case err := <-rebuilt:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Error("the rebuild waited while the ordered read sorted the keys")
		probe.open(gate)
		require.NoError(t, <-rebuilt)
	}
	probe.open(gate)
	require.Equal(t, orderedReadOutcome{ids: []NodeID{"test:stored"}}, awaitedRead(t, read), "the read that was sorting the old keys")
	for _, descending := range []bool{false, true} {
		require.Equal(t, []NodeID{"test:stored"}, checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", descending)))
	}
}

// orderedReadDomains are the values an index is filled with, by what they have in
// common.
var orderedReadDomains = map[string]func(*rand.Rand) interface{}{
	"strings": func(r *rand.Rand) interface{} { return fmt.Sprintf("key-%d", r.Intn(6000)) },
	"numbers": func(r *rand.Rand) interface{} {
		n := r.Intn(3000)
		switch r.Intn(4) {
		case 0:
			return float64(n) / 4
		case 1:
			return int64(1)<<53 + int64(n) // beyond float64's integers
		case 2:
			return -int64(n)
		}
		return int64(n)
	},
	"numbers and texts like numbers": func(r *rand.Rand) interface{} {
		n := r.Intn(3000)
		switch r.Intn(7) {
		case 0:
			return int64(n)
		case 1:
			return fmt.Sprintf("%da", n)
		case 2:
			return fmt.Sprintf("%d.0", n)
		case 3:
			return fmt.Sprintf("%de%d", n%100, n%7)
		case 4:
			return []interface{}{"inf", "nan", "-5", "0x10", math.NaN(), math.Inf(1)}[n%6]
		}
		return fmt.Sprint(n)
	},
	"every type": func(r *rand.Rand) interface{} {
		n := r.Intn(3000)
		switch r.Intn(7) {
		case 0:
			return int64(n)
		case 1:
			return fmt.Sprint(n)
		case 2:
			return n%2 == 0
		case 3:
			return time.Date(2026, 1, 1, 0, 0, n, 0, time.FixedZone("", n%3*3600))
		case 4:
			return indexOrderTestTemporal{"date", time.Date(2026, 1, 1+n, 0, 0, 0, 0, time.UTC)}
		case 5: // different keys that sort alike: one clock time on many days
			return indexOrderTestTemporal{"local-time", time.Date(2026, 1, 1+n, n%20, 0, 0, 0, time.UTC)}
		}
		return fmt.Sprintf("key-%d", n)
	},
	"some values without an order": func(r *rand.Rand) interface{} {
		switch r.Intn(400) {
		case 0:
			return []interface{}{int64(r.Intn(3)), "x"}
		case 1:
			return []byte{byte(r.Intn(3))}
		}
		return int64(r.Intn(3000))
	},
}

// orderedReadFixture is an index under change beside the values it should hold.
type orderedReadFixture struct {
	sm     *SchemaManager
	idx    *PropertyIndex
	values map[NodeID]interface{}
}

func newOrderedReadFixture(t *testing.T, values map[NodeID]interface{}) *orderedReadFixture {
	t.Helper()
	f := &orderedReadFixture{sm: NewSchemaManager(), values: map[NodeID]interface{}{}}
	require.NoError(t, f.sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	f.idx, _ = f.sm.GetCompositeIndex("item_rank")
	for id, value := range values {
		f.set(t, id, value)
	}
	return f
}

// set stores value as the node's indexed value; nil removes it.
func (f *orderedReadFixture) set(t testing.TB, id NodeID, value interface{}) {
	t.Helper()
	image := func(value interface{}) map[string]interface{} {
		if value == nil {
			return nil
		}
		return map[string]interface{}{"rank": value}
	}
	require.NoError(t, f.idx.ReplaceNode(t.Context(), id, image(f.values[id]), image(value)))
	if value == nil {
		delete(f.values, id)
		return
	}
	f.values[id] = value
}

// orderedReads is everything an ordered read of the index can tell.
func orderedReads(t *testing.T, sm *SchemaManager, limit int, lower, upper interface{}) map[string]interface{} {
	t.Helper()
	reads := map[string]interface{}{}
	for _, descending := range []bool{false, true} {
		name := func(kind string) string { return fmt.Sprintf("%s, descending %v", kind, descending) }
		all, err := sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", descending)
		reads[name("all")] = fmt.Sprint(all, err)
		top, err := sm.PropertyIndexTopK(t.Context(), "Item", "rank", limit, descending)
		reads[name("top")] = fmt.Sprint(top, err)
		for bound, bounds := range map[string]PropertyIndexBounds{
			"no bounds": {},
			"lower":     {Lower: lower, HasLower: true, LowerInclusive: true},
			"both":      {Lower: lower, HasLower: true, Upper: upper, HasUpper: true, UpperInclusive: true},
		} {
			// Every page as it is delivered, and whether the visit then knows
			// that nothing remains.
			var pages []string
			var after PropertyIndexGroupContinuation
			for {
				var page [][]NodeID
				_, next, err := sm.VisitPropertyIndexGroupsWindow(t.Context(), "Item", "rank", descending, bounds, limit, after, func(ids []NodeID) bool {
					page = append(page, append([]NodeID(nil), ids...))
					return true
				})
				pages = append(pages, fmt.Sprint(page, next.Complete(), err))
				if err != nil && !errors.Is(err, ErrPropertyIndexValueOrderUnavailable) {
					t.Fatal(err)
				}
				if after = next; next.Complete() {
					break
				}
			}
			reads[name("pages, "+bound)] = pages
		}
	}
	for name, bounds := range map[string]PropertyIndexBounds{
		"range from":      {Lower: lower, HasLower: true},
		"range up to":     {Upper: upper, HasUpper: true, UpperInclusive: true},
		"range from/upto": {Lower: lower, HasLower: true, LowerInclusive: true, Upper: upper, HasUpper: true},
	} {
		ids, ok, err := sm.PropertyIndexRange(t.Context(), "Item", "rank", bounds)
		reads[name] = fmt.Sprint(ids, ok, err)
	}
	return reads
}

// TestOrderedReadsMatchANewIndexAfterRandomChanges changes an index in batches
// of every size and compares each kind of ordered read with an index that was
// just filled with the same values, with and without writes still pending.
func TestOrderedReadsMatchANewIndexAfterRandomChanges(t *testing.T) {
	for name, value := range orderedReadDomains {
		t.Run(name, func(t *testing.T) {
			random := rand.New(rand.NewSource(1055))
			index := newOrderedReadFixture(t, nil)
			node := func() NodeID { return NodeID(fmt.Sprintf("test:n%d", random.Intn(4000))) }
			bound := func() interface{} {
				switch n := random.Intn(3000); {
				case name == "strings":
					return fmt.Sprintf("key-%d", n)
				case name != "numbers" && n%2 == 0:
					return fmt.Sprint(n)
				default:
					return int64(n)
				}
			}
			for round, size := range []int{0, 1, 2000, 1, 2, 5, 0, 40, 1, 700, 700, 700, 1, 3, 2500, 1, 40, 1200, 2, 1, 6000, 1, 1} {
				for range size {
					id := node()
					switch random.Intn(5) {
					case 0:
						index.set(t, id, nil)
					case 1: // remove a key and file it again
						if old, stored := index.values[id]; stored {
							index.set(t, id, nil)
							index.set(t, id, old)
						}
					default:
						index.set(t, id, value(random))
					}
				}
				if round == 20 { // empty the index but for a few nodes
					for id := range index.values {
						if len(index.values) > 5 {
							index.set(t, id, nil)
						}
					}
				}
				// Small limits end in the middle of a group, too.
				limit, lower, upper := 1+random.Intn(400), bound(), bound()
				if round%2 == 1 {
					limit = 100 + random.Intn(3)
				}
				want := orderedReads(t, newOrderedReadFixture(t, index.values).sm, limit, lower, upper)
				require.Equal(t, want, orderedReads(t, index.sm, limit, lower, upper), "round %d", round)

				// Pending creations, updates and deletions on top, some of them
				// with a value whose key the index just lost.
				pending := &WriteBehindBuffer{active: newCommitBuffer()}
				index.sm.attachPendingWrites(pending, "test")
				merged := map[NodeID]interface{}{}
				for id, stored := range index.values {
					merged[id] = stored
				}
				var lost []interface{}
				for id, stored := range index.values {
					if len(lost) == 3 {
						break
					}
					lost = append(lost, stored)
					index.set(t, id, nil)
					delete(merged, id)
				}
				for i := range 12 {
					id, next := node(), value(random)
					if i < len(lost) {
						next = lost[i]
					}
					op := Operation{Type: OpCreateNode, Node: &Node{ID: id, Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": next}}}
					if old, stored := merged[id]; stored {
						op.Type, op.OldNode = OpUpdateNode, &Node{ID: id, Labels: []string{"Item"}, Properties: map[string]interface{}{"rank": old}}
						if i%2 == 1 {
							op = Operation{Type: OpDeleteNode, NodeID: id, OldNode: op.OldNode}
						}
					}
					pending.AppendCommit(bufferedCommit{ops: []Operation{op}})
					delete(merged, id)
					if op.Node != nil {
						merged[id] = next
					}
				}
				want = orderedReads(t, newOrderedReadFixture(t, merged).sm, limit, lower, upper)
				require.Equal(t, want, orderedReads(t, index.sm, limit, lower, upper), "round %d with pending writes", round)
				index.sm.pendingWrites.Store(nil)
			}
		})
	}
}

// TestOrderedReadsDuringConcurrentKeyChanges runs ordered reads beside writers
// that change enough keys for every way the sorted list is renewed. A node that
// only moves between two keys is in every read once, and the nodes nobody
// changes are in every read in their order.
func TestOrderedReadsDuringConcurrentKeyChanges(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	rank := func(value int) map[string]interface{} { return map[string]interface{}{"rank": int64(value)} }
	var fixed []NodeID
	for i := range 300 {
		id := NodeID(fmt.Sprintf("test:fixed%04d", i))
		fixed = append(fixed, id)
		require.NoError(t, idx.ReplaceNode(t.Context(), id, nil, rank(i*100)))
	}
	require.NoError(t, idx.ReplaceNode(t.Context(), "test:moving", nil, rank(50)))
	stop := make(chan struct{})
	var writers, readers sync.WaitGroup
	write := func(pause bool, change func(i int) error) {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if pause {
					time.Sleep(time.Microsecond) // writers that always wait keep every reader out of the index lock
				}
				if err := change(i); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	write(false, func(i int) error {
		from, to := 50, 29950
		if i%2 == 1 {
			from, to = to, from
		}
		return idx.ReplaceNode(context.Background(), "test:moving", rank(from), rank(to))
	})
	for w := range 3 {
		write(true, func(i int) error {
			id, value := NodeID(fmt.Sprintf("test:churn%d-%d", w, i%2000)), (i%2000)*13+w
			if i%4000 < 2000 {
				return idx.ReplaceNode(context.Background(), id, nil, rank(value))
			}
			return idx.ReplaceNode(context.Background(), id, rank(value), nil)
		})
	}
	for r := range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for i := range 30 {
				descending := (i+r)%2 == 0
				var ids []NodeID
				var err error
				if i%3 == 0 {
					ids, _, err = sm.PropertyIndexRange(t.Context(), "Item", "rank", PropertyIndexBounds{Lower: int64(0), HasLower: true, LowerInclusive: true})
					descending = false
				} else {
					ids, err = sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", descending)
				}
				if err != nil {
					t.Error(err)
					return
				}
				next, moving := 0, 0
				for _, id := range ids {
					expected := next
					if descending {
						expected = len(fixed) - 1 - next
					}
					switch {
					case id == "test:moving":
						moving++
					case next < len(fixed) && id == fixed[expected]:
						next++
					}
				}
				if next != len(fixed) || moving != 1 {
					t.Errorf("read %d: %d of %d fixed nodes in order, the moving node %d times", i, next, len(fixed), moving)
					return
				}
			}
		}()
	}
	readers.Wait()
	close(stop)
	writers.Wait()
	ids := checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false))
	idx.keysDirty = true
	require.Equal(t, checkedIndexRead[[]NodeID](t)(sm.PropertyIndexAllNonNil(t.Context(), "Item", "rank", false)), ids, "the list the writers left equals a new one")
}
