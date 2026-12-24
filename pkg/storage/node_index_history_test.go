package storage

import (
	"cmp"
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"
)

// sizes returns the numbers of kept versions and past entries.
func (h *nodeIndexHistory) sizes(t testing.TB) (changed, past int) {
	t.Helper()
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, index := range h.indexes {
		count := len(index.changed)
		changed += count
		for _, entries := range index.removed {
			count += len(entries)
			past += len(entries)
		}
		require.Equal(t, count, index.records)
		require.NotZero(t, count, "an index without records")
	}
	require.Equal(t, changed+past, h.records, "the total")
	return changed, past
}

// obsolete returns how many of the kept records no open transaction needs.
func (h *nodeIndexHistory) obsolete() (obsolete int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	read := func(from, until uint64) bool {
		at, _ := slices.BinarySearchFunc(h.holds, from, func(hold nodeIndexCut, from uint64) int { return cmp.Compare(hold.cut, from) })
		return at < len(h.holds) && h.holds[at].cut < until || len(h.beginning) > 0 && h.beginning[0].cut < until
	}
	for _, index := range h.indexes {
		for _, version := range index.changed {
			if !read(0, version) {
				obsolete++
			}
		}
		for _, entries := range index.removed {
			for _, entry := range entries {
				if !read(entry.from, entry.until) {
					obsolete++
				}
			}
		}
	}
	return obsolete
}

// requireNoMoreObsolete checks the bound that holds whenever transactions have
// ended: fewer records are obsolete than needed.
func requireNoMoreObsolete(t testing.TB, h *nodeIndexHistory, what string) {
	t.Helper()
	changed, past := h.sizes(t)
	if obsolete := h.obsolete(); obsolete > 0 {
		require.Less(t, 2*obsolete, changed+past, "%s: %d of %d records are obsolete", what, obsolete, changed+past)
	}
}

func requireNoIndexHistory(t testing.TB, h *nodeIndexHistory, what string) {
	t.Helper()
	changed, past := h.sizes(t)
	require.Zero(t, changed+past, what)
	if len(h.holds) == 0 { // an open transaction needs the version of its database
		require.Nil(t, h.latest, "%s: the maps go too", what)
	}
	require.Nil(t, h.indexes, "%s: the maps go too", what)
}

// hold opens a transaction that reads version, for tests that note changes of
// their own.
func (h *nodeIndexHistory) hold(version uint64) *nodeIndexHold {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.holds.add(version)
	return &nodeIndexHold{history: h, cut: version}
}

// The entries kept for old transactions go when the last transaction that
// needs them ends, while others stay open.
func TestNodeIndexHistoryGoesWithTheTransactionsThatNeedIt(t *testing.T) {
	const people = 1200
	f := newOwnKeyFixture(t, people, 10)
	history := &f.engine.nodeIndexHistory
	ids := keyedNodeIDs("person", people)
	rekey := func(round int) {
		f.commit(t, func(node *Node) { node.Properties["id"] = fmt.Sprintf("round-%d-%s", round, node.ID) }, ids...)
	}
	rekey(1)
	requireNoIndexHistory(t, history, "no transaction is open")

	f.commit(t, setting("n", int64(1)), ids...)
	oldest := f.begin(t)
	f.commit(t, setting("n", int64(2)), ids...)
	requireNoIndexHistory(t, history, "no key changed")

	rekey(2)
	changed, past := history.sizes(t)
	require.Equal(t, 2*people, changed, "one entry of each index changed for each node")
	require.Equal(t, 2*people, past)
	rekey(3)
	rekey(4)
	changed, past = history.sizes(t)
	require.Equal(t, 2*people, changed, "a node has one latest change, however often it changes")
	require.Equal(t, 2*people, past, "keys that no open transaction can see are not kept")

	younger := f.begin(t)
	f.commit(t, setting("id", "last"), ids[0])
	require.NoError(t, oldest.Rollback())
	changed, past = history.sizes(t)
	require.Less(t, changed+past, 8, "what only the oldest needed is given back while another is open: it needs 4")
	found, complete, err := lookupInTransaction(f.ctx, younger, f.schema, "Person", []string{"id"}, []interface{}{"round-4-" + string(ids[0])})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, ids[:1], found, "what the other still needs stays")
	require.NoError(t, younger.Rollback())
	requireNoIndexHistory(t, history, "the last transaction ended")
}

// Beside one old transaction, a node whose key changes with every commit of
// others, each with a transaction of its own open, keeps a handful of records,
// and the old transaction still finds the node.
func TestNodeIndexHistoryOfARepeatedlyChangedNodeIsLimited(t *testing.T) {
	const commits = 6000
	f := newOwnKeyFixture(t, 1, 0)
	history := &f.engine.nodeIndexHistory
	oldest := f.begin(t)
	index, found := f.schema.GetCompositeIndex("person_id")
	require.True(t, found)
	node := NodeID("pd:person-00000")
	properties := map[string]interface{}{"id": "person-00000"}
	version := oldest.badgerReadTs
	for i := range commits {
		begun := history.hold(version) // it needs the old key
		version++
		next := map[string]interface{}{"id": fmt.Sprintf("key-%d", i%7)}
		require.NoError(t, index.replaceNode(f.ctx, node, properties, next, history.changesOf(commitStates{version: version})))
		properties = next
		begun.release()
		changed, past := history.sizes(t)
		require.Less(t, changed+past, 4, "the old transaction needs one version and one past entry")
	}
	oldest.mu.Lock()
	entries, err := history.entriesAt(f.ctx, oldest, index, 0, "person-00000", nil, nil)
	oldest.mu.Unlock()
	require.NoError(t, err)
	require.Equal(t, []NodeID{node}, entries)
	require.NoError(t, oldest.Rollback())
	requireNoIndexHistory(t, history, "the last transaction ended")
}

// A transaction holds entries until it commits, and not at all if it says that
// it reads the indexes as committed.
func TestNodeIndexHistoryIsHeldByOpenTransactions(t *testing.T) {
	f := newOwnKeyFixture(t, 2, 0)
	history := &f.engine.nodeIndexHistory
	statement := f.begin(t)
	require.Len(t, history.holds, 1)
	require.NoError(t, statement.SetImplicit(true))
	require.Len(t, history.holds, 1, "an implicit transaction can still look keys up as of its snapshot")
	statement.ReadIndexesAsCommitted()
	require.Empty(t, history.holds)
	_, complete, err := lookupInTransaction(f.ctx, statement, f.schema, "Person", []string{"id"}, []interface{}{"person-00000"})
	require.NoError(t, err)
	require.False(t, complete)

	writer := f.begin(t)
	before, err := writer.GetNode(f.ctx, "pd:person-00000")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "own"
	require.NoError(t, writer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
	restore := setPublicationStageHook(func(uint64) { require.Empty(t, history.holds, "a commit does not keep entries for itself") })
	require.NoError(t, writer.Commit())
	restore()
	requireNoIndexHistory(t, history, "its commit was the only writer")

	// A BEGIN that fails, wherever it is cancelled, leaves nothing behind.
	heldBeforeItFailed := false
	for after := 0; ; after++ {
		asked := 0
		cancelled := askedContext{Context: f.ctx, asked: func() error {
			if asked++; asked <= after {
				return nil
			}
			heldBeforeItFailed = heldBeforeItFailed || len(history.beginning) > 0
			return context.Canceled
		}}
		begun, err := f.engine.BeginTransaction(cancelled, OrdinaryBegin)
		if err == nil {
			require.NoError(t, begun.Rollback())
			break
		}
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, history.holds)
		require.Empty(t, history.beginning)
	}
	require.True(t, heldBeforeItFailed, "BEGIN must have failed after it held the entries")
	// Nor does a snapshot that moves on.
	moving := f.begin(t)
	first := moving.badgerReadTs
	f.commit(t, setting("id", "between"), "pd:person-00001")
	moving.mu.Lock()
	require.NoError(t, moving.advanceSnapshotLocked(f.ctx, false))
	moving.mu.Unlock()
	require.Greater(t, moving.badgerReadTs, first)
	require.Equal(t, nodeIndexCuts{{cut: moving.badgerReadTs, transactions: 1}}, history.holds)
	require.Empty(t, history.beginning)
	f.commit(t, setting("id", "afterwards"), "pd:person-00001")
	var ids []NodeID
	ids, complete, err = lookupInTransaction(f.ctx, moving, f.schema, "Person", []string{"id"}, []interface{}{"between"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{"pd:person-00001"}, ids)
	require.NoError(t, moving.Rollback())
	requireNoIndexHistory(t, history, "every transaction ended")
}

// A commit that publishes a node without its image before, as a change of its
// visibility does, moves no entry.
func TestNodeIndexHistoryIgnoresRewritesOfTheSameEntries(t *testing.T) {
	f := newOwnKeyFixture(t, 1, 0)
	tx := f.begin(t)
	node, err := f.engine.GetNode(f.ctx, "pd:person-00000")
	require.NoError(t, err)
	states := commitStatesFor(t, []Operation{{Type: OpUpdateNode, Node: node}})
	states.version = tx.badgerReadTs + 1
	f.engine.publishIndexMembership(states)
	requireNoIndexHistory(t, &f.engine.nodeIndexHistory, "the node was listed under the same keys")
	ids, complete, err := lookupInTransaction(f.ctx, tx, f.schema, "Person", []string{"id"}, []interface{}{"person-00000"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{"pd:person-00000"}, ids)
}

// BEGIN holds index entries before it has its snapshot. Commits that fall
// between the two, and between the snapshot and the moment the hold knows it,
// take nothing away that the snapshot shows.
func TestNodeIndexHistoryKeepsWhatABeginningTransactionMaySee(t *testing.T) {
	const id = NodeID("pd:person-00000")
	look := func(t *testing.T, f *ownKeyFixture, tx *BadgerTransaction) {
		t.Helper()
		node, err := tx.GetNode(f.ctx, id)
		require.NoError(t, err)
		require.Equal(t, "one", node.Properties["id"], "what the snapshot shows")
		for value, want := range map[string]int{"person-00000": 0, "one": 1, "two": 0, "three": 0} {
			ids, complete, err := lookupInTransaction(f.ctx, tx, f.schema, "Person", []string{"id"}, []interface{}{value})
			require.NoError(t, err)
			require.True(t, complete)
			require.Len(t, ids, want, value)
		}
	}
	t.Run("BEGIN", func(t *testing.T) {
		f := newOwnKeyFixture(t, 1, 0)
		older := f.begin(t)
		hold := f.engine.holdNodeIndexEntries(f.engine.db)
		defer hold.release()
		f.commit(t, setting("id", "one"), id)
		tx := f.begin(t)
		tx.indexHold.release() // the test takes the steps of BEGIN with its own
		f.commit(t, setting("id", "two"), id)
		require.NoError(t, older.Rollback()) // what it needed is swept
		f.commit(t, setting("id", "three"), id)
		hold.moveTo(tx.badgerReadTs)
		tx.indexHold, hold = hold, nil
		look(t, f, tx)
		require.NoError(t, tx.Rollback())
		requireNoIndexHistory(t, &f.engine.nodeIndexHistory, "the last transaction ended")
	})
	t.Run("the next snapshot of an implicit transaction", func(t *testing.T) {
		f := newOwnKeyFixture(t, 1, 0)
		history, reservations := &f.engine.nodeIndexHistory, &f.engine.mvccReservations
		tx := f.begin(t)
		require.NoError(t, tx.SetImplicit(true))
		_, err := tx.CreateNode(f.ctx, &Node{ID: "pd:own", Labels: []string{"Other"}})
		require.NoError(t, err)
		commits := 0
		beside := askedContext{Context: f.ctx, asked: func() error {
			if len(history.beginning) == 0 || !reservations.mu.TryLock() {
				return nil
			}
			snapshots := len(reservations.cuts)
			reservations.mu.Unlock()
			switch {
			case commits == 0 && snapshots == 1: // it holds the entries and has no snapshot yet
				commits++
				f.commit(t, setting("id", "one"), id)
			case commits == 1 && snapshots == 0: // it has its snapshot, and the hold does not know it
				commits++
				f.commit(t, setting("id", "two"), id)
			}
			return nil
		}}
		require.NoError(t, tx.ResumeAfterIndependentCommit(beside))
		require.Equal(t, 2, commits, "both commits must fall into the change of the snapshot")
		look(t, f, tx)
		require.NoError(t, tx.Rollback())
		requireNoIndexHistory(t, history, "the last transaction ended")
	})
}

// A commit asks once for whom it keeps entries. If those transactions end
// before it changes the indexes, it keeps nothing.
func TestNodeIndexHistoryStaysEmptyAfterTheLastTransaction(t *testing.T) {
	const id = NodeID("pd:person-00000")
	f := newOwnKeyFixture(t, 1, 0)
	history := &f.engine.nodeIndexHistory
	reader, peer := f.begin(t), f.begin(t)
	before, err := peer.GetNode(f.ctx, id)
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "moved"
	require.NoError(t, peer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))

	// Hold the indexes, so that the commit stops between asking and changing.
	indexes, err := f.schema.SeekableCompositeIndexesForLabel(f.ctx, "Person")
	require.NoError(t, err)
	require.NotEmpty(t, indexes)
	for _, index := range indexes {
		index.mu.RLock()
	}
	committed := make(chan error, 1)
	go func() { committed <- peer.Commit() }()
	require.Eventually(t, func() bool {
		history.mu.RLock()
		defer history.mu.RUnlock()
		return history.latest["pd"] != 0
	}, 10*time.Second, time.Millisecond, "the commit asks while the reader is open")
	require.NoError(t, reader.Rollback())
	for _, index := range indexes {
		index.mu.RUnlock()
	}
	require.NoError(t, <-committed)
	requireNoIndexHistory(t, history, "the only reader ended before the indexes changed")

	// The same with a transaction that begins in between: it reads the commit.
	reader = f.begin(t)
	changes := history.changesOf(commitStates{version: reader.badgerReadTs + 1, nodes: map[NodeID]commitEntityState[*Node]{id: {}}})
	require.NotNil(t, changes.history)
	require.NoError(t, reader.Rollback())
	younger := history.hold(changes.version)
	require.NoError(t, indexes[0].replaceNode(f.ctx, id, after.Properties, before.Properties, changes))
	requireNoIndexHistory(t, history, "the other transaction reads the commit")
	younger.release()
	requireNoIndexHistory(t, history, "the last transaction ended")
}

// One transaction stays open and many younger ones end: what only they needed
// is given back then, without another commit or lookup.
func TestNodeIndexHistoryIsGivenBackWhenYoungerTransactionsEnd(t *testing.T) {
	const id, younger = NodeID("pd:person-00000"), 1100
	f := newOwnKeyFixture(t, 1, 0)
	history := &f.engine.nodeIndexHistory
	oldest := f.begin(t)
	var open []*BadgerTransaction
	for i := range younger {
		open = append(open, f.begin(t))
		f.commit(t, setting("id", fmt.Sprintf("key-%d", i%2)), id)
	}
	_, past := history.sizes(t)
	require.Equal(t, 2*younger, past, "each of them needs the entries of its BEGIN in both indexes")
	for _, tx := range open {
		require.NoError(t, tx.Rollback())
	}
	require.Len(t, history.holds, 1)
	requireNoMoreObsolete(t, history, "the younger transactions ended")
	changed, past := history.sizes(t)
	require.Less(t, changed+past, 8, "the oldest needs two versions and two past entries")
	ids, complete, err := lookupInTransaction(f.ctx, oldest, f.schema, "Person", []string{"id"}, []interface{}{"person-00000"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{id}, ids)
	require.NoError(t, oldest.Rollback())
	requireNoIndexHistory(t, history, "the last transaction ended")
}

// One younger transaction needs many entries that the old one does not. They go
// when it ends, although it is only one.
func TestNodeIndexHistoryOfOneTransactionGoesWithIt(t *testing.T) {
	const people = 2000
	f := newOwnKeyFixture(t, people, 0)
	history, ids := &f.engine.nodeIndexHistory, keyedNodeIDs("person", people)
	rekey := func(round int) {
		f.commit(t, func(node *Node) { node.Properties["id"] = fmt.Sprintf("round-%d-%s", round, node.ID) }, ids...)
	}
	oldest := f.begin(t)
	rekey(1)
	younger := f.begin(t)
	rekey(2)
	changed, past := history.sizes(t)
	require.Equal(t, []int{2 * people, 4 * people}, []int{changed, past})
	require.NoError(t, younger.Rollback())
	requireNoMoreObsolete(t, history, "the younger one ended")
	require.NoError(t, oldest.Rollback())
	requireNoIndexHistory(t, history, "the last transaction ended")
}

// nodeIndexChurn notes changes of nodes in indexes and counts them.
type nodeIndexChurn struct {
	t       testing.TB
	history *nodeIndexHistory
	version uint64
	notes   int
	keys    map[*CompositeIndex]map[NodeID]int
}

func newNodeIndexChurn(t testing.TB, history *nodeIndexHistory, version uint64) *nodeIndexChurn {
	return &nodeIndexChurn{t: t, history: history, version: version, keys: make(map[*CompositeIndex]map[NodeID]int)}
}

func newChurnIndex() *CompositeIndex {
	return &CompositeIndex{Properties: []string{"id"}, values: make(map[interface{}][]NodeID)}
}

// commit gives each of the nodes a new key in index, or its first one.
func (c *nodeIndexChurn) commit(index *CompositeIndex, nodes ...NodeID) {
	c.t.Helper()
	c.version++
	changes := c.history.changesOf(commitStates{version: c.version})
	if c.keys[index] == nil {
		c.keys[index] = make(map[NodeID]int)
	}
	for _, node := range nodes {
		round := c.keys[index][node]
		var before map[string]interface{}
		if round > 0 {
			before = map[string]interface{}{"id": fmt.Sprintf("%s-%d", node, round)}
		}
		c.keys[index][node] = round + 1
		require.NoError(c.t, index.replaceNode(c.t.Context(), node, before, map[string]interface{}{"id": fmt.Sprintf("%s-%d", node, round+1)}, changes))
		c.notes++
	}
}

// What sweeps go through is a small multiple of the changes, whatever is kept
// beside them: the records of an old transaction in one index, with past keys
// or without, or in many indexes that nothing else changes.
func TestNodeIndexHistorySweepsCostAConstantForEachChange(t *testing.T) {
	const kept, commits = 20000, 60000
	many := func(prefix string, count int) []NodeID {
		nodes := make([]NodeID, count)
		for i := range nodes {
			nodes[i] = NodeID(fmt.Sprintf("pd:%s-%05d", prefix, i))
		}
		return nodes
	}
	for name, keep := range map[string]func(c *nodeIndexChurn, oldest func()){
		"versions in one index": func(c *nodeIndexChurn, oldest func()) {
			oldest()
			c.commit(newChurnIndex(), many("kept", kept)...)
		},
		"past keys in one index": func(c *nodeIndexChurn, oldest func()) {
			index := newChurnIndex()
			c.commit(index, many("kept", kept)...)
			oldest()
			c.commit(index, many("kept", kept)...)
		},
		"versions in many indexes": func(c *nodeIndexChurn, oldest func()) {
			oldest()
			for _, node := range many("kept", kept) {
				c.commit(newChurnIndex(), node)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			history := &nodeIndexHistory{}
			c := newNodeIndexChurn(t, history, 1)
			var oldest *nodeIndexHold
			keep(c, func() { oldest = history.hold(c.version) })
			c.notes = kept
			churned := newChurnIndex()
			c.commit(churned, "pd:churned")
			unrelated := make(map[*nodeIndexPast][2]uintptr)
			identity := func(past *nodeIndexPast) [2]uintptr {
				return [2]uintptr{reflect.ValueOf(past.changed).Pointer(), reflect.ValueOf(past.removed).Pointer()}
			}
			for index, past := range history.indexes {
				if index != churned {
					unrelated[past] = identity(past)
				}
			}
			for range commits {
				begun := history.hold(c.version) // it needs the key that goes next
				c.commit(churned, "pd:churned")
				begun.release()
			}
			changed, past := history.sizes(t)
			t.Logf("%d changes beside %d kept: sweeps went through %d indexes and records, %d records are kept", commits, kept, history.visited, changed+past)
			require.NotZero(t, history.visited, "what the younger transactions needed must have been swept")
			require.LessOrEqual(t, history.visited, 4*c.notes, "sweeping")
			requireNoMoreObsolete(t, history, "the younger transactions ended")
			for past, was := range unrelated {
				require.Equal(t, was, identity(past), "nothing is allocated for an index that loses nothing")
			}
			oldest.release()
			requireNoIndexHistory(t, history, "the last transaction ended")
		})
	}
}

// A sweep costs what it goes through of indexes and records, however many
// transactions are open beside it: it leaves the counts of the others alone.
func TestNodeIndexHistorySweepsDoNotGoThroughTheOpenTransactions(t *testing.T) {
	const readers, commits, id = 512, 128, NodeID("pd:person-00000")
	f := newOwnKeyFixture(t, 1, 0)
	history := &f.engine.nodeIndexHistory
	var open []*BadgerTransaction
	for i := range readers {
		open = append(open, f.begin(t))
		f.commit(t, setting("n", int64(i+1)), id)
	}
	require.Len(t, history.holds, readers)
	changed, past := history.sizes(t)
	require.Zero(t, changed+past, "these commits changed no key")
	f.commit(t, setting("id", "initial"), id)
	sweeps, touched := 0, 0
	for i := range commits {
		young := f.begin(t)
		f.commit(t, setting("id", fmt.Sprintf("hot-%d", i)), id)
		history.mu.Lock()
		unsure, before, visited := history.unsure, history.sweeps, history.visited
		if at := history.holds.from(young.badgerReadTs); history.holds[at].transactions == 1 {
			unsure += *history.holds[at].countedTo(history.sweeps)
		}
		// Void counts, which a sweep has no reason to look at.
		const void = 1 << 20
		marked := 0
		for i := range history.holds {
			if hold := &history.holds[i]; hold.sweeps != history.sweeps {
				hold.records = void
				marked++
			}
		}
		history.mu.Unlock()
		require.NoError(t, young.Rollback())
		if history.sweeps == before {
			continue
		}
		sweeps++
		for _, hold := range history.holds {
			if hold.records == void {
				marked--
			}
		}
		visits := history.visited - visited
		require.LessOrEqual(t, visits, 4*unsure, "indexes and records")
		require.LessOrEqual(t, marked, visits, "of the open transactions only those that records are counted to")
		touched += marked
		requireNoMoreObsolete(t, history, "the younger one ended")
	}
	t.Logf("%d open transactions, %d changes: %d sweeps went through %d indexes and records and touched %d transactions", readers, commits, sweeps, history.visited, touched)
	require.NotZero(t, sweeps)
	ids, complete, err := lookupInTransaction(f.ctx, open[0], f.schema, "Person", []string{"id"}, []interface{}{"person-00000"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{id}, ids)
	for _, tx := range open {
		require.NoError(t, tx.Rollback())
		requireNoMoreObsolete(t, history, "one ended")
	}
	requireNoIndexHistory(t, history, "the last transaction ended")
}

// Old and young transactions that end in any order: after each end fewer
// records are obsolete than needed, whoever needed them, and all sweeps
// together stay in proportion to the changes.
func TestNodeIndexHistoryIsBoundedInWhateverOrderTransactionsEnd(t *testing.T) {
	const readers, commits, nodes = 256, 1024, 64
	next := map[string]func(random *rand.Rand, open int) int{
		"oldest first":   func(*rand.Rand, int) int { return 0 },
		"youngest first": func(_ *rand.Rand, open int) int { return open - 1 },
		"middle first":   func(_ *rand.Rand, open int) int { return open / 2 },
		"random":         func(random *rand.Rand, open int) int { return random.Intn(open) },
	}
	for order, pick := range next {
		for _, allOpen := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, all open at first=%v", order, allOpen), func(t *testing.T) {
				random := rand.New(rand.NewSource(1))
				history := &nodeIndexHistory{}
				c := newNodeIndexChurn(t, history, 1)
				indexes := []*CompositeIndex{newChurnIndex(), newChurnIndex(), newChurnIndex()}
				var open []*nodeIndexHold
				end := func() {
					at := pick(random, len(open))
					open[at].release()
					open = slices.Delete(open, at, at+1)
					requireNoMoreObsolete(t, history, "one ended")
				}
				for i := range commits {
					if allOpen && i < readers || !allOpen && random.Intn(4) > 0 {
						open = append(open, history.hold(c.version))
					}
					changed := make([]NodeID, 1+random.Intn(8))
					for j, node := range random.Perm(nodes)[:len(changed)] {
						changed[j] = NodeID(fmt.Sprintf("pd:node-%d", node))
					}
					c.commit(indexes[random.Intn(len(indexes))], changed...)
					for !allOpen && len(open) > 0 && random.Intn(4) > 0 {
						end()
					}
				}
				for len(open) > 0 {
					end()
				}
				requireNoIndexHistory(t, history, "the last transaction ended")
				t.Logf("%d changes, sweeps went through %d indexes and records", c.notes, history.visited)
				// Two records for a change, four visits for each time one is
				// unsure, and room for each of them to be so seven times.
				require.LessOrEqual(t, history.visited, 2*7*4*c.notes, "sweeping")
			})
		}
	}
}

// What a sweep keeps of a key is no larger than its entries.
func TestNodeIndexHistorySweepFreesWhatItDrops(t *testing.T) {
	history, index := &nodeIndexHistory{}, newChurnIndex()
	shared, other := map[string]interface{}{"id": "shared"}, map[string]interface{}{"id": "other"}
	oldest := history.hold(1)
	require.NoError(t, index.replaceNode(t.Context(), "pd:first", shared, other, history.changesOf(commitStates{version: 2})))
	younger := history.hold(2)
	filed, removed := history.changesOf(commitStates{version: 2}), history.changesOf(commitStates{version: 3})
	for i := range 500 {
		node := NodeID(fmt.Sprintf("pd:node-%03d", i))
		require.NoError(t, index.replaceNode(t.Context(), node, nil, shared, filed))
		require.NoError(t, index.replaceNode(t.Context(), node, shared, nil, removed))
	}
	require.Len(t, history.indexes[index].removed["shared"], 501)
	younger.release()
	history.mu.Lock()
	history.sweepLocked()
	history.mu.Unlock()
	entries := history.indexes[index].removed["shared"]
	require.Len(t, entries, 1, "only the old transaction's")
	require.Equal(t, 1, cap(entries), "the array of the others is not kept")
	oldest.release()
	requireNoIndexHistory(t, history, "the last transaction ended")
}

// An index that is dropped while a transaction is open takes its past along,
// and the history no longer keeps the index and its lists.
func TestNodeIndexHistoryOfADroppedIndexGoesWithIt(t *testing.T) {
	const people = 50
	f := newOwnKeyFixture(t, people, 0)
	require.NoError(t, f.schema.AddConstraint(Constraint{Name: "person_n", Type: ConstraintNodeKey, Label: "Person", Properties: []string{"id", "n"}}))
	history, ids := &f.engine.nodeIndexHistory, keyedNodeIDs("person", people)
	tx := f.begin(t)
	f.commit(t, func(node *Node) { node.Properties["id"] = "moved-" + string(node.ID) }, ids...)
	changed, past := history.sizes(t)
	entries := changed + past
	require.Len(t, history.indexes, 3)

	property, found := f.schema.GetCompositeIndex("person_id")
	require.True(t, found)
	late := history.changesOf(commitStates{version: tx.badgerReadTs + 100})
	require.NoError(t, f.schema.DropIndex("person_id"))
	require.Len(t, history.indexes, 2)
	changed, past = history.sizes(t)
	require.Equal(t, entries-2*people, changed+past)
	require.NoError(t, property.replaceNode(f.ctx, ids[0], map[string]interface{}{"id": "moved-" + string(ids[0])}, map[string]interface{}{"id": "late"}, late))
	require.NotContains(t, history.indexes, property, "a commit that still changes the dropped index keeps nothing")

	dropped := weak.Make(property)
	property = nil
	require.Eventually(t, func() bool { runtime.GC(); return dropped.Value() == nil }, 10*time.Second, 10*time.Millisecond, "the dropped index is free")

	require.NoError(t, f.schema.DropConstraint("person_n"))
	require.Len(t, history.indexes, 1)
	require.NoError(t, f.schema.ReplaceFromDefinition(f.ctx, &SchemaDefinition{Version: schemaDefinitionVersion}))
	require.Empty(t, history.indexes, "another definition replaces the last index")
	changed, past = history.sizes(t)
	require.Zero(t, changed+past)
	require.NoError(t, tx.Rollback())
	requireNoIndexHistory(t, history, "the last transaction ended")
}
