package storage

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pollCountingContext counts how often work asks whether it was cancelled. An
// index lookup asks once for each entry and each node it looks at, so the count
// is its work.
type pollCountingContext struct {
	context.Context
	polls atomic.Int64
}

func (c *pollCountingContext) Err() error {
	c.polls.Add(1)
	return c.Context.Err()
}

// askedContext calls asked whenever work asks whether it was cancelled, so a
// test can act in the middle of it.
type askedContext struct {
	context.Context
	asked func() error
}

func (c askedContext) Err() error {
	if err := c.asked(); err != nil {
		return err
	}
	return c.Context.Err()
}

// ownKeyFixture is a store with an index on one property and one on two, whose
// keyed nodes are Person and whose other nodes are Other.
type ownKeyFixture struct {
	ctx    context.Context
	engine *BadgerEngine
	schema *SchemaManager
}

func newOwnKeyFixture(t testing.TB, people, others int) *ownKeyFixture {
	t.Helper()
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{InMemory: true}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	f := &ownKeyFixture{ctx: t.Context(), engine: engine, schema: engine.GetSchemaForNamespace("pd")}
	require.NoError(t, f.schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	require.NoError(t, f.schema.AddCompositeIndex("person_grp_id", "Person", []string{"grp", "id"}))
	f.schema.MarkPropertyIndexesFilled()
	f.create(t, "Person", "person", people)
	f.create(t, "Other", "other", others)
	return f
}

func (f *ownKeyFixture) create(t testing.TB, label, prefix string, count int) {
	t.Helper()
	nodes := make([]*Node, count)
	for i := range nodes {
		key := fmt.Sprintf("%s-%05d", prefix, i)
		nodes[i] = &Node{ID: NodeID("pd:" + key), Labels: []string{label}, Properties: map[string]interface{}{"id": key, "grp": "grp-" + key, "n": int64(0)}}
	}
	require.NoError(t, f.engine.BulkCreateNodes(f.ctx, nodes))
}

func (f *ownKeyFixture) begin(t testing.TB) *BadgerTransaction {
	t.Helper()
	tx, err := f.engine.BeginTransaction(f.ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	return tx
}

// commit applies change to the nodes in one commit of another client.
func (f *ownKeyFixture) commit(t testing.TB, change func(*Node), ids ...NodeID) {
	t.Helper()
	peer, err := f.engine.BeginTransaction(f.ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer func() { _ = peer.Rollback() }()
	require.NoError(t, peer.SetNamespace("pd"))
	for _, id := range ids {
		before, err := peer.GetNode(f.ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		change(after)
		require.NoError(t, peer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	require.NoError(t, peer.Commit())
}

// fillPropertyIndex fills the index on id from the stored nodes, as CREATE INDEX
// does.
func (f *ownKeyFixture) fillPropertyIndex(t testing.TB) {
	t.Helper()
	values := make(map[NodeID]interface{})
	require.NoError(t, StreamStoredNodes(f.ctx, f.engine, StreamNodesOptions{}, func(node *Node) error {
		if slices.Contains(node.Labels, "Person") {
			values[node.ID] = node.Properties["id"]
		}
		return nil
	}))
	require.NoError(t, f.schema.BackfillPropertyIndex("Person", "id", values))
}

// storeOnly runs commit up to the moment when it is stored and its index entries
// are not published yet. The function it returns lets it finish.
func (f *ownKeyFixture) storeOnly(t testing.TB, commit func() error) (publish func()) {
	t.Helper()
	stored, release := make(chan struct{}), make(chan struct{})
	var enter, leave sync.Once
	restore := setPublicationStageHook(func(uint64) { enter.Do(func() { close(stored); <-release }) })
	committed := make(chan error, 1)
	go func() { committed <- commit() }()
	finish := func() (err error) {
		leave.Do(func() {
			close(release)
			err = <-committed
			restore()
		})
		return err
	}
	t.Cleanup(func() { _ = finish() })
	select {
	case <-stored:
	case err := <-committed:
		committed <- err
		t.Fatalf("the commit ended without a publication: %v", err)
	}
	return func() { t.Helper(); require.NoError(t, finish()) }
}

func setting(property string, value interface{}) func(*Node) {
	return func(node *Node) { node.Properties[property] = value }
}

func keyedNodeIDs(prefix string, count int) []NodeID {
	ids := make([]NodeID, count)
	for i := range ids {
		ids[i] = NodeID(fmt.Sprintf("pd:%s-%05d", prefix, i))
	}
	return ids
}

// lookupInTransaction reads an index the way the query layer does: the current
// entries, reconciled with the transaction's snapshot, then its own writes.
// complete is false when the index cannot answer. The label is scanned then.
func lookupInTransaction(ctx context.Context, tx *BadgerTransaction, schema *SchemaManager, label string, properties []string, values []interface{}) (ids []NodeID, complete bool, err error) {
	scan := func() ([]NodeID, bool, error) {
		nodes, err := tx.GetNodesByLabel(ctx, label)
		for _, node := range nodes {
			matches := true
			for i, value := range values {
				matches = matches && node.Properties[properties[i]] == value
			}
			if matches {
				ids = append(ids, node.ID)
			}
		}
		return ids, false, err
	}
	if len(properties) == 1 {
		current, available, err := schema.PropertyIndexLookupAvailable(ctx, label, properties[0], values[0])
		if err != nil {
			return nil, false, err
		}
		if !available {
			return scan()
		}
		if ids, complete, err = tx.ReconcileNodeIndexCandidates(ctx, current, label, properties, values); err != nil {
			return nil, false, err
		}
		if !complete {
			return scan()
		}
		ids, err = tx.MergePendingPropertyMatches(ctx, ids, label, properties[0], values[0])
		return ids, true, err
	}
	index, found := schema.GetCompositeIndex("person_grp_id")
	if !found {
		return scan()
	}
	current, err := schema.CompositeIndexLookup(ctx, index, values, len(values) == len(index.Properties))
	if err != nil {
		return nil, false, err
	}
	if ids, complete, err = tx.ReconcileNodeIndexCandidates(ctx, current, label, properties[:len(values)], values); err != nil {
		return nil, false, err
	}
	if !complete {
		return scan()
	}
	ids, err = tx.MergePendingCompositeMatches(ctx, ids, label, properties, values)
	return ids, true, err
}

// A lookup by key in an open transaction costs the same however much others
// have changed since its BEGIN, under whatever label, and whether or not the
// key exists.
func TestIndexLookupInOpenTransactionLooksAtItsOwnKeyOnly(t *testing.T) {
	const people, others, lookups = 1500, 3000, 20
	work := func(t *testing.T, changed int, overlapping bool) map[string]int64 {
		f := newOwnKeyFixture(t, people, others)
		var tx *BadgerTransaction
		if overlapping {
			// BEGIN falls into another COMMIT that is written and still ends.
			paused, resume := make(chan struct{}), make(chan struct{})
			var pause, release sync.Once
			restore := setCommitTailHook(func() { pause.Do(func() { close(paused); <-resume }) })
			defer restore()
			defer release.Do(func() { close(resume) })
			peer := f.begin(t)
			_, err := peer.CreateNode(f.ctx, &Node{ID: "pd:overlap", Labels: []string{"Other"}})
			require.NoError(t, err)
			committed := make(chan error, 1)
			go func() { committed <- peer.Commit() }()
			<-paused
			tx = f.begin(t)
			require.NotNil(t, tx.inflightAtBegin, "BEGIN must overlap the COMMIT")
			release.Do(func() { close(resume) })
			require.NoError(t, <-committed)
		} else {
			tx = f.begin(t)
		}
		// Half of the changes are under the label and give nodes new keys.
		f.commit(t, setting("n", int64(1)), keyedNodeIDs("other", changed/2)...)
		f.commit(t, func(node *Node) { node.Properties["id"] = "moved-" + string(node.ID) }, keyedNodeIDs("person", people)[people-changed/4:]...)
		f.commit(t, setting("n", int64(1)), keyedNodeIDs("person", people)[people-changed/4:]...)

		counts := make(map[string]int64)
		for name, value := range map[string]func(int) (properties []string, values []interface{}, want int){
			"existing key": func(i int) ([]string, []interface{}, int) {
				return []string{"id"}, []interface{}{fmt.Sprintf("person-%05d", i)}, 1
			},
			"absent key": func(i int) ([]string, []interface{}, int) {
				return []string{"id"}, []interface{}{fmt.Sprintf("absent-%05d", i)}, 0
			},
			"two properties": func(i int) ([]string, []interface{}, int) {
				key := fmt.Sprintf("person-%05d", i)
				return []string{"grp", "id"}, []interface{}{"grp-" + key, key}, 1
			},
			"first of two properties": func(i int) ([]string, []interface{}, int) {
				return []string{"grp", "id"}, []interface{}{fmt.Sprintf("grp-person-%05d", i)}, 1
			},
		} {
			ctx := &pollCountingContext{Context: f.ctx}
			for i := range lookups {
				properties, values, want := value(i)
				ids, complete, err := lookupInTransaction(ctx, tx, f.schema, "Person", properties, values)
				require.NoError(t, err)
				require.True(t, complete, name)
				require.Len(t, ids, want, name)
				// Another client's COMMIT between two lookups changes nothing.
				f.commit(t, setting("n", int64(i)), "pd:other-00000")
				_, err = tx.CurrentNodeIndexMatchesSnapshot(ctx)
				require.NoError(t, err)
			}
			counts[name] = ctx.polls.Load()
		}
		return counts
	}
	for _, overlapping := range []bool{false, true} {
		t.Run(fmt.Sprintf("BEGIN during a COMMIT=%v", overlapping), func(t *testing.T) {
			few, many := work(t, 8, overlapping), work(t, people, overlapping)
			t.Logf("steps of %d lookups beside 8 changed nodes %v, beside %d %v", lookups, few, people, many)
			for name, steps := range many {
				assert.LessOrEqual(t, steps, few[name]+lookups, name)
			}
		})
	}
}

// ownKeyChecker compares every key of both indexes with the transaction's own
// point reads, which are what the lookups must agree with, whether an index
// answers or the label is scanned. answered counts the answers of an index.
type ownKeyChecker struct {
	ids        []NodeID
	keys, grps []interface{}
}

func (c *ownKeyChecker) check(ctx context.Context, tx *BadgerTransaction, schema *SchemaManager) (answered int, err error) {
	people := make([]*Node, 0, len(c.ids))
	for _, id := range c.ids {
		node, err := tx.GetNode(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return answered, err
		}
		if slices.Contains(node.Labels, "Person") {
			people = append(people, node)
		}
	}
	compare := func(properties []string, values []interface{}) error {
		got, complete, err := lookupInTransaction(ctx, tx, schema, "Person", properties, values)
		if err != nil {
			return err
		}
		if complete {
			answered++
		}
		var want []NodeID
		for _, node := range people {
			matches := true
			for i, value := range values {
				matches = matches && node.Properties[properties[i]] == value
			}
			if matches {
				want = append(want, node.ID)
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			return fmt.Errorf("transaction at %d: %v=%v lists %v (by the index: %v), its own reads find %v", tx.badgerReadTs, properties[:len(values)], values, got, complete, want)
		}
		return nil
	}
	for _, key := range c.keys {
		if err := compare([]string{"id"}, []interface{}{key}); err != nil {
			return answered, err
		}
	}
	for _, grp := range c.grps {
		if err := compare([]string{"grp", "id"}, []interface{}{grp}); err != nil {
			return answered, err
		}
		for _, key := range c.keys {
			if err := compare([]string{"grp", "id"}, []interface{}{grp, key}); err != nil {
				return answered, err
			}
		}
	}
	return answered, nil
}

func newOwnKeyChecker() *ownKeyChecker {
	c := &ownKeyChecker{ids: keyedNodeIDs("node", 12)}
	for i := range 4 {
		c.keys = append(c.keys, fmt.Sprintf("key-%d", i))
	}
	for i := range 3 {
		c.grps = append(c.grps, fmt.Sprintf("grp-%d", i))
	}
	return c
}

// randomNodeChange makes one random write through write: it creates, deletes,
// relabels or rekeys a node, keys often going back to an earlier value.
func (c *ownKeyChecker) randomNodeChange(ctx context.Context, random *rand.Rand, tx *BadgerTransaction) error {
	id := c.ids[random.Intn(len(c.ids))]
	before, err := tx.GetNode(ctx, id)
	if errors.Is(err, ErrNotFound) {
		_, err = tx.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"id": c.keys[random.Intn(len(c.keys))], "grp": c.grps[random.Intn(len(c.grps))]}})
		return err
	}
	if err != nil {
		return err
	}
	after := copyNode(before)
	switch random.Intn(8) {
	case 0:
		return tx.DeleteGraphNode(ctx, id, CascadeEdges)
	case 1:
		if slices.Contains(after.Labels, "Person") {
			after.Labels = []string{"Other"}
		} else {
			after.Labels = []string{"Other", "Person"}
		}
	case 2:
		delete(after.Properties, "grp")
	case 3:
		delete(after.Properties, "id")
	case 4, 5:
		after.Properties["grp"] = c.grps[random.Intn(len(c.grps))]
	default:
		after.Properties["id"] = c.keys[random.Intn(len(c.keys))]
	}
	return tx.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after})
}

// Transactions begun at different times each keep the answers of their own
// BEGIN, whatever happens to labels, keys, nodes and an index meanwhile. Some
// hold the lock of a node with relationships to the others, and so read those
// as last committed.
func TestIndexLookupsEqualPointReadsInTransactionsOfDifferentAge(t *testing.T) {
	for seed := range int64(6) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			random := rand.New(rand.NewSource(seed))
			f, c := newOwnKeyFixture(t, 0, 0), newOwnKeyChecker()
			hubs := make(map[NodeID]*BadgerTransaction) // and who holds their locks
			for i, id := range c.ids {
				_, err := f.engine.CreateNode(f.ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"id": c.keys[i%4], "grp": c.grps[i%3]}})
				require.NoError(t, err)
			}
			for i := range 3 {
				hub := NodeID(fmt.Sprintf("pd:hub-%d", i))
				_, err := f.engine.CreateNode(f.ctx, &Node{ID: hub, Labels: []string{"Hub"}})
				require.NoError(t, err)
				for j, id := range c.ids {
					if j%3 != i {
						require.NoError(t, f.engine.CreateEdge(f.ctx, &Edge{ID: EdgeID(fmt.Sprintf("%s-%d", hub, j)), StartNode: hub, EndNode: id, Type: "KNOWS"}))
					}
				}
				hubs[hub] = nil
			}
			var open []*BadgerTransaction
			answered, lastCommitted := 0, 0
			for step := range 150 {
				peer := f.begin(t)
				for range 1 + random.Intn(4) {
					require.NoError(t, c.randomNodeChange(f.ctx, random, peer))
				}
				require.NoError(t, peer.Commit())
				switch random.Intn(5) {
				case 0:
					if len(open) < 6 {
						open = append(open, f.begin(t))
					}
				case 1:
					if len(open) > 0 {
						at := random.Intn(len(open))
						for hub, holder := range hubs {
							if holder == open[at] {
								hubs[hub] = nil
							}
						}
						require.NoError(t, open[at].Rollback())
						open = slices.Delete(open, at, at+1)
					}
				case 2:
					hub := NodeID(fmt.Sprintf("pd:hub-%d", random.Intn(3)))
					if len(open) > 0 && hubs[hub] == nil {
						tx := open[random.Intn(len(open))]
						hubs[hub] = tx
						_, err := tx.LockNodeForWrite(f.ctx, hub)
						require.NoError(t, err)
						_, err = tx.ReadEdges(f.ctx, AdjacentEdgeRead{Node: hub})
						require.NoError(t, err)
					}
				}
				if step%40 == 39 {
					require.NoError(t, f.schema.DropIndex("person_id"))
					require.NoError(t, f.schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
					f.fillPropertyIndex(t)
				}
				for i, tx := range open {
					n, err := c.check(f.ctx, tx, f.schema)
					require.NoError(t, err, "step %d, transaction %d", step, i)
					answered += n
					lastCommitted += len(tx.entityLocks.endpoints)
				}
			}
			t.Logf("the indexes answered %d lookups; nodes read as last committed: %d", answered, lastCommitted)
			require.NotZero(t, answered, "the indexes must have answered")
			require.NotZero(t, lastCommitted, "nodes must have been read as last committed")
		})
	}
}

// The transaction's own writes, and a node it reads as last committed because
// it holds the write lock, agree with its point reads too.
func TestIndexLookupsSeeOwnWritesAndLockedNodes(t *testing.T) {
	f, c := newOwnKeyFixture(t, 0, 0), newOwnKeyChecker()
	for i, id := range c.ids[:8] {
		_, err := f.engine.CreateNode(f.ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"id": c.keys[i%4], "grp": c.grps[i%3]}})
		require.NoError(t, err)
	}
	tx := f.begin(t)
	check := func(what string) {
		t.Helper()
		answered, err := c.check(f.ctx, tx, f.schema)
		require.NoError(t, err, what)
		require.Equal(t, len(c.keys)+len(c.grps)*(1+len(c.keys)), answered, "the index must answer every key: %s", what)
	}
	check("at BEGIN")
	f.commit(t, setting("id", c.keys[3]), c.ids[0], c.ids[1])
	check("others changed two keys")
	locked, err := tx.LockNodeForWrite(f.ctx, c.ids[0])
	require.NoError(t, err)
	require.Equal(t, c.keys[3], locked.Properties["id"])
	check("one of them is locked and read as last committed")
	after := copyNode(locked)
	after.Properties["id"] = c.keys[2]
	require.NoError(t, tx.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: locked, After: after}))
	check("the locked node has a new key of ours")
	_, err = tx.CreateNode(f.ctx, &Node{ID: c.ids[9], Labels: []string{"Person"}, Properties: map[string]interface{}{"id": c.keys[1], "grp": c.grps[1]}})
	require.NoError(t, err)
	require.NoError(t, tx.DeleteGraphNode(f.ctx, c.ids[2], CascadeEdges))
	check("we created one node and deleted another")
	_, complete, err := tx.ReconcileNodeIndexCandidates(f.ctx, nil, "Person", nil, nil)
	require.NoError(t, err)
	require.False(t, complete, "a lookup without a key has no answer")
	f.commit(t, setting("id", c.keys[0]), c.ids[1])
	require.NoError(t, f.engine.DeleteNode(f.ctx, c.ids[4]))
	check("others changed a key back and deleted a node")
	require.NoError(t, tx.Commit())
}

// A transaction that begins after a COMMIT is stored and before its index
// entries are published reads that COMMIT. Its lookups find it at once, without
// waiting for the publication, and afterwards.
func TestIndexLookupFindsStoredCommitBeforeItsEntriesArePublished(t *testing.T) {
	f := newOwnKeyFixture(t, 3, 0)
	peer := f.begin(t)
	for id, change := range map[NodeID]func(*Node){
		"pd:person-00000": setting("id", "stored"),
		"pd:person-00001": func(node *Node) { node.Labels = []string{"Other"} },
	} {
		before, err := peer.GetNode(f.ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		change(after)
		require.NoError(t, peer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	_, err := peer.CreateNode(f.ctx, &Node{ID: "pd:made", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "made", "grp": "grp-made"}})
	require.NoError(t, err)
	publish := f.storeOnly(t, peer.Commit)
	tx := f.begin(t)
	node, err := tx.GetNode(f.ctx, "pd:person-00000")
	require.NoError(t, err)
	require.Equal(t, "stored", node.Properties["id"], "the snapshot holds the stored COMMIT")
	check := func(what string) {
		t.Helper()
		for value, want := range map[string]int{"stored": 1, "person-00000": 0, "person-00001": 0, "person-00002": 1, "made": 1, "later": 0} {
			for _, properties := range [][]string{{"id"}, {"grp", "id"}} {
				values := []interface{}{value}
				if len(properties) == 2 {
					values = []interface{}{"grp-" + value, value}
					if value == "stored" {
						values[0] = "grp-person-00000"
					}
				}
				ids, complete, err := lookupInTransaction(f.ctx, tx, f.schema, "Person", properties, values)
				require.NoError(t, err)
				require.True(t, complete, what)
				require.Len(t, ids, want, "%s: %v", what, values)
			}
		}
	}
	current, err := tx.CurrentNodeIndexMatchesSnapshot(f.ctx)
	require.NoError(t, err)
	require.False(t, current, "the indexes do not hold the snapshot's COMMIT yet")
	check("not published yet")
	publish()
	check("published")
	current, err = tx.CurrentNodeIndexMatchesSnapshot(f.ctx)
	require.NoError(t, err)
	require.True(t, current)
	f.commit(t, setting("id", "later"), "pd:person-00000")
	check("changed again")
}

// An index that is dropped, created, filled or rebuilt while a transaction is
// open holds entries of a later time. It must give the transaction the right
// nodes or leave the lookup to a label scan.
func TestIndexLookupsBesideIndexChanges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, f *ownKeyFixture)
	}{
		{"unchanged", func(*testing.T, *ownKeyFixture) {}},
		{"dropped", func(t *testing.T, f *ownKeyFixture) { require.NoError(t, f.schema.DropIndex("person_id")) }},
		{"dropped and created again", func(t *testing.T, f *ownKeyFixture) {
			require.NoError(t, f.schema.DropIndex("person_id"))
			require.NoError(t, f.schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
			f.fillPropertyIndex(t)
		}},
		{"rebuilt", func(t *testing.T, f *ownKeyFixture) {
			require.NoError(t, f.engine.rebuildUniqueConstraintValues("pd", f.schema))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOwnKeyFixture(t, 3, 0)
			tx := f.begin(t)
			check := func(tx *BadgerTransaction, want map[string]int) (answered bool) {
				t.Helper()
				for value, count := range want {
					ids, complete, err := lookupInTransaction(f.ctx, tx, f.schema, "Person", []string{"id"}, []interface{}{value})
					require.NoError(t, err)
					require.Len(t, ids, count, "%s, by the index: %v", value, complete)
					answered = answered || complete
				}
				return answered
			}
			f.commit(t, setting("id", "before"), "pd:person-00000")
			tc.change(t, f)
			require.Equal(t, tc.name == "unchanged", check(tx, map[string]int{"person-00000": 1, "before": 0, "person-00001": 1}))
			f.commit(t, setting("id", "after"), "pd:person-00001")
			check(tx, map[string]int{"person-00000": 1, "before": 0, "person-00001": 1, "after": 0})
			later := f.begin(t)
			f.commit(t, setting("id", "last"), "pd:person-00001")
			answered := check(later, map[string]int{"person-00000": 0, "before": 1, "person-00001": 0, "after": 1, "last": 0})
			require.Equal(t, tc.name != "dropped", answered, "a transaction begun afterwards uses the index")
		})
	}
}

// The indexes of a store that is opened again serve open transactions too.
func TestIndexLookupsBesideChangesAfterReopening(t *testing.T) {
	dir := t.TempDir()
	open := func() *ownKeyFixture {
		engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
		require.NoError(t, err)
		return &ownKeyFixture{ctx: t.Context(), engine: engine, schema: engine.GetSchemaForNamespace("pd")}
	}
	f := open()
	require.NoError(t, f.schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	f.create(t, "Person", "person", 20)
	require.NoError(t, f.engine.Close())
	f = open()
	defer func() { require.NoError(t, f.engine.Close()) }()
	require.NoError(t, f.engine.EnsureNamespaceMVCC("pd"))
	tx := f.begin(t)
	f.commit(t, setting("id", "moved"), "pd:person-00003")
	for value, want := range map[string]int{"person-00003": 1, "moved": 0, "person-00004": 1} {
		ids, complete, err := lookupInTransaction(f.ctx, tx, f.schema, "Person", []string{"id"}, []interface{}{value})
		require.NoError(t, err)
		require.True(t, complete, value)
		require.Len(t, ids, want, value)
	}
	require.NoError(t, tx.Rollback())
}

// Readers of every age beside writers: each lookup agrees with the reader's
// own point reads. Run with -race.
func TestIndexLookupsEqualPointReadsBesideWriters(t *testing.T) {
	f, c := newOwnKeyFixture(t, 0, 0), newOwnKeyChecker()
	writers, readers, stop := sync.WaitGroup{}, sync.WaitGroup{}, make(chan struct{})
	failed := make(chan error, 8)
	for w := range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			random := rand.New(rand.NewSource(int64(w)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				peer, err := f.engine.BeginTransaction(f.ctx, OrdinaryBegin)
				if err != nil {
					failed <- err
					return
				}
				if err = peer.SetNamespace("pd"); err == nil {
					for range 1 + random.Intn(3) {
						if err = c.randomNodeChange(f.ctx, random, peer); err != nil {
							break
						}
					}
				}
				if err != nil || peer.Commit() != nil {
					_ = peer.Rollback() // another writer was first
				}
			}
		}()
	}
	var answered atomic.Int64
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for range 25 {
				tx, err := f.engine.BeginTransaction(f.ctx, OrdinaryBegin)
				if err == nil {
					err = tx.SetNamespace("pd")
				}
				for i := 0; err == nil && i < 4; i++ {
					var n int
					n, err = c.check(f.ctx, tx, f.schema)
					answered.Add(int64(n))
				}
				if err != nil {
					failed <- err
					return
				}
				_ = tx.Rollback()
			}
		}()
	}
	readers.Wait()
	close(stop)
	writers.Wait()
	select {
	case err := <-failed:
		t.Fatal(err)
	default:
	}
	require.NotZero(t, answered.Load())
}

// A transaction reads the other ends of the relationships that it has read of a
// locked node as last committed. Its lookups find them so from the moment a commit is stored, when
// the indexes do not hold it yet, and also when the label is scanned because an
// index was filled after BEGIN.
func TestIndexLookupsFindTheOtherEndsOfALockedNodeAsLastCommitted(t *testing.T) {
	const hub, rekeyed, relabeled, unchanged = NodeID("pd:person-00000"), NodeID("pd:person-00001"), NodeID("pd:person-00002"), NodeID("pd:person-00003")
	for _, nodesChangedBefore := range []bool{false, true} {
		t.Run(fmt.Sprintf("others changed nodes before=%v", nodesChangedBefore), func(t *testing.T) {
			f := newOwnKeyFixture(t, 6, 2)
			for i, end := range []NodeID{rekeyed, relabeled, unchanged} {
				require.NoError(t, f.engine.CreateEdge(f.ctx, &Edge{ID: EdgeID(fmt.Sprintf("pd:edge-%d", i)), StartNode: hub, EndNode: end, Type: "KNOWS"}))
			}
			tx := f.begin(t)
			if nodesChangedBefore {
				f.commit(t, setting("n", int64(1)), "pd:other-00000")
			} else {
				require.NoError(t, f.engine.CreateEdge(f.ctx, &Edge{ID: "pd:another", StartNode: "pd:other-00000", EndNode: "pd:other-00001", Type: "KNOWS"}))
			}
			_, err := tx.LockNodeForWrite(f.ctx, hub)
			require.NoError(t, err)
			edges, err := tx.ReadEdges(f.ctx, AdjacentEdgeRead{Node: hub})
			require.NoError(t, err)
			require.Len(t, edges, 3)

			c := &ownKeyChecker{ids: keyedNodeIDs("person", 6)}
			for i := range 6 {
				key := fmt.Sprintf("person-%05d", i)
				c.keys, c.grps = append(c.keys, key), append(c.grps, "grp-"+key)
			}
			c.keys = append(c.keys, "new")
			keys := len(c.keys) + len(c.grps)*(1+len(c.keys))
			check := func(what string, byIndex int) {
				t.Helper()
				answered, err := c.check(f.ctx, tx, f.schema)
				require.NoError(t, err, what)
				require.Equal(t, byIndex, answered, "answers of the indexes: %s", what)
			}
			check("others changed none of them", keys)

			peer := f.begin(t)
			for id, change := range map[NodeID]func(*Node){rekeyed: setting("id", "new"), relabeled: func(node *Node) { node.Labels = []string{"Other"} }} {
				before, err := peer.GetNode(f.ctx, id)
				require.NoError(t, err)
				after := copyNode(before)
				change(after)
				require.NoError(t, peer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
			}
			publish := f.storeOnly(t, peer.Commit)
			node, err := tx.GetNode(f.ctx, rekeyed)
			require.NoError(t, err)
			require.Equal(t, "new", node.Properties["id"], "the transaction reads the stored COMMIT")
			check("stored and not published", keys)
			current, err := tx.CurrentNodeIndexMatchesSnapshot(f.ctx)
			require.NoError(t, err)
			require.False(t, current, "the indexes do not describe what the transaction reads")
			publish()
			check("published", keys)

			require.NoError(t, f.schema.DropIndex("person_id"))
			require.NoError(t, f.schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
			f.fillPropertyIndex(t)
			check("one index filled again", keys-len(c.keys))
			require.NoError(t, f.schema.DropIndex("person_grp_id"))
			check("the other dropped", 0)
		})
	}
}

// While a large COMMIT in the snapshot publishes its entries, a transaction
// reads its nodes once for each index, and then looks at its own key only.
func TestIndexLookupsReadAnUnpublishedCommitOnce(t *testing.T) {
	const people, lookups = 600, 20
	f := newOwnKeyFixture(t, people, 0)
	peer := f.begin(t)
	for i, id := range keyedNodeIDs("person", people) {
		before, err := peer.GetNode(f.ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["id"] = fmt.Sprintf("moved-%05d", i)
		require.NoError(t, peer.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	publish := f.storeOnly(t, peer.Commit)
	tx := f.begin(t)

	asked := 0
	cancelled := askedContext{Context: f.ctx, asked: func() error {
		if asked++; asked > people/2 {
			return context.Canceled
		}
		return nil
	}}
	_, _, err := lookupInTransaction(cancelled, tx, f.schema, "Person", []string{"id"}, []interface{}{"moved-00000"})
	require.ErrorIs(t, err, context.Canceled, "reading the COMMIT's nodes can be cancelled")
	require.Less(t, asked, people)

	look := func(properties []string, values []interface{}, want int) int64 {
		t.Helper()
		ctx := &pollCountingContext{Context: f.ctx}
		ids, complete, err := lookupInTransaction(ctx, tx, f.schema, "Person", properties, values)
		require.NoError(t, err)
		require.True(t, complete)
		require.Len(t, ids, want, values)
		return ctx.polls.Load()
	}
	for _, properties := range [][]string{{"id"}, {"grp", "id"}} {
		key := func(prefix string, i int) []interface{} {
			if len(properties) == 1 {
				return []interface{}{fmt.Sprintf("%s-%05d", prefix, i)}
			}
			return []interface{}{fmt.Sprintf("grp-person-%05d", i), fmt.Sprintf("%s-%05d", prefix, i)}
		}
		require.GreaterOrEqual(t, look(properties, key("absent", 0), 0), int64(people), "the first lookup reads the COMMIT's nodes")
		var most int64
		for i := range lookups {
			most = max(most, look(properties, key("moved", i), 1), look(properties, key("person", i), 0), look(properties, key("absent", i), 0))
		}
		require.Less(t, most, int64(100), "the others look at their own key")
	}
	require.NotNil(t, tx.unpublished)
	publish()
	look([]string{"id"}, []interface{}{"moved-00001"}, 1)
	require.Nil(t, tx.unpublished, "given back once the COMMIT has published")
}

// Transactions that begin while others change the one key again and again find
// the node under the key their point read shows. Run with -race.
func TestIndexLookupsOfTransactionsThatBeginBetweenCommits(t *testing.T) {
	const id, readers, transactions = NodeID("pd:person-00000"), 6, 150
	f := newOwnKeyFixture(t, 1, 0)
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				f.commit(t, setting("id", fmt.Sprintf("key-%d", i%3)), id)
			}
		}
	}()
	var group sync.WaitGroup
	for range readers {
		group.Add(1)
		go func() {
			defer group.Done()
			for range transactions {
				tx, err := f.engine.BeginTransaction(f.ctx, OrdinaryBegin)
				if !assert.NoError(t, err) || !assert.NoError(t, tx.SetNamespace("pd")) {
					return
				}
				node, err := tx.GetNode(f.ctx, id)
				if assert.NoError(t, err) {
					for range 3 {
						ids, complete, err := lookupInTransaction(f.ctx, tx, f.schema, "Person", []string{"id"}, []interface{}{node.Properties["id"]})
						assert.NoError(t, err)
						assert.True(t, complete)
						assert.Equal(t, []NodeID{id}, ids, "transaction at %d, key %v", tx.badgerReadTs, node.Properties["id"])
					}
				}
				assert.NoError(t, tx.Rollback())
			}
		}()
	}
	group.Wait()
	close(stop)
	<-stopped
	requireNoIndexHistory(t, &f.engine.nodeIndexHistory, "every transaction ended")
}
