package cypher

import (
	"fmt"
	"testing"
	"time"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A node or relationship from db.temporal.asOf has the ID of the present one, and is of
// another state. In a statement that writes neither takes the place of the other, in
// whatever order a row holds them: a SET from the older one brings its properties back, and
// a change of the present one does not show in it (N152-1502).
//
// The names of a row come in random order, so each statement runs many times.
func TestAnOlderVersionIsNoImageOfThePresentOne(t *testing.T) {
	const (
		texts = "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row "
		label = "CALL db.temporal.asOf('Source', 'key', 'k', 'from', 'to', $at, $at, 0) YIELD node AS old "
		node  = "MATCH (now:Source) "
		link  = "MATCH ()-[now:LINK]->() "
		reset = "MATCH (n:Source)-[r:LINK]->() SET n = {key: 'k', from: datetime('2020-01-01T00:00:00Z'), page: 7}, r = {page: 7}"
		alter = "MATCH (n:Source)-[r:LINK]->() SET n.page = 8, n.more = 'new', r.page = 8, r.more = 'new'"
	)
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newHistoricalQueryStore(t), "test"), QueryCachePolicy{MaxEntries: 0})
	run := func(t *testing.T, text string, params map[string]any) string {
		result, err := exec.Execute(t.Context(), text, params)
		require.NoError(t, err, text)
		return fmt.Sprint(result.Rows)
	}
	run(t, "CREATE (:Source)-[:LINK]->(:End)", nil)
	for _, source := range []struct {
		text         string
		relationship bool
	}{
		{texts + "WITH row.m AS old " + node, false}, {node + texts + "WITH now, row.m AS old ", false}, {label + node, false}, {node + label, false},
		{texts + "WITH row.r AS old " + link, true}, {link + texts + "WITH now, row.r AS old ", true},
	} {
		for _, form := range []struct{ write, rows, stored string }{
			{"SET now = old", "[]", "7 <nil> <nil>"},
			{"SET now.page = old.page", "[]", "7 new <nil>"},
			{"SET now += old", "[]", "7 new <nil>"},
			{"SET now.page = 9 RETURN old.page, old.more, now.page", "[[7 <nil> 9]]", "9 new <nil>"},
			{"SET now.page = 9 WITH collect(old) AS olds, collect(now) AS nows RETURN olds[0].page, nows[0].page", "[[7 9]]", "9 new <nil>"},
			{"WITH now, [old, now] AS both SET now.page = 9 RETURN both[0].page, both[1].page", "[[7 9]]", "9 new <nil>"},
			{"WITH now, {old: old, now: now} AS both SET now.page = 9 RETURN both.old.page, both.now.page", "[[7 9]]", "9 new <nil>"},
			// The older one shows what was then, and what the statement assigns through it. That
			// alone is stored: the rest stays as it is now.
			{"SET old.seen = 1 SET now.page = 9 SET old.more = 'more' RETURN old.page, old.seen, now.more, now.seen", "[[7 1 more 1]]", "9 more 1"},
			{"SET old.page = old.page", "[]", "7 new <nil>"},
			{"SET old = old", "[]", "7 <nil> <nil>"},
			{"SET old += old", "[]", "7 new <nil>"},
			{"SET old.page = old.page, now.seen = 1, old.more = old.more", "[]", "7 <nil> 1"},
			{"SET now.page = old.page, old.seen = 1", "[]", "7 new 1"},
			{"SET old.seen = 1, now.page = old.page", "[]", "7 new 1"},
			{"SET old = {page: 5} SET old.seen = 1 RETURN old.page, now.more", "[[5 <nil>]]", "5 <nil> 1"},
			// Neo4j applies consecutive properties of one name at once, and every map and entity
			// by itself: what comes after one sees it under the other name, too.
			{"SET old += {page: 9}, old.seen = now.page RETURN old.page, old.seen, now.page, now.seen", "[[9 9 9 9]]", "9 new 9"},
			{"SET old = {page: 9}, old.seen = now.page", "[]", "9 <nil> 9"},
			{"SET old.page = 9, old += {seen: now.page}", "[]", "9 new 9"},
			{"SET old += {page: 9}, old = now", "[]", "9 new <nil>"},
			{"SET old.page = 9, old.seen = now.page", "[]", "9 new 8"},
			{"SET old.page = 9, old['seen'] = now.page", "[]", "9 new 8"},
			{"FOREACH (one IN [1, 2] | SET old.seen = one)", "[]", "8 new 2"},
			{"REMOVE old.more RETURN old.page, now.more", "[[7 <nil>]]", "8 <nil> <nil>"},
			{"SET old.seen = 1 REMOVE old.page RETURN old.page, now.page, old.seen", "[[<nil> <nil> 1]]", "<nil> new 1"},
		} {
			t.Run(source.text+form.write, func(t *testing.T) {
				seen, expected := make(map[string]int), form.rows+" node "+form.stored+" relationship 8 new <nil>"
				if source.relationship {
					expected = form.rows + " node 8 new <nil> relationship " + form.stored
				}
				for range 30 {
					run(t, reset, nil)
					time.Sleep(2 * time.Millisecond)
					params := map[string]any{"at": time.Now().UTC()}
					time.Sleep(2 * time.Millisecond)
					run(t, alter, nil)
					rows := run(t, source.text+form.write, params)
					result, err := exec.Execute(t.Context(), "MATCH (n:Source)-[r:LINK]->() RETURN n.page, n.more, n.seen, r.page, r.more, r.seen", nil)
					require.NoError(t, err)
					require.Len(t, result.Rows, 1)
					now := result.Rows[0]
					seen[rows+" node "+fmt.Sprint(now[0], " ", now[1], " ", now[2])+" relationship "+fmt.Sprint(now[3], " ", now[4], " ", now[5])]++
				}
				require.Equal(t, map[string]int{expected: 30}, seen)
			})
		}
	}
	// What is read of an older one is what was then, whatever is assigned through it before or
	// after, in this row or another one.
	sinks := []string{
		"%s MATCH (sink:Sink) SET sink.copied = old.page, old.seen = 1", "%s MATCH (sink:Sink) SET sink.copied = old.page SET old.seen = 1",
		"%s MATCH (sink:Sink) SET old.seen = 1, sink.copied = old.page", "%s WITH old, old AS alias MATCH (sink:Sink) SET sink.copied = old.page, alias.seen = 1",
		"%s WITH old, [old] AS list MATCH (sink:Sink) SET sink.copied = list[0].page, old.seen = 1", "%s WITH old, {old: old} AS map MATCH (sink:Sink) SET sink.copied = map.old.page, old.seen = 1",
		"%s MATCH (sink:Sink) SET sink = old, old.seen = 1 SET sink.copied = sink.page", "%s MATCH (sink:Sink) FOREACH (i IN [1] | SET sink.copied = old.page, old.seen = 1)",
		"%s MERGE (sink:Sink {name: 'sink'}) ON MATCH SET sink.copied = old.page, old.seen = 1",
	}
	for _, source := range []struct {
		text         string
		relationship bool
	}{{texts + "WITH row.m AS old", false}, {label + "WITH old", false}, {texts + "WITH row.r AS old", true}} {
		for _, form := range sinks {
			statement := fmt.Sprintf(form, source.text)
			t.Run(statement, func(t *testing.T) {
				run(t, "MATCH (sink:Sink) DELETE sink", nil)
				run(t, "UNWIND [1, 2, 3] AS number CREATE (:Sink {name: 'sink'})", nil)
				run(t, reset, nil)
				time.Sleep(2 * time.Millisecond)
				params := map[string]any{"at": time.Now().UTC()}
				time.Sleep(2 * time.Millisecond)
				run(t, alter, nil)
				run(t, statement, params)
				expected := "[[[7 7 7] 8 new 1 8 new <nil>]]"
				if source.relationship {
					expected = "[[[7 7 7] 8 new <nil> 8 new 1]]"
				}
				require.Equal(t, expected, run(t, "MATCH (sink:Sink) WITH collect(sink.copied) AS copied MATCH (n:Source)-[r:LINK]->() RETURN copied, n.page, n.more, n.seen, r.page, r.more, r.seen", nil))
			})
		}
	}
	for _, form := range []struct{ statement, rows, stored string }{
		{texts + "WITH row.m AS old " + node + "SET old:Extra, now.seen = 1 RETURN old:Extra, old.page, now:Extra", "[[true 7 true]]", "[[8 new 1 true 8 new <nil>]]"},
		{texts + "WITH row.m AS old " + node + "SET old:Extra, old.seen = CASE WHEN now:Extra THEN 1 ELSE 0 END RETURN now.seen", "[[1]]", "[[8 new 1 true 8 new <nil>]]"},
		{texts + "WITH row.m AS old " + node + "SET now:Extra WITH old, now REMOVE old:Extra RETURN old.page, now:Extra", "[[7 false]]", "[[8 new <nil> false 8 new <nil>]]"},
		{texts + "WITH row.m AS old CALL db.create.setNodeVectorProperty(old, 'seen', [1.0, 2.0]) RETURN old.page, old.seen", "[[7 [1 2]]]", "[[8 new [1 2] false 8 new <nil>]]"},
		{texts + "WITH row.r AS old CALL db.create.setRelationshipVectorProperty(old, 'seen', [1.0, 2.0]) RETURN old.page, old.seen", "[[7 [1 2]]]", "[[8 new <nil> false 8 new [1 2]]]"},
	} {
		t.Run(form.statement, func(t *testing.T) {
			run(t, reset+" REMOVE n:Extra", nil)
			time.Sleep(2 * time.Millisecond)
			params := map[string]any{"at": time.Now().UTC()}
			time.Sleep(2 * time.Millisecond)
			run(t, alter, nil)
			require.Equal(t, form.rows, run(t, form.statement, params))
			require.Equal(t, form.stored, run(t, "MATCH (n:Source)-[r:LINK]->() RETURN n.page, n.more, n.seen, n:Extra, r.page, r.more, r.seen", nil))
		})
	}
}

// The next item of a clause reads what the one before has written through the other name, and
// so does an image that a path holds for itself.
func TestTheNextItemReadsWhatAnOlderVersionWasGiven(t *testing.T) {
	const (
		nodes = "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row WITH row.m AS old "
		links = "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row WITH row.r AS old "
	)
	for _, form := range []struct{ statement, answer, stored string }{
		{nodes + "MATCH (now:Source) SET old.a = 1, now.b = now.a RETURN now.a, now.b", "[[1 1]]", "[[8 1 1 8 <nil> <nil>]]"},
		{nodes + "MATCH (now:Source) SET now.a = 1, old.b = now.a RETURN now.a, now.b", "[[1 1]]", "[[8 1 1 8 <nil> <nil>]]"},
		{links + "MATCH ()-[now:LINK]->() SET old.a = 1, now.b = now.a RETURN now.a, now.b", "[[1 1]]", "[[8 <nil> <nil> 8 1 1]]"},
		{links + "MATCH ()-[now:LINK]->() SET now.a = 1, old.b = now.a RETURN now.a, now.b", "[[1 1]]", "[[8 <nil> <nil> 8 1 1]]"},
		// The path has images of its own beside the ones that now and the store have.
		{nodes + "MATCH (now:Source) MATCH p = (:Source)-[:LINK]->() SET old.a = 1, now.b = nodes(p)[0].a RETURN now.b", "[[1]]", "[[8 1 1 8 <nil> <nil>]]"},
		{links + "MATCH ()-[now:LINK]->() MATCH p = (:Source)-[:LINK]->() SET old.a = 1, now.b = relationships(p)[0].a RETURN now.b", "[[1]]", "[[8 <nil> <nil> 8 1 1]]"},
		{nodes + "MATCH (now:Source) MATCH p = (:Source)-[:LINK]->() SET old += {a: 1}, old.b = nodes(p)[0].a RETURN now.b", "[[1]]", "[[8 1 1 8 <nil> <nil>]]"},
		{links + "MATCH ()-[now:LINK]->() MATCH p = (:Source)-[:LINK*1..1]->() SET old += {a: 1}, old.b = relationships(p)[0].a RETURN now.b", "[[1]]", "[[8 <nil> <nil> 8 1 1]]"},
		{nodes + "MATCH (now:Source) MATCH p = (:Source)-[:LINK]->() SET old:Extra, old.b = size(labels(nodes(p)[0])) RETURN now.b", "[[2]]", "[[8 <nil> 2 8 <nil> <nil>]]"},
	} {
		t.Run(form.statement, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newHistoricalQueryStore(t), "test"), QueryCachePolicy{MaxEntries: 0})
			run := func(text string, params map[string]any) string {
				result, err := exec.Execute(t.Context(), text, params)
				require.NoError(t, err, text)
				return fmt.Sprint(result.Rows)
			}
			run("CREATE (:Source {page: 7})-[:LINK {page: 7}]->(:End)", nil)
			time.Sleep(2 * time.Millisecond)
			params := map[string]any{"at": time.Now().UTC()}
			time.Sleep(2 * time.Millisecond)
			run("MATCH (n:Source)-[r:LINK]->() SET n.page = 8, r.page = 8", nil)
			require.Equal(t, form.answer, run(form.statement, params))
			require.Equal(t, form.stored, run("MATCH (n:Source)-[r:LINK]->() RETURN n.page, n.a, n.b, r.page, r.a, r.b", nil))
		})
	}
}

// An error in a later assignment takes back what the earlier ones have done through either name.
func TestAFailedWriteThroughAnOlderVersionStoresNothing(t *testing.T) {
	for _, write := range []string{
		"SET old += {page: 9}, now.seen = 1, old.more = {a: 1}", "SET old:Extra, old.page = 9, now = 5", "SET now.page = 9, old = {page: 5}, old['seen'] = {a: 1}",
	} {
		t.Run(write, func(t *testing.T) {
			store, run, params := storeWithASecret(t)
			_, err := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0}).Execute(t.Context(), "CALL db.temporal.asOf($at, 'MATCH (m:Source) RETURN m', {}) YIELD row WITH row.m AS old MATCH (now:Source) "+write, params)
			require.Error(t, err)
			require.Equal(t, "[[8 now <nil> false]]", run("MATCH (n:Source) RETURN n.page, n.secret, n.seen, n:Extra"))
		})
	}
}

// Who writes through an older version waits for another writer, and keeps what that one has
// stored. The older one still shows what was then.
func TestAWriteThroughAnOlderVersionKeepsWhatAPeerHasStored(t *testing.T) {
	waits := runtimeFixtureOwner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
	for name, write := range map[string]string{
		"node": "WITH row.m AS old SET old.seen = 1 RETURN old.page, old.more", "relationship": "WITH row.r AS old SET old.seen = 1 RETURN old.page, old.more",
		"node with both names": "WITH row.m AS old MATCH (now:Source) SET old.seen = 1, now.both = old.page RETURN old.page, old.more",
	} {
		t.Run(name, func(t *testing.T) {
			store := storage.NewNamespacedEngine(newHistoricalQueryStore(t), "test")
			first, second := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0}), NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
			run := func(exec *StorageExecutor, text string, params map[string]any) (string, error) {
				result, err := exec.Execute(t.Context(), text, params)
				if err != nil {
					return "", err
				}
				return fmt.Sprint(result.Rows), nil
			}
			_, err := run(first, "CREATE (:Source {page: 7})-[:LINK {page: 7}]->(:End)", nil)
			require.NoError(t, err)
			time.Sleep(2 * time.Millisecond)
			params := map[string]any{"at": time.Now().UTC()}
			time.Sleep(2 * time.Millisecond)
			for _, text := range []string{"MATCH (n:Source)-[r:LINK]->() SET n.page = 8, r.page = 8", "BEGIN", "MATCH (n:Source)-[r:LINK]->() SET n.more = 'peer', r.more = 'peer'"} {
				_, err := run(first, text, nil)
				require.NoError(t, err, text)
			}
			t.Cleanup(func() { _, _ = run(first, "ROLLBACK", nil) })
			drainMergeKeyWaits(waits)
			done, rows := make(chan error, 1), ""
			go func() {
				var err error
				rows, err = run(second, "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row "+write, params)
				done <- err
			}()
			require.NoError(t, awaitSecondWriterWaits(t, waits, done, func() error { _, err := run(first, "COMMIT", nil); return err }, name))
			require.Equal(t, "[[7 <nil>]]", rows)
			expected := map[string]string{"node": "[[8 peer 1 <nil> 8 peer <nil>]]", "relationship": "[[8 peer <nil> <nil> 8 peer 1]]", "node with both names": "[[8 peer 1 7 8 peer <nil>]]"}[name]
			stored, err := run(second, "MATCH (n:Source)-[r:LINK]->() RETURN n.page, n.more, n.seen, n.both, r.page, r.more, r.seen", nil)
			require.NoError(t, err)
			require.Equal(t, expected, stored)
		})
	}
}

// A node or relationship that this transaction or statement has deleted stays deleted when
// something is written through an older version of it, or the write is refused.
func TestAWriteThroughAnOlderVersionMakesNothingAgain(t *testing.T) {
	const notFound, deleted = "not found", "cannot access properties or labels of a deleted entity"
	for _, form := range []struct {
		write string
		// The errors for a node and a relationship, deleted by the transaction and by the statement.
		node, relationship, nodeNow, relationshipNow string
	}{
		{"SET old.seen = 1", "", notFound, "", ""},
		{"SET old.page = old.page", "", notFound, deleted, deleted},
		{"SET old = old", "", notFound, "", ""},
		{"REMOVE old.page", "", "", "", ""},
		{"SET old:Extra", "", "-", deleted, "-"},
		{"REMOVE old:Source", "", "-", "", "-"},
		{"CALL db.create.setNodeVectorProperty(old, 'vec', [1.0, 2.0])", "", "-", "", "-"},
		{"CALL db.create.setRelationshipVectorProperty(old, 'vec', [1.0, 2.0])", "-", notFound, "-", notFound},
	} {
		for index, refusal := range []string{form.node, form.relationship, form.nodeNow, form.relationshipNow} {
			if refusal == "-" {
				continue
			}
			name, before := []string{"m", "r"}[index%2], []string{"BEGIN", "MATCH (n) DETACH DELETE n"}
			read, after := "WITH row."+name+" AS old ", "COMMIT"
			if index > 1 {
				read, before, after = read+"MATCH (now:Source) DETACH DELETE now WITH old ", nil, "RETURN 1 AS one"
			}
			t.Run(read+form.write, func(t *testing.T) {
				exec := NewStorageExecutor(storage.NewNamespacedEngine(newHistoricalQueryStore(t), "test"), QueryCachePolicy{MaxEntries: 0})
				_, err := exec.Execute(t.Context(), "CREATE (:Source {page: 7})-[:LINK {page: 7}]->(:End)", nil)
				require.NoError(t, err)
				time.Sleep(2 * time.Millisecond)
				params := map[string]any{"at": time.Now().UTC()}
				time.Sleep(2 * time.Millisecond)
				for _, text := range before {
					_, err := exec.Execute(t.Context(), text, nil)
					require.NoError(t, err)
				}
				_, err = exec.Execute(t.Context(), "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row "+read+form.write+" RETURN 1", params)
				left := int64(0)
				if refusal == "" {
					require.NoError(t, err)
					_, err = exec.Execute(t.Context(), after, nil)
					require.NoError(t, err)
				} else {
					left = 1 // The statement is undone, and its transaction.
					require.ErrorContains(t, err, refusal)
					if before != nil {
						_, _ = exec.Execute(t.Context(), "ROLLBACK", nil)
					}
				}
				result, err := exec.Execute(t.Context(), "MATCH (n) WHERE n:Source OR size(labels(n)) = 0 OPTIONAL MATCH (n)-[r]->() RETURN count(n), count(r)", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{left, left}}, result.Rows)
			})
		}
	}
}

// What a user may not read stays as it is now when they write through an older version: its
// old value does not come back.
func TestAWriteThroughAnOlderVersionKeepsWhatTheUserMayNotRead(t *testing.T) {
	for _, name := range []string{"m", "r"} {
		for write, stored := range map[string]string{"SET old.seen = 1": "8 now 1", "SET old = old": "7 now <nil>", "SET old += old": "7 now <nil>", "SET old = {page: 5}": "5 now <nil>", "REMOVE old.page": "<nil> now <nil>"} {
			t.Run(name+" "+write, func(t *testing.T) {
				store, run, params := storeWithASecret(t)
				ctx := rightsContext(t, t.Context(),
					auth.FineGrainedEntitlement{ID: "node", Action: "graph.node.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"secret"}}},
					auth.FineGrainedEntitlement{ID: "relationship", Action: "graph.relationship.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Properties: []string{"secret"}}})
				result, err := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0}).Execute(ctx, "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row WITH row."+name+" AS old "+write+" RETURN old.secret", params)
				require.NoError(t, err)
				require.Equal(t, "[[<nil>]]", fmt.Sprint(result.Rows))
				expected := "[[" + stored + " 8 now <nil>]]"
				if name == "r" {
					expected = "[[8 now <nil> " + stored + "]]"
				}
				require.Equal(t, expected, run("MATCH (n:Source)-[r:LINK]->() RETURN n.page, n.secret, n.seen, r.page, r.secret, r.seen"))
			})
		}
	}
}

// storeWithASecret has a node and a relationship with page 7 and a secret at $at, and page 8
// and another secret now.
func storeWithASecret(t *testing.T) (store storage.Engine, run func(text string) string, params map[string]any) {
	t.Helper()
	store = storage.NewNamespacedEngine(newHistoricalQueryStore(t), "test")
	setup := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	run = func(text string) string {
		result, err := setup.Execute(t.Context(), text, nil)
		require.NoError(t, err, text)
		return fmt.Sprint(result.Rows)
	}
	// A user with limited rights may make no new names of properties.
	run("CREATE (:Source {page: 0, secret: '', seen: 0})-[:LINK {page: 0, secret: '', seen: 0}]->(:End)")
	run("MATCH (n) DETACH DELETE n")
	run("CREATE (:Source {page: 7, secret: 'then'})-[:LINK {page: 7, secret: 'then'}]->(:End)")
	time.Sleep(2 * time.Millisecond)
	params = map[string]any{"at": time.Now().UTC()}
	time.Sleep(2 * time.Millisecond)
	run("MATCH (n:Source)-[r:LINK]->() SET n.page = 8, r.page = 8, n.secret = 'now', r.secret = 'now'")
	return store, run, params
}

// What a user may not write is refused through an older version as through the present one,
// also when the value is the one that is stored: otherwise the answer would tell it.
func TestAWriteThroughAnOlderVersionIsRefusedLikeAnyOther(t *testing.T) {
	for _, form := range []struct{ right, property, write string }{
		{"set", "page", "SET x.page = 8"}, {"set", "page", "SET x = {page: 8}"}, {"set", "page", "SET x += {page: 8}"},
		{"read", "secret", "SET x.secret = 'now'"}, {"read", "secret", "SET x.secret = null"}, {"read", "secret", "SET x = {page: 8, secret: 'now'}"}, {"read", "secret", "SET x += {secret: null}"},
	} {
		for name, present := range map[string]string{"m": "MATCH (x:Source) ", "r": "MATCH ()-[x:LINK]->() "} {
			t.Run(name+" may not "+form.right+" "+form.property+": "+form.write, func(t *testing.T) {
				store, run, params := storeWithASecret(t)
				ctx := rightsContext(t, t.Context(),
					auth.FineGrainedEntitlement{ID: "node", Action: "graph.node.property." + form.right, Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{form.property}}},
					auth.FineGrainedEntitlement{ID: "relationship", Action: "graph.relationship.property." + form.right, Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Properties: []string{form.property}}})
				var refusals []string
				for _, read := range []string{present, "CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row WITH row." + name + " AS x "} {
					_, err := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0}).Execute(ctx, read+form.write, params)
					require.ErrorIs(t, err, auth.ErrFineGrainedForbidden, read)
					refusals = append(refusals, err.Error())
				}
				require.Equal(t, refusals[0], refusals[1])
				require.Equal(t, "[[8 now 8 now]]", run("MATCH (n:Source)-[r:LINK]->() RETURN n.page, n.secret, r.page, r.secret"))
			})
		}
	}
}

// What a write counts is what it does to the stored entity, whichever name it goes through.
func TestAWriteThroughAnOlderVersionCountsWhatIsStored(t *testing.T) {
	for _, form := range []struct {
		write                      string
		properties, added, removed int
	}{
		{"SET x.more = null", 1, 0, 0}, {"SET x.gone = null", 0, 0, 0}, {"SET x.more = null, x.gone = null", 2, 0, 0}, {"SET x.page = x.page", 1, 0, 0},
		{"SET x = {page: 5}", 2, 0, 0}, {"SET x += {more: null}", 1, 0, 0}, {"SET x += {page: 5}, x.page = 6, x.seen = 1", 3, 0, 0},
		{"REMOVE x.more", 1, 0, 0}, {"REMOVE x.gone", 0, 0, 0}, {"SET x:Source", 0, 0, 0}, {"SET x:Extra", 0, 1, 0}, {"REMOVE x:Source", 0, 0, 1},
	} {
		for _, read := range []string{"MATCH (x:Source) ", "MATCH (seed:Source) CALL db.temporal.asOf($at, 'MATCH (m:Source) RETURN m', {}) YIELD row WITH row.m AS x "} {
			t.Run(read+form.write, func(t *testing.T) {
				exec := NewStorageExecutor(storage.NewNamespacedEngine(newHistoricalQueryStore(t), "test"), QueryCachePolicy{MaxEntries: 0})
				_, err := exec.Execute(t.Context(), "CREATE (:Source {page: 7, gone: 1})", nil)
				require.NoError(t, err)
				time.Sleep(2 * time.Millisecond)
				params := map[string]any{"at": time.Now().UTC()}
				time.Sleep(2 * time.Millisecond)
				_, err = exec.Execute(t.Context(), "MATCH (n:Source) SET n.page = 8, n.more = 'new' REMOVE n.gone", nil)
				require.NoError(t, err)
				result, err := exec.Execute(t.Context(), read+form.write+" RETURN 1", params)
				require.NoError(t, err)
				require.NotNil(t, result.Stats)
				require.Equal(t, []int{form.properties, form.added, form.removed}, []int{result.Stats.PropertiesSet, result.Stats.LabelsAdded, result.Stats.LabelsRemoved})
			})
		}
	}
}

// REMOVE takes away what it names, and nothing else: no property with an empty name, and no
// update of an entity that lacks it, when only an older version has it.
func TestRemoveChangesOnlyWhatItNames(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newHistoricalQueryStore(t), "test"), QueryCachePolicy{MaxEntries: 0})
	params := map[string]any{"map": map[string]any{"": int64(1), "gone": int64(2), "keep": int64(3)}, "empty": ""}
	run := func(text string) [][]any {
		result, err := exec.Execute(t.Context(), text, params)
		require.NoError(t, err, text)
		return result.Rows
	}
	run("CREATE (n:Source:Extra)-[r:LINK]->(:End) SET n = $map, r = $map")
	time.Sleep(2 * time.Millisecond)
	params["at"] = time.Now().UTC()
	time.Sleep(2 * time.Millisecond)
	for _, text := range []string{"MATCH (n:Source) REMOVE n:Extra", "MATCH (n:Source) REMOVE n:Missing", "MATCH (n:Source)-[r:LINK]->() REMOVE n[$empty], r[$empty]", "MATCH (n:Source)-[r:LINK]->() REMOVE n.gone, r.gone"} {
		run(text)
	}
	now := func() (*storage.Node, *storage.Edge) {
		row := run("MATCH (n:Source)-[r:LINK]->() RETURN n, r")[0]
		return row[0].(*storage.Node), row[1].(*storage.Edge)
	}
	left := map[string]any{"": int64(1), "keep": int64(3)}
	node, link := now()
	require.Equal(t, left, node.Properties)
	require.Equal(t, left, link.Properties)
	time.Sleep(2 * time.Millisecond)
	run("CALL db.temporal.asOf($at, 'MATCH (m:Source)-[r:LINK]->() RETURN m, r', {}) YIELD row WITH row.m AS n, row.r AS r REMOVE n.gone, r.gone, n[$empty], r[$empty]")
	after, linkAfter := now()
	require.Equal(t, left, after.Properties)
	require.Equal(t, left, linkAfter.Properties)
	require.Equal(t, node.UpdatedAt, after.UpdatedAt)
	require.Equal(t, link.UpdatedAt, linkAfter.UpdatedAt)
}
