package cypher

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A transaction reads property indexes by range, for not-null values and in
// their order as it sees the nodes: as of its BEGIN, with its own writes, and
// as last committed where it holds a lock. The tests below hold every such read
// to the same read of a property without an index, to auto-commit at BEGIN, and
// to the outcome at COMMIT.

// indexReadForms are the reads that take a property index by range, for not
// null or in its order, and an equality. P stands for the property. $a, $b and
// $e are values, $s a prefix, $g a group. Each has one order for any two nodes.
var indexReadForms = map[string]string{
	"range":                    "MATCH (n:Item) WHERE n.P >= $a AND n.P < $b RETURN n.id ORDER BY n.id",
	"range, count":             "MATCH (n:Item) WHERE n.P >= $a AND n.P < $b RETURN count(n)",
	"range, one end":           "MATCH (n:Item) WHERE n.P > $a RETURN n.id ORDER BY n.id",
	"range and another":        "MATCH (n:Item) WHERE n.P >= $a AND n.grp <> $g RETURN n.id ORDER BY n.id",
	"prefix":                   "MATCH (n:Item) WHERE n.P STARTS WITH $s RETURN n.id ORDER BY n.id",
	"not null":                 "MATCH (n:Item) WHERE n.P IS NOT NULL RETURN n.id ORDER BY n.id",
	"not null, count":          "MATCH (n:Item) WHERE n.P IS NOT NULL RETURN count(n)",
	"order, limit":             "MATCH (n:Item) RETURN n.id ORDER BY n.P, n.id LIMIT 7",
	"order, not null, limit":   "MATCH (n:Item) WHERE n.P IS NOT NULL RETURN n.id ORDER BY n.P DESC, n.id LIMIT 7",
	"order, bound, limit":      "MATCH (n:Item) WHERE n.P > $a RETURN n.id ORDER BY n.P, n.id LIMIT 7",
	"order, bound, descending": "MATCH (n:Item) WHERE n.P < $b RETURN n.id ORDER BY n.P DESC, n.id DESC LIMIT 7",
	"order, skip":              "MATCH (n:Item) WHERE n.P >= $a RETURN n.id ORDER BY n.P, n.id SKIP 5 LIMIT 9",
	"order, filter":            "MATCH (n:Item) WHERE n.P IS NOT NULL AND n.grp = $g RETURN n.id ORDER BY n.P, n.id LIMIT 9",
	"keyset":                   "MATCH (n:Item) WHERE n.P > $a OR (n.P = $a AND n.id > 100) RETURN n.id ORDER BY n.P, n.id LIMIT 7",
	"end of a walk":            "MATCH (d:Doc {id: $d})-[:PART]->(n:Item) WHERE n.P >= $a AND n.P < $b RETURN n.id ORDER BY n.id",
	"start of a walk":          "MATCH (n:Item)<-[:PART]-(d:Doc {id: $d}) WHERE n.P IS NOT NULL RETURN count(n)",
	"walk in order":            "MATCH (d:Doc {id: $d})-[:PART]->(n:Item) WHERE n.P > $a RETURN n.id ORDER BY n.P, n.id LIMIT 5",
	"exists over a walk":       "MATCH (d:Doc {id: $d}) RETURN COUNT { MATCH (d)-[:PART]->(n:Item) WHERE n.P >= $a }",
	"equality":                 "MATCH (n:Item) WHERE n.P = $e RETURN n.id ORDER BY n.id",
	"stream with lookups":      "MATCH (n:Item) MATCH (o:Other {id: n.id}) RETURN n.id, o.id ORDER BY n.P LIMIT 7",
}

func indexReadStatement(form, property string) string {
	return strings.ReplaceAll(indexReadForms[form], "n.P", "n."+property)
}

type indexReadWorld struct {
	t      *testing.T
	engine *storage.BadgerEngine
	store  storage.Engine
	ctx    context.Context
	auto   *StorageExecutor
}

func newIndexReadWorld(t *testing.T, options storage.BadgerOptions) *indexReadWorld {
	t.Helper()
	options.DataDir = t.TempDir()
	engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(options))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	store := storage.NewNamespacedEngine(engine, "test")
	w := &indexReadWorld{t: t, engine: engine, store: store, ctx: WithTransactionControl(context.Background()), auto: NewStorageExecutor(store, QueryCachePolicy{})}
	for _, q := range []string{
		"CREATE INDEX item_p FOR (n:Item) ON (n.p)", "CREATE INDEX item_grp_p FOR (n:Item) ON (n.grp, n.p)", "CREATE INDEX item_grp FOR (n:Item) ON (n.grp)",
		"CREATE INDEX item_id FOR (n:Item) ON (n.id)", "CREATE INDEX doc_id FOR (d:Doc) ON (d.id)", "CREATE INDEX other_id FOR (n:Other) ON (n.id)",
	} {
		w.must(w.auto, q, nil)
	}
	return w
}

// others creates n nodes of the label that no property index lists, so that
// reading the label costs more than reading an index (propertyIndexPays).
func (w *indexReadWorld) others(n int) {
	w.must(w.auto, "UNWIND range(1, $n) AS i CREATE (:Item {bare: i})", map[string]any{"n": int64(n)})
}

func (w *indexReadWorld) session() *StorageExecutor {
	return NewStorageExecutor(w.store, QueryCachePolicy{})
}

func (w *indexReadWorld) begin() *StorageExecutor {
	e := w.session()
	w.must(e, "BEGIN", nil)
	return e
}

// ask returns the rows as text, in their order.
func (w *indexReadWorld) ask(e *StorageExecutor, q string, params map[string]any) (string, error) {
	used := map[string]any{}
	for name, value := range params {
		if strings.Contains(q, "$"+name) {
			used[name] = value
		}
	}
	result, err := e.Execute(w.ctx, q, used)
	if err != nil {
		return "", err
	}
	rows := make([]string, len(result.Rows))
	for i, row := range result.Rows {
		rows[i] = fmt.Sprint(row...)
	}
	return strings.Join(rows, ","), nil
}

func (w *indexReadWorld) must(e *StorageExecutor, q string, params map[string]any) string {
	w.t.Helper()
	rows, err := w.ask(e, q, params)
	require.NoError(w.t, err, q)
	return rows
}

// operators are the plan's operators for a statement run in e.
func (w *indexReadWorld) operators(e *StorageExecutor, q string, params map[string]any) string {
	names, _ := w.profile(e, q, params)
	return names
}

// profile returns the operators of q and its reads of the store.
func (w *indexReadWorld) profile(e *StorageExecutor, q string, params map[string]any) (operators string, reads int64) {
	w.t.Helper()
	used := map[string]any{}
	for name, value := range params {
		if strings.Contains(q, "$"+name) {
			used[name] = value
		}
	}
	result, err := e.Execute(w.ctx, "PROFILE "+q, used)
	require.NoError(w.t, err, q)
	plan, ok := result.Metadata["plan"].(*ExecutionPlan)
	require.True(w.t, ok, q)
	var names []string
	var walk func(*PlanOperator)
	walk = func(op *PlanOperator) {
		if op == nil {
			return
		}
		names = append(names, op.OperatorType)
		for _, child := range op.Children {
			walk(child)
		}
	}
	walk(plan.Root)
	return strings.Join(names, " "), plan.TotalDBHits
}

// indexValue is a value of any type that an index keeps in order, or null.
func indexValue(r *rand.Rand) any {
	switch r.Intn(12) {
	case 0:
		return nil
	case 1:
		return math.NaN()
	case 2:
		return float64(r.Intn(200)) + 0.5
	case 3:
		return r.Intn(2) == 0
	case 4, 5:
		return fmt.Sprintf("k%03d", r.Intn(120))
	case 6:
		return time.Date(2026, 1, 1+r.Intn(60), 0, 0, 0, 0, time.UTC)
	case 7, 8:
		return int64(r.Intn(6)) // what the equalities ask for
	default:
		return int64(r.Intn(200)) // few values: many nodes share one
	}
}

func indexReadParams(r *rand.Rand) map[string]any {
	params := map[string]any{"d": int64(r.Intn(6)), "e": int64(r.Intn(6)), "g": int64(r.Intn(4)), "s": fmt.Sprintf("k%02d", r.Intn(12))}
	switch r.Intn(4) {
	case 0:
		at := r.Intn(110)
		params["a"], params["b"] = fmt.Sprintf("k%03d", at), fmt.Sprintf("k%03d", at+15)
	case 1:
		params["a"], params["b"] = float64(r.Intn(180))+0.5, float64(200)
	default:
		at := int64(r.Intn(180))
		params["a"], params["b"] = at, at+20
	}
	return params
}

// Each read of the indexed property p must give the rows of the same read of q,
// which holds the same value and has no index, in one transaction, while other
// clients write and the transaction writes, too.
func TestTransactionIndexReadsMatchTheLabel(t *testing.T) {
	for name, options := range map[string]storage.BadgerOptions{
		"ordinary":     {},
		"write-behind": {WriteBehind: true, WriteBehindInterval: 5 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			compareTransactionIndexReads(t, newIndexReadWorld(t, options), !options.WriteBehind)
		})
	}
	t.Run("nodes can fade", func(t *testing.T) {
		w := newIndexReadWorld(t, storage.BadgerOptions{})
		w.engine.SetDecayEnabled(true)
		compareTransactionIndexReads(t, w, true)
	})
}

// compareTransactionIndexReads does so for a few seconds, longer where that did
// not give enough to compare. pinned is whether a
// transaction reads as of its BEGIN; under write-behind it reads what is
// committed.
func compareTransactionIndexReads(t *testing.T, w *indexReadWorld, pinned bool) {
	seconds := 4
	if set, err := strconv.Atoi(os.Getenv("NORNICDB_TEST_INDEX_READ_SECONDS")); err == nil {
		seconds = set
	}
	const items = 300
	r := rand.New(rand.NewSource(7))
	rows := make([]any, items)
	for i := range rows {
		rows[i] = map[string]any{"i": int64(i), "v": indexValue(r), "g": int64(r.Intn(4))}
	}
	w.must(w.auto, "UNWIND $rows AS w CREATE (:Item {id: w.i, p: w.v, q: w.v, grp: w.g}) CREATE (:Other {id: w.i})", map[string]any{"rows": rows})
	w.others(6500)
	w.must(w.auto, "UNWIND range(0, 5) AS i CREATE (:Doc {id: i})", nil)
	w.must(w.auto, "MATCH (n:Item) MATCH (d:Doc {id: n.id % 6}) CREATE (d)-[:PART]->(n)", nil)

	changes := []string{
		"MATCH (n:Item {id: $i}) SET n.p = $v, n.q = $v",
		"MATCH (n:Item {id: $i}) SET n.p = $v, n.q = $v, n.grp = $g",
		"MATCH (n:Item {id: $i}) REMOVE n.p, n.q",
		"MATCH (n:Item {id: $i}) SET n.seen = $i",
		"MATCH (n:Item {id: $i}) DETACH DELETE n",
		"MERGE (n:Item {id: $i}) ON CREATE SET n.p = $v, n.q = $v, n.grp = $g",
		"MATCH (n:Item {id: $i}) REMOVE n:Item SET n:Gone",
		"MATCH (n:Gone {id: $i}) REMOVE n:Gone SET n:Item",
		"CREATE (:Scratch {id: $i})",
		"MATCH (d:Doc {id: $d}) SET d.seen = $i",
		"MATCH (d:Doc {id: $d}) MATCH (n:Item {id: $i}) CREATE (d)-[:PART]->(n)",
		"MATCH (d:Doc {id: $d}) CREATE (d)-[:PART]->(:Item {id: 1000 + $i, p: $v, q: $v, grp: $g})",
		"MATCH (:Doc {id: $d})-[r:PART]->(:Item {id: $i}) DELETE r",
	}
	args := func(r *rand.Rand) map[string]any {
		return map[string]any{"i": int64(r.Intn(items)), "d": int64(r.Intn(6)), "v": indexValue(r), "g": int64(r.Intn(4))}
	}
	var gate sync.RWMutex // a locked node follows later commits: none between the two reads of a pair
	stop := make(chan struct{})
	var commits atomic.Int64
	var writers sync.WaitGroup
	for seed := range 3 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			r, e := rand.New(rand.NewSource(int64(100+seed))), w.session()
			for {
				select {
				case <-stop:
					return
				default:
				}
				gate.RLock()
				short, cancel := context.WithTimeout(w.ctx, 200*time.Millisecond)
				q, params := changes[r.Intn(len(changes))], args(r)
				for name := range params {
					if !strings.Contains(q, "$"+name) {
						delete(params, name)
					}
				}
				if _, err := e.Execute(short, q, params); err == nil {
					commits.Add(1)
				}
				cancel()
				gate.RUnlock()
				time.Sleep(time.Millisecond)
			}
		}()
	}
	defer func() { close(stop); writers.Wait() }()

	forms := make([]string, 0, len(indexReadForms))
	for form := range indexReadForms {
		forms = append(forms, form)
	}
	slices.Sort(forms)
	compared, stale, own := 0, 0, 0
	enough := func() bool { return compared > 20 && own > 3 && (stale > 1 || !pinned) }
	for begun := time.Now(); time.Since(begun) < time.Duration(seconds)*time.Second || !enough() && time.Since(begun) < 4*time.Minute; {
		tx := w.begin()
		alive := true
		for step := 0; step < 25 && alive; step++ {
			if r.Intn(4) == 0 {
				q := changes[r.Intn(len(changes))]
				if _, err := w.ask(tx, q, args(r)); err != nil {
					break // another client was first: the transaction is over
				}
				own++
			}
			form, params := forms[r.Intn(len(forms))], indexReadParams(r)
			gate.Lock()
			indexed, err := w.ask(tx, indexReadStatement(form, "p"), params)
			if err == nil {
				var scanned string
				if scanned, err = w.ask(tx, indexReadStatement(form, "q"), params); err == nil && form != "stream with lookups" {
					if !assertSameRows(t, form, params, scanned, indexed) {
						gate.Unlock()
						return
					}
					compared++
				}
			}
			if err == nil && form == "range" {
				// The control: what the committed entries alone would have given.
				if now, committed := w.ask(w.auto, indexReadStatement(form, "p"), params); committed == nil && now != indexed {
					stale++
				}
			}
			gate.Unlock()
			alive = err == nil
		}
		_, _ = w.ask(tx, "ROLLBACK", nil)
	}
	t.Logf("compared %d reads beside %d commits and %d own writes; %d ranges differed from the committed state", compared, commits.Load(), own, stale)
	require.True(t, enough(), "too few reads, or the committed entries alone would pass this test")
}

func assertSameRows(t *testing.T, form string, params map[string]any, want, got string) bool {
	t.Helper()
	if want == got {
		return true
	}
	t.Errorf("%s with %v\nby the label: %s\nby the index: %s", form, params, want, got)
	return false
}

// What an open transaction reads through an index after others have committed
// is, row for row, what auto-commit read at its BEGIN: among equal keys, too.
// It reads the label only where auto-commit does, whatever was written meanwhile.
func TestTransactionIndexReadsKeepOrderAndPlan(t *testing.T) {
	w := newIndexReadWorld(t, storage.BadgerOptions{})
	w.must(w.auto, "UNWIND range(0, 599) AS i CREATE (:Item {id: i, p: i / 20, q: i / 20, grp: i % 4}) CREATE (:Other {id: i})", nil)
	w.others(9000)
	params := map[string]any{"a": int64(5), "b": int64(9), "d": int64(1), "e": int64(5), "g": int64(1), "s": "k"}
	reads := map[string]string{
		"ties":                      "MATCH (n:Item) WHERE n.p IS NOT NULL RETURN n.id ORDER BY n.p LIMIT 45",
		"ties, descending":          "MATCH (n:Item) WHERE n.p IS NOT NULL RETURN n.id ORDER BY n.p DESC LIMIT 45",
		"ties, bound":               "MATCH (n:Item) WHERE n.p > $a RETURN n.id ORDER BY n.p LIMIT 45",
		"ties, bound, descending":   "MATCH (n:Item) WHERE n.p < $b RETURN n.id ORDER BY n.p DESC LIMIT 45",
		"distinct":                  "MATCH (n:Item) WHERE n.p IS NOT NULL RETURN DISTINCT n.p ORDER BY n.p LIMIT 9",
		"range as the index has it": "MATCH (n:Item) WHERE n.p >= $a AND n.p < $b RETURN n.id",
	}
	for form := range indexReadForms {
		if form != "prefix" {
			reads[form] = indexReadStatement(form, "p")
		}
	}
	at, scans := map[string]string{}, map[string]bool{}
	for name, q := range reads {
		at[name] = w.must(w.auto, q, params)
		scans[name] = strings.Contains(w.operators(w.auto, q, params), "NodeByLabelScan")
	}
	require.False(t, scans["range"])
	untouched, writer := w.begin(), w.begin()
	w.must(writer, "CREATE (:Scratch {id: 1})", nil)
	check := func(when string) {
		for name, q := range reads {
			for who, tx := range map[string]*StorageExecutor{"nothing written": untouched, "another label written": writer} {
				require.Equal(t, at[name], w.must(tx, q, params), "%s, %s, %s", name, who, when)
				if !scans[name] {
					require.NotContains(t, w.operators(tx, q, params), "NodeByLabelScan", "%s, %s, %s", name, who, when)
				}
			}
		}
	}
	check("before the commits of others")
	for _, q := range []string{
		"MATCH (n:Item) WHERE n.id % 7 = 0 SET n.p = 29 - n.p",
		"MATCH (n:Item) WHERE n.id % 11 = 0 DETACH DELETE n",
		"MATCH (n:Item) WHERE n.id % 13 = 0 REMOVE n:Item",
		"UNWIND range(1000, 1100) AS i CREATE (:Item {id: i, p: i % 30})",
		"MATCH (n:Item) WHERE n.id % 7 = 0 SET n.p = 29 - n.p",
		"MATCH (n:Item) WHERE n.p = 6 SET n.p = 6.0",
	} {
		w.must(w.auto, q, nil)
	}
	check("after them")
	// Its own nodes take their place in the order.
	w.must(writer, "CREATE (:Item {id: 5000, p: 5.5}), (:Item {id: 5001, p: 29.5}), (:Item {id: 5002, p: -1})", nil)
	require.True(t, strings.HasPrefix(w.must(writer, reads["order, bound, limit"], params), "5000,"))
	require.True(t, strings.HasPrefix(w.must(writer, reads["order, not null, limit"], params), "5001,"))
	require.True(t, strings.HasPrefix(w.must(writer, reads["order, limit"], params), "5002,"))
	require.Equal(t, at["order, bound, limit"], w.must(untouched, reads["order, bound, limit"], params))
	for _, tx := range []*StorageExecutor{untouched, writer} {
		w.must(tx, "ROLLBACK", nil)
	}
}

// An index that is created or dropped while a transaction is open, by another
// client or by the transaction, changes none of its answers.
func TestTransactionIndexReadsBesideSchemaChanges(t *testing.T) {
	params := map[string]any{"a": int64(5), "b": int64(9), "d": int64(1), "e": int64(5), "g": int64(1), "s": "k"}
	for name, change := range map[string]func(w *indexReadWorld, tx *StorageExecutor){
		"dropped by another": func(w *indexReadWorld, _ *StorageExecutor) { w.must(w.auto, "DROP INDEX item_p", nil) },
		"dropped and created by another": func(w *indexReadWorld, _ *StorageExecutor) {
			w.must(w.auto, "DROP INDEX item_p", nil)
			w.must(w.auto, "CREATE INDEX item_p FOR (n:Item) ON (n.p)", nil)
		},
		"created by another": func(w *indexReadWorld, _ *StorageExecutor) {
			w.must(w.auto, "CREATE INDEX item_q FOR (n:Item) ON (n.q)", nil)
		},
		"dropped in the transaction": func(w *indexReadWorld, tx *StorageExecutor) { _, _ = w.ask(tx, "DROP INDEX item_p", nil) },
		"created in the transaction": func(w *indexReadWorld, tx *StorageExecutor) {
			_, _ = w.ask(tx, "CREATE INDEX item_q FOR (n:Item) ON (n.q)", nil)
		},
	} {
		for _, commits := range []string{"before", "after", "both"} {
			t.Run(name+", commits "+commits, func(t *testing.T) {
				w := newIndexReadWorld(t, storage.BadgerOptions{})
				w.must(w.auto, "UNWIND range(0, 199) AS i CREATE (:Item {id: i, p: i / 5, q: i / 5, r: i / 5, grp: i % 4}) CREATE (:Other {id: i})", nil)
				w.others(4500)
				at := map[string]string{}
				for form := range indexReadForms {
					at[form] = w.must(w.auto, indexReadStatement(form, "r"), params)
				}
				tx := w.begin()
				move := func() {
					w.must(w.auto, "MATCH (n:Item) WHERE n.id % 3 = 0 SET n.p = 39 - n.p, n.q = 39 - n.q", nil)
					w.must(w.auto, "MATCH (n:Item) WHERE n.id % 7 = 0 DETACH DELETE n", nil)
				}
				if commits != "after" {
					move()
				}
				change(w, tx)
				if commits != "before" {
					move()
				}
				if _, err := w.ask(tx, "MATCH (n:Item {id: 1}) RETURN n.id", nil); err != nil {
					t.Skip("the transaction does not go on after this statement:", err)
				}
				for form := range indexReadForms {
					if form == "stream with lookups" {
						continue // its ties have no order without an index
					}
					for _, property := range []string{"p", "q"} {
						require.Equal(t, at[form], w.must(tx, indexReadStatement(form, property), params), "%s of %s", form, property)
					}
				}
				w.must(tx, "ROLLBACK", nil)
			})
		}
	}
}

// Lists as keys have no order in an index: the ordered reads take the label, as
// in auto-commit, and the others still use the index.
func TestTransactionIndexReadsOfKeysWithoutAnOrder(t *testing.T) {
	w := newIndexReadWorld(t, storage.BadgerOptions{})
	w.must(w.auto, "UNWIND range(0, 99) AS i CREATE (:Item {id: i, p: CASE WHEN i % 10 = 0 THEN [i, i] ELSE i END, grp: i % 4}) CREATE (:Other {id: i})", nil)
	w.must(w.auto, "MATCH (n:Item) SET n.q = n.p", nil)
	w.others(2500)
	params := map[string]any{"a": int64(5), "b": int64(29), "d": int64(1), "e": int64(5), "g": int64(1), "s": "k"}
	tx := w.begin()
	w.must(tx, "CREATE (:Item {id: 200, p: [1], q: [1]}), (:Item {id: 201, p: 7, q: 7})", nil)
	w.must(w.auto, "MATCH (n:Item) WHERE n.id % 3 = 0 SET n.p = [n.id], n.q = [n.id]", nil)
	for form := range indexReadForms {
		if form != "stream with lookups" {
			require.Equal(t, w.must(tx, indexReadStatement(form, "q"), params), w.must(tx, indexReadStatement(form, "p"), params), form)
		}
	}
	w.must(tx, "ROLLBACK", nil)
}

// After a write a transaction takes the way that reads fewer nodes, whatever the
// size of the label and the share of it that is asked for. A node fetched by the
// index counts as 20 passed in a read of the label, and as four where the label is
// too large for the transaction to keep it. The rows are the same.
func TestTransactionIndexReadsTakeTheCheaperWay(t *testing.T) {
	for nodes, fetched := range map[int]int{10: 20, 200: 20, 2000: 20, 9000: 4} {
		requireTheCheaperWay(t, nodes, fetched)
	}
}

func requireTheCheaperWay(t *testing.T, nodes, fetched int) {
	const start = 64
	w := newIndexReadWorld(t, storage.BadgerOptions{})
	for a := 0; a < nodes; a += 4000 {
		w.must(w.auto, "UNWIND range($a, $b) AS i CREATE (:Item {id: i, p: i, q: i, every: 1, one: CASE WHEN i = $last THEN 1 ELSE 0 END})",
			map[string]any{"a": int64(a), "b": int64(min(nodes, a+4000) - 1), "last": int64(nodes - 1)})
	}
	begin := func() *StorageExecutor {
		tx := w.begin()
		w.must(tx, "CREATE (:Scratch {id: 1})", nil)
		return tx
	}
	of := func(form, property string) string { return strings.ReplaceAll(form, "n.P", "n."+property) }
	tx := begin()
	check := func(form string, listed int, params map[string]any) {
		name := fmt.Sprintf("%s, %d of %d nodes", form, listed, nodes)
		require.Equal(t, w.must(tx, of(form, "q"), params), w.must(tx, of(form, "p"), params), name)
		operators, taken := w.profile(tx, of(form, "p"), params)
		_, label := w.profile(tx, of(form, "q"), params)
		require.Positive(t, taken, name)
		if strings.Contains(operators, "NodeByLabelScan") {
			require.Greater(t, start+listed*fetched, nodes, "the index would have read less: %s", name)
			require.LessOrEqual(t, taken, label+1, name)
		} else {
			require.LessOrEqual(t, listed*fetched, nodes, "the label would have read less: %s", name)
			require.Less(t, taken, label, name)
		}
	}
	for _, share := range []int{1, 4, 6, 10, 20, 24, 26, 50, 100} {
		listed := nodes * share / 100
		check("MATCH (n:Item) WHERE n.P >= $a AND n.P < $b RETURN count(n), sum(n.id)", listed, map[string]any{"a": int64(0), "b": int64(listed)})
	}
	check("MATCH (n:Item) WHERE n.P IS NOT NULL RETURN count(n), sum(n.id)", nodes, nil)
	for _, limit := range []int{2, 20} {
		check(fmt.Sprintf("MATCH (n:Item) WHERE n.P >= $a RETURN n.id ORDER BY n.P LIMIT %d", limit), limit, map[string]any{"a": int64(3)})
		check(fmt.Sprintf("MATCH (n:Item) WHERE n.P IS NOT NULL RETURN n.id ORDER BY n.P DESC LIMIT %d", limit), limit, nil)
	}
	w.must(tx, "ROLLBACK", nil)
	// A condition beside the order that no node, the last one or every node
	// passes: how far the order is read shows only while it is read. The index is
	// left before it has cost as much as the label, in the first call of a
	// transaction and in later ones.
	for _, condition := range []string{"n.one = 2", "n.one = 1", "n.every = 1"} {
		for _, form := range []string{
			"MATCH (n:Item) WHERE n.P >= 0 AND " + condition + " RETURN n.id ORDER BY n.P LIMIT 5",
			"MATCH (n:Item) WHERE n.P IS NOT NULL AND " + condition + " RETURN n.id ORDER BY n.P LIMIT 5",
		} {
			tx, byLabel := begin(), begin()
			for call := range 3 {
				name := fmt.Sprintf("%s, %d nodes, call %d", form, nodes, call+1)
				_, taken := w.profile(tx, of(form, "p"), nil)
				_, label := w.profile(byLabel, of(form, "q"), nil)
				require.LessOrEqual(t, (taken-label)*int64(fetched), int64(2*nodes+start), name)
				require.Equal(t, w.must(byLabel, of(form, "q"), nil), w.must(tx, of(form, "p"), nil), name)
			}
			w.must(tx, "ROLLBACK", nil)
			w.must(byLabel, "ROLLBACK", nil)
		}
	}
}
