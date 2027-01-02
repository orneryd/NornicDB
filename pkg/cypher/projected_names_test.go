package cypher

import (
	"context"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What the clauses after MATCH (n) read of the node. A name that a clause gives to
// something else is no longer the node, from the clause's own ORDER BY and WHERE on.
// Where the node is still visible, all that is used of it is read.
func TestNodeDemandFollowsWhatANameStandsFor(t *testing.T) {
	const whole = "whole"
	for tail, want := range map[string]string{
		// The name is given to a value.
		"WITH n.id AS n ORDER BY n RETURN n":                                   "id",
		"WITH n.id AS n ORDER BY n DESC SKIP 1 LIMIT 2 RETURN n":               "id",
		"WITH n.id AS n WHERE n > 'a' RETURN n":                                "id",
		"WITH n.id AS n, n.shelf AS s ORDER BY s, n WHERE n > 'a' RETURN n, s": "id,shelf",
		"WITH DISTINCT n.shelf AS n ORDER BY n RETURN n":                       "shelf",
		"WITH n.shelf AS n, count(*) AS c ORDER BY n RETURN n, c":              "shelf",
		"WITH n.shelf AS n, count(*) AS c WHERE c > 1 AND n <> 'x' RETURN n":   "shelf",
		"RETURN n.id AS n ORDER BY n":                                          "id",
		"RETURN DISTINCT n.shelf AS n ORDER BY n LIMIT 1":                      "shelf",
		"RETURN n.shelf AS n, count(*) AS c ORDER BY c, n":                     "shelf",
		"RETURN n.id AS n ORDER BY n.id":                                       "id",
		"RETURN {q: n.shelf} AS n ORDER BY n.q":                                "shelf",
		"WITH (n.id) AS `n` ORDER BY `n` RETURN `n`":                           "id",
		"WITH 1 AS n ORDER BY n RETURN n":                                      "",
		"WITH n.id AS n WITH n + 'x' AS n ORDER BY n RETURN n":                 "id",
		// The node goes on under another name, and the old one is given away.
		"WITH n AS m, n.id AS n ORDER BY n RETURN n, m.shelf AS s":    "id,shelf",
		"WITH n AS m, n.id AS n ORDER BY m.size, n RETURN n":          "id,size",
		"WITH n AS m, n AS k ORDER BY k.size RETURN m.id AS id":       whole, // two names to follow
		"WITH (n) AS m WITH m.id AS m ORDER BY m RETURN m":            "id",
		"WITH n AS m MATCH (k {id: m.id}) RETURN k.shelf AS s":        "id",
		"WITH n, n.id AS i ORDER BY n.size, i RETURN n.shelf AS s":    "id,shelf,size",
		"WITH n ORDER BY n.id LIMIT 2 RETURN n.shelf AS n ORDER BY n": "id,shelf",
		// Inside an expression each mention counts, whatever binds the name there.
		"RETURN n.id AS id, [n IN [1, 2] | n] AS l":                            whole,
		"RETURN n.id AS id, reduce(n = 0, x IN [1] | n + x) AS l":              whole,
		"RETURN n.id AS id, reduce(a = n.size, n IN [1] | a + n) AS l":         whole,
		"RETURN n.id AS id, any(n IN [1] WHERE n = 1) AS l":                    whole,
		"RETURN n.id AS id, allReduce(n = 0, x IN n.tags | n + 1, n < 9) AS l": whole,
		"RETURN reduce(s = 0, n IN [{size: 1}] | count(n.size)) AS c":          whole,
		"RETURN n.id AS id, reduce(a = 0, x IN [1] | a + x + n.size) AS l":     "id,size",
		"RETURN n.id AS id, reduce(a = 0, x IN labels(n) | a + size(x)) AS l":  "id",
		"RETURN reduce(s = 0, x IN [{size: 1}] | count(n.size)) AS c":          "size",
		"WITH n.shelf AS n, count(*) AS c ORDER BY max(n.size), c RETURN n":    "shelf",
		"RETURN n.id AS i, [n IN [1, 2] | n] AS n ORDER BY n[0]":               whole,
		// The node is still visible: it is read as before.
		"WITH n.id AS x ORDER BY n.shelf RETURN x":  "id,shelf",
		"WITH n.id AS x WHERE n.size > 1 RETURN x":  "id,size",
		"RETURN n.id AS x ORDER BY n.shelf, n.size": "id,shelf,size",
		"RETURN n.id AS N ORDER BY n.shelf":         "id,shelf",
		"WITH n.id AS N ORDER BY N RETURN N":        "id",
		"RETURN n.id AS x ORDER BY n":               whole,
		"RETURN n.id AS N ORDER BY n":               whole,
		"WITH n.id AS N ORDER BY n RETURN N":        whole,
		"WITH n.id AS x WHERE n = $kept RETURN x":   whole,
		"RETURN n":                 whole,
		"RETURN n AS m":            whole,
		"RETURN n AS n ORDER BY n": whole,
		"WITH n AS m, n.id AS n ORDER BY m RETURN n": whole,
		"WITH n AS m, n.id AS n RETURN n, m":         whole,
		"WITH n AS m, n AS k RETURN m.id AS id, k":   whole,
		// What only looks like a binding is none.
		"RETURN n.id AS i, [n = (n), n.title][1] AS v":                              whole,
		"RETURN n.id AS i, {l: [n = (n), n.title]}.l[1] AS v":                       whole,
		"RETURN n.id AS i, toString(n IN [] OR n:Page|Note AND n.title = 'x') AS v": whole,
		"WITH properties(n) AS n ORDER BY n.id RETURN n":                            whole,
		"WITH [n] AS n ORDER BY size(n) RETURN n":                                   whole,
		"RETURN n.id AS id, [x IN [1] | n] AS l":                                    whole,
		"RETURN n.id AS id, [n IN [n] | n.id] AS l":                                 whole,
		"RETURN n.id AS id, reduce(n = n, x IN [1] | n) AS l":                       whole,
		"RETURN n.id AS id, [N IN [1] | n] AS l":                                    whole,
		"RETURN n.id AS id, EXISTS { MATCH (m) WHERE m = n } AS e":                  whole,
	} {
		clauses := pipelineReadOnlyTail(readTailOf(t, "MATCH (n:Page) "+tail))
		require.NotNil(t, clauses, tail)
		properties, complete := pipelineNodePropertyDemand(t.Context(), "n", "", nil, clauses)
		got := strings.Join(properties, ",")
		if !complete {
			got = whole
		}
		require.Equal(t, want, got, tail)
	}
}

// hidingForms are statements in which {x} is the name of a value: once the name of
// the node or relationship it is taken from, once one of its own.
var hidingForms = map[string]string{
	"WITH, ORDER BY":             "MATCH (n:Page) WITH n.id AS {x} ORDER BY {x} RETURN collect({x})",
	"WITH, ORDER BY, LIMIT":      "MATCH (n:Page) WITH n.id AS {x} ORDER BY {x} DESC SKIP 1 LIMIT 3 RETURN {x}",
	"WITH, WHERE":                "MATCH (n:Page) WITH n.id AS {x} WHERE {x} > 'p2' RETURN count({x})",
	"RETURN, ORDER BY":           "MATCH (n:Page) RETURN n.id AS {x} ORDER BY {x}",
	"RETURN, ORDER BY, LIMIT":    "MATCH (n:Page) RETURN n.id AS {x} ORDER BY {x} DESC LIMIT 2",
	"null and missing":           "MATCH (n:Page) RETURN n.shelf AS {x}, n.id AS i ORDER BY {x}, i",
	"null and missing, WHERE":    "MATCH (n:Page) WITH n.shelf AS {x}, n.id AS i WHERE {x} IS NULL RETURN i ORDER BY i",
	"DISTINCT":                   "MATCH (n:Page) WITH DISTINCT n.shelf AS {x} ORDER BY {x} RETURN collect({x})",
	"RETURN DISTINCT":            "MATCH (n:Page) RETURN DISTINCT n.shelf AS {x} ORDER BY {x} DESC",
	"aggregation":                "MATCH (n:Page) WITH n.shelf AS {x}, count(*) AS c ORDER BY {x} RETURN {x}, c",
	"aggregation in RETURN":      "MATCH (n:Page) RETURN n.shelf AS {x}, count(*) AS c ORDER BY c, {x}",
	"OPTIONAL MATCH":             "OPTIONAL MATCH (n:Page) WITH n.id AS {x} ORDER BY {x} RETURN collect({x})",
	"in CALL":                    "CALL { MATCH (n:Page) WITH n.id AS {x} ORDER BY {x} RETURN collect({x}) AS c } RETURN c",
	"in COLLECT":                 "RETURN COLLECT { MATCH (n:Page) RETURN n.id AS {x} ORDER BY {x} LIMIT 3 } AS c",
	"end of a pattern":           "MATCH (a:Page)-[:NEXT]->(n:Page) WITH n.id AS {x} ORDER BY {x} RETURN collect({x})",
	"start of a pattern, RETURN": "MATCH (n:Page)-[:NEXT]->(b:Page) RETURN n.id AS {x} ORDER BY {x}",
	"relationship":               "MATCH (:Page)-[n:NEXT]->(:Page) WITH n.no AS {x} ORDER BY {x} DESC RETURN collect({x})",
	"relationship, RETURN":       "MATCH (:Page)-[n:NEXT]->(:Page) RETURN n.no AS {x} ORDER BY {x}",
	"names that differ by case":  "MATCH (n:Page) WITH n, n.id AS {X} ORDER BY {X} RETURN {X}, n.shelf AS s",
}

// loopForms are such statements in which only a part of an expression has the name.
var loopForms = map[string]string{
	"list comprehension":     "MATCH (n:Page) RETURN n.id AS i, [{x} IN [2, 1] | {x} + 1] AS l ORDER BY i",
	"reduce":                 "MATCH (n:Page) RETURN n.id AS i, reduce(s = 0, {x} IN [2, 1] | s + {x}) AS l ORDER BY i",
	"any, all, none, single": "MATCH (n:Page) RETURN n.id AS i, any({x} IN [1] WHERE {x} = 1) AS a, all({x} IN [1] WHERE {x} = 2) AS b, none({x} IN [1] WHERE {x} = 1) AS c, single({x} IN [1] WHERE {x} = 1) AS d ORDER BY i",
	"end of a pattern, list": "MATCH (a:Page)-[:NEXT]->(n:Page) RETURN a.id AS i, [{x} IN [1] | {x}] AS l ORDER BY i",
}

const longText = 200_000

func hidingStore(t *testing.T) *StorageExecutor {
	t.Helper()
	// The cache holds no more than a few nodes, so every statement reads its own.
	badger, err := fixtureowner.TrackResult[*storage.MemoryEngine](t, storage.ErrStorageClosed)(storage.NewMemoryEngineWithOptions(storage.BadgerOptions{NodeCacheMaxEntries: 1}))
	require.NoError(t, err)
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, badger), "test")
	for index := range 12 {
		properties := map[string]any{"id": fmt.Sprintf("p%02d", (index*7)%12), "tags": []any{"x", "y"}, "size": int64(index), "text": strings.Repeat(fmt.Sprint(index%10), longText)}
		if index%4 != 0 {
			properties["shelf"] = fmt.Sprintf("s%d", index%3)
		}
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%02d", index)), Labels: []string{"Page"}, Properties: properties})
		require.NoError(t, err)
		if index > 0 {
			require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("e%02d", index)), Type: "NEXT", StartNode: storage.NodeID(fmt.Sprintf("n%02d", index-1)), EndNode: storage.NodeID(fmt.Sprintf("n%02d", index)),
				Properties: map[string]any{"no": int64((index * 5) % 12), "text": strings.Repeat("r", longText)}}))
		}
	}
	return NewStorageExecutor(engine)
}

func named(form, name string) string {
	return strings.NewReplacer("{x}", name, "{X}", map[bool]string{true: "N", false: name}[name == "n"]).Replace(form)
}

// A statement returns the same whether a value has a name of its own or hides the node.
func TestHiddenNamesKeepTheRows(t *testing.T) {
	exec := hidingStore(t)
	forms := maps.Clone(hidingForms)
	maps.Copy(forms, loopForms)
	for name, form := range forms {
		t.Run(name, func(t *testing.T) {
			own, err := exec.Execute(t.Context(), named(form, "own"), nil)
			require.NoError(t, err)
			require.NotEmpty(t, own.Rows)
			hiding, err := exec.Execute(t.Context(), named(form, "n"), nil)
			require.NoError(t, err)
			require.Equal(t, own.Rows, hiding.Rows)
		})
	}
	for statement, want := range map[string][][]any{
		"MATCH (n:Page) WITH n.id AS x ORDER BY n.size LIMIT 3 RETURN x":                                      {{"p00"}, {"p07"}, {"p02"}},
		"MATCH (n:Page) RETURN n.id AS N ORDER BY n.size DESC LIMIT 2":                                        {{"p05"}, {"p10"}},
		"MATCH (n:Page) WITH n AS m, n.id AS n ORDER BY m.size DESC LIMIT 2 RETURN n, m.size AS s":            {{"p05", int64(11)}, {"p10", int64(10)}},
		"MATCH (n:Page) WITH n.id AS x WHERE n.size > 9 RETURN x ORDER BY x":                                  {{"p05"}, {"p10"}},
		"MATCH (n:Page) WITH n.shelf AS n, count(*) AS c ORDER BY n RETURN n, c":                              {{"s0", int64(3)}, {"s1", int64(3)}, {"s2", int64(3)}, {nil, int64(3)}},
		"MATCH (n:Page) WITH n.id AS i, size(n.text) AS n ORDER BY n, i LIMIT 1 RETURN i, n":                  {{"p00", int64(longText)}},
		"MATCH (n:Page) WITH n AS m, 1 AS n ORDER BY n, m.id LIMIT 1 RETURN size(m.text) AS s, n":             {{int64(longText), int64(1)}},
		"MATCH (n:Page {id: 'p05'}) RETURN [n IN n.tags | n] AS l, reduce(s = n.size, n IN [1] | s + n) AS r": {{[]any{"x", "y"}, int64(12)}},
	} {
		got, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Equal(t, want, got.Rows, statement)
	}
}

// A grouping over a pattern reads the ends of the pattern in portions or in walks of its
// own. They take what they read from the same analysis.
func TestHiddenNamesInAGroupedPattern(t *testing.T) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "test")
	for index := range 48 {
		properties := map[string]any{"id": fmt.Sprintf("p%02d", index), "size": int64(index % 7), "text": "a text"}
		if index%5 != 0 {
			properties["shelf"] = fmt.Sprintf("s%d", index%3)
		}
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%02d", index)), Labels: []string{"Page"}, Properties: properties})
		require.NoError(t, err)
		if index > 0 {
			require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("e%02d", index)), Type: "NEXT", StartNode: storage.NodeID(fmt.Sprintf("n%02d", index-1)), EndNode: storage.NodeID(fmt.Sprintf("n%02d", index)),
				Properties: map[string]any{"no": int64(index), "kind": fmt.Sprintf("k%d", index%4)}}))
		}
	}
	store := &groupedTraversalSelectionProbe{NamespacedEngine: engine}
	exec := NewStorageExecutor(store)
	for source, portions := range map[string]bool{
		"MATCH (a:Page)-[:NEXT]->(b:Page)-[r:NEXT]->(n:Page)": true,
		"MATCH (a)-[r:NEXT]->(n)":                             false, // without a label only where no property is read
		"MATCH (a:Page)-[r:NEXT]->(n:Page)":                   true,
		"MATCH (a:Page) OPTIONAL MATCH (a)-[r:NEXT]->(n)":     true,
	} {
		store.selections = 0
		_, err := exec.Execute(t.Context(), source+" RETURN n.shelf AS n, max(n.size) AS m ORDER BY n", nil)
		require.NoError(t, err)
		require.Equal(t, portions, store.selections > 0, "%s reads in portions with a hidden name", source)
		for form, name := range map[string]string{
			"RETURN n.shelf AS {x}, count(*) AS c ORDER BY {x}":                                            "n",
			"RETURN n.shelf AS {x}, count(*) AS c, max(n.size) AS m, min(a.id) AS i ORDER BY {x} DESC":     "n",
			"RETURN n.shelf AS {x}, a.size AS y, sum(n.size) AS s ORDER BY y, {x} LIMIT 9":                 "n",
			"RETURN n.shelf AS {x}, count(*) AS c ORDER BY toString({x}), c":                               "n",
			"RETURN a.size AS {x}, count(n.shelf) AS c ORDER BY {x}":                                       "n",
			"RETURN r.kind AS {x}, sum(r.no) AS s ORDER BY {x}":                                            "r",
			"RETURN n.shelf AS {x}, sum(r.no) AS s ORDER BY {x}":                                           "r",
			"RETURN n.shelf AS y, max(size([{x} IN [1, 2] | {x}])) AS l, count(n.size) AS c ORDER BY y":    "n",
			"WITH n.shelf AS {x}, count(*) AS c RETURN {x}, c ORDER BY {x}":                                "n",
			"WITH n.shelf AS {x}, a.size AS y, count(*) AS c ORDER BY {x}, y WHERE c > 0 RETURN {x}, y, c": "n",
		} {
			want, err := exec.Execute(t.Context(), source+" "+strings.ReplaceAll(form, "{x}", "own"), nil)
			require.NoError(t, err, form)
			require.NotEmpty(t, want.Rows, form)
			statement := source + " " + strings.ReplaceAll(form, "{x}", name)
			got, err := exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err, statement)
			require.Equal(t, want.Rows, got.Rows, statement)
		}
	}
}

// It costs no more either: a statement allocates about the same under both names. That is
// a comparison and does not say that the long text stays in the store, which it does not
// for the end of a pattern or a relationship. What is read of a node is in the tests above
// and in TestNamesAtRandomAnswerAsWithNamesOfTheirOwn.
func TestHiddenNamesCostNoMore(t *testing.T) {
	exec := hidingStore(t)
	allocated := func(statement string) uint64 {
		least := ^uint64(0)
		for range 3 {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := exec.Execute(t.Context(), statement, map[string]any{"run": before.TotalAlloc}) // no kept result
			require.NoError(t, err)
			runtime.ReadMemStats(&after)
			least = min(least, after.TotalAlloc-before.TotalAlloc)
		}
		return least
	}
	for name, form := range hidingForms {
		t.Run(name, func(t *testing.T) {
			own, hiding := allocated(named(form, "own")), allocated(named(form, "n"))
			require.Less(t, hiding, own+longText, "with a name of its own: %d bytes", own)
		})
	}
	used := allocated("MATCH (n:Page) WITH n.id AS x ORDER BY n.text RETURN collect(x)")
	require.Greater(t, used, uint64(12*longText), "a text that the order uses is read")
}

// Statements in which a name goes on, or seems to be hidden, in a way that the reader of
// the statement has to know from the execution: each once left out a property that is used.
func TestNamesThatGoOnAreRead(t *testing.T) {
	fixture := newDemandFixture(t)
	exec := fixture.executorOver(t, &labelReadSpy{demandReadSpy: fixture.store})
	for _, source := range []string{"MATCH (n:Article)", demandArticles + "YIELD node AS n"} {
		for _, tc := range []struct {
			statement, own string // own has a name for each value
			first          []any
		}{
			// A scoped CALL keeps its imports through each WITH, with what they stand for now.
			{"WITH 0 AS a CALL (a) { " + source + " WITH n AS a, n.id AS n ORDER BY n WITH n AS i RETURN a.title AS v, i ORDER BY a.title DESC LIMIT 3 } RETURN i, v ORDER BY i",
				"CALL { " + source + " WITH n AS p, n.id AS q ORDER BY q WITH q AS i, p RETURN p.title AS v, i ORDER BY p.title DESC LIMIT 3 } RETURN i, v ORDER BY i", []any{"id18", "title 18"}},
			{"WITH 0 AS a CALL (a) { " + source + " WITH n AS a, n AS b WITH b.id AS i WITH i WHERE a.title = 'title 02' RETURN i AS v } RETURN v",
				"CALL { " + source + " WITH n.title AS p, n.id AS i WHERE p = 'title 02' RETURN i AS v } RETURN v", []any{"id02"}},
			{"WITH 0 AS a CALL (a) { " + source + " WITH n AS a, n.id AS i WITH i RETURN a AS v, i } RETURN i, v.group AS g ORDER BY i",
				"CALL { " + source + " RETURN n AS v, n.id AS i } RETURN i, v.group AS g ORDER BY i", []any{"id00", "0"}},
			{"WITH 0 AS a CALL (a) { " + source + " WITH n AS a, n.id AS i WITH 1 AS a, i RETURN a AS v, i } RETURN i, v ORDER BY i",
				"CALL { " + source + " RETURN 1 AS v, n.id AS i } RETURN i, v ORDER BY i", []any{"id00", int64(1)}},
			// A list that begins with a comparison, and an argument with IN and a bar.
			{source + " RETURN n.id AS i, [n = (n), n.title][1] AS v ORDER BY i", source + " RETURN n.id AS i, n.title AS v ORDER BY i", []any{"id00", "title 00"}},
			{source + " RETURN n.id AS i, {l: [n = (n), n[$key]]}.l AS v ORDER BY i", source + " RETURN n.id AS i, [true, n.title] AS v ORDER BY i", []any{"id00", []any{true, "title 00"}}},
			{source + " RETURN n.id AS i, toString(n IN [] OR n:Article|Note AND n.title = 'title 00') AS v ORDER BY i", source + " RETURN n.id AS i, toString(n.title = 'title 00') AS v ORDER BY i", []any{"id00", "true"}},
		} {
			want, err := exec.Execute(t.Context(), tc.own, nil)
			require.NoError(t, err, tc.own)
			require.Equal(t, tc.first, want.Rows[0], tc.statement)
			got, err := exec.Execute(t.Context(), tc.statement, map[string]any{"key": "title"})
			require.NoError(t, err, tc.statement)
			require.Equal(t, want.Rows, got.Rows, tc.statement)
		}
	}
}

// A CALL with imports asks for its demand once for every outer row: for one that is kept,
// nothing is allocated, and another set of names is another demand.
func TestKeptDemandIsFoundWithoutAllocation(t *testing.T) {
	statement := "MATCH (n:Page) WHERE n.id = 'a' WITH n AS u, n.id AS i WITH i RETURN i"
	clauses := pipelineReadOnlyTail(readTailOf(t, statement))
	plans := withPipelineClausePlans(t.Context())
	with := func(names ...string) context.Context {
		imports := pipelineRow{}
		for _, name := range names {
			imports[name] = int64(1)
		}
		return withPipelineImports(plans, imports)
	}
	for _, names := range [][]string{{"u"}, {"u", "v", "w"}, {"x"}} {
		ctx := with(names...)
		first := nodeDemandFor(ctx, "n", "n.id = 'a'", clauses)
		require.True(t, first.complete)
		require.Equal(t, []string{"id"}, first.properties, names)
		require.Zero(t, testing.AllocsPerRun(100, func() { nodeDemandFor(ctx, "n", "n.id = 'a'", clauses) }), names)
	}
	// With u kept, what is read of it after WITH i is read of the node.
	later := pipelineReadOnlyTail(readTailOf(t, "MATCH (n:Page) WHERE n.id = 'a' WITH n AS u, n.id AS i WITH i RETURN i, u.title"))
	require.Equal(t, []string{"id", "title"}, nodeDemandFor(with("u"), "n", "n.id = 'a'", later).properties)
	require.Equal(t, []string{"id"}, nodeDemandFor(with("x"), "n", "n.id = 'a'", later).properties)
}

// The types of parameters are checked against what a name stands for, behind RETURN as
// behind WITH.
func TestParameterTypesFollowAProjectedName(t *testing.T) {
	fixture := newDemandFixture(t)
	parameters := map[string]any{"i": int64(1), "m": map[string]any{"a": int64(3)}}
	for statement, want := range map[string]any{
		"WITH $i AS n MATCH (z:Article) RETURN z AS n ORDER BY n.title LIMIT 1":           "n00",
		"WITH $i AS n RETURN {title: 2} AS n ORDER BY n.title":                            nil,
		"WITH $i AS n RETURN {title: 2} AS n ORDER BY n['title']":                         nil,
		"WITH $m AS n RETURN n['a'] AS n ORDER BY n['a'] LIMIT $m['a']":                   int64(3),
		"WITH $m AS n RETURN n.a AS n ORDER BY n.a":                                       int64(3),
		"WITH $i AS n MATCH (z:Article) WITH z AS n ORDER BY n.title RETURN n.id LIMIT 1": "id00",
	} {
		result, err := fixture.exec.Execute(t.Context(), statement, parameters)
		require.NoError(t, err, statement)
		got := result.Rows[0][0]
		if node, ok := got.(*storage.Node); ok {
			got = string(node.ID)
		}
		if want != nil {
			require.Equal(t, want, got, statement)
		}
	}
	for _, statement := range []string{
		"WITH $i AS n RETURN n ORDER BY n.title",
		"WITH $i AS n RETURN n ORDER BY n['title']",
		"MATCH (n:Article) RETURN $i AS n ORDER BY n['title']",
		"WITH $i AS n RETURN 1 AS m ORDER BY 1 IN n",
		"WITH $i AS n RETURN n AS m ORDER BY m.title",
		"MATCH (n:Article) RETURN $i AS n ORDER BY n.title",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, parameters)
		require.Error(t, err, statement)
	}
}

// A term of ORDER BY that repeats an item is the item's column, whatever name another item
// has. So giving the node's name to a second item changes nothing. Terms that do not
// repeat one see the new name.
func TestOrderByARepeatedItemIsItsColumn(t *testing.T) {
	fixture := newDemandFixture(t)
	parameters := map[string]any{"i": int64(1), "i2": int64(2), "m": map[string]any{"a": int64(3)}}
	for _, form := range []string{
		"MATCH (n:Article) RETURN n.title AS t, $i AS {x} ORDER BY n.title DESC LIMIT 1",
		"WITH $m AS n RETURN n.a AS val, $i AS {x} ORDER BY n.a",
		"WITH $m AS n RETURN n['a'] AS val, $i AS {x} ORDER BY n['a']",
		"MATCH (n:Article) RETURN n.title AS t, $i AS {x} ORDER BY n.title, $i2 LIMIT 2",
		"MATCH (n:Article) RETURN n.title AS t, $i AS {x}, $i2 AS y ORDER BY $i2, n.title DESC LIMIT $i2",
		"MATCH (n:Article) RETURN n.title AS t, $i AS {x} ORDER BY n.title LIMIT $i",
		"MATCH (n:Article) RETURN n.title AS t, $i AS {x} ORDER BY n.title, '$i'",
		"MATCH (n:Article) RETURN DISTINCT n.title AS t, $i AS {x} ORDER BY n.title DESC SKIP $i",
		"MATCH (n:Article) RETURN n.title AS t, count(*) AS c, $i AS {x} ORDER BY n.title",
		"MATCH (n:Article) RETURN n.title AS t, count(*) AS c, $i AS {x} ORDER BY COUNT( * ), n.title",
		"MATCH (n:Article) WITH n.title AS t, $i AS {x} ORDER BY n.title DESC LIMIT 2 RETURN t, {x}",
		"MATCH (n:Article) WITH DISTINCT n.title AS t, $i AS {x} ORDER BY n.title LIMIT $i2 RETURN t, {x}",
		"MATCH (n:Article) WITH n.title AS t, count(*) AS c, $i AS {x} ORDER BY n.title LIMIT 2 WHERE c > 0 RETURN t, {x}",
		"WITH $m AS n WITH n['a'] AS val, $i AS {x} ORDER BY n['a'] RETURN val, {x}",
	} {
		t.Run(form, func(t *testing.T) {
			own, err := fixture.exec.Execute(t.Context(), strings.ReplaceAll(form, "{x}", "own"), parameters)
			require.NoError(t, err)
			require.NotEmpty(t, own.Rows)
			hiding, err := fixture.exec.Execute(t.Context(), strings.ReplaceAll(form, "{x}", "n"), parameters)
			require.NoError(t, err)
			require.Equal(t, demandRows(own), demandRows(hiding))
		})
	}
	for _, statement := range []string{
		"MATCH (n:Article) RETURN n.title AS t, $i AS n ORDER BY n.title, n.id", // the second is not repeated
		"MATCH (n:Article) WITH n.title AS t, $i AS n ORDER BY n.id RETURN t",
		"MATCH (n:Article) RETURN n.title AS t LIMIT $i.a",
		"MATCH (n:Article) WITH n.title AS t LIMIT $i.a RETURN t",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, parameters)
		require.Error(t, err, statement)
	}
}

// Where two names are exchanged, ORDER BY means what each stands for now, though its text is
// that of an item too.
func TestOrderByAnExchangedNameIsItsNewValue(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, clauses := range []string{
		"WITH a AS b, b AS a ORDER BY a{window} RETURN a, b",
		"WITH DISTINCT a AS b, b AS a ORDER BY a{window} RETURN a, b",
		"WITH a AS b, b AS a, count(*) AS c ORDER BY a{window} RETURN a, b",
		"RETURN a AS b, b AS a ORDER BY a{window}",
		"RETURN DISTINCT a AS b, b AS a ORDER BY a{window}",
		"RETURN a AS b, b AS a, count(*) AS c ORDER BY a{window}",
	} {
		for window, count := range map[string]int{"": 3, " LIMIT 2": 2} {
			for _, source := range []string{"UNWIND [[1, 30], [2, 20], [3, 10]] AS p WITH p[0] AS a, p[1] AS b ", "MATCH (n:Article) WHERE n.id IN ['id02', 'id04', 'id06'] WITH toInteger(substring(n.id, 2)) AS a, 0 - toInteger(substring(n.id, 2)) AS b "} {
				statement := source + strings.ReplaceAll(clauses, "{window}", window)
				result, err := fixture.exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				answers := []*ExecuteResult{result, streamedAnswer(t, fixture.exec, statement, nil)}
				for _, answer := range answers {
					require.Len(t, answer.Rows, count, statement)
					column := slices.Index(result.Columns, "a")
					require.True(t, slices.IsSortedFunc(answer.Rows, func(one, other []any) int { return int(one[column].(int64) - other[column].(int64)) }), "%s: %v", statement, answer.Rows)
				}
			}
		}
	}
}

// demandSources are the ways in which a statement gets its node n, with what 72 nodes of
// the fixture give: how many rows, and the last title among them.
var demandSources = map[string]struct {
	source        string
	rows          int64
	last          string
	relationships bool // r is one
}{
	"labelled nodes":   {"MATCH (n:Article)", 36, "title 70", false},
	"db.retrieve":      {demandArticles + "YIELD node AS n", 36, "title 70", false},
	"full-text search": {"CALL db.index.fulltext.queryNodes('words', 'common') YIELD node AS n", 72, "title 71", false},
	"vector search":    {"CALL db.index.vector.queryNodes('vectors', 5, [1.0, 3.0]) YIELD node AS n", 5, "", false},
	"pattern":          {"MATCH (a:Note)-[r:NEXT]->(n:Article)", 35, "title 70", true},
	"chain":            {"MATCH (a:Article)-[:NEXT]->(b)-[r:NEXT]->(n:Article)", 35, "title 70", true},
	"optional pattern": {"MATCH (a:Article) OPTIONAL MATCH (a)-[r:NEXT]->(n)", 36, "title 71", true},
}

// An aggregate inside a loop is computed over the rows before the loop runs. So a name in
// it is the node, also where the loop gives the name to something else.
func TestAggregatesInsideALoopReadTheNode(t *testing.T) {
	fixture := newDemandFixtureOf(t, 72)
	spy := &labelReadSpy{demandReadSpy: fixture.store}
	exec := fixture.executorOver(t, spy)
	exec.search().SetSearchResultCachePolicy(0, 0)
	parameters := map[string]any{"key": "title", "items": []any{map[string]any{"title": "x"}}}
	for name, tc := range demandSources {
		t.Run(name, func(t *testing.T) {
			// {x} in a tail is a name that hides n, and own one that hides nothing.
			answer := func(tail string) any {
				statement := tc.source + " " + strings.NewReplacer("{x}", "n", "{g}", "n", "{r}", "r", "{a}", "a").Replace(tail)
				want, err := exec.Execute(t.Context(), tc.source+" "+strings.NewReplacer("{x}", "own", "{g}", "group_of_n", "{r}", "own", "{a}", "own").Replace(tail), parameters)
				require.NoError(t, err, statement)
				got, err := exec.Execute(t.Context(), statement, parameters)
				require.NoError(t, err, statement)
				require.Equal(t, demandRows(want), demandRows(got), statement)
				require.NotEmpty(t, got.Rows, statement)
				return got.Rows[0][0]
			}
			for expression, want := range map[string]any{
				"reduce(s = 0, {x} IN [{title: 'x'}] | count(n.title))":                  tc.rows,
				"reduce(s = 0, {x} IN [null] | count(n.title))":                          tc.rows,
				"reduce(s = 0, {x} IN $items | count(n.title))":                          tc.rows,
				"reduce(s = 0, {x} IN [{title: 'x'}] | count(n[$key]))":                  tc.rows,
				"reduce(s = 0, {x} IN [{title: 'x'}] | count(properties(n).title))":      tc.rows,
				"reduce(s = 0, {x} IN [{title: 'x'}] | size(collect(n.title)))":          tc.rows,
				"reduce(s = 0, {x} IN [{title: 'x'}] | count(n.title)) + count(n.group)": 2 * tc.rows,
				"reduce(s = 0, x IN [{title: 'x'}] | count(n.title))":                    tc.rows,
				"any({x} IN [{title: 'x'}] WHERE count(n.title) > 0)":                    true,
				"all({x} IN [{title: 'x'}] WHERE max(n.title) IS NOT NULL)":              true,
				"single({x} IN [{title: 'x'}] WHERE count(n.title) > 0)":                 true,
				"none({x} IN [{title: 'x'}] WHERE count(n.title) > 0)":                   false,
				"allReduce(s = 0, {x} IN [{title: 'x'}] | s + 1, count(n.title) > 0)":    true,
				"reduce(s = '', {x} IN [{title: 'x'}] | max(n.title))":                   nil,
				"max([{x} IN [n.title] | {x}][0])":                                       nil,
			} {
				if got := answer("RETURN " + expression + " AS v"); want != nil {
					require.Equal(t, want, got, expression)
				} else if tc.last != "" {
					require.Equal(t, tc.last, got, expression)
				}
				answer("WITH " + expression + " AS v RETURN v")
				answer("RETURN n.group AS {g}, " + expression + " AS v ORDER BY {g}")
				answer("RETURN n.id AS i, " + expression + " AS v ORDER BY i LIMIT 2")
			}
			answer("RETURN reduce({x} = {title: 'a'}, y IN [1] | {title: max(n.title)}) AS v")
			answer("WITH n.group AS {x}, count(*) AS c ORDER BY {x} DESC RETURN {x}, c")
			if tc.relationships {
				spy.selections = 0
				answer("RETURN max(n.title) AS v")
				require.Positive(t, spy.selections, "what the aggregate reads is read in portions")
				require.Equal(t, tc.rows, answer("RETURN reduce(s = 0, {r} IN [{title: 'x'}] | count(r.title)) AS v"))
				require.Equal(t, tc.rows, answer("RETURN reduce(s = 0, {a} IN [{title: 'x'}] | count(a.title)) AS v"))
			}
		})
	}
}

// Planning a wide projection takes time in proportion to it.
func BenchmarkWideProjectionDemand(b *testing.B) {
	for _, width := range []int{1, 32, 128} {
		var nodes, values, uses []string
		for index := range width {
			nodes, values = append(nodes, fmt.Sprintf("n AS x%d", index)), append(values, fmt.Sprintf("n.p%d AS x%d", index, index))
			uses = append(uses, fmt.Sprintf("x%d AS t%d", index, index))
		}
		for name, items := range map[string][]string{"nodes": nodes, "values": values} {
			clauses, ok := pipelineClausesFor(b.Context(), "MATCH (n:Page) WITH "+strings.Join(items, ", ")+" ORDER BY x0 RETURN "+strings.Join(uses, ", "))
			require.True(b, ok)
			b.Run(fmt.Sprint(name, "/", width), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_, _ = pipelineTailDemand(b.Context(), "n", clauses[1:], &nodeHeaderDemand{})
				}
			})
		}
	}
}

// So does looking for an ordered read of many terms, and reading a deeply enclosed item.
func BenchmarkWideOrder(b *testing.B) {
	for _, width := range []int{1, 32, 256} {
		items, terms := make([]returnItem, width), make([]string, width)
		for index := range width {
			items[index], terms[index] = returnItem{expr: "n", alias: fmt.Sprint("x", index)}, fmt.Sprint("n.t", index)
		}
		order := strings.Join(terms, ", ")
		grouped := slices.Clone(items) // the name that is sorted by, in as many parentheses
		grouped[0] = returnItem{expr: strings.Repeat("(", width) + "n" + strings.Repeat(")", width), alias: "n"}
		b.Run(fmt.Sprint("terms of an enclosed name/", width), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				directNodeOrderForReturnAlias(b.Context(), order, grouped)
			}
		})
		b.Run(fmt.Sprint("terms/", width), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				directNodeOrderForReturnAlias(b.Context(), order, items)
			}
		})
		clauses, ok := pipelineClausesFor(b.Context(), "MATCH (n:Page) RETURN "+strings.Repeat("(", width)+"n.title"+strings.Repeat(")", width)+" AS t")
		require.True(b, ok)
		b.Run(fmt.Sprint("enclosed/", width), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = pipelineTailDemand(b.Context(), "n", clauses[1:], &nodeHeaderDemand{})
			}
		})
	}
}

// cosineStatements order nodes and relationships by their likeness to a vector, with
// whether the best hits of the vector index are enough for the order and the window of the
// statement once it leaves out what has no vector. $N and $E are the scores.
var cosineStatements = map[string]bool{
	"MATCH (n:Article) WITH n, $N AS s RETURN n.id AS i, s ORDER BY s DESC LIMIT 6":                                   true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.id AS i, s ORDER BY s DESC LIMIT 20":                                  true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.id AS i, s ORDER BY s LIMIT 20":                                       false,
	"MATCH (n:Article) WITH n, $N AS s WHERE s > 0.5 AND n.title <> 'x' RETURN n.id AS i, s ORDER BY s DESC LIMIT 2":  true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS s WHERE s > 0.5 RETURN e.id AS i, s ORDER BY s DESC LIMIT 2":               true,
	"MATCH (a)-[e:NEXT]->(b) RETURN e.id AS i, $E AS s ORDER BY s DESC LIMIT 30":                                      true,
	"MATCH (n:Article) WITH n, $N AS N RETURN n, N ORDER BY N DESC":                                                   true,
	"MATCH (n:Article) WITH n, $N AS N RETURN n.title AS t, N ORDER BY N DESC":                                        true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS s ORDER BY s DESC":                                           false,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS S ORDER BY s DESC":                                           true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS S, s ORDER BY S DESC":                                        false,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS s, s AS x ORDER BY s DESC":                                   false,
	"MATCH (n:Article) WITH n, $N AS s RETURN s AS n, n.title AS t ORDER BY s DESC":                                   true,
	"MATCH (n:Article) WITH n, $N AS s RETURN s AS x ORDER BY x DESC":                                                 true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t, s ORDER BY s":                                             false,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t, s ORDER BY s ASC":                                         false,
	"MATCH (n:Article) WITH n, n.title AS t, $N AS s RETURN t, s ORDER BY s DESC":                                     true,
	"MATCH (n:Article) WITH n, n.title AS t, $N AS s RETURN {t: t} AS m, s ORDER BY s DESC":                           true,
	"MATCH (n:Article) WITH n AS x, $N AS s RETURN x.title AS t, s ORDER BY s DESC":                                   true,
	"MATCH (n:Article) WITH n AS x, n.title AS n, $N AS s RETURN n, x.id AS id, s ORDER BY s DESC":                    true,
	"MATCH (n:Article) WITH n, $i AS k, $N AS s RETURN k, n.title AS t ORDER BY s DESC":                               true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t, s * 2 AS d ORDER BY s DESC":                               true,
	"MATCH (n:Article) WITH n, $N AS s RETURN {score: s, t: n.title} AS d ORDER BY s DESC":                            true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t, round(s, 2) AS d ORDER BY s DESC":                         true,
	"MATCH (n:Article) WITH n, $N AS s WHERE s > 0.5 RETURN n.title AS t, s ORDER BY s DESC":                          true,
	"MATCH (n:Article) WITH n, n.part AS S, $N AS s WHERE S > 0.5 RETURN n.title AS t, s ORDER BY s DESC":             true,
	"MATCH (n:Article) WITH DISTINCT n, $N AS s RETURN n.title AS t, s ORDER BY s DESC":                               true,
	"MATCH (n:Article) WITH DISTINCT n.group AS g, n, $N AS s RETURN g, s ORDER BY s DESC":                            true,
	"MATCH (n:Article) WITH n, $N AS s RETURN DISTINCT n.group AS g, s ORDER BY s DESC":                               false,
	"MATCH (n:Article) WITH n, $N AS s RETURN DISTINCT s > 0 AS p, s > 2 AS s ORDER BY s DESC":                        false,
	"MATCH (n:Article) WITH n, $N AS s RETURN count(n) AS c, s ORDER BY s DESC":                                       false,
	"MATCH (n:Article) WITH n, $N AS s RETURN count(n) AS s ORDER BY s DESC":                                          false,
	"MATCH (n:Article) WITH n, $N AS s RETURN *, 1 AS one ORDER BY s DESC":                                            true,
	"MATCH (n:Article) WITH *, $N AS s RETURN n.title AS t, s ORDER BY s DESC":                                        false,
	"MATCH (n:Article) WITH n, $N AS `a b` RETURN n.title AS t ORDER BY `a b` DESC":                                   true,
	"MATCH (n:Article) WITH n, $N AS s ORDER BY s DESC LIMIT 2 RETURN n.title AS s":                                   true,
	"MATCH (n:Article) WITH n, $N AS N ORDER BY N DESC LIMIT 2 RETURN n.title AS t, N":                                true,
	"MATCH (n:Article) WITH n, n.id AS S, $N AS s ORDER BY S DESC LIMIT 2 RETURN n.title AS t, s":                     false,
	"MATCH (n:Article) WITH n, $N AS s ORDER BY s DESC LIMIT 2 RETURN n.title AS t ORDER BY t LIMIT 1":                true,
	"MATCH (n:Article) WITH n, $N AS s ORDER BY s DESC LIMIT 2 WHERE n.part = 1 RETURN n.title AS t":                  true,
	"MATCH (n:Article) WITH n, $N AS s ORDER BY s DESC LIMIT 1 + 1 RETURN n.title AS t":                               true,
	"MATCH (n:Article) RETURN n.title AS t, $N AS s ORDER BY s DESC":                                                  true,
	"MATCH (n:Article) RETURN n.title AS t, $N AS s ORDER BY s":                                                       false,
	"MATCH (n:Article) RETURN n.title AS S, $N AS s ORDER BY S DESC":                                                  false,
	"MATCH (n:Article) RETURN n.title AS N, $N AS n ORDER BY n DESC":                                                  true,
	"MATCH (n:Article) RETURN $N AS n ORDER BY n DESC":                                                                true,
	"MATCH (n:Article) RETURN DISTINCT n.group AS g, $N > 0 AS b, $N AS s ORDER BY s DESC":                            false,
	"MATCH (n:Article) RETURN DISTINCT $N AS s, n.group AS g ORDER BY s DESC":                                         false,
	"MATCH (n:Article) RETURN count(*) AS c, $N AS s ORDER BY s DESC":                                                 false,
	"MATCH (n:Article) WHERE n.part IS NOT NULL RETURN n.title AS t, $N AS s ORDER BY s DESC":                         true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS E RETURN e.title AS t, E ORDER BY E DESC":                                  true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS E RETURN e, E ORDER BY E DESC":                                             true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS s RETURN e.title AS s ORDER BY s DESC":                                     false,
	"MATCH (a)-[e:NEXT]->(b) WITH e, a.title AS t, $E AS s RETURN t, s ORDER BY s DESC":                               true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, b AS a, $E AS s RETURN a.title AS t, s ORDER BY s DESC":                          true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, a, b, $E AS s RETURN a.title AS t, b.title AS u, s ORDER BY s DESC":              true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, a AS b, b AS a, $E AS s RETURN a.title AS t, b.title AS u, s ORDER BY s DESC":    true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS s RETURN e.title AS t, s + 1 AS d ORDER BY s DESC":                         true,
	"MATCH (a)-[e:NEXT]->(b) RETURN a.title AS S, $E AS s ORDER BY S DESC":                                            false,
	"MATCH (a)-[e:NEXT]->(b) RETURN a.title AS t, $E AS s ORDER BY s":                                                 false,
	"MATCH (a)-[e:NEXT]->(b) RETURN a.title AS t, $E AS s ORDER BY s DESC":                                            true,
	"MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, $q) AS s RETURN n.title AS t, s ORDER BY s DESC": true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t ORDER BY s DESC":                                           true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t, s > 0 AS d ORDER BY s DESC":                               true,
	"MATCH (n:Article) WITH n, $N AS s RETURN {t: n.title, good: s > 0} AS d ORDER BY s DESC":                         true,
	"MATCH (n:Article) WITH n, $N AS s RETURN count(n) AS c, max(s) > 0 AS m LIMIT 3":                                 false,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.group AS g, count(n) AS s ORDER BY s DESC, g":                         false,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t ORDER BY s DESC LIMIT 1 + 1":                               true,
	"MATCH (n:Article) WITH n, $N AS s RETURN n.title AS t ORDER BY s DESC LIMIT $i":                                  true,
	"MATCH (n:Article) WITH n, $N AS s ORDER BY s DESC LIMIT 4 RETURN n.title AS t ORDER BY t LIMIT 1":                true,
	"MATCH (n:Article) RETURN n.title AS t, $N > 0 AS p ORDER BY $N DESC":                                             false,
	"MATCH (n:Article) WITH n, $N AS s WHERE s > 0.5 RETURN n.title AS t ORDER BY s":                                  false,
	"MATCH (n:Article) WITH n, $N AS s RETURN DISTINCT n.part AS p ORDER BY p":                                        false,
	"MATCH (n:Article) WITH n, $N AS s RETURN DISTINCT n, s ORDER BY s DESC":                                          true,
	"MATCH (n:Article) WITH n, $N AS s WITH n, s ORDER BY s DESC LIMIT 5 RETURN n.title AS t":                         true,
	"MATCH (n:Article) WITH n, $N AS s MATCH (n)-[:NEXT]->(m) RETURN m.title AS t, s ORDER BY s DESC":                 false,
	"MATCH (a)-[e:NEXT]->(b) WITH e, a AS x, $E AS s RETURN x.title AS t, s ORDER BY s DESC":                          true,
	"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS s RETURN e.title AS t, s ORDER BY s":                                       false,
	"MATCH (a)-[e:NEXT]->(b) WITH e, $E AS s RETURN DISTINCT e.group AS g ORDER BY g":                                 false,
}

// cosineFixture is a demand fixture whose relationships have a vector too, with vector
// indexes or without any. Without one the scores are worked out for every node.
func cosineFixture(t *testing.T, count int, indexed bool) *demandFixture {
	fixture := newDemandFixtureOf(t, count)
	prepare := []string{
		"CREATE VECTOR INDEX edges FOR ()-[e:NEXT]-() ON (e.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
		"MATCH (a)-[e:NEXT]->(b) SET e.vec = [1.0, toFloat(substring(e.id, 1))]",
		// Two of the best of each have none.
		"MATCH (n:Article) WHERE n.id IN ['id04', 'id08'] REMOVE n.embedding",
		"MATCH (a)-[e:NEXT]->(b) WHERE e.id IN ['e03', 'e06'] REMOVE e.vec",
	}
	if !indexed {
		prepare = append(prepare, "DROP INDEX edges", "DROP INDEX vectors")
	}
	for _, statement := range prepare {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	return fixture
}

// streamedAnswer is the answer of a statement that hands its rows on while it runs.
func streamedAnswer(t *testing.T, exec *StorageExecutor, statement string, parameters map[string]any) *ExecuteResult {
	t.Helper()
	streamed, err := streamedOutcome(t, exec, statement, parameters)
	require.NoError(t, err, statement)
	return streamed
}

// streamedOutcome is streamedAnswer, or the error that the statement ends with.
func streamedOutcome(t *testing.T, exec *StorageExecutor, statement string, parameters map[string]any) (*ExecuteResult, error) {
	t.Helper()
	stream := NewResultStream(1, nil)
	var result *ExecuteResult
	var err error
	go func() {
		defer stream.Finish()
		result, err = exec.Execute(WithResultStream(t.Context(), stream), statement, parameters)
	}()
	streamed := &ExecuteResult{}
	for exhausted := false; !exhausted; {
		var rows [][]any
		rows, exhausted = stream.Next(2)
		streamed.Rows = append(streamed.Rows, rows...)
	}
	<-stream.Done()
	if err != nil {
		return nil, err
	}
	select {
	case <-stream.Started():
		streamed.Columns = stream.Columns()
	default: // it has returned its rows at once
		streamed = result
	}
	return streamed, nil
}

// Every cosine search returns over an index what it returns without one, as a stream and
// in a transaction.
func TestCosineSearchAnswersAsWithoutAnIndex(t *testing.T) {
	parameters := map[string]any{"i": int64(2), "q": []any{1.0, 3.0}}
	plain := cosineFixture(t, 24, false)
	for _, indexed := range []bool{true, false} {
		fixture := cosineFixture(t, 24, indexed)
		transaction := fixture.executorOver(t, fixture.store)
		_, err := transaction.Execute(t.Context(), "BEGIN", nil)
		require.NoError(t, err)
		for form, enough := range cosineStatements {
			for _, known := range []bool{false, true} { // whether only what has a vector is asked for
				// Nodes without a vector are read beside the hits, relationships are not.
				byIndex := enough && (known || strings.Contains(form, " WHERE s > ") || strings.Contains(form, "(n:Article)"))
				t.Run(fmt.Sprint(form, indexed, known), func(t *testing.T) {
					statement := form
					if known {
						for _, pattern := range [][2]string{{"(n:Article)", "n.embedding"}, {"-[e:NEXT]->(b)", "e.vec"}, {"-[e:NEXT]->()", "e.vec"}} {
							statement = strings.Replace(statement, pattern[0]+" WHERE ", pattern[0]+" WHERE "+pattern[1]+" IS NOT NULL AND ", 1)
							if !strings.Contains(statement, pattern[1]+" IS NOT NULL") {
								statement = strings.Replace(statement, pattern[0], pattern[0]+" WHERE "+pattern[1]+" IS NOT NULL", 1)
							}
						}
					}
					statement = strings.NewReplacer("$N", "vector.similarity.cosine(n.embedding, [1.0, 3.0])", "$E", "vector.similarity.cosine(e.vec, [1.0, 3.0])").Replace(statement)
					if !strings.Contains(statement, " LIMIT ") {
						statement += " LIMIT 3"
					}
					general, err := plain.exec.Execute(t.Context(), statement, parameters)
					require.NoError(t, err)
					require.False(t, plain.exec.LastHotPathTrace().CosineVectorIndexFastPath)
					result, err := fixture.exec.Execute(t.Context(), statement, parameters)
					require.NoError(t, err)
					if indexed || !byIndex {
						require.Equal(t, byIndex, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath)
					}
					require.Equal(t, general.Columns, result.Columns)
					require.Equal(t, demandRows(general), demandRows(result))

					streamed := streamedAnswer(t, fixture.exec, statement, parameters)
					require.Equal(t, general.Columns, streamed.Columns)
					require.Equal(t, demandRows(general), demandRows(streamed))

					result, err = transaction.Execute(t.Context(), statement, parameters)
					require.NoError(t, err)
					require.Equal(t, general.Columns, result.Columns)
					require.Equal(t, demandRows(general), demandRows(result))
				})
			}
		}
		_, err = transaction.Execute(t.Context(), "ROLLBACK", nil)
		require.NoError(t, err)
	}
}

// The checks of an ORDER BY read each name as what it stands for behind the clause, and a
// term that repeats an item as its column.
func TestChecksReadNamesBehindAProjection(t *testing.T) {
	fixture := newDemandFixture(t)
	parameters := map[string]any{"xs": []any{int64(1), int64(2)}}
	for statement, want := range map[string]string{
		"MATCH (n:Article) RETURN [n.id] AS n ORDER BY 'id02' IN n DESC LIMIT 1":                      "[]interface {}[[]interface {}[\"id02\"]]",
		"MATCH (n:Article) WITH [n.id] AS n ORDER BY 'id02' IN n DESC LIMIT 1 RETURN n":               "[]interface {}[[]interface {}[\"id02\"]]",
		"MATCH (n:Article) WITH [1, 2] AS n ORDER BY 1 IN n LIMIT 1 RETURN 2 IN n AS a":               "[]interface {}[bool \"true\"]",
		"MATCH (n:Article) RETURN $xs AS n ORDER BY 1 IN n LIMIT 1":                                   "",
		"MATCH (n:Article) WITH [n.id] AS n WHERE 'id02' IN n RETURN n":                               "[]interface {}[[]interface {}[\"id02\"]]",
		"MATCH (n:Article) RETURN DISTINCT n AS x ORDER BY x.title DESC LIMIT 1":                      "",
		"MATCH (n:Article) WITH DISTINCT n AS x ORDER BY x.title DESC LIMIT 1 RETURN x.id AS i":       "[]interface {}[\"id22\"]",
		"MATCH (n:Article) RETURN DISTINCT n AS x, n.id AS i ORDER BY x.title DESC LIMIT 2":           "",
		"MATCH (n:Article) RETURN DISTINCT {a: n.title} AS m ORDER BY m.a DESC LIMIT 1":               "[]interface {}[{\"a\": \"title 22\"}]",
		"MATCH (n:Article) RETURN n.title AS t, count(*) AS c ORDER BY COUNT( * ), n . title LIMIT 1": "[]interface {}[\"title 00\", int64 \"1\"]",
		// What stands beside an aggregate has to be an item of its own, as it was before the clause.
		"MATCH (n:Article) RETURN n AS n, size(labels(n)) + count(*) AS x LIMIT 1": "",
		"UNWIND [1, 1] AS n RETURN n AS y, n + count(*) AS n":                      "[]interface {}[int64 \"1\", int64 \"3\"]",
		"MATCH (n:Article) WITH size(labels(n)) AS l RETURN l, l + count(*) AS n":  "[]interface {}[int64 \"1\", int64 \"13\"]",
	} {
		t.Run(statement, func(t *testing.T) {
			result, err := fixture.exec.Execute(t.Context(), statement, parameters)
			require.NoError(t, err)
			require.NotEmpty(t, result.Rows)
			if want != "" {
				require.Equal(t, want, demandRows(result)[0])
			}
		})
	}
	for _, statement := range []string{
		"MATCH (n:Article) RETURN n AS x ORDER BY 1 IN x",
		"MATCH (n:Article) RETURN n.id AS i ORDER BY 1 IN n",
		"MATCH (n:Article) WITH n AS x ORDER BY 1 IN x RETURN x",
		"MATCH (n:Article) WITH n AS x WHERE 1 IN x RETURN x",
		"MATCH (n:Article) RETURN 1 IN n AS n",
		"MATCH (n:Article) RETURN DISTINCT n.id AS i ORDER BY n.title",
		"MATCH (n:Article) RETURN DISTINCT n.id AS i ORDER BY x.title",
		"MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s RETURN DISTINCT n.group AS g, s > 2 AS b ORDER BY s DESC LIMIT 3",
		"MATCH (n:Article) WITH DISTINCT n.id AS i ORDER BY n.title RETURN i",
		"MATCH (n:Article) RETURN size(labels(n)) + count(*) AS n",
		"MATCH (n:Article) RETURN size(labels(n)) + count(*) AS x",
		"MATCH (n:Article) WITH size(labels(n)) + count(*) AS n RETURN n",
		"UNWIND [1, 2] AS n RETURN n + count(*) AS n",
		"UNWIND [1, 2] AS n RETURN 1 AS n, n + count(*) AS x",
		"UNWIND [1, 2] AS n RETURN n AS m, m + count(*) AS x",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, parameters)
		require.Error(t, err, statement)
	}
}

// The types of what a RETURN projects are for its ORDER BY. Without one nobody asks for
// them, and a wide RETURN costs the check no more than a narrow one.
func TestTypesOfAReturnWithoutOrderCostNothing(t *testing.T) {
	allocations := func(items int, tail string) float64 {
		statement := "MATCH (n:Article) RETURN $i AS v"
		for index := range items {
			statement += fmt.Sprintf(", n.p%d AS x%d", index, index)
		}
		check := func() {
			require.NoError(t, validateStaticPropertyAccessParameters(t.Context(), statement+tail, map[string]any{"i": int64(1)}))
		}
		check()
		return testing.AllocsPerRun(20, check)
	}
	require.InDelta(t, allocations(1, ""), allocations(128, ""), 4)
	require.Greater(t, allocations(128, " ORDER BY x1"), allocations(128, "")+100, "the count sees the types")
}

// The function gives every score that is returned, and the clauses of the statement run as
// they are written: names, columns, rows and errors are the same with an index as without.
// want is whether the index is enough; empty stands for an error.
func TestCosineSearchLeavesTheStatementAsItIs(t *testing.T) {
	const yes, no = "index", "no index"
	parameters := map[string]any{"q": []any{1.0, 3.0}, "gap": []any{1.0, nil, 3.0}, "word": []any{1.0, "3"}, "tiny": []any{1e-50, 3e-50}, "least": 0.9, "none": nil, "text": "a text"}
	indexed, plain := newDemandFixture(t), newDemandFixture(t)
	for _, fixture := range []*demandFixture{indexed, plain} {
		// Three that are equal, as often as they are.
		_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) WHERE n.id IN ['id02', 'id04', 'id06'] SET n.embedding = [1.0, 3.0]", nil)
		require.NoError(t, err)
	}
	_, err := plain.exec.Execute(t.Context(), "DROP INDEX vectors", nil)
	require.NoError(t, err)
	for _, tc := range []struct{ name, statement, want string }{
		{"a name that stood for the score", "MATCH (__nornic_cosine:Article) RETURN __nornic_cosine.id AS i, vector.similarity.cosine(__nornic_cosine.embedding, [1.0, 3.0]) AS s ORDER BY s DESC, i LIMIT 1", yes},
		{"the same name inside a list", "MATCH (n:Article) RETURN [__nornic_cosine IN [2] | $N] AS v, $N AS s, n.id AS i ORDER BY s DESC, i LIMIT 1", yes},
		{"a vector of nothing", "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [0.0, 0.0]) AS s ORDER BY s DESC LIMIT 1", ""},
		{"a vector with a gap", "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, $gap) AS s ORDER BY s DESC LIMIT 1", ""},
		{"a vector with a word", "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, $word) AS s ORDER BY s DESC LIMIT 1", ""},
		{"a vector with null", "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, null, 3.0]) AS s ORDER BY s DESC LIMIT 1", ""},
		{"a text", "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, $text) AS s ORDER BY s DESC LIMIT 1", ""},
		{"no vector", "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, $none) AS s ORDER BY s DESC, i LIMIT 1", no},
		{"a vector too small for the index", "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, $tiny) AS s ORDER BY s DESC, i LIMIT 1", no},
		{"a column named by its text", "MATCH (n:Article) RETURN n.id AS i, $N AS s, round($N, 2) ORDER BY s DESC, i LIMIT 1", yes},
		{"another name of that text", "MATCH (n:Article) WITH n, $N AS s RETURN n.id AS i, s, $N ORDER BY s DESC, i LIMIT 1", yes},
		{"DISTINCT over a name given again", "MATCH (n:Article) WITH 1 AS n, $N AS s RETURN DISTINCT n, s ORDER BY s DESC LIMIT 2", no},
		{"DISTINCT over the score as the name", "MATCH (n:Article) WITH $N AS n RETURN DISTINCT n ORDER BY n DESC LIMIT 2", no},
		{"DISTINCT over a property as the name", "MATCH (n:Article) WITH n.group AS n, $N AS s RETURN DISTINCT n, s ORDER BY s DESC LIMIT 3", no},
		{"DISTINCT over what was found", "MATCH (n:Article) WITH n, $N AS s RETURN DISTINCT n, s ORDER BY s DESC, n.id LIMIT 2", yes},
		{"a condition that fails for null alone", "MATCH (n:Article) WITH n, $N AS s WHERE CASE WHEN s IS NULL THEN 1/0 ELSE s END > 0 RETURN n.id AS i, s ORDER BY s DESC, i LIMIT 1", yes},
		{"that condition without rows", "MATCH (n:Empty) WITH n, $N AS s WHERE coalesce(s, 1/0) > 0 RETURN s ORDER BY s DESC LIMIT 1", no},
		{"a threshold of the row", "MATCH (n:Article) WITH n, $N AS s WHERE s > n.part AND n.id IS NOT NULL RETURN n.id AS i, s ORDER BY s DESC LIMIT 3", no},
		{"a threshold of the row alone", "MATCH (n:Article) WITH n, $N AS s WHERE s > n.part RETURN n.id AS i, s ORDER BY s DESC LIMIT 3", no},
		{"a threshold of a parameter", "MATCH (n:Article) WITH n, $N AS s WHERE s >= $least RETURN n.id AS i, s ORDER BY s DESC, i LIMIT 30", yes},
		{"a threshold that is null", "MATCH (n:Article) WITH n, $N AS s WHERE s > $none RETURN n.id AS i, s ORDER BY s DESC LIMIT 3", no},
		{"a threshold within the error of the index", "MATCH (n:Article) WITH n, $N AS s WHERE s > 0.99029031 RETURN n.id AS i, s ORDER BY s DESC, i LIMIT 10", yes},
		{"the same with SKIP 0", "MATCH (n:Article) WITH n, $N AS s WHERE s > 0.99029031 RETURN n.id AS i, s ORDER BY s DESC, i SKIP 0 LIMIT 10", yes},
		{"a comparison with more behind it", "MATCH (n:Article) WITH n, $N AS s WHERE s > 0.5 OR n.part IS NULL RETURN n.id AS i, s ORDER BY s DESC, i LIMIT 3", yes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statement := strings.ReplaceAll(tc.statement, "$N", "vector.similarity.cosine(n.embedding, [1.0, 3.0])")
			general, refusal := plain.exec.Execute(t.Context(), statement, parameters)
			require.False(t, plain.exec.LastHotPathTrace().CosineVectorIndexFastPath)
			result, err := indexed.exec.Execute(t.Context(), statement, parameters)
			if tc.want == "" {
				require.Error(t, refusal)
				require.EqualError(t, err, refusal.Error())
				return
			}
			require.NoError(t, refusal)
			require.NoError(t, err)
			require.Equal(t, general.Columns, result.Columns)
			require.Equal(t, demandRows(general), demandRows(result))
			require.Equal(t, tc.want == yes, indexed.exec.LastHotPathTrace().CosineVectorIndexFastPath)
		})
	}
	// A vector that is another in each row is no question to an index.
	_, err = indexed.exec.Execute(t.Context(), "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, rand()]) AS s ORDER BY s DESC LIMIT 3", nil)
	require.NoError(t, err)
	require.False(t, indexed.exec.LastHotPathTrace().CosineVectorIndexFastPath)
}

// A node without a vector makes no row where its score is left out anyway, and nothing else
// that is worked out for it can fail. The errors and the rows are those of a statement that
// does not take the best.
func TestCosineSearchMakesNoRowsWithoutAVector(t *testing.T) {
	const score = "vector.similarity.cosine(n.embedding, $q)"
	fixture := newDemandFixture(t)
	for _, statement := range []string{"DROP INDEX vectors", "MATCH (n:Article) WHERE n.id <> 'id04' REMOVE n.embedding"} {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		statement string
		skipped   bool
	}{
		{"WITH n, $N AS s WHERE s > 0.5 RETURN n.id AS i, s", true},
		{"WITH n, $N AS s WHERE s IS NOT NULL RETURN n.id AS i, s", true},
		{"WITH n, $N AS s WHERE s IS\n  NOT  NULL AND n.part IS\nNULL RETURN n.id AS i, s", true},
		{"WITH n, $i AS k, n.title AS t, $N AS s WHERE s >= 0.5 AND n.part IS NULL RETURN t, k, s", true},
		{"WHERE n.id <> 'x' AND n.group = '0' WITH n, $N AS s WHERE s > $least RETURN n.id AS i, s, 1 / size(n.id) AS r", true},
		{"WITH n, $N AS s RETURN n.id AS i, s", false},
		{"WITH n, $N AS s WHERE s > 0.5 AND (n.part = 1 OR n.title <> 'a = b') RETURN n.id AS i, s", true},
		{"WITH n, $N AS s WHERE s > 0.5 AND n.part / 1 > 0 RETURN n.id AS i, s", false},
		{"WITH n.title AS n, $N AS s WHERE s > 0.5 AND n.part = 1 RETURN n AS i, s", false}, // the property of a text
		{"WITH n, $N AS s WHERE s > 0.5 OR n.part = 1 RETURN n.id AS i, s", false},
		{"WITH n, size(n.title) AS l, $N AS s WHERE s > 0.5 RETURN n.id AS i, l, s", false},
		{"WHERE size(n.title) > 0 WITH n, $N AS s WHERE s > 0.5 RETURN n.id AS i, s", false},
		{"WITH n, 1 / (size(n.id) - 4) AS r, $N AS s WHERE s > 0.5 RETURN n.id AS i, s", false}, // fails for all
		{"WITH n, $N AS s WHERE s > 0.5 AND 1 / (size(n.id) - 4) > 0 RETURN n.id AS i, s", false},
		{"WITH n, vector.similarity.cosine(n.embedding, [1 / 0, 3]) AS s WHERE s IS NOT NULL RETURN n.id AS i, s", false},
		{"WITH n, vector.similarity.cosine(n.embedding, [1, null]) AS s WHERE s IS NOT NULL RETURN n.id AS i, s", false},
		// The names are those of other nodes in another clause.
		{"WITH n, $N AS s WHERE s > 0.5 RETURN s, COUNT { MATCH (n:Note) } AS notes", true},
		{"WITH n, $N AS s WHERE s > 0.5 WITH s ORDER BY s DESC LIMIT 1 MATCH (n:Note) RETURN s, n.id AS i", true},
	} {
		statement := "MATCH (n:Article) " + strings.ReplaceAll(tc.statement, "$N", score)
		parameters := map[string]any{"q": []any{1.0, 3.0}, "i": int64(1), "least": 0.5}
		general, refusal := fixture.exec.Execute(t.Context(), statement, parameters) // without LIMIT it is not of that form
		tail := " ORDER BY s DESC LIMIT 30"
		if strings.Contains(statement, "ORDER BY") {
			tail = " ORDER BY i LIMIT 30"
		}
		ctx := withParams(t.Context(), parameters)
		require.Equal(t, tc.skipped, fixture.exec.cosineNeeds(ctx, pipelineStatementFor(ctx, statement+tail).clauses) != "", statement)
		result, err := fixture.exec.Execute(t.Context(), statement+tail, parameters)
		if refusal != nil {
			require.EqualError(t, err, refusal.Error(), statement)
			continue
		}
		require.NoError(t, err, statement)
		require.ElementsMatch(t, demandRows(general), demandRows(result), statement)
		if strings.Contains(statement, " MATCH (n:Note) RETURN") {
			require.Len(t, result.Rows, 12)
		}
	}
	// Every way in which a MATCH makes its rows leaves them out.
	many := newDemandFixtureOf(t, 1200)
	for _, statement := range []string{"DROP INDEX vectors", "MATCH (n:Article) REMOVE n.embedding"} {
		_, err := many.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	for _, match := range []string{"MATCH (n:Article) ", "MATCH (n:Article {text: 'common'}) ", "MATCH (n:Article) WHERE n.id <> 'x' "} {
		allocations := func(item string) float64 {
			runs := 0
			return testing.AllocsPerRun(5, func() {
				runs++
				_, err := many.exec.Execute(t.Context(), match+"WITH n, "+item+" AS l, "+score+" AS s WHERE s > 0.5 RETURN n.id AS i, l, s ORDER BY s DESC LIMIT 3", map[string]any{"q": []any{1.0, 3.0 + float64(runs)}})
				require.NoError(t, err)
			})
		}
		skipped, made := allocations("n.title"), allocations("size(n.title)")
		require.Less(t, skipped, made-2*400, match)
	}
}

// A condition that the best hits do not meet leaves the search looking on: the release
// asked the index once and returned what was left of that.
func TestCosineSearchFindsEnoughBehindACondition(t *testing.T) {
	fixture := newDemandFixtureOf(t, 601)
	for _, statement := range []string{
		"CREATE VECTOR INDEX edges FOR ()-[e:NEXT]-() ON (e.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
		"MATCH (a)-[e:NEXT]->(b) SET e.vec = [1.0, toFloat(substring(e.id, 1))], e.far = toInteger(substring(e.id, 1)) > 590",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	wanted := map[string][][]any{
		"MATCH (a)-[e:NEXT]->(b) WHERE e.far RETURN e.id AS i, vector.similarity.cosine(e.vec, [1.0, 0.0]) AS s ORDER BY s DESC LIMIT 3":                                       {{"e591"}, {"e592"}, {"e593"}},
		"MATCH (a)-[e:NEXT]->(b) WITH e, vector.similarity.cosine(e.vec, [1.0, 0.0]) AS s WHERE e.far RETURN e.id AS i, s ORDER BY s DESC LIMIT 2":                             {{"e591"}, {"e592"}},
		"MATCH (n:Article) WHERE n.title > 'title 590' AND size(n.title) = 9 RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 0.0]) AS s ORDER BY s DESC LIMIT 2": {{"id592"}, {"id594"}},
		// One of those asked for is among the best hits; the others are above the threshold, too, and stand far behind.
		"MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, [1.0, 0.0]) AS s WHERE s > 0.5 AND (n.id = 'id04' OR n.title > 'title 590' AND size(n.title) = 9) RETURN n.id AS i, s ORDER BY s DESC LIMIT 3": {{"id04"}, {"id592"}, {"id594"}},
		"MATCH (a)-[e:NEXT]->(b) WITH e, vector.similarity.cosine(e.vec, [1.0, 0.0]) AS s WHERE s > 0.5 AND (e.far OR e.id = 'e03') RETURN e.id AS i, s ORDER BY s DESC LIMIT 3":                                        {{"e03"}, {"e591"}, {"e592"}},
	}
	for _, drop := range []string{"", "DROP INDEX vectors", "DROP INDEX edges"} {
		if drop != "" {
			_, err := fixture.exec.Execute(t.Context(), drop, nil)
			require.NoError(t, err)
		}
		for statement, want := range wanted {
			result, err := fixture.exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err, statement)
			found := [][]any{}
			for _, row := range result.Rows {
				found = append(found, row[:1])
			}
			assert.Equal(t, want, found, "%s: %s", drop, statement)
		}
	}
}

// Without a condition the index answers as long as everything that the MATCH finds has a
// vector, and beside it while few have none: those come ahead of all, as null does.
func TestCosineSearchWithoutAConditionCountsTheVectors(t *testing.T) {
	fixture := newDemandFixture(t)
	const statement = "MATCH (n:Article) RETURN n.title AS t, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s ORDER BY s DESC LIMIT 1"
	first := func(byIndex bool, want any) {
		t.Helper()
		result, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
		require.Equal(t, want, result.Rows[0][0])
		require.Equal(t, byIndex, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath)
	}
	run := func(statement string) {
		t.Helper()
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	first(true, "title 04")
	run("CREATE (:Article {title: 'without'})")
	first(true, "without")
	run("MATCH (n:Article {title: 'without'}) SET n.embedding = [1.0, 9.0]")
	first(true, "title 04")
	run("MATCH (n:Article {title: 'without'}) REMOVE n:Article SET n:Other") // neither side counts it
	first(true, "title 04")
	// The transaction has one less with a vector and one more without: as many as before.
	run("BEGIN")
	first(true, "title 04")
	run("MATCH (n:Article {title: 'title 22'}) DETACH DELETE n")
	run("CREATE (:Article {title: 'new'})")
	first(false, "new")
	run("ROLLBACK")
	first(true, "title 04")
	// A vector beside the properties is no score, so such a node counts as one without.
	_, err := fixture.store.CreateNode(t.Context(), &storage.Node{ID: "beside", Labels: []string{"Article"}, Properties: map[string]any{"title": "beside"}, ChunkEmbeddings: [][]float32{{1, 3}}})
	require.NoError(t, err)
	require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), "beside"))
	first(true, "beside")
}

// While the index has an older vector of a hit than the store, its score is not that of the
// function: the answer has the score and the place of the vector of now.
func TestCosineSearchNoticesAnOlderVectorInTheIndex(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, statement := range []string{
		"CREATE VECTOR INDEX edges FOR ()-[e:NEXT]-() ON (e.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
		"MATCH (a)-[e:NEXT]->(b) SET e.vec = [1.0, toFloat(substring(e.id, 1))]",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	for _, tc := range []struct{ source, vector, best, next string }{
		{"(n:Article)", "n.embedding", "title 04", "title 02"},
		{"()-[n:NEXT]->()", "n.vec", "edge 03", "edge 04"},
	} {
		ask := func(byIndex bool, limit int) [][]any {
			t.Helper()
			result, err := fixture.exec.Execute(t.Context(), fmt.Sprintf("MATCH %s WITH n, vector.similarity.cosine(%s, [1.0, 3.0]) AS s WHERE s IS NOT NULL RETURN n.title AS t, s ORDER BY s DESC LIMIT %d", tc.source, tc.vector, limit), nil)
			require.NoError(t, err)
			require.Equal(t, byIndex, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath, tc.source)
			return result.Rows
		}
		require.Equal(t, tc.best, ask(true, 1)[0][0])
		// The store alone gets the vector of now, which is the worst of all.
		if tc.vector == "n.embedding" {
			node, err := fixture.store.GetNode(t.Context(), "n04")
			require.NoError(t, err)
			node.Properties["embedding"] = []float32{-1, -3}
			require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
		} else {
			edge, err := fixture.store.GetEdge(t.Context(), "e03")
			require.NoError(t, err)
			edge.Properties["vec"] = []float32{-1, -3}
			require.NoError(t, fixture.store.UpdateEdge(t.Context(), storage.EdgeUpdateRequest{After: edge}))
		}
		require.Equal(t, tc.next, ask(false, 1)[0][0])
		all := ask(false, 30)
		require.Equal(t, tc.best, all[len(all)-1][0])
		require.InDelta(t, 0.0, all[len(all)-1][1], 1e-6)
	}
}

// Between equal scores the next key decides, over all that have the score: the index gives
// some of them, and not by that key.
func TestCosineSearchOrdersEqualScoresByTheNextKey(t *testing.T) {
	fixtures := map[bool]*demandFixture{true: cosineFixture(t, 2, true), false: cosineFixture(t, 2, false)}
	sizes := map[string]int{"Few": 12, "More": 30, "Many": 400} // fewer than the index is asked for, and more
	for indexed, fixture := range fixtures {
		for label, size := range sizes {
			statements := []string{
				fmt.Sprintf("UNWIND range(1, %d) AS i CREATE (:%s {name: 'name ' + toString(1000 - i), embedding: [1.0, 3.0]})-[:%s_EDGE {name: 'name ' + toString(1000 - i), vec: [1.0, 3.0]}]->(:End)", size, label, label),
				// Two that are less alike, with names ahead of all others.
				fmt.Sprintf("UNWIND [1, 2] AS i CREATE (:%s {name: 'a ' + toString(i), embedding: [3.0, 1.0]})-[:%s_EDGE {name: 'a ' + toString(i), vec: [3.0, 1.0]}]->(:End)", label, label),
			}
			if indexed {
				statements = append([]string{
					fmt.Sprintf("CREATE VECTOR INDEX nodes%s FOR (n:%s) ON (n.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}", label, label),
					fmt.Sprintf("CREATE VECTOR INDEX edges%s FOR ()-[n:%s_EDGE]-() ON (n.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}", label, label),
				}, statements...)
			}
			for _, statement := range statements {
				_, err := fixture.exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
			}
		}
	}
	for label, size := range sizes {
		for _, source := range [][2]string{{"(n:" + label + ")", "n.embedding"}, {"()-[n:" + label + "_EDGE]->()", "n.vec"}} {
			score := "vector.similarity.cosine(" + source[1] + ", [1.0, 3.0])"
			for _, clauses := range []string{
				"MATCH " + source[0] + " WITH n, " + score + " AS s RETURN n.name AS name, s ORDER BY s DESC, n.name",
				"MATCH " + source[0] + " WHERE " + source[1] + " IS NOT NULL WITH n, " + score + " AS s RETURN n.name AS name, s ORDER BY s DESC, name",
				"MATCH " + source[0] + " WITH n, " + score + " AS s WHERE s > 0.9 RETURN n.name AS name, s ORDER BY s DESC, n.name",
				"MATCH " + source[0] + " RETURN n.name AS name, " + score + " AS s ORDER BY s DESC, n.name",
			} {
				for skip, window := range []string{" LIMIT 5", " SKIP 1 LIMIT 5", " SKIP 2 LIMIT 5", " SKIP 3 LIMIT 5"} {
					statement, want := clauses+window, []any{}
					for index := range 5 {
						want = append(want, fmt.Sprint("name ", 1000-size+skip+index))
					}
					for _, fixture := range fixtures {
						result, err := fixture.exec.Execute(t.Context(), statement, nil)
						require.NoError(t, err, statement)
						names := []any{}
						for _, row := range result.Rows {
							names = append(names, row[0])
						}
						require.Equal(t, want, names, statement)
					}
					// The index is asked for ten more than needed, and knows that Few has no more. Of
					// the others it gives only some of those that are equal.
					require.Equal(t, label == "Few", fixtures[true].exec.LastHotPathTrace().CosineVectorIndexFastPath, statement)
					require.False(t, fixtures[false].exec.LastHotPathTrace().CosineVectorIndexFastPath, statement)
				}
			}
		}
	}
}

// A transaction sees what it has written, in every form of a search by similarity. The
// index learns of it only when the transaction is committed, so it is not asked before.
func TestCosineSearchSeesWhatTheTransactionHasWritten(t *testing.T) {
	const node, edge = "vector.similarity.cosine(n.embedding, [1.0, 3.0])", "vector.similarity.cosine(e.vec, [1.0, 3.0])"
	forms := map[string]string{ // the title that is best after the writes
		"MATCH (n:Article) RETURN n.title AS t, " + node + " AS s ORDER BY s DESC LIMIT 1":                                                   "new",
		"MATCH (n:Article) WHERE n.embedding IS NOT NULL RETURN n.title AS t, " + node + " AS s ORDER BY s DESC LIMIT 1":                     "new",
		"MATCH (n:Article) WHERE n.embedding IS NOT NULL AND n.part = 7 RETURN n.title AS t, " + node + " AS s ORDER BY s DESC LIMIT 1":      "new",
		"MATCH (n:Article) WITH n, " + node + " AS s WHERE s IS NOT NULL RETURN n.title AS t, s ORDER BY s DESC LIMIT 1":                     "new",
		"MATCH (n:Article) WITH n, " + node + " AS s WHERE s > 0.1 RETURN n.title AS t, s ORDER BY s DESC LIMIT 1":                           "new",
		"MATCH (n:Article) WITH n, " + node + " AS s ORDER BY s DESC LIMIT 1 RETURN n.title AS t":                                            "new",
		"MATCH ()-[e:NEXT]->() RETURN e.title AS t, " + edge + " AS s ORDER BY s DESC LIMIT 1":                                               "new edge",
		"MATCH ()-[e:NEXT]->() WHERE e.vec IS NOT NULL RETURN e.title AS t, " + edge + " AS s ORDER BY s DESC LIMIT 1":                       "new edge",
		"MATCH (a)-[e:NEXT]->(b) WITH e, " + edge + " AS s WHERE s > 0.1 RETURN e.title AS t, s ORDER BY s DESC LIMIT 1":                     "new edge",
		"MATCH (a)-[e:NEXT]->(b) WITH e, a, " + edge + " AS s WHERE s IS NOT NULL RETURN e.title AS t, a.title AS a ORDER BY s DESC LIMIT 1": "new edge",
	}
	fixture := newDemandFixture(t)
	run := func(statement string) *ExecuteResult {
		t.Helper()
		result, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		return result
	}
	run("CREATE VECTOR INDEX edges FOR ()-[e:NEXT]-() ON (e.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}")
	run("MATCH (a)-[e:NEXT]->(b) SET e.vec = [1.0, toFloat(substring(e.id, 1)) + 1]")
	before := map[string][]string{}
	for form := range forms {
		before[form] = demandRows(run(form))
		require.Equal(t, !strings.Contains(form, "n.part = 7"), fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath, form)
	}
	run("BEGIN")
	run("CREATE (:Article {title: 'new', part: 7, embedding: [1.0, 3.0]})")
	run("MATCH (a:Article {title: 'title 00'}), (b:Note {title: 'title 23'}) CREATE (a)-[:NEXT {title: 'new edge', vec: [1.0, 3.0]}]->(b)")
	run("MATCH ()-[e:NEXT {title: 'edge 02'}]->() SET e.vec = [1.0, 0.0]") // was the best
	reader := cosineRights(t, "all")
	for form, want := range forms {
		result := run(form)
		require.Equal(t, want, result.Rows[0][0], form)
		require.False(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath, form)
		// Also for a user with rights of their own, who reads through a view of the transaction.
		result, err := fixture.exec.Execute(auth.WithFineGrainedRequest(t.Context(), reader), form, nil)
		require.NoError(t, err, form)
		require.Equal(t, want, result.Rows[0][0], form)
		require.False(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath, form)
	}
	run("ROLLBACK")
	for form := range forms {
		require.Equal(t, before[form], demandRows(run(form)), form)
	}
}
