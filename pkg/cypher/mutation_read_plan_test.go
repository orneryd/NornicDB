package cypher

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The commit compares what a statement's text names, so the reading of the
// text decides both ways: a read it misses lets an old value through, a read
// it adds refuses a correct write.
func TestMutationReadPlanNamesWhatAStatementReads(t *testing.T) {
	ensureBuiltInProceduresRegistered()
	names := func(properties ...string) *storage.MutationReadNames {
		return &storage.MutationReadNames{Properties: properties}
	}
	whole, presence := (*storage.MutationReadNames)(nil), &storage.MutationReadNames{}
	for _, tc := range []struct {
		name, query, variable string
		want                  *storage.MutationReadNames
	}{
		{"pattern map", "MATCH (n {id: 1, x: 0}) CREATE (:C)", "n", names("id", "x")},
		{"pattern label", "MATCH (n:Free) CREATE (:C)", "n", &storage.MutationReadNames{Labels: []string{"Free"}}},
		{"label test", "MATCH (n) WHERE n:Free CREATE (:C)", "n", &storage.MutationReadNames{Labels: []string{"Free"}}},
		{"label set", "MATCH (n) WHERE 'Free' IN labels(n) CREATE (:C)", "n", &storage.MutationReadNames{AllLabels: true}},
		{"text key", "MATCH (n) WHERE n['x'] = 0 CREATE (:C)", "n", names("x")},
		{"computed key", "MATCH (n) WHERE n[$key] = 0 CREATE (:C)", "n", whole},
		{"computed place in a path", "UNWIND $places AS i MATCH q = (n)-->(m) CREATE (:C {copy: nodes(q)[i].x})", "n", names("x")},
		{"properties", "MATCH (n) WITH properties(n) AS p WHERE p.x = 0 CREATE (:C)", "n", whole},
		{"property of the properties of another node", "MATCH (n {id: 1}), (m) WHERE properties(m).x = 0 CREATE (:C)", "n", names("id")},
		{"property of a parameter", "MATCH (n {id: 1}) WHERE $row.x = 0 CREATE (:C)", "n", names("id")},
		{"property of a chosen node", "MATCH (n), (m) WHERE (CASE WHEN m.y = 0 THEN n ELSE m END).x = 0 CREATE (:C)", "n", names("x")},
		{"property of a node of a list", "MATCH (n) WITH collect(n) AS ns WHERE (ns + [])[0].x = 0 CREATE (:C)", "n", names("x")},
		{"keys", "MATCH (n) WHERE 'x' IN keys(n) CREATE (:C)", "n", whole},
		{"map projection", "MATCH (n) WITH n {.x, y: n.z} AS p WHERE p.w = 0 CREATE (:C)", "n", names("x", "z")},
		{"whole map projection", "MATCH (n) WITH n {.*} AS p WHERE p.x = 0 CREATE (:C)", "n", whole},
		{"another node", "MATCH (n), (m) CREATE (c:C) SET c = m", "n", presence},
		{"replaced by a node", "MATCH (n), (m) CREATE (c:C) SET c = m", "m", whole},
		{"alias", "MATCH (n) WITH n AS m WHERE m.x = 0 CREATE (:C)", "n", names("x")},
		{"alias of another node", "MATCH (n {id: 1}), (m) WITH n, m AS k CREATE (c:C) SET c = k", "n", names("id")},
		{"whole map of a name that a pattern and an UNWIND give", "MATCH (n {id: 1}), (m) WITH n, collect(m) AS ms UNWIND ms AS m WITH n, m {.*} AS p CREATE (:C {copy: p.x})", "n", names("id")},
		{"whole map of such a node", "MATCH (n {id: 1}), (m) WITH n, collect(m) AS ms UNWIND ms AS m WITH n, m {.*} AS p CREATE (:C {copy: p.x})", "m", whole},
		{"whole map of a node that a function found", "MATCH (n {id: 1})-[r]->() WITH n, startNode(r) AS s WITH n, s {.*} AS p CREATE (:C {copy: p.x})", "n", whole},
		{"whole map of a node of a path", "MATCH q = (n {id: 1})-->() WITH n, nodes(q) AS ns UNWIND ns AS s WITH n, s {.*} AS p CREATE (:C {copy: p.x})", "n", whole},
		{"whole map of one of two nodes", "MATCH (n {id: 1}), (m) WITH n, CASE WHEN m.x = 0 THEN n ELSE m END AS s WITH n, s {.*} AS p CREATE (:C {copy: p.x})", "n", whole},
		{"whole map of a node that a CALL returned", "MATCH (n {id: 1}) CALL { MATCH (m) RETURN m AS s } WITH n, s {.*} AS p CREATE (:C {copy: p.x})", "n", names("id")},
		{"whole map that functions made of values, beside another node", "MATCH (n {id: 1}), (m) WITH n, apoc.map.fromPairs(collect([m.id, m {.*, k: m.x}])) AS made WITH n, apoc.coll.toSet([made.a, made.b]) AS both CREATE (c:C) SET c = both[0]", "n", names("id")},
		{"whole map that a reduce made of values, beside another node", "MATCH (n {id: 1}), (m) WITH n, collect(m) AS ms WITH n, reduce(s = [], z IN ms | s + [z {.*}]) AS maps CREATE (c:C) SET c = maps[0]", "n", names("id")},
		{"node that a reduce hands on", "MATCH (n {id: 1}), (m) WITH reduce(s = n, z IN [m] | CASE WHEN z.x = 0 THEN s ELSE z END) AS chosen CREATE (c:C) SET c = chosen", "n", whole},
		{"node that a function hands on", "MATCH (n {id: 1}) WITH apoc.map.fromPairs([['n', n]]) AS made CREATE (c:C) SET c = made.n", "n", whole},
		{"node that only a condition of a CASE has", "MATCH (n {id: 1}), (m) WITH CASE WHEN n IS NULL THEN m ELSE null END AS chosen CREATE (c:C) SET c = chosen", "n", names("id")},
		{"node that only a condition of a list has", "MATCH (n {id: 1}), (m) WITH [z IN [m] WHERE z.x = n.id] AS found CREATE (c:C) SET c = found[0]", "n", names("id")},
		{"node of a filtered list", "MATCH (n {id: 1}) WITH [z IN [n] WHERE z.x = 1] AS found CREATE (c:C) SET c = found[0]", "n", whole},
		{"node of a list that was made of another", "MATCH (n {id: 1}) WITH [z IN [1, 2] | n] AS made CREATE (c:C) SET c = made[0]", "n", whole},
		{"list element", "MATCH (n) WITH collect(n) AS ns WHERE ns[0].x = 0 CREATE (:C)", "n", names("x")},
		{"unwound element", "MATCH (n) WITH collect(n) AS ns UNWIND ns AS m WITH m WHERE m.x = 0 CREATE (:C)", "n", names("x")},
		{"path node", "MATCH p = (n)-[r]->() WITH nodes(p)[0].x AS v WHERE v = 0 CREATE (:C)", "n", names("x")},
		{"comprehension", "MATCH (n) WITH [z IN [n] WHERE z.y > 1 | z.x] AS xs WHERE xs[0] = 0 CREATE (:C)", "n", names("x", "y")},
		{"reduce", "MATCH (n) WITH reduce(s = 0, z IN [n] | s + z.x) AS v WHERE v = 0 CREATE (:C)", "n", names("x")},
		{"chosen node", "MATCH (n), (m) WITH CASE WHEN m.flag THEN n ELSE m END AS c WHERE c.x = 0 CREATE (:C)", "n", names("x")},
		{"unwind list", "MATCH (n) UNWIND CASE WHEN n.x = 0 THEN [1] ELSE [] END AS i CREATE (:C)", "n", names("x")},
		{"subquery", "MATCH (n) WHERE EXISTS { MATCH (n)-[:R]->(k) WHERE k.y = 1 AND n.x = 0 } CREATE (:C)", "n", names("x")},
		{"subquery node", "MATCH (n) WHERE EXISTS { MATCH (n)-[:R]->(k) WHERE k.y = 1 AND n.x = 0 } CREATE (:C)", "k", names("y")},
		{"call body", "MATCH (n) CALL (n) { WITH n WHERE n.x = 0 RETURN 1 AS ok } CREATE (:C)", "n", names("x")},
		{"ordering", "MATCH (n) WITH n ORDER BY n.x LIMIT 1 CREATE (:C)", "n", names("x")},
		{"unknown function", "MATCH (n) WITH apoc.convert.toMap(n) AS p WHERE p.x = 0 CREATE (:C)", "n", whole},
		{"number of a list element", "MATCH (n) WITH collect(n) AS ns WITH sum(ns[0].x) AS v WHERE v = 0 CREATE (:C)", "n", names("x")},
		{"count of a null test", "MATCH (n) WITH sum(CASE WHEN n IS NULL THEN 1 ELSE 0 END) AS v, n IS NULL AS missing WHERE v = 0 CREATE (:C)", "n", presence},
		{"presence", "MATCH (n) WITH count(n) AS c WHERE c > 0 CREATE (:C)", "n", presence},
		{"another variable's read", "MATCH (n {id: 1}), (m) WHERE m.x = 0 CREATE (:C)", "n", names("id")},
		{"anonymous node's read", "MATCH (n {id: 1}), (:M {x: 0}) CREATE (:C)", "n", names("id")},
		{"after the write", "MATCH (n {id: 1}) CREATE (:C) WITH n RETURN n.x", "n", names("id")},
		{"name bound twice", "MATCH (n {id: 1}) WITH 1 AS one MATCH (n) WHERE n.x = 0 CREATE (:C)", "n", names("id", "x")},
		{"name given to a value and to a node", "MATCH (n) WITH n.id AS m MATCH (k) WITH k AS n MATCH (l) WHERE l.y = 0 CREATE (:C)", "n", names()},
		{"value the write uses", "MATCH (n) WITH n.x AS v CREATE (:C {v: v})", "n", names("x")},
		{"row of a parameter", "UNWIND $rows AS row MATCH (n {id: row.key}) CREATE (:C {v: row.x})", "n", names("id")},
		{"row of a parameter, text key", "UNWIND $rows AS row MATCH (n {id: row['key']}) CREATE (:C {v: row['x']})", "n", names("id")},
		{"row given another name", "UNWIND $rows AS row WITH row AS r MATCH (n {id: r.key}) CREATE (:C {v: r.x})", "n", names("id")},
		{"row bound outside the text", "MATCH (n {id: row.key}) CREATE (c:C) SET c = row", "n", names("id")},
		{"map with a node", "MATCH (n) WITH {node: n, y: 1} AS p WHERE p.node.x = 0 CREATE (:C)", "n", names("node", "x")},
		{"map without a node", "MATCH (n {id: 1}) WITH n, {y: 1} AS p WHERE p.y = 1 CREATE (:C)", "n", names("id")},
		{"row a function made", "MATCH (n) WITH n, apoc.map.fromLists($k, $v) AS p WHERE p.x = 1 CREATE (:C)", "n", names()},
		{"node beside a parameter in a function", "MATCH (n), (m) CREATE (c:C) SET c = apoc.map.merge(properties(m), $rows)", "n", presence},
		{"vector written by a procedure", "MATCH (n {id: 1}) CALL db.create.setNodeVectorProperty(n, 'v', $v) CREATE (:C)", "n", names("id")},
		{"text of a procedure beside an alias", "MATCH (n) WITH n AS m CALL db.labels() YIELD label CREATE (:C {v: m.x, l: label})", "n", names("x")},
		{"text of a procedure beside a list", "MATCH (n) WITH collect(n) AS ns CALL db.labels() YIELD label AS l CREATE (:C {v: ns[0].x, l: l})", "n", names("x")},
		{"list of texts of a procedure beside an alias", "MATCH (n) WITH n AS m CALL db.indexes() YIELD labelsOrTypes CREATE (:C {v: m.x, l: labelsOrTypes})", "n", names("x")},
		{"node of a procedure", "CALL db.index.fulltext.queryNodes('i', 'q') YIELD node, score CREATE (:C {v: node.x, s: score})", "node", names("x")},
		{"node of a procedure beside an alias", "MATCH (n) WITH n AS m CALL db.index.fulltext.queryNodes('i', 'q') YIELD node CREATE (:C {v: m.x})", "n", names("x")},
		{"map of a procedure beside an alias", "MATCH (n) WITH n AS m CALL apoc.cypher.run($q, {}) YIELD value CREATE (:C {v: value.n.x, w: m.y})", "n", names("y")},
		{"text of a procedure in a function, beside an alias", "MATCH (n) WITH n AS m CALL db.labels() YIELD label CREATE (:C {v: m.x, l: apoc.text.reverse(label)})", "m", names("x")},
		{"what an unknown procedure returned in a function, beside an alias", "MATCH (n) WITH n AS m CALL custom.any() YIELD label CREATE (:C {v: m.x, l: apoc.text.reverse(label)})", "m", names("x")},
		{"value a subquery hands to a procedure", "CALL apoc.cypher.doIt($q, {v: head(COLLECT { MATCH (n) WHERE n.y = 0 RETURN n.x })}) YIELD value CREATE (:C)", "", names("x", "y")},
		{"value of a subquery with one in it, for a procedure", "CALL apoc.cypher.doIt($q, {v: head(COLLECT { MATCH (n) WHERE EXISTS { MATCH (n)-->(k) RETURN k } RETURN n.x })}) YIELD value CREATE (:C)", "", names("x")},
		{"entry of a map a subquery hands to a procedure", "CALL apoc.cypher.doIt($q, {v: head(COLLECT { MATCH (n) WITH {x: n} AS e RETURN e.x })}) YIELD value CREATE (:C)", "", whole},
		{"node a subquery hands to a procedure", "CALL apoc.cypher.doIt($q, {v: COLLECT { MATCH (n) RETURN n }}) YIELD value CREATE (:C)", "", whole},
		{"value a pattern hands to a procedure", "MATCH (m) CALL apoc.cypher.doIt($q, {v: [(m)-->(n) | n.x]}) YIELD value CREATE (:C)", "n", names("x")},
		{"property of a path's node in a map for a procedure", "MATCH p = (n)-->(m) CALL apoc.cypher.doIt($q, {v: nodes(p)[0].x}) YIELD value CREATE (:C)", "n", names("x")},
		{"property of a list's node in a map for a procedure", "MATCH (n) WITH collect(n) AS ns CALL apoc.cypher.doIt($q, {v: ns[0].x}) YIELD value CREATE (:C)", "n", names("x")},
		{"property of a map's node in a map for a procedure", "MATCH (n) WITH {n: n} AS e CALL apoc.cypher.doIt($q, {v: e.n.x}) YIELD value CREATE (:C)", "n", names("n", "x")},
		{"node of a map in a map for a procedure", "MATCH (n) WITH {n: n} AS e CALL apoc.cypher.doIt($q, {v: e.n}) YIELD value CREATE (:C)", "n", whole},
		{"node of a list of maps in a map for a procedure", "MATCH (n) WITH collect({x: n}) AS es CALL apoc.cypher.doIt($q, {v: es[0].x}) YIELD value CREATE (:C)", "n", whole},
		{"node of a function's map in a map for a procedure", "MATCH (n) WITH apoc.map.fromLists(['x'], [n]) AS e CALL apoc.cypher.doIt($q, {v: e.x}) YIELD value CREATE (:C)", "n", whole},
		{"values of a map that is written out", "MATCH p = (n)-->(m) CREATE (c:C) SET c += {v: nodes(p)[0].x}", "n", names("x")},
		{"value set by a key", "MATCH p = (n)-->(m) CREATE (c:C) SET c['v'] = nodes(p)[0].x", "n", names("x")},
		{"type of a relationship", "MATCH (n)-[r:$any($types)]->() CREATE (:C)", "n", presence},
		{"trim", "MATCH (n) CREATE (:C {v: trim(BOTH ' ' FROM n.x)})", "n", names("x")},
		{"value nothing uses", "MATCH (n) WITH n, n.x AS v CREATE (:C)", "n", names()},
		{"value a later clause uses", "MATCH (n) WITH n, n.x AS v CREATE (:C {copy: v})", "n", names("x")},
		{"value nothing uses, counted", "MATCH (n) WITH n.x AS v, count(*) AS c CREATE (:C {copy: c})", "n", names("x")},
		{"value nothing uses, DISTINCT", "MATCH (n) WITH DISTINCT n.x AS v CREATE (:C)", "n", names("x")},
		{"value handed on with *", "MATCH (n) WITH n, n.x AS v WITH * CREATE (:C)", "n", names("x")},
		{"value a write reads", "MATCH (n) SET n.x = n.y + 1", "n", names("y")},
		{"only a relationship", "MATCH (n)-[r:R]->(m) CREATE (n)-[:S]->(m)", "n", presence},
		{"written property", "MATCH (n) SET n.x = 1, n:Free", "n", presence},
		{"created map", "MATCH (n) CREATE (:C {x: 1})", "n", presence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), tc.query)
			require.True(t, ok)
			key := mutationScopeKey{name: tc.variable}
			if tc.variable == "" {
				key.to = mutationStatementEnd
			}
			got := mutationReadPlanFor(clauses[0].syntax).scope(key, nil).Names
			if tc.want.Empty() {
				require.True(t, got.Empty())
				return
			}
			require.Equal(t, tc.want == nil, got == nil)
			if got != nil {
				require.ElementsMatch(t, tc.want.Properties, got.Properties)
				require.ElementsMatch(t, tc.want.Labels, got.Labels)
				require.Equal(t, tc.want.AllLabels, got.AllLabels)
			}
		})
	}
}

// Two readers of a text say which properties of a node a statement needs: the demand of
// a scan (pipelineScanDemand), which decodes no others, and the plan, which the commit
// compares. For every MATCH of the statements that the tests of old values run, up to
// the first clause that writes, the plan names all that the scan would decode. The plan
// can name more: it knows what later clauses do, too.
func TestTheReadPlanNamesAllThatAScanDecodes(t *testing.T) {
	ensureBuiltInProceduresRegistered()
	statements := make(map[string]struct{})
	for _, form := range oldValueForms {
		statements[form.write] = struct{}{}
	}
	for slice := range oldValueRouteShare {
		for _, route := range oldValueRoutes(slice) {
			statements[route.write] = struct{}{}
		}
	}
	for _, form := range slices.Concat(oneEntityForms, oneNodeForms) {
		statements[strings.NewReplacer("%[1]s", "MATCH (n:N {id: 'n'}) MATCH (k:N {id: 'n'})", "%[2]s", "MATCH (j:N {id: 'n'})").Replace(form.write)] = struct{}{}
	}
	matches, compared := 0, 0
	for statement := range statements {
		whole, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), statement)
		if !ok || !whole[0].syntax.Valid() {
			continue
		}
		plan := mutationReadPlanFor(whole[0].syntax)
		texts := [][]pipelineClause{whole}
		whole[0].syntax.Statement().Root().Walk(func(node cypherantlr.SyntaxNode) func() {
			switch node.Rule() {
			case cypherantlr.CypherParserRULE_callSubquery, cypherantlr.CypherParserRULE_subqueryExist,
				cypherantlr.CypherParserRULE_countSubquery, cypherantlr.CypherParserRULE_collectSubquery:
				text := node.Text()
				if inner, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), strings.TrimSpace(text[strings.IndexByte(text, '{')+1:strings.LastIndexByte(text, '}')])); ok {
					texts = append(texts, inner)
				}
			}
			return nil
		})
		for _, clauses := range texts {
			for index, clause := range clauses {
				if clause.kind != pipelineClauseMatch && clause.kind != pipelineClauseOptionalMatch || !clause.syntax.Valid() {
					continue
				}
				reading := clauses[index+1:]
				for at, later := range reading {
					if !slices.Contains([]pipelineClauseKind{pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseUnwind, pipelineClauseWith, pipelineClauseReturn}, later.kind) {
						reading = reading[:at]
						break
					}
				}
				var where string
				var nodes []cypherantlr.SyntaxNode
				var elements func(node cypherantlr.SyntaxNode)
				elements = func(node cypherantlr.SyntaxNode) {
					switch node.Rule() {
					case cypherantlr.CypherParserRULE_where:
						where = node.ChildRule(cypherantlr.CypherParserRULE_expression).Text()
						return
					case cypherantlr.CypherParserRULE_nodePattern:
						nodes = append(nodes, node)
						return
					}
					for child := range node.ChildCount() {
						elements(node.Child(child))
					}
				}
				elements(clause.syntax)
				for _, element := range nodes {
					matches++
					pattern, err := readNodePattern(t.Context(), element.Text(), patternPropertyKeys)
					require.NoError(t, err, statement)
					if pattern.variable == "" {
						continue
					}
					decoded, _, _ := pipelineScanDemand(t.Context(), pattern.variable, where, pattern.properties, reading)
					named, _ := plan.collect(func(read mutationRead) bool {
						return read.isOf(func(name string) bool { return name == pattern.variable })
					})
					compared += len(decoded)
					if named != nil {
						assert.Subset(t, named.Properties, decoded, "%s: the scan of %s in %s", statement, pattern.variable, clause.text)
					}
				}
			}
		}
	}
	t.Logf("%d statements, %d nodes of a MATCH, %d properties decoded", len(statements), matches, compared)
	require.Greater(t, compared, len(oldValueForms))
}

// The plan of a text outlives the statements that run it. It keeps nothing of them, and
// within one of them the scopes of the text are the same for every row.
func TestPlanOfANestedTextKeepsNoStatementThatRanIt(t *testing.T) {
	_, setup := newMergeRaceStore(t)
	const inner = "MATCH (n:N) SET n.x = $x RETURN n.x AS x"
	clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), inner)
	require.True(t, ok)
	plan := mutationReadPlanFor(clauses[0].syntax)
	kept := func() (count int) {
		plan.scopes.Range(func(key, _ any) bool {
			require.Nil(t, key.(mutationScopeKey).outer)
			count++
			return true
		})
		return count
	}
	_, err := setup.Execute(t.Context(), "CREATE (:N {x: 0})", nil)
	require.NoError(t, err)
	before := kept()
	for index := range 64 {
		_, err := setup.Execute(t.Context(), fmt.Sprintf("UNWIND [1, 2] AS i CALL apoc.cypher.doIt('%s', {x: %d}) YIELD value RETURN value", inner, index), nil)
		require.NoError(t, err)
	}
	require.Equal(t, before, kept())
	ctx := withPipelineMutationSources(t.Context())
	outer := &storage.MutationReadScope{}
	scope := func() *storage.MutationReadScope {
		return storage.MutationReadScopeOf(withStatementReadScope(storage.WithMutationReadScope(ctx, outer), plan))
	}
	require.Same(t, scope(), scope())
}
