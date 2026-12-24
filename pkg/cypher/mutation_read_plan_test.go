package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The commit compares what a statement's text names, so the reading of the
// text decides both ways: a read it misses lets an old value through, a read
// it adds refuses a correct write.
func TestMutationReadPlanNamesWhatAStatementReads(t *testing.T) {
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
		{"properties", "MATCH (n) WITH properties(n) AS p WHERE p.x = 0 CREATE (:C)", "n", whole},
		{"keys", "MATCH (n) WHERE 'x' IN keys(n) CREATE (:C)", "n", whole},
		{"map projection", "MATCH (n) WITH n {.x, y: n.z} AS p WHERE p.w = 0 CREATE (:C)", "n", names("w", "x", "z")},
		{"whole map projection", "MATCH (n) WITH n {.*} AS p WHERE p.x = 0 CREATE (:C)", "n", whole},
		{"another node", "MATCH (n), (m) CREATE (c:C) SET c = m", "n", presence},
		{"replaced by a node", "MATCH (n), (m) CREATE (c:C) SET c = m", "m", whole},
		{"alias", "MATCH (n) WITH n AS m WHERE m.x = 0 CREATE (:C)", "n", names("x")},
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
		{"name given to a value and to a node", "MATCH (n) WITH n.id AS m MATCH (k) WITH k AS n MATCH (l) WHERE l.y = 0 CREATE (:C)", "n", names("id", "y")},
		{"value the write uses", "MATCH (n) WITH n.x AS v CREATE (:C {v: v})", "n", names("x")},
		{"row of a parameter", "UNWIND $rows AS row MATCH (n {id: row.key}) CREATE (:C {v: row.x})", "n", names("id")},
		{"row of a parameter, text key", "UNWIND $rows AS row MATCH (n {id: row['key']}) CREATE (:C {v: row['x']})", "n", names("id")},
		{"row given another name", "UNWIND $rows AS row WITH row AS r MATCH (n {id: r.key}) CREATE (:C {v: r.x})", "n", names("id")},
		{"row bound outside the text", "MATCH (n {id: row.key}) CREATE (c:C) SET c = row", "n", names("id")},
		{"map with a node", "MATCH (n) WITH {node: n, y: 1} AS p WHERE p.node.x = 0 CREATE (:C)", "n", names("node", "x")},
		{"map without a node", "MATCH (n {id: 1}) WITH n, {y: 1} AS p WHERE p.y = 1 CREATE (:C)", "n", names("id")},
		{"row a function made", "MATCH (n) WITH n, apoc.map.fromLists($k, $v) AS p WHERE p.x = 1 CREATE (:C)", "n", names("x")},
		{"node beside a parameter in a function", "MATCH (n), (m) CREATE (c:C) SET c = apoc.map.merge(properties(m), $rows)", "n", presence},
		{"vector written by a procedure", "MATCH (n {id: 1}) CALL db.create.setNodeVectorProperty(n, 'v', $v) CREATE (:C)", "n", names("id")},
		{"values of a map that is written out", "MATCH p = (n)-->(m) CREATE (c:C) SET c += {v: nodes(p)[0].x}", "n", names("x")},
		{"value set by a key", "MATCH p = (n)-->(m) CREATE (c:C) SET c['v'] = nodes(p)[0].x", "n", names("x")},
		{"type of a relationship", "MATCH (n)-[r:$any($types)]->() CREATE (:C)", "n", presence},
		{"trim", "MATCH (n) CREATE (:C {v: trim(BOTH ' ' FROM n.x)})", "n", names("x")},
		{"value nothing uses", "MATCH (n) WITH n, n.x AS v CREATE (:C)", "n", names("x")},
		{"value a write reads", "MATCH (n) SET n.x = n.y + 1", "n", names("y")},
		{"only a relationship", "MATCH (n)-[r:R]->(m) CREATE (n)-[:S]->(m)", "n", presence},
		{"written property", "MATCH (n) SET n.x = 1, n:Free", "n", presence},
		{"created map", "MATCH (n) CREATE (:C {x: 1})", "n", presence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), tc.query)
			require.True(t, ok)
			end := mutationStatementEnd
			for _, clause := range clauses {
				if clause.kind == pipelineClauseCreate || clause.kind == pipelineClauseSet {
					_, end = clause.syntax.Span()
				}
			}
			got := mutationReadPlanFor(clauses[0].syntax).named(end, tc.variable)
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
