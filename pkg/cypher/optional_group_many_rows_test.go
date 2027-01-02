package cypher

import (
	"fmt"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// From 32 rows on, an OPTIONAL MATCH in front of a grouping RETURN is tried by a way of its
// own (pipelineOptionalGroupSource). What it does not serve, the ordinary way answers, as if
// it had not been tried: the same rows at once and in pieces of 20 are the same answer.
func TestAnOptionalMatchAnswersManyRowsLikeFew(t *testing.T) {
	const nodes = "MATCH (s:A) WHERE s.id >= $from AND s.id <= $to WITH s, s.ref AS ref "
	forms := map[string]string{
		"a start by a value of the row":        "UNWIND range($from, $to) AS id OPTIONAL MATCH (s:A {id: id})-[m:R]->(t:B) RETURN id, count(m) AS n ORDER BY id",
		"an end by a value of the row":         nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B {id: ref}) RETURN s.id AS id, count(m) AS n, sum(t.id) AS ends ORDER BY id",
		"an end by a property of the start":    nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B {id: s.ref}) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"an end by a calculated value":         nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B {id: ref + 1}) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"a relationship by a value of the row": nodes + "OPTIONAL MATCH (s)-[m:R {w: ref}]->(t:B) RETURN s.id AS id, count(m) AS n, sum(m.w) AS w ORDER BY id",
		"a bound start by a value of the row":  nodes + "OPTIONAL MATCH (s:A {id: ref})-[m:R]->(t:B) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"the other way round":                  nodes + "OPTIONAL MATCH (t:B {id: ref})<-[m:R]-(s) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"both directions":                      nodes + "OPTIONAL MATCH (t:B {id: ref})-[m:R]-(s) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"both ends by a value":                 nodes + "OPTIONAL MATCH (s:A {ref: ref})-[m:R {w: ref}]->(t:B {id: ref}) RETURN s.id AS id, count(DISTINCT t) AS n ORDER BY id",
		"an end by a constant":                 nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B {id: 7}) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"an end by a parameter":                nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B {id: $seven}) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"a condition beside the pattern":       nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B) WHERE t.id = ref RETURN s.id AS id, count(m) AS n ORDER BY id",
		"a condition in the brackets":          nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B WHERE t.id = ref) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"a condition in the relationship":      nodes + "OPTIONAL MATCH (s)-[m:R WHERE m.w = ref]->(t:B) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"a named path":                         nodes + "OPTIONAL MATCH p = (s)-[m:R]->(t:B) RETURN s.id AS id, count(p) AS n, sum(length(p)) AS hops ORDER BY id",
		"a named path and a value of the row":  nodes + "OPTIONAL MATCH p = (s)-[m:R]->(t:B {id: ref}) RETURN s.id AS id, count(p) AS n ORDER BY id",
		"a named path, no other name":          nodes + "OPTIONAL MATCH p = (s)-->(:B) RETURN s.id AS id, count(p) AS n ORDER BY id",
		"a shortest path":                      nodes + "MATCH (b:B {id: ref + 1}) OPTIONAL MATCH p = shortestPath((s)-[:R*1..2]->(b)) RETURN s.id AS id, count(p) AS n ORDER BY id",
		"a label that the start has":           nodes + "OPTIONAL MATCH (s:A)-[m:R]->(t) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"a label that some starts have":        nodes + "OPTIONAL MATCH (s:Third)-[m:R]->(t:B) RETURN s.id AS id, count(m) AS n ORDER BY id",
		"one of two types, without a name":     nodes + "OPTIONAL MATCH (s)-[:R|S]->(t:B) RETURN s.id AS id, count(t) AS n ORDER BY id",
		"one or two steps":                     nodes + "OPTIONAL MATCH (s)-[m:R*1..2]->(t:B) RETURN s.id AS id, count(t) AS n ORDER BY id",
		"two steps":                            nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B)<-[:R]-(o:A) RETURN s.id AS id, count(o) AS n ORDER BY id",
		"two patterns":                         nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B), (o:B {id: 7}) RETURN s.id AS id, count(o) AS n ORDER BY id",
		"no value at all":                      nodes + "OPTIONAL MATCH (s)-[m:R]->(t:B) RETURN s.id AS id, count(m) AS n, sum(t.id) AS ends ORDER BY id",
		"no value at all, the other way round": nodes + "OPTIONAL MATCH (t:B)<-[m:R]-(s) RETURN s.id AS id, count(m) AS n, sum(t.id) AS ends ORDER BY id",
	}
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			previous := config.GetParserType()
			config.SetParserType(parser)
			t.Cleanup(func() { config.SetParserType(previous) })
			store := &groupedTraversalSelectionProbe{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t).BadgerEngine, "rows")}
			executor := NewStorageExecutor(store)
			// A start has an end that its value names, except every fifth, and the one behind it, if
			// there are such ends; every third also has the end 7, and the label Third.
			for _, statement := range []string{
				"UNWIND range(1, 300) AS id CREATE (:A {id: id, ref: id % 40}), (:B {id: id})",
				"MATCH (s:A), (t:B) WHERE t.id = s.ref AND s.id % 5 <> 0 CREATE (s)-[:R {w: s.ref}]->(t)",
				"MATCH (s:A), (t:B) WHERE t.id = s.ref + 1 CREATE (s)-[:R {w: 1000}]->(t)",
				"MATCH (s:A), (t:B {id: 7}) WHERE s.id % 3 = 0 CREATE (s)-[:R {w: 7}]->(t) SET s:Third",
			} {
				_, err := executor.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
			}
			rows := func(t *testing.T, form string, from, to int) [][]any {
				result, err := executor.Execute(t.Context(), form, map[string]any{"from": int64(from), "to": int64(to), "seven": int64(7)})
				require.NoError(t, err, "rows %d to %d", from, to)
				return result.Rows
			}
			for name, form := range forms {
				t.Run(name, func(t *testing.T) {
					found := int64(0)
					for _, many := range []int{31, 32, 33, 300} {
						var want [][]any
						for from := 1; from <= many; from += 20 {
							want = append(want, rows(t, form, from, min(from+19, many))...)
						}
						require.Len(t, want, many)
						store.selections = 0
						require.Equal(t, want, rows(t, form, 1, many), fmt.Sprintf("%d rows at once", many))
						if many >= 32 && strings.HasPrefix(name, "no value at all") {
							require.NotZero(t, store.selections, "the way for many rows was not taken")
						}
						for _, row := range want {
							found += row[1].(int64)
						}
					}
					require.NotZero(t, found, "nothing was matched")
				})
			}
		})
	}
}

// What the way for many rows reads of a pattern without a value is what the ordinary way reads.
func TestAPatternWithoutValuesHasOneForm(t *testing.T) {
	executor := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "rows"))
	for _, pattern := range []string{
		"(s)-[m:R]->(t:B)", "(t:B)<-[m:R]-(s)", "(s)-[m]-(t)", "(s)-->(t:B:C)", "(s)-[m:R|S]->(t:`a b`)", "(s)-[m:R*1..3]->(t)", "(s)-[:R]->(t {})",
	} {
		want := executor.parseTraversalPattern(t.Context(), pattern)
		require.NotNil(t, want, pattern)
		require.Equal(t, want, executor.parseTraversalPatternStructure(t.Context(), pattern), pattern)
	}
}
