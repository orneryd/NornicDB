package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A search procedure reads of a node only what the statement uses, unless the statement
// writes: what a write stores, and what the commit compares, is never such a part. That
// holds for a CALL that begins the statement and for one within it, also when the YIELD
// leaves the node out.
func TestWriteOnAFoundNodeRestsOnTheWholeNode(t *testing.T) {
	const kept = "MATCH (d:Doc) RETURN d.id, d.text, d.other, d.copy"
	for _, procedure := range []string{"db.index.fulltext.queryNodes('ft', 'alpha')", "db.index.vector.queryNodes('vec', 1, [1.0, 0.0])"} {
		for _, before := range []string{"", "MATCH (m:Hub) "} {
			for _, form := range []struct {
				name, tail, change string
				refused            bool
				left               [][]any
			}{
				{"written", "YIELD node SET node.copy = 1", "", false, [][]any{{"d", "alpha", "o", int64(1)}}},
				{"written from its own value", "YIELD node SET node.copy = node.id", "", false, [][]any{{"d", "alpha", "o", "d"}}},
				{"value copied, changed", "YIELD node CREATE (:Copy {v: node.other})", "MATCH (d:Doc) SET d.other = 'p'", true, [][]any{{"d", "alpha", "p", nil}}},
				{"node unused, deleted", "YIELD node CREATE (:Copy {v: 1})", "MATCH (d:Doc) DETACH DELETE d", true, nil},
				{"node not yielded, deleted", "YIELD score CREATE (:Copy {v: score})", "MATCH (d:Doc) DETACH DELETE d", true, nil},
			} {
				t.Run(fmt.Sprintf("%s%s %s", before, procedure, form.name), func(t *testing.T) {
					store, setup := newMergeRaceStore(t)
					for _, statement := range []string{
						"CREATE FULLTEXT INDEX ft FOR (d:Doc) ON EACH [d.text]",
						"CREATE VECTOR INDEX vec FOR (d:Doc) ON (d.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
						"CREATE (:Hub {id: 'h'}), (:Doc {id: 'd', text: 'alpha', other: 'o', vec: [1.0, 0.0]})",
						"CALL db.awaitIndexes(30)",
					} {
						_, err := setup.Execute(t.Context(), statement, nil)
						require.NoError(t, err, statement)
					}
					writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
					_, err := writer.Execute(t.Context(), "MATCH (m:Hub) RETURN m.id", nil)
					require.NoError(t, err)
					statement := before + "CALL " + procedure + " " + form.tail
					result, err := writer.Execute(t.Context(), statement, nil)
					require.NoError(t, err, statement)
					require.Equal(t, 1, result.Stats.PropertiesSet, "it found the node")
					if form.change != "" {
						_, err = setup.Execute(t.Context(), form.change, nil)
						require.NoError(t, err)
					}
					_, err = writer.Execute(t.Context(), "COMMIT", nil)
					if form.refused {
						require.ErrorIs(t, err, storage.ErrConflict)
					} else {
						require.NoError(t, err)
					}
					got, err := setup.Execute(t.Context(), kept, nil)
					require.NoError(t, err)
					require.ElementsMatch(t, form.left, got.Rows)
				})
			}
		}
	}
}
