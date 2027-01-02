package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Only a property by itself is taken for the vector of a node. An expression that begins with
// one is worked out for each node, with its errors, as in the same statement ordered by s + 0.
func TestCosineSearchTakesNoExpressionForAProperty(t *testing.T) {
	fixture := newDemandFixture(t)
	parameters := map[string]any{"q": map[string]any{"vector": []any{1.0, 3.0}, "vector+[0]": []any{9.0, 1.0}, "one": int64(1)}}
	for _, drop := range []bool{false, true} {
		if drop {
			_, err := fixture.exec.Execute(t.Context(), "DROP INDEX vectors", nil)
			require.NoError(t, err)
		}
		for call, fails := range map[string]bool{
			"vector.similarity.cosine(n.embedding, [1, 3])":                    false,
			"vector.similarity.cosine(n.`embedding`, [1, 3])":                  false,
			"vector.similarity.cosine(n.embedding+[0], [1, 3, 0])":             false,
			"vector.similarity.cosine(n.embedding + [0], [1, 3, 0])":           false,
			"vector.similarity.cosine([1, 3, 0], n.embedding+[0])":             false,
			"vector.similarity.cosine(n.embedding+[], [1, 3])":                 false,
			"vector.similarity.cosine([1, 3], n.embedding+[])":                 false,
			"vector.similarity.cosine(n.embedding, [1, 3]) + size([0])":        false,
			"vector.similarity.cosine(n.embedding, $q.vector)+toFloat($q.one)": false,
			"vector.similarity.cosine([1, 3], n.embedding+[0])":                true,
			"vector.similarity.cosine(n.embedding+[1/0], [1, 3])":              true,
			"vector.similarity.cosine(n.embedding, $q.vector+[0])":             true,
			"vector.similarity.cosine(n.embedding, [1, 3]+[0])":                true,
		} {
			for _, condition := range []string{"", "WHERE s IS NOT NULL ", "WHERE s > 0.1 "} {
				statement := "MATCH (n:Article) WITH n, " + call + " AS s " + condition + "RETURN n.id AS i, s ORDER BY s"
				ordinary, expected := fixture.exec.Execute(t.Context(), statement+" + 0 DESC, i LIMIT 2", parameters)
				result, err := fixture.exec.Execute(t.Context(), statement+" DESC, i LIMIT 2", parameters)
				if fails {
					require.Error(t, expected, statement)
					require.EqualError(t, err, expected.Error(), statement)
					continue
				}
				require.NoError(t, expected, statement)
				require.NoError(t, err, statement)
				require.Len(t, result.Rows, 2, statement)
				require.Equal(t, ordinary.Rows, result.Rows, statement)
			}
		}
	}
}
