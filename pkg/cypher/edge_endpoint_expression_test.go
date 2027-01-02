package cypher

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEdgeEndpointMinusExpressions(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "db"))
		for _, q := range []string{
			"WITH 0 AS i, [4,5] AS a, 2 AS b RETURN a[i] - - (b)",
			"WITH {key:4} AS m, 'key' AS k, 2 AS x RETURN m[k] - - (x)",
			"WITH 4 AS b, 2 AS c RETURN (b) - - (c)",
			"WITH 4 AS b, 2 AS c WHERE (b) - - (c) = 6 RETURN 6",
			"WITH 4 AS b, 2 AS c RETURN CASE WHEN true THEN (b) - - (c) ELSE 0 END",
			"WITH 4 AS b, 2 AS c CREATE (x:T {v:(b) - - (c)}) RETURN x.v",
			"CREATE (x) WITH x, 4 AS b, 2 AS c SET x.v=(b) - - (c) RETURN x.v",
		} {
			t.Run(q, func(t *testing.T) {
				r, err := exec.Execute(t.Context(), q, nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{int64(6)}}, r.Rows)
			})
		}
	})
}

func BenchmarkEdgeEndpointVariables(b *testing.B) {
	for _, step := range []string{"-[:LINK]-[a]", "-[r]-[a]", "-[:LINK]->[a]"} {
		b.Run(step, func(b *testing.B) {
			pattern := "[a]" + strings.Repeat(step, 512)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if len(edgeEndpointVariables(pattern)) != 513 {
					b.Fatal("wrong endpoint count")
				}
			}
		})
	}
}
