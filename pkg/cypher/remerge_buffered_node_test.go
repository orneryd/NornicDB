package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A MERGE may claim the key released by its own DELETE even when the
// predecessor's acknowledged creation has yet to land in Badger.
func TestReMergeBufferedUniqueKeyAfterDelete(t *testing.T) {
	for _, mode := range hiddenRelationshipStorageModes {
		t.Run(mode.name, func(t *testing.T) {
			base, e := openHiddenRelationshipStorage(t, mode.buffered)
			ctx := t.Context()
			run := func(q string) *ExecuteResult {
				t.Helper()
				rows, err := e.Execute(ctx, q, nil)
				require.NoError(t, err)
				return rows
			}
			run("CREATE CONSTRAINT g_id_unique FOR (n:G) REQUIRE n.id IS UNIQUE")
			run("CREATE (:G {id:1})")
			if mode.flushed {
				require.NoError(t, base.FlushWriteBehind(ctx))
			}
			result := run("MATCH (n:G {id:1}) DETACH DELETE n WITH count(*) AS c MERGE (n:G {id:1}) ON CREATE SET n.re = true RETURN n.id, n.re")
			require.Equal(t, [][]any{{int64(1), true}}, result.Rows)
			require.NoError(t, base.FlushWriteBehind(ctx))
			require.Equal(t, [][]any{{true, int64(1)}}, run("MATCH (n:G {id:1}) RETURN n.re, count(*)").Rows)
		})
	}
}
