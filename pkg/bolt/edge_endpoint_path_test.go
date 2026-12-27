package bolt

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipEndpointPathWire(t *testing.T) {
	db := storage.NewMemoryEngine()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	e := cypher.NewStorageExecutor(storage.NewNamespacedEngine(db, "db"))
	_, err := e.Execute(t.Context(), "CREATE (x)-[a:A]->(y), (x)-[b:B]->(y) CREATE [a]-[:C]->[b]", nil)
	require.NoError(t, err)
	r, err := e.Execute(t.Context(), "MATCH p=[a]-[:C]->[b] RETURN p", nil)
	require.NoError(t, err)
	require.Len(t, r.Rows, 1)
	for _, v5 := range []bool{false, true} {
		b, err := encodeRecordValueInto(t.Context(), nil, r.Rows[0][0], true, v5, "db")
		require.NoError(t, err)
		require.NotContains(t, string(b), "\x00rel/")
		require.Equal(t, byte(0xa3), b[0])
		for _, k := range []string{"endpoints", "relationships", "length", "startRelationship", "endRelationship"} {
			require.Contains(t, string(b), k)
		}
	}
}
