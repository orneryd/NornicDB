package cypher
import (
 "testing"
 "github.com/orneryd/nornicdb/pkg/storage"
 "github.com/stretchr/testify/require"
)
func TestStaleAliasCannotBeExemptedByAnEarlierOwnWrite(t *testing.T) {
 ctx := t.Context()
 store, setup := newMergeRaceStore(t)
 _, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0})", nil)
 require.NoError(t, err)
 writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
 _, err = writer.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
 require.NoError(t, err)
 _, err = setup.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x=1", nil)
 require.NoError(t, err)
 _, err = writer.Execute(ctx, "MATCH (n:Doc {id:'n'}) WITH n, n.x AS stale SET n.marker=1 WITH n, stale SET n.x=stale+1", nil)
 if err == nil { _, err = writer.Execute(ctx, "COMMIT", nil) }
 require.ErrorIs(t, err, storage.ErrConflict, "staging a different property cannot authorize writing a stale scalar alias")
}
