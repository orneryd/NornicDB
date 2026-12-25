package cypher

import (
	"github.com/stretchr/testify/require"
	"testing"
)

// A conditional loop that executes no mutation body is an empty statement,
// unlike an attempted SET whose computed value equals its refreshed target.
func TestEmptyForeachDoesNotCreateMutationDependencies(t *testing.T) {
	for _, query := range []string{
		"MATCH(n:Doc{id:'n'}) FOREACH(i IN CASE WHEN n.x=0 THEN [] ELSE [1] END | CREATE(:EmptyLoopWrite))",
		"MATCH(n:Doc{id:'n'}) FOREACH(i IN [n.x] | FOREACH(j IN [] | CREATE(:EmptyLoopWrite)))",
	} {
		t.Run(query, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE(:Doc{id:'n',x:0})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			_, err = writer.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.x", nil)
			require.NoError(t, err)
			_, err = setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) SET n.x=1", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, query, nil)
			require.NoError(t, err)
			validation := writer.txContext.storageWrapper.tx.RequiresCommitValidation()
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "an empty mutation body cannot acquire a stale-write dependency")
			require.False(t, validation)
			got, err := setup.Execute(ctx, "MATCH(n:EmptyLoopWrite) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, got.Rows)
		})
	}
}
