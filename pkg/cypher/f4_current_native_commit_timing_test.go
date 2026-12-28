package cypher

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The peer changes the source only after the writing statement succeeds.
// These controls isolate the documented native COMMIT dependency, including
// a no-op RHS; they impose no population or post-comparison predicate guard.
func TestF4CurrentNativeSourceCommitTiming(t *testing.T) {
	for _, tc := range []struct {
		name, rhs   string
		initialCopy int64
	}{
		{"direct_rhs", "score", -1},
		{"no_op_rhs", "score-score", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
				fmt.Sprintf("CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:%d,early:-1}),(:Doc {id:'key-b',taken:0})", tc.initialCopy),
				"CREATE (:Counted {score:15})",
			})
			query := "MATCH (n:Counted) WITH n.score AS score MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1 WITH score WHERE score>10 MATCH (m:Doc {id:'m'}) SET m.copy=" + tc.rhs
			_, actionErr := writer.Execute(ctx, query, nil)
			require.NoError(t, actionErr, "the source has not changed when the statement executes")
			_, err := peer.Execute(ctx, "MATCH (n:Counted) SET n.score=16", nil)
			require.NoError(t, err)
			_, err = peer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			require.ErrorIs(t, commitErr, storage.ErrConflict)
			stored, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}), (t:Doc {id:'key-b'}), (n:Counted) RETURN m.copy,m.early,t.taken,n.score", nil)
			require.NoError(t, err)
			t.Logf("query=%s action_error=%v commit_error=%v stored=%v", query, actionErr, commitErr, stored.Rows)
			require.Equal(t, [][]interface{}{{tc.initialCopy, int64(-1), int64(0), int64(16)}}, stored.Rows, "peer source update persists; the failed writer publishes neither target nor key increment")
		})
	}
}
