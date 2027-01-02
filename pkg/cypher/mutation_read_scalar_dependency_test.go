package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A predicate certificate cannot erase an earlier property's independent
// direct contribution through a later computed scalar. The parameter control
// has the same value shape but no graph origin for s.
func TestMutationDerivedScalarDependencyKeepsDirectCommitGuard(t *testing.T) {
	for _, tc := range []struct {
		name, source string
		parameter    bool
	}{
		{"graph scalar", "n.score", false},
		{"caller scalar", "$s", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
				"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0,k:0})",
			})
			const held = "MERGE (key:Doc {id:'key-b'}) SET key.taken=coalesce(key.taken,0)+1"
			for _, query := range []string{held, "MATCH (n:Counted) SET n.score=5", "COMMIT"} {
				_, err := peer.Execute(ctx, query, nil)
				require.NoError(t, err)
			}
			query := "MATCH (n:Counted) WITH n," + tc.source + " AS s WITH n,s,n.k+s AS t " + held + " WITH s,t WHERE s>=0 AND t>=0 MATCH (m:Doc {id:'m'}) SET m.copy=t"
			_, actionErr := writer.Execute(ctx, query, map[string]any{"s": int64(15)})
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			durable, readErr := setup.Execute(ctx, "MATCH (n:Counted),(m:Doc {id:'m'}),(key:Doc {id:'key-b'}) RETURN n.score,m.copy,key.taken", nil)
			require.NoError(t, readErr)
			t.Logf("action=%v commit=%v durable=%v", actionErr, commitErr, durable.Rows)
			require.NoError(t, actionErr, "unchanged predicate truth does not turn a direct native guard into an eager failure")
			if tc.parameter {
				require.NoError(t, commitErr)
				require.Equal(t, [][]any{{int64(5), int64(15), int64(2)}}, durable.Rows)
			} else {
				require.ErrorIs(t, commitErr, storage.ErrConflict, "t directly consumed the captured graph scalar s, even though both predicate tests remain true")
				require.Equal(t, [][]any{{int64(5), int64(-1), int64(1)}}, durable.Rows)
			}
		})
	}
}
