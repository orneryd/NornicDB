package cypher

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Population observations must survive reduction to scalars even when the
// transaction does not acquire its newer locked holder until later in the
// same statement. No timing or concurrent goroutine is needed.
func TestF4CurrentWithContinuation(t *testing.T) {
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken = coalesce(t.taken,0)+1"
	for _, tc := range []struct {
		name, seed, peer, prefix, after string
		want                            int64
		changed                         bool
	}{
		{"with_where_filtered_out", "", "CREATE (:Counted {score:5})", "MATCH (n:Counted) WITH n WHERE n.score>10 WITH count(n) AS total", "", 0, false},
		{"with_where_changed", "CREATE (:Counted {score:0})", "MATCH (n:Counted) SET n.score=5", "MATCH (n:Counted) WITH n WHERE n.score>2 WITH count(n) AS total", "", 1, true},
		{"with_alias_where_filtered_out", "", "CREATE (:Counted {score:5})", "MATCH (n:Counted) WITH n AS other WITH other WHERE other.score>10 WITH count(other) AS total", "", 0, false},
		{"with_window_where_filtered_out", "", "CREATE (:Counted {score:5})", "MATCH (n:Counted) WITH n ORDER BY n.score LIMIT 1 WHERE n.score>10 WITH count(n) AS total", "", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			seed := []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})"}
			if strings.HasPrefix(tc.name, "ordered_index") {
				seed = append(seed, "CREATE INDEX counted_score FOR (n:Counted) ON (n.score)")
			}
			if tc.seed != "" {
				seed = append(seed, tc.seed)
			}
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, seed)
			_, err := peer.Execute(ctx, held, nil)
			require.NoError(t, err)
			if tc.peer != "" {
				_, err = peer.Execute(ctx, tc.peer, nil)
				require.NoError(t, err)
			}
			_, err = peer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			query := tc.prefix + tc.after + " " + held + " WITH total MATCH (m:Doc {id:'m'}) SET m.copy=total"
			_, err = writer.Execute(ctx, query, nil)
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			result, readErr := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
			require.NoError(t, readErr)
			t.Logf("query=%s stored=%v error=%v", query, result.Rows, err)
			if tc.changed && errors.Is(err, storage.ErrConflict) {
				require.Equal(t, [][]interface{}{{int64(-1)}}, result.Rows)
				_, commitErr := writer.Execute(ctx, "COMMIT", nil)
				require.Error(t, commitErr, "ignoring certification failure must not permit a stale commit")
				after, readErr := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
				require.NoError(t, readErr)
				require.Equal(t, [][]interface{}{{int64(-1)}}, after.Rows)
				return
			}
			require.NoError(t, err, "harmless own writes and rejected predicates must not cause a conflict")
			require.Equal(t, [][]interface{}{{tc.want}}, result.Rows, "a pre-lock population must not silently publish a stale scalar")
		})
	}
}
