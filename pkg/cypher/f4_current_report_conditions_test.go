package cypher

import (
	"context"
	"errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestF4CurrentReportConditions(t *testing.T) {
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken = coalesce(t.taken, 0) + 1"
	const insert = "CREATE (:Counted {score:5})"
	const rel = "CREATE (:Left {k:0})-[:C {score:0}]->(:Right)"
	const update = "MATCH (n:Counted) SET n.score = 5"
	const previous = "CREATE (:Counted {score:0})"
	for _, tc := range []struct {
		name, seed, peer, match string
		want                    int64
	}{
		{"hit", "", insert, "MATCH (n:Counted {score:5})", 1},
		{"filtered", "", insert, "MATCH (n:Counted) WHERE n.score > 10", 0},
		{"equality", "", insert, "MATCH (n:Counted) WHERE n.score = 10", 0},
		{"in", "", insert, "MATCH (n:Counted) WHERE n.score IN [10,11]", 0},
		{"range", previous, update, "MATCH (n:Counted) WHERE n.score > 2", 1},
		{"equalityChange", previous, update, "MATCH (n:Counted) WHERE n.score = 5", 1},
		{"countedValue", previous, update, "MATCH (n:Counted {score:5})", 1},
		{"endpointLabel", rel, "MATCH (a:Left) SET a:Qualifies", "MATCH (:Qualifies)-[n:C]->()", 1},
		{"endpointProp", rel, "MATCH (a:Left) SET a.k=5", "MATCH (:Left {k:5})-[n:C]->()", 1},
		{"relationshipRange", rel, "MATCH ()-[r:C]->() SET r.score=5", "MATCH ()-[n:C]->() WHERE n.score>2", 1},
		{"relationshipFilter", "", "CREATE (:Other)-[:C]->(:Right)", "MATCH (:Left)-[n:C]->()", 0},
		// one condition of several, and conditions of other kinds
		{"or", previous, update, "MATCH (n:Counted) WHERE n.score > 2 OR n.score < -5", 1},
		{"equalAndRange", "CREATE (:Counted {k:1, score:0})", update, "MATCH (n:Counted) WHERE n.k = 1 AND n.score > 2", 1},
		{"equalAndRangeOut", "", "CREATE (:Counted {k:1, score:5})", "MATCH (n:Counted) WHERE n.k = 1 AND n.score > 10", 0},
		{"isNotNull", previous, "MATCH (n:Counted) SET n.mark = 1", "MATCH (n:Counted) WHERE n.mark IS NOT NULL", 1},
		{"startsWith", "CREATE (:Counted {t:'x'})", "MATCH (n:Counted) SET n.t = 'abc'", "MATCH (n:Counted) WHERE n.t STARTS WITH 'ab'", 1},
		{"not", "CREATE (:Counted {score:5})", "MATCH (n:Counted) SET n.score = 0", "MATCH (n:Counted) WHERE NOT n.score = 5", 1},
		{"twoVariables", previous, update, "MATCH (a:Doc {id:'n'}) MATCH (n:Counted) WHERE n.score > a.x", 1},
		{"function", previous, update, "MATCH (n:Counted) WHERE abs(n.score) > 2", 1},
		{"functionOut", "", insert, "MATCH (n:Counted) WHERE abs(n.score) > 10", 0},
		{"relationshipRangeOut", "", "CREATE (:Left)-[:C {score:5}]->(:Right)", "MATCH ()-[n:C]->() WHERE n.score > 10", 0},
		{"untyped", "", "CREATE (:Other)-[:C]->(:Right)", "MATCH ()-[n]->()", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			seed := []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1}), (:Doc {id:'key-b', taken:0})"}
			if tc.seed != "" {
				seed = append(seed, tc.seed)
			}
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, seed)
			for _, q := range []string{held, tc.peer, "COMMIT"} {
				_, err := peer.Execute(ctx, q, nil)
				require.NoError(t, err, q)
			}
			fresh, err := setup.Execute(ctx, tc.match+" RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{tc.want}}, fresh.Rows)
			_, err = writer.Execute(ctx, held, nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, tc.match+" WITH count(n) AS total MATCH (m:Doc {id:'m'}) SET m.copy = total", nil)
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			stored, e := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
			require.NoError(t, e)
			t.Logf("fresh=%v stored=%v error=%v", fresh.Rows, stored.Rows, err)
			if errors.Is(err, storage.ErrConflict) && tc.want != 0 {
				require.Equal(t, [][]any{{int64(-1)}}, stored.Rows)
				return
			}
			require.NoError(t, err)
			require.Equal(t, fresh.Rows, stored.Rows)
		})
	}
}
