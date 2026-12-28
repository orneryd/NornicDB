package cypher

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// These public-path probes distinguish a value consumed by a mutation from
// one merely carried through it to a later predicate. They are experimental
// acceptance tests; no production continuation correction accompanies them.
func TestF4CurrentContinuationAcrossUnrelatedMerge(t *testing.T) {
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	for _, kind := range []string{"scalar", "native", "bound_native", "parameter"} {
		for _, peerScore := range []int64{0, 5, 15} {
			t.Run(fmt.Sprintf("%s/score_%d", kind, peerScore), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				t.Cleanup(cancel)
				setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
					"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})",
					"CREATE (:Counted {score:0})",
				})
				prefix, tail := "MATCH (n:Counted) WITH n", "WITH n WHERE n.score>10 WITH count(n) AS total"
				var params map[string]interface{}
				switch kind {
				case "scalar":
					prefix, tail = "MATCH (n:Counted) WITH n.score AS score", "WITH score WHERE score>10 WITH count(*) AS total"
				case "bound_native":
					tail = "WITH n MATCH (n:Counted) WITH n WHERE n.score>10 WITH count(n) AS total"
				case "parameter":
					result, err := setup.Execute(ctx, "MATCH (n:Counted) RETURN n", nil)
					require.NoError(t, err)
					require.Len(t, result.Rows, 1)
					node, ok := result.Rows[0][0].(*storage.Node)
					require.True(t, ok)
					supplied := &storage.Node{ID: node.ID, Labels: []string{"Counted"}, Properties: map[string]interface{}{"score": int64(0)}}
					require.Nil(t, storage.MutationReadOf(supplied, nil))
					params = map[string]interface{}{"node": supplied}
					prefix = "WITH $node AS n"
				}
				_, err := peer.Execute(ctx, held, nil)
				require.NoError(t, err)
				_, err = peer.Execute(ctx, "MATCH (n:Counted) SET n.score=$score", map[string]interface{}{"score": peerScore})
				require.NoError(t, err)
				_, err = peer.Execute(ctx, "COMMIT", nil)
				require.NoError(t, err)
				query := prefix + " " + held + " " + tail + " MATCH (m:Doc {id:'m'}) SET m.copy=total"
				_, err = writer.Execute(ctx, query, params)
				if err == nil {
					_, err = writer.Execute(ctx, "COMMIT", nil)
				}
				stored, readErr := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
				require.NoError(t, readErr)
				t.Logf("query=%s peerScore=%d stored=%v error=%v", query, peerScore, stored.Rows, err)
				changed := peerScore > 10 && kind != "parameter"
				if changed && errors.Is(err, storage.ErrConflict) {
					require.Equal(t, [][]interface{}{{int64(-1)}}, stored.Rows)
					_, commitErr := writer.Execute(ctx, "COMMIT", nil)
					require.Error(t, commitErr, "certification failure cannot be ignored")
					return
				}
				require.NoError(t, err, "unconsumed or rejected changes must not create false conflicts")
				want := int64(0)
				if changed {
					want = 1
				}
				require.Equal(t, [][]interface{}{{want}}, stored.Rows, "changed continuation must not publish stale scalar")
			})
		}
	}
}
