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

// These are experimental public-path controls, not proof of a complete F4 fix.
// Rejected/newly admitted continuations extend the proposed acceptance contract
// of the existing cross-effect probes. Direct native RHS/no-op dependencies and
// caller-supplied values preserve the established transaction contract. Nothing
// here requires transaction-wide population replay or post-cut predicate locks.
func TestF4CurrentDemandResolutionAfterMerge(t *testing.T) {
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	for _, tc := range []struct {
		name, boundary, rhs, contract string
		before, peer, initialCopy     int64
		earlierDirect                 bool
		mustConflict, mayConflict     bool
		wantCopy                      int64
	}{
		{
			name: "rejected_0_to_5", before: 0, peer: 5, initialCopy: -1, rhs: "score", wantCopy: -1,
			contract: "proposed continuation acceptance: a never-consumed direct RHS must not become a native guard",
		},
		{
			name: "newly_admitted_0_to_15", before: 0, peer: 15, initialCopy: -1, rhs: "score", mayConflict: true, wantCopy: 15,
			contract: "proposed continuation acceptance: reject changed admission or publish the current admitted result, never silently omit it",
		},
		{
			name: "actual_rhs_15_to_16", before: 15, peer: 16, initialCopy: -1, rhs: "score", mustConflict: true,
			contract: "established native value dependency: an actually consumed pinned source stays commit-validated",
		},
		{
			name: "no_op_rhs_15_to_16", before: 15, peer: 16, initialCopy: 0, rhs: "score-score", mustConflict: true,
			contract: "established no-op source dependency: equal computed/stored values do not waive the native source guard",
		},
		{
			name: "earlier_direct_set_before_reject", before: 0, peer: 5, initialCopy: -1, rhs: "score", earlierDirect: true, mustConflict: true,
			contract: "established native value dependency: later rejection cannot erase an earlier actual SET consumption in the same statement",
		},
		{
			name: "caller_literal", boundary: "literal", before: 15, peer: 16, initialCopy: -1, rhs: "score", wantCopy: 15,
			contract: "literal15 is a constant input, not a refreshed native source",
		},
		{
			name: "caller_scalar_from_prior_read", boundary: "scalar", before: 15, peer: 16, initialCopy: -1, rhs: "score", wantCopy: 15,
			contract: "established caller boundary: a previously returned scalar supplied as a parameter is not refreshed native lineage",
		},
		{
			name: "caller_node_from_prior_read", boundary: "node", before: 15, peer: 16, initialCopy: -1, rhs: "score", wantCopy: 15,
			contract: "caller boundary control: a previously returned node supplied as a parameter remains caller-owned even if it carries native metadata",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
				fmt.Sprintf("CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:%d,early:-1}),(:Doc {id:'key-b',taken:0})", tc.initialCopy),
				fmt.Sprintf("CREATE (:Counted {score:%d})", tc.before),
			})
			prefix := "MATCH (n:Counted) WITH n.score AS score"
			var params map[string]interface{}
			if tc.boundary == "literal" {
				prefix = "WITH 15 AS score"
			}
			if tc.boundary != "" && tc.boundary != "literal" {
				// This read completes outside the writing statement before the
				// peer changes the source. Import the actual returned value.
				projection := "n.score"
				if tc.boundary == "node" {
					projection = "n"
				}
				prior, err := setup.Execute(ctx, "MATCH (n:Counted) RETURN "+projection, nil)
				require.NoError(t, err)
				require.Len(t, prior.Rows, 1)
				require.Len(t, prior.Rows[0], 1)
				params = map[string]interface{}{"source": prior.Rows[0][0]}
				prefix = "WITH $source AS score"
				if tc.boundary == "node" {
					node, ok := prior.Rows[0][0].(*storage.Node)
					require.True(t, ok)
					require.Equal(t, tc.before, node.Properties["score"])
					prefix = "WITH $source AS n WITH n.score AS score"
				}
			}
			_, err := peer.Execute(ctx, held, nil)
			require.NoError(t, err)
			_, err = peer.Execute(ctx, "MATCH (n:Counted) SET n.score=$score", map[string]interface{}{"score": tc.peer})
			require.NoError(t, err)
			_, err = peer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)

			if tc.earlierDirect {
				prefix += " MATCH (m:Doc {id:'m'}) SET m.early=score WITH score"
			}
			query := prefix + " " + held + " WITH score WHERE score>10 MATCH (m:Doc {id:'m'}) SET m.copy=" + tc.rhs
			_, actionErr := writer.Execute(ctx, query, params)
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			outcome := actionErr
			if outcome == nil {
				outcome = commitErr
			}
			stored, readErr := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}), (t:Doc {id:'key-b'}) RETURN m.copy,m.early,t.taken", nil)
			require.NoError(t, readErr)
			t.Logf("contract=%s query=%s action_error=%v commit_error=%v stored=%v", tc.contract, query, actionErr, commitErr, stored.Rows)
			if tc.mustConflict || tc.mayConflict && errors.Is(outcome, storage.ErrConflict) {
				require.ErrorIs(t, outcome, storage.ErrConflict)
				require.Error(t, commitErr, "a failed derived statement cannot publish by ignoring its error")
				require.Equal(t, [][]interface{}{{tc.initialCopy, int64(-1), int64(1)}}, stored.Rows, "neither the derived write nor the writer's key increment may publish")
				return
			}
			require.NoError(t, actionErr)
			require.NoError(t, commitErr)
			require.Equal(t, [][]interface{}{{tc.wantCopy, int64(-1), int64(2)}}, stored.Rows, "the key proves the writing statement committed; the projected value must respect its admission and caller boundary")
		})
	}
}
