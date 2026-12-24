package cypher

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestEntityValuedCaseAliasRetainsBranchSourceForStaleSet reproduces the
// review gap where an entity-valued CASE alias drops the provenance of the
// bindings the CASE expression read. The stale writer observed p.flag = 1 and
// chose n1/r1; a peer then commits p.flag = 0. The SET value is derived from
// that stale predicate source, so the writer must fail retryably instead of
// silently committing the value from the branch that the stale predicate
// chose. The SET currently records only the selected entity and omits the
// predicate's entity source from the row binding's provenance.
func TestEntityValuedCaseAliasRetainsBranchSourceForStaleSet(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name              string
		seed              []string
		snapshot          string
		expectedSnapshot  [][]interface{}
		peerCommit        string
		staleWrite        string
		observe           string
		preservedTarget   [][]interface{}
		preservedPeerFlag [][]interface{}
	}{
		{
			name: "node-valued alias",
			seed: []string{
				"CREATE (:Doc {id:'p', flag:1}), (:Doc {id:'n1', x:11}), (:Doc {id:'n2', x:22}), (:Doc {id:'m', copy:-1})",
			},
			snapshot:         "MATCH (p:Doc {id:'p'}), (n1:Doc {id:'n1'}), (n2:Doc {id:'n2'}) RETURN p.flag, n1.x, n2.x",
			expectedSnapshot: [][]interface{}{{int64(1), int64(11), int64(22)}},
			peerCommit:       "MATCH (p:Doc {id:'p'}) SET p.flag = 0",
			staleWrite: "MATCH (p:Doc {id:'p'}), (n1:Doc {id:'n1'}), (n2:Doc {id:'n2'}), (m:Doc {id:'m'}) " +
				"WITH m, CASE WHEN p.flag = 1 THEN n1 ELSE n2 END AS src " +
				"SET m.copy = src.x",
			observe:           "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preservedTarget:   [][]interface{}{{int64(-1)}},
			preservedPeerFlag: [][]interface{}{{int64(0)}},
		},
		{
			name: "edge-valued alias",
			seed: []string{
				"CREATE (:Doc {id:'p', flag:1}), (:Doc {id:'a1'}), (:Doc {id:'b1'}), (:Doc {id:'a2'}), (:Doc {id:'b2'}), (:Doc {id:'m', copy:-1})",
				"MATCH (a1:Doc {id:'a1'}), (b1:Doc {id:'b1'}), (a2:Doc {id:'a2'}), (b2:Doc {id:'b2'}) " +
					"CREATE (a1)-[:LINK {weight:5}]->(b1), (a2)-[:LINK {weight:7}]->(b2)",
			},
			snapshot:         "MATCH (p:Doc {id:'p'}) RETURN p.flag",
			expectedSnapshot: [][]interface{}{{int64(1)}},
			peerCommit:       "MATCH (p:Doc {id:'p'}) SET p.flag = 0",
			staleWrite: "MATCH (p:Doc {id:'p'}), (a1:Doc {id:'a1'})-[r1:LINK]->(b1:Doc {id:'b1'}), " +
				"(a2:Doc {id:'a2'})-[r2:LINK]->(b2:Doc {id:'b2'}), (m:Doc {id:'m'}) " +
				"WITH m, CASE WHEN p.flag = 1 THEN r1 ELSE r2 END AS src " +
				"SET m.copy = src.weight",
			observe:           "MATCH (m:Doc {id:'m'}) RETURN m.copy",
			preservedTarget:   [][]interface{}{{int64(-1)}},
			preservedPeerFlag: [][]interface{}{{int64(0)}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			for _, statement := range tc.seed {
				_, err := setup.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
			}

			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			observed, err := writer.Execute(ctx, tc.snapshot, nil)
			require.NoError(t, err)
			require.Equal(t, tc.expectedSnapshot, observed.Rows, "the writer pins its pre-commit snapshot")

			_, err = setup.Execute(ctx, tc.peerCommit, nil)
			require.NoError(t, err)

			requireStaleSourceWriteRejected(t, ctx, setup, writer, tc.staleWrite, tc.observe)

			target, err := setup.Execute(ctx, tc.observe, nil)
			require.NoError(t, err)
			require.Equal(t, tc.preservedTarget, target.Rows, "the rejected stale write must roll back the target")
			flag, err := setup.Execute(ctx, "MATCH (p:Doc {id:'p'}) RETURN p.flag", nil)
			require.NoError(t, err)
			require.Equal(t, tc.preservedPeerFlag, flag.Rows, "the peer commit must be preserved")
		})
	}
}
