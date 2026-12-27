package cypher

import (
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A write must not persist a count that omits a peer's matching insertion
// after the transaction waits for and uses a key from the peer's commit.
func TestWaitedMergeDoesNotStoreOutdatedPopulation(t *testing.T) {
	testMergeDoesNotStoreOutdatedPopulation(t, true)
}

// The same check applies when the other transaction committed before MERGE
// acquired the key. The lock can admit the newer holder without a wait.
func TestUnwaitedMergeDoesNotStoreOutdatedPopulation(t *testing.T) {
	testMergeDoesNotStoreOutdatedPopulation(t, false)
}

func testMergeDoesNotStoreOutdatedPopulation(t *testing.T, waitsForPeer bool) {
	t.Helper()
	for _, holder := range []struct {
		name, seed string
	}{
		{name: "new-holder"},
		{name: "existing-holder", seed: "CREATE (:Doc {id:'key-b', taken:0})"},
	} {
		t.Run(holder.name, func(t *testing.T) {
			testMergePopulationWithHolder(t, waitsForPeer, holder.seed)
		})
	}
}

func testMergePopulationWithHolder(t *testing.T, waitsForPeer bool, holderSeed string) {
	t.Helper()
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken = coalesce(t.taken, 0) + 1"
	const wait = "UNWIND ['key-a','key-b'] AS id MERGE (t:Doc {id:id}) SET t.taken = coalesce(t.taken, 0) + 1"
	const observe = "MATCH (m:Doc {id:'m'}) RETURN m.copy"
	for _, tc := range []struct {
		name, peerWrite, writer string
		seed                    string
		expected                int64
		conflictAllowed         bool
		hidden                  bool
	}{
		{
			name:      "node-count-subquery",
			peerWrite: "CREATE (:Counted {kind:'match'})",
			writer:    "MATCH (m:Doc {id:'m'}) SET m.copy = COUNT { MATCH (:Counted {kind:'match'}) }",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "node-count-projection",
			peerWrite: "CREATE (:Counted {kind:'match'})",
			writer:    "MATCH (n:Counted {kind:'match'}) WITH count(n) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "indexed-node-count",
			seed:      "CREATE INDEX counted_kind FOR (n:Counted) ON (n.kind)",
			peerWrite: "CREATE (:Counted {kind:'match'})",
			writer:    "MATCH (n:Counted {kind:'match'}) WITH count(n) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "irrelevant-insertion",
			peerWrite: "CREATE (:Counted {kind:'another'}), (:Unrelated {kind:'match'})",
			writer:    "MATCH (m:Doc {id:'m'}) SET m.copy = COUNT { MATCH (:Counted {kind:'match'}) }",
			expected:  0,
		},
		{
			name:      "node-count-returned-from-call",
			peerWrite: "CREATE (:Counted {kind:'match'})",
			writer:    "CALL { MATCH (n:Counted) RETURN count(n) AS n } MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "relationship-count-returned-from-call",
			peerWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) CREATE (n)-[:COUNTED]->(m)",
			writer:    "CALL { MATCH ()-[r:COUNTED]->() RETURN count(r) AS n } MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "relationship-endpoint-insertion",
			seed:      "CREATE ()-[:FIRST]->(), ()-[:SECOND]->()",
			peerWrite: "MATCH ()-[a:FIRST]->(), ()-[b:SECOND]->() CREATE [a]-[:COUNTED]->[b]",
			writer:    "MATCH [a]-[r:COUNTED]->[b] WITH count(r) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "hidden-relationship-endpoint-insertion",
			seed:      "CREATE (:Hidden)-[:FIRST]->(), ()-[:SECOND]->()",
			peerWrite: "MATCH ()-[a:FIRST]->(), ()-[b:SECOND]->() CREATE [a]-[:COUNTED]->[b]",
			writer:    "MATCH [a]-[r:COUNTED]->[b] WITH count(r) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  0, hidden: true,
		},
		{
			name:      "hidden-node-insertion",
			seed:      "CREATE (:Counted:Hidden {kind:'other'})",
			peerWrite: "CREATE (:Counted:Hidden {kind:'match'})",
			writer:    "MATCH (m:Doc {id:'m'}) SET m.copy = COUNT { MATCH (:Counted {kind:'match'}) }",
			expected:  0, hidden: true,
		},
		{
			name:      "hidden-endpoint-insertion",
			seed:      "CREATE (:Hidden {id:'hidden'})",
			peerWrite: "MATCH (n:Doc {id:'n'}), (h:Hidden {id:'hidden'}) CREATE (n)-[:COUNTED]->(h)",
			writer:    "MATCH ()-[r:COUNTED]->() WITH count(r) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  0, hidden: true,
		},
		{
			name:      "unchanged-relationship-gains-visible-endpoint",
			seed:      "CREATE (:Doc:Hidden {id:'a'})-[:COUNTED]->(:Doc {id:'b'})",
			peerWrite: "MATCH (a:Doc {id:'a'}) REMOVE a:Hidden",
			writer:    "MATCH ()-[r:COUNTED]->() WITH count(r) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true, hidden: true,
		},
		{
			name:      "unchanged-relationship-stays-hidden",
			seed:      "CREATE (:Doc:Hidden {id:'a'})-[:COUNTED]->(:Doc {id:'b'})",
			peerWrite: "MATCH (a:Doc {id:'a'}), (b:Doc {id:'b'}) REMOVE a:Hidden SET b:Hidden",
			writer:    "MATCH ()-[r:COUNTED]->() WITH count(r) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  0, hidden: true,
		},
		{
			name:      "current-relationship-adjacency",
			peerWrite: "MATCH (n:Doc {id:'n'}) CREATE (n)-[:COUNTED]->(:Counted)",
			writer:    "MATCH (m:Doc {id:'m'}) SET m.copy = COUNT { MATCH (:Doc {id:'n'})-[:COUNTED]->() }",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "indexed-relationship-count",
			seed:      "CREATE INDEX counted_kind FOR ()-[r:COUNTED]-() ON (r.kind)",
			peerWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) CREATE (n)-[:COUNTED {kind:'match'}]->(m)",
			writer:    "MATCH ()-[r:COUNTED {kind:'match'}]->() WITH count(r) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true,
		},
		{
			name:      "relationship-count-projection",
			peerWrite: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) CREATE (n)-[:COUNTED]->(m)",
			writer:    "MATCH ()-[r:COUNTED]->() WITH count(r) AS n MATCH (m:Doc {id:'m'}) SET m.copy = n",
			expected:  1, conflictAllowed: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			seed := []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"}
			if tc.seed != "" {
				seed = append(seed, tc.seed)
			}
			if holderSeed != "" {
				seed = append(seed, holderSeed)
			}
			setup, waiter, holder, waits := newStaleSourceWriterFixture(t, ctx, seed)
			if waitsForPeer {
				runStaleSourceWriterWait(t, ctx, holder, waiter, []string{held, tc.peerWrite}, wait, waits)
			} else {
				for _, statement := range []string{held, tc.peerWrite, "COMMIT"} {
					_, err := holder.Execute(ctx, statement, nil)
					require.NoError(t, err, statement)
				}
				_, err := waiter.Execute(ctx, held, nil)
				require.NoError(t, err, "MERGE must admit the newer holder")
				select {
				case <-waits:
					t.Fatal("MERGE waited despite the peer already committing")
				default:
				}
			}
			if tc.hidden {
				ctx = rightsContext(t, ctx, auth.FineGrainedEntitlement{
					ID: "hidden-node", Action: "graph.node.traverse", Deny: true,
					Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Hidden"}},
				})
			}
			pinned, err := waiter.Execute(ctx, "MATCH (:Counted {kind:'match'}) RETURN count(*)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, pinned.Rows, "ordinary reads keep the original snapshot")
			_, err = waiter.Execute(ctx, tc.writer, nil)
			if err == nil {
				_, err = waiter.Execute(ctx, "COMMIT", nil)
			} else if tc.conflictAllowed && errors.Is(err, storage.ErrConflict) {
				_, commitErr := waiter.Execute(ctx, "COMMIT", nil)
				require.Error(t, commitErr, "a rejected write must fail the transaction")
			}
			stored, readErr := setup.Execute(t.Context(), observe, nil)
			require.NoError(t, readErr)
			if err != nil {
				require.True(t, tc.conflictAllowed, "unrelated writes must not reject a transaction: %v", err)
				require.ErrorIs(t, err, storage.ErrConflict)
				require.Equal(t, [][]any{{int64(-1)}}, stored.Rows, "retryable rejection must leave no stale write")
				key, readErr := setup.Execute(t.Context(), "MATCH (k:Doc {id:'key-b'}) RETURN k.taken", nil)
				require.NoError(t, readErr)
				require.Equal(t, [][]any{{int64(1)}}, key.Rows, "the rejected transaction's MERGE must roll back")
				for _, statement := range []string{"BEGIN", held, tc.writer, "COMMIT"} {
					_, retryErr := waiter.Execute(ctx, statement, nil)
					require.NoError(t, retryErr, "retry of %s", statement)
				}
				stored, readErr = setup.Execute(t.Context(), observe, nil)
				require.NoError(t, readErr)
			}
			require.Equal(t, [][]any{{tc.expected}}, stored.Rows, "an accepted write must include the matching publication")
		})
	}
}
