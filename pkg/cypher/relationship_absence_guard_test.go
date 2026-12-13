package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A conditional write checks relationships already committed when its guard
// runs. The same pattern in an ordinary read still uses the pinned snapshot.
func TestGuardedRelationshipCreateAfterPeerCommit(t *testing.T) {
	const endpoints = "MATCH (a:A {k:'a2'}), (b:B {k:'b1'}) "
	for _, guard := range []string{"NOT (a)-[:LINK]->(b)", "NOT (b)<-[:LINK]-(a)", "NOT EXISTS { MATCH (a)-[:LINK]->(b) }"} {
		t.Run(guard, func(t *testing.T) {
			_, first, second := newTransactionSnapshotCountFixture(t)
			ctx := t.Context()
			count := func(e *StorageExecutor, query string) int64 { return transactionSnapshotCountScalar(t, e, ctx, query) }
			_, err := second.Execute(ctx, "BEGIN", nil)
			require.NoError(t, err)
			defer second.Execute(ctx, "ROLLBACK", nil)
			read := endpoints + "WHERE " + guard + " RETURN count(a)"
			write := endpoints + "WHERE " + guard + " CREATE (a)-[r:LINK]->(b) RETURN count(r)"
			require.EqualValues(t, 1, count(second, read))
			require.EqualValues(t, 1, count(first, write))
			require.EqualValues(t, 1, count(second, read))
			require.EqualValues(t, 0, count(second, write))
			require.EqualValues(t, 1, count(second, read))
			_, err = second.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			require.EqualValues(t, 1, count(first, "MATCH ()-[r:LINK]->() RETURN count(r)"))
		})
	}
}

// Like Neo4j, guarded CREATE does not reserve absent relationships the
// way MERGE does. A concurrent uncommitted edge is still invisible.
func TestGuardedRelationshipCreateWhilePeerUncommitted(t *testing.T) {
	_, first, second := newTransactionSnapshotCountFixture(t)
	ctx := t.Context()
	for _, e := range []*StorageExecutor{second, first} {
		_, err := e.Execute(ctx, "BEGIN", nil)
		require.NoError(t, err)
		defer e.Execute(ctx, "ROLLBACK", nil)
	}
	const write = "MATCH (a:A {k:'a2'}), (b:B {k:'b1'}) WHERE NOT (a)-[:LINK]->(b) CREATE (a)-[r:LINK]->(b) RETURN count(r)"
	for _, e := range []*StorageExecutor{first, second} {
		require.EqualValues(t, 1, transactionSnapshotCountScalar(t, e, ctx, write))
	}
	for _, e := range []*StorageExecutor{first, second} {
		_, err := e.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err)
	}
	require.EqualValues(t, 2, transactionSnapshotCountScalar(t, first, ctx, "MATCH ()-[r:LINK]->() RETURN count(r)"))
}
