package bolt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Only the new node targeted by the writer may join the pinned transaction.
// Reusing cached misses must neither hide the target nor advance the snapshot.
func TestBoltPeerCreatedPropertyWriteTarget(t *testing.T) {
	for _, op := range []string{"MATCH", "MERGE"} {
		t.Run(op, func(t *testing.T) {
			port, _ := nor213RelationshipStore(t, false)
			setup, writer := openBoltTestConn(t, port), openBoltTestConn(t, port)
			runBoltQueryWithParams(t, setup, "CREATE (:Other {id: 'before'})", nil)
			nor213BoltBegin(t, writer)
			require.Equal(t, [][]any{{"before"}}, runBoltQueryWithParams(t, writer, "MATCH (o:Other) RETURN o.id", nil))
			query := "MATCH (n:Entry {key:'p'}) RETURN count(n)"
			require.Equal(t, [][]any{{int64(0)}}, runBoltQueryWithParams(t, writer, query, nil))
			runBoltQueryWithParams(t, setup, "CREATE (:Entry {key:'p'}), (:Entry {key:'other'}), (:Other {id:'after'})", nil)
			require.Equal(t, [][]any{{int64(0)}}, runBoltQueryWithParams(t, writer, query, nil))
			stmt := op + " (n:Entry {key:'p'}) SET n.seen=true RETURN count(n)"
			require.Equal(t, [][]any{{int64(1)}}, runBoltQueryWithParams(t, writer, stmt, nil))
			require.Equal(t, [][]any{{"before"}}, runBoltQueryWithParams(t, writer, "MATCH (o:Other) RETURN o.id", nil))
			require.Equal(t, [][]any{{"p"}}, runBoltQueryWithParams(t, writer, "MATCH (n:Entry) RETURN n.key", nil))
			nor213BoltCommit(t, writer)
			require.Equal(t, [][]any{{int64(1), []any{true}}}, runBoltQueryWithParams(t, setup, "MATCH (n:Entry {key:'p'}) RETURN count(n), collect(n.seen)", nil))
		})
	}
}

func TestBoltIndexedPeerWriteTargetRollback(t *testing.T) {
	port, _ := nor213RelationshipStore(t, false)
	setup, writer := openBoltTestConn(t, port), openBoltTestConn(t, port)
	runBoltQueryWithParams(t, setup, "CREATE INDEX entry_key FOR (n:Entry) ON (n.key)", nil)
	runBoltQueryWithParams(t, setup, "CREATE (:Entry {key:'before', state:'old'})", nil)
	nor213BoltBegin(t, writer)
	before := "MATCH (n:Entry {key:'before'}) RETURN n.state"
	require.Equal(t, [][]any{{"old"}}, runBoltQueryWithParams(t, writer, before, nil))
	runBoltQueryWithParams(t, setup, "MATCH (n:Entry {key:'before'}) SET n.state='new'", nil)
	runBoltQueryWithParams(t, setup, "CREATE (:Entry {key:'p', group:1}), (:Entry {key:'p', group:2})", nil)
	require.Equal(t, [][]any{{int64(1)}}, runBoltQueryWithParams(t, writer,
		"MATCH (n:Entry {key:$key, group:1}) SET n.seen=true RETURN count(n)", map[string]any{"key": "p"}))
	require.Equal(t, [][]any{{"old"}}, runBoltQueryWithParams(t, writer, before, nil))
	require.Equal(t, [][]any{{int64(1)}}, runBoltQueryWithParams(t, writer, "MATCH (n:Entry {key:'p'}) RETURN count(n)", nil))
	require.NoError(t, SendRollback(t, writer))
	require.NoError(t, ReadSuccess(t, writer))
	require.Equal(t, [][]any{{int64(2), int64(0)}}, runBoltQueryWithParams(t, setup, "MATCH (n:Entry {key:'p'}) RETURN count(n), count(n.seen)", nil))
}
