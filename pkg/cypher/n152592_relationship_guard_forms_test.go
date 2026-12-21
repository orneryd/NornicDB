package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestN152592GuardedRelationshipCreateAfterPeerCommit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
	}{
		{
			name: "pattern predicate control",
			query: "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) WHERE NOT (a)-[:LINK]->(b) CREATE (a)-[r:LINK]->(b) RETURN count(r)",
		},
		{
			name: "optional match null guard",
			query: "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) OPTIONAL MATCH (a)-[x:LINK]->(b) WITH a,b,x WHERE x IS NULL CREATE (a)-[r:LINK]->(b) RETURN count(r)",
		},
		{
			name: "optional match count guard",
			query: "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) OPTIONAL MATCH (a)-[x:LINK]->(b) WITH a,b,count(x) AS n WHERE n = 0 CREATE (a)-[r:LINK]->(b) RETURN count(r)",
		},
		{
			name: "pattern comprehension size guard",
			query: "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) WHERE size([(a)-[:LINK]->(b) | 1]) = 0 CREATE (a)-[r:LINK]->(b) RETURN count(r)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "relationship_guard")
			writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			_, err := peer.Execute(t.Context(), "CREATE (:Entry {key:'a'}), (:Entry {key:'b'})", nil)
			require.NoError(t, err)
			_, err = writer.Execute(t.Context(), "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(t.Context(), "ROLLBACK", nil) })
			_, err = writer.Execute(t.Context(), "MATCH (a:Entry {key:'a'}) OPTIONAL MATCH (a)-[r:LINK]->(:Entry {key:'b'}) RETURN count(r)", nil)
			require.NoError(t, err)
			_, err = peer.Execute(t.Context(), "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) CREATE (a)-[:LINK]->(b)", nil)
			require.NoError(t, err)
			pinned, err := writer.Execute(t.Context(), "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) RETURN size([(a)-[:LINK]->(b) | 1])", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, pinned.Rows, "a read-only comprehension keeps the snapshot")
			result, err := writer.Execute(t.Context(), tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, result.Rows)
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err)
			final, err := peer.Execute(t.Context(), "MATCH (a:Entry {key:'a'})-[r:LINK]->(:Entry {key:'b'}) RETURN count(r)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}}, final.Rows)
		})
	}
}

func TestN152592UnrelatedOptionalMatchKeepsSnapshotDuringWrite(t *testing.T) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "relationship_guard_control")
	writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	_, err := peer.Execute(t.Context(), "CREATE (:Entry {key:'a'}), (:Entry {key:'b'})", nil)
	require.NoError(t, err)
	_, err = writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(t.Context(), "ROLLBACK", nil) })
	_, err = writer.Execute(t.Context(), "MATCH (a:Entry {key:'a'}) RETURN count(a)", nil)
	require.NoError(t, err)
	_, err = peer.Execute(t.Context(), "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) CREATE (a)-[:LINK]->(b)", nil)
	require.NoError(t, err)
	result, err := writer.Execute(t.Context(), "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) OPTIONAL MATCH (a)-[x:LINK]->(b) WITH a,b,x WHERE a.key='a' CREATE (:Marker) RETURN count(x)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(0)}}, result.Rows, "a relationship read unrelated to the write guard keeps the snapshot")
}
