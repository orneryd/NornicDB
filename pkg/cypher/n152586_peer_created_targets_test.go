package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestN152586PeerCreatedTargetWhereWriteMatchesInlineWrite(t *testing.T) {
	for _, scenario := range []struct {
		name, query string
		priorWrite  bool
	}{
		{name: "inline", query: "MATCH (n:Entry {key: 'p'}) SET n.seen = true RETURN count(n)"},
		{name: "where", query: "MATCH (n:Entry) WHERE n.key = 'p' SET n.seen = true RETURN count(n)"},
		{name: "where conjunction", query: "MATCH (n:Entry) WHERE n.key = 'p' AND n.kind = 'wanted' SET n.seen = true RETURN count(n)"},
		{name: "where beside inline", query: "MATCH (n:Entry {key: 'p'}) WHERE n.key = 'p' SET n.seen = true RETURN count(n)"},
		{name: "where with before set", query: "MATCH (n:Entry) WHERE n.key = 'p' WITH n SET n.seen = true RETURN count(n)"},
		{name: "with before set", query: "MATCH (n:Entry {key: 'p'}) WITH n SET n.seen = true RETURN count(n)"},
		{name: "renamed with before set", query: "MATCH (n:Entry {key: 'p'}) WITH n AS m SET m.seen = true RETURN count(m)"},
		{name: "after own write", query: "MATCH (n:Entry {key: 'p'}) SET n.seen = true RETURN count(n)", priorWrite: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "peer_target")
			writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			_, err := writer.Execute(t.Context(), "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(t.Context(), "ROLLBACK", nil) })
			_, err = writer.Execute(t.Context(), "MATCH (n:Entry) RETURN count(n)", nil)
			require.NoError(t, err)
			_, err = peer.Execute(t.Context(), "CREATE (:Entry {key:'p', kind:'wanted'})", nil)
			require.NoError(t, err)
			before, err := writer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, before.Rows, "ordinary reads keep the transaction snapshot")
			if scenario.priorWrite {
				_, err = writer.Execute(t.Context(), "CREATE (:Other {key:'own'})", nil)
				require.NoError(t, err)
			}
			result, err := writer.Execute(t.Context(), scenario.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}}, result.Rows)
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err)
			verified, err := peer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN n.seen", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{true}}, verified.Rows)
		})
	}
}

func TestN152586PeerCreatedTargetMergeAndDelete(t *testing.T) {
	for _, scenario := range []struct {
		name, query string
		wantCount   int64
		priorWrite  bool
	}{
		{name: "merge without set", query: "MERGE (n:Entry {key:'p'}) RETURN count(n)", wantCount: 1},
		{name: "merge after own write", query: "MERGE (n:Entry {key:'p'}) RETURN count(n)", wantCount: 1, priorWrite: true},
		{name: "on create set sees peer", query: "MERGE (n:Entry {key:'p'}) ON CREATE SET n.created=true RETURN count(n)", wantCount: 1},
		{name: "delete", query: "MATCH (n:Entry {key:'p'}) DELETE n RETURN count(n)", wantCount: 0},
		{name: "where delete", query: "MATCH (n:Entry) WHERE n.key='p' DELETE n RETURN count(n)", wantCount: 0},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "peer_target")
			writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			_, err := writer.Execute(t.Context(), "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(t.Context(), "ROLLBACK", nil) })
			_, err = writer.Execute(t.Context(), "MATCH (n:Entry) RETURN count(n)", nil)
			require.NoError(t, err)
			_, err = peer.Execute(t.Context(), "CREATE (:Entry {key:'p'})", nil)
			require.NoError(t, err)
			before, err := writer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, before.Rows, "ordinary reads keep the transaction snapshot")
			if scenario.priorWrite {
				_, err = writer.Execute(t.Context(), "CREATE (:Other {key:'own'})", nil)
				require.NoError(t, err)
			}
			result, err := writer.Execute(t.Context(), scenario.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}}, result.Rows)
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err)
			verified, err := peer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{scenario.wantCount}}, verified.Rows)
			if scenario.name == "on create set sees peer" {
				created, err := peer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN n.created", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{nil}}, created.Rows, "a matched peer node must not take ON CREATE SET")
			}
		})
	}
}

func TestN152586PeerCreatedIndexedWhereWrite(t *testing.T) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "peer_indexed")
	writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	_, err := peer.Execute(t.Context(), "CREATE INDEX entry_key IF NOT EXISTS FOR (n:Entry) ON (n.key)", nil)
	require.NoError(t, err)
	_, err = writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(t.Context(), "ROLLBACK", nil) })
	_, err = writer.Execute(t.Context(), "MATCH (n:Entry) RETURN count(n)", nil)
	require.NoError(t, err)
	_, err = peer.Execute(t.Context(), "CREATE (:Entry {key:'p'}), (:Entry {key:'q'})", nil)
	require.NoError(t, err)
	result, err := writer.Execute(t.Context(), "MATCH (n:Entry) WHERE n.key='p' SET n.seen=true RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, result.Rows)
	_, err = writer.Execute(t.Context(), "COMMIT", nil)
	require.NoError(t, err)
	verified, err := peer.Execute(t.Context(), "MATCH (n:Entry) RETURN n.key,n.seen ORDER BY n.key", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"p", true}, {"q", nil}}, verified.Rows)
}

func TestN152586PeerCreatedAfterOwnWrite(t *testing.T) {
	for _, query := range []string{
		"MATCH (n:Entry) WHERE n.key='p' SET n.seen=true RETURN count(n)",
		"MERGE (n:Entry {key:'p'}) RETURN count(n)",
	} {
		t.Run(query, func(t *testing.T) {
			engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "peer_after_own")
			writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			_, err := writer.Execute(t.Context(), "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(t.Context(), "ROLLBACK", nil) })
			_, err = writer.Execute(t.Context(), "MATCH (n:Entry) RETURN count(n)", nil)
			require.NoError(t, err)
			_, err = writer.Execute(t.Context(), "CREATE (:Other {key:'own'})", nil)
			require.NoError(t, err)
			_, err = peer.Execute(t.Context(), "CREATE (:Entry {key:'p'})", nil)
			require.NoError(t, err)
			result, err := writer.Execute(t.Context(), query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}}, result.Rows)
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err)
			final, err := peer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}}, final.Rows)
		})
	}
}

func TestN152586PeerCreatedWriteRollbackKeepsPeerNode(t *testing.T) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "peer_target")
	writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	_, err := writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	_, err = writer.Execute(t.Context(), "MATCH (n:Entry) RETURN count(n)", nil)
	require.NoError(t, err)
	_, err = peer.Execute(t.Context(), "CREATE (:Entry {key:'p'})", nil)
	require.NoError(t, err)
	_, err = writer.Execute(t.Context(), "MATCH (n:Entry) WHERE n.key='p' SET n.seen=true", nil)
	require.NoError(t, err)
	_, err = writer.Execute(t.Context(), "ROLLBACK", nil)
	require.NoError(t, err)
	verified, err := peer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN n.seen", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{nil}}, verified.Rows)
}

func TestN152586PriorWriteDoesNotAdvanceLaterReadOnlyMatch(t *testing.T) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(t), "peer_snapshot")
	writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	peer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
	_, err := writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(t.Context(), "ROLLBACK", nil) })
	_, err = writer.Execute(t.Context(), "MATCH (n:Entry) RETURN count(n)", nil)
	require.NoError(t, err)
	_, err = peer.Execute(t.Context(), "CREATE (:Entry {key:'p'})", nil)
	require.NoError(t, err)
	_, err = writer.Execute(t.Context(), "CREATE (:Other {key:'own'})", nil)
	require.NoError(t, err)
	read, err := writer.Execute(t.Context(), "MATCH (n:Entry {key:'p'}) RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(0)}}, read.Rows)
}

func TestN152586PeerDiscoveryRequiresProvenMutation(t *testing.T) {
	set := composedPipelineClause(t.Context(), pipelineClauseSet, "SET n.seen=true")
	require.True(t, matchNodeHasDirectWrite(t.Context(), "n", []pipelineClause{set}))
	require.False(t, matchNodeHasDirectWrite(t.Context(), "n", []pipelineClause{
		composedPipelineClause(t.Context(), pipelineClauseCall, "CALL no.such.procedure()"), set,
	}), "an opaque call cannot authorize write-current visibility")
	require.False(t, matchNodeHasDirectWrite(t.Context(), "n", []pipelineClause{
		composedPipelineClause(t.Context(), pipelineClauseReturn, "RETURN n"),
	}))
}

func BenchmarkN152586ExplicitWriterWithoutPeerCommit(b *testing.B) {
	engine := storage.NewNamespacedEngine(newTestMemoryEngine(b), "peer_writer_bench")
	for i := 0; i < 500; i++ {
		_, err := engine.CreateNode(b.Context(), &storage.Node{
			ID:         storage.NodeID(fmt.Sprintf("entry-%d", i)),
			Labels:     []string{"Entry"},
			Properties: map[string]any{"key": fmt.Sprintf("k%d", i)},
		})
		if err != nil {
			b.Fatal(err)
		}
	}
	for _, scenario := range []struct{ name, query string }{
		{name: "where_set", query: "MATCH (n:Entry) WHERE n.key='k499' SET n.seen=$v RETURN count(n)"},
		{name: "merge_existing", query: "MERGE (n:Entry {key:'k499'}) RETURN count(n)"},
	} {
		b.Run(scenario.name, func(b *testing.B) {
			writer := NewStorageExecutor(engine, QueryCachePolicy{MaxEntries: 0})
			params := map[string]any{"v": int64(0)}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := writer.Execute(b.Context(), "BEGIN", nil); err != nil {
					b.Fatal(err)
				}
				if _, err := writer.Execute(b.Context(), "MATCH (n:Entry {key:'k0'}) RETURN n.key", nil); err != nil {
					b.Fatal(err)
				}
				params["v"] = int64(i + 1)
				result, err := writer.Execute(b.Context(), scenario.query, params)
				if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(1) {
					b.Fatalf("writer query: rows=%v err=%v", result.Rows, err)
				}
				if _, err := writer.Execute(b.Context(), "COMMIT", nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
