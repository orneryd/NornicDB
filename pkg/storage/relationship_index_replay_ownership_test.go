package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRelationshipEqualityIndexRecoversBufferedCascade(t *testing.T) {
	ctx := t.Context()
	options := writeBehindTestOptions{dataDir: t.TempDir(), wal: true}
	engine := newWriteBehindTestEngine(t, time.Hour, options)
	scope := NewNamespacedEngine(engine, "test")
	for _, id := range []NodeID{"start", "end", "other"} {
		_, err := scope.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	schema := scope.GetSchema()
	require.NoError(t, schema.AddRangeIndexForEntity("t_id", "T", []string{"id"}, ConstraintEntityRelationship))
	require.NoError(t, schema.AddConstraint(Constraint{
		Name: "t_key", Type: ConstraintRelationshipKey, EntityType: ConstraintEntityRelationship,
		Label: "T", Properties: []string{"key", "revision"},
	}))
	require.NoError(t, scope.CreateEdge(ctx, &Edge{ID: "retired", StartNode: "start", EndNode: "end", Type: "T",
		Properties: map[string]any{"id": int64(1), "key": "stable", "revision": int64(2)}}))
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"key", "revision"}))
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"id"}))
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.SetImplicit(true))
	require.NoError(t, tx.DeleteGraphNode(ctx, "test:start", CascadeEdges))
	require.NoError(t, tx.Commit())
	require.True(t, tx.AcknowledgedBuffered())

	func() {
		engine.writeBehind.mu.RLock()
		defer engine.writeBehind.mu.RUnlock()
		commits := engine.writeBehind.queue.ActiveLocked().commits
		require.NotEmpty(t, commits)
		for _, op := range commits[len(commits)-1].ops {
			require.Empty(t, op.cascadeEdges, "physical replay retains only the cascaded IDs")
		}
	}()

	crashClose(t, engine, engine.bufferedCommitWAL)
	recovered := newWriteBehindTestEngine(t, time.Hour, options)
	require.Len(t, recovered.relationshipUniqueIndexes.entries, 2, "the persisted schema prebuilds both indexes from the old physical edge")
	_, err = RecoverBufferedCommits(recovered, recovered.bufferedCommitWAL)
	require.NoError(t, err)
	scope = NewNamespacedEngine(recovered, "test")
	schema = scope.GetSchema()
	for _, probe := range []struct {
		properties []string
		old        []any
	}{{[]string{"id"}, []any{int64(1)}}, {[]string{"key", "revision"}, []any{"stable", int64(2)}}} {
		key := relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey(probe.properties)}
		idx := recovered.relationshipUniqueIndexes.entries[key]
		require.NotNil(t, idx)
		found, err := idx.index.LookupFull(ctx, probe.old...)
		require.NoError(t, err)
		require.Empty(t, found, "replay retires the posting even before a body-level filter could hide it")
	}
	require.NoError(t, scope.CreateEdge(ctx, &Edge{ID: "replacement", StartNode: "other", EndNode: "end", Type: "T",
		Properties: map[string]any{"id": int64(1), "key": "stable", "revision": int64(2)}}))
	require.NoError(t, schema.DropIndex("t_id"))
	rangeKey := relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"id"})}
	require.Nil(t, recovered.relationshipUniqueIndexes.entries[rangeKey])
	require.NoError(t, schema.AddRangeIndexForEntity("t_id", "T", []string{"id"}, ConstraintEntityRelationship))
	require.NoError(t, recovered.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"id"}))
	found, indexed, err := scope.LookupEdgesByPropertyEquality(ctx, "T", []string{"id"}, []any{int64(1)})
	require.NoError(t, err)
	require.True(t, indexed)
	require.Len(t, found, 1)
	require.Equal(t, EdgeID("replacement"), found[0].ID)
}
