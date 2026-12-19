package storage

import (
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// A recovered snapshot's rebuilt equality indexes must file each stored node
// under the storage ID later writes and constraint validation use. A
// namespace-stripped ID is invisible to the store and is filed a second time
// under the full ID by the next change, producing duplicate lookups.
func TestRecoveryRebuildsEqualityIndexesWithStorageNodeIDs(t *testing.T) {
	cleanup := config.WithWALEnabled()
	defer cleanup()
	ctx := t.Context()

	source := newTestMemoryEngine(t)
	walDir := filepath.Join(t.TempDir(), "wal")
	journal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	space := NewNamespacedEngine(source, "test")
	for _, node := range []*Node{
		{ID: "plain-1", Labels: []string{"Plain"}, Properties: map[string]any{"k": int64(1), "v": "old"}},
		{ID: "pair-1", Labels: []string{"Pair"}, Properties: map[string]any{"a": int64(1), "b": int64(2)}},
		{ID: "comp-1", Labels: []string{"Comp"}, Properties: map[string]any{"a": int64(1), "b": int64(2)}},
	} {
		_, err = space.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, space.GetSchema().ReplaceDefinitionDurable(ctx, space, &SchemaDefinition{
		Constraints: []Constraint{
			{Name: "plain_key", Type: ConstraintNodeKey, Label: "Plain", Properties: []string{"k"}},
			{Name: "pair_key", Type: ConstraintNodeKey, Label: "Pair", Properties: []string{"a", "b"}},
			{Name: "comp_unique", Type: ConstraintUnique, Label: "Comp", Properties: []string{"a", "b"}},
		},
	}))
	snapshot := filepath.Join(t.TempDir(), "snapshot.nds")
	require.NoError(t, SaveStreamingSnapshot(ctx, source, snapshot, SnapshotOptions{Sequence: journal.Sequence()}))
	require.NoError(t, journal.Close())

	destination := newTestMemoryEngine(t)
	_, _, err = RecoverIntoEngine(ctx, destination, walDir, snapshot)
	require.NoError(t, err)
	rebuilt := destination.GetSchemaForNamespace("test")
	recovered := NewNamespacedEngine(destination, "test")

	ids, err := rebuilt.PropertyIndexLookup(ctx, "Plain", "k", int64(1))
	require.NoError(t, err)
	require.Equal(t, []NodeID{"test:plain-1"}, ids, "rebuilt equality index must file the stored node ID")

	var pairIndex *CompositeIndex
	for _, idx := range rebuilt.GetCompositeIndexesForLabel("Pair") {
		if idx != nil && len(idx.Properties) == 2 && idx.Properties[0] == "a" && idx.Properties[1] == "b" {
			pairIndex = idx
			break
		}
	}
	require.NotNil(t, pairIndex, "NODE KEY on two properties must own an equality index")
	pairIDs, err := rebuilt.CompositeIndexLookup(ctx, pairIndex, []interface{}{int64(1), int64(2)}, true)
	require.NoError(t, err)
	require.Equal(t, []NodeID{"test:pair-1"}, pairIDs, "rebuilt composite index must file the stored node ID")

	for _, duplicate := range []*Node{
		{ID: "plain-2", Labels: []string{"Plain"}, Properties: map[string]any{"k": int64(1)}},
		{ID: "pair-2", Labels: []string{"Pair"}, Properties: map[string]any{"a": int64(1), "b": int64(2)}},
		{ID: "comp-2", Labels: []string{"Comp"}, Properties: map[string]any{"a": int64(1), "b": int64(2)}},
	} {
		_, err = recovered.CreateNode(ctx, duplicate)
		require.Error(t, err, "recovered constraints must refuse %s", duplicate.ID)
	}

	node, err := recovered.GetNode(ctx, "plain-1")
	require.NoError(t, err)
	node.Properties["v"] = "new"
	require.NoError(t, recovered.UpdateNode(ctx, NodeUpdateRequest{After: node}))
	ids, err = rebuilt.PropertyIndexLookup(ctx, "Plain", "k", int64(1))
	require.NoError(t, err)
	require.Equal(t, []NodeID{"test:plain-1"}, ids, "an update must not duplicate the recovered posting")
}

// Schema changes committed through a database-manager decorator's direct
// publication carry the transaction's journal admission, so recovery replays
// the post-snapshot definitions instead of losing them.
func TestRecoveryKeepsDirectlyPublishedSchemaChanges(t *testing.T) {
	cleanup := config.WithWALEnabled()
	defer cleanup()
	ctx := t.Context()

	source := newTestMemoryEngine(t)
	walDir := filepath.Join(t.TempDir(), "wal")
	journal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	wrapper := NewWALEngine(source, journal)
	space := NewNamespacedEngine(wrapper, "test")
	_, err = space.CreateNode(ctx, &Node{
		ID:         "one",
		Labels:     []string{"Person"},
		Properties: map[string]any{"name": "alice", "age": int64(30), "email": "alice@example.com"},
	})
	require.NoError(t, err)
	require.NoError(t, space.GetSchema().AddPropertyIndex("person_name", "Person", []string{"name"}))
	snapshot := filepath.Join(t.TempDir(), "snapshot.nds")
	require.NoError(t, SaveStreamingSnapshot(ctx, source, snapshot, SnapshotOptions{Sequence: journal.Sequence()}))

	publishSchema := func(name string, change func(*SchemaManager) error) {
		t.Helper()
		tx, err := space.GetSchema().BeginSchemaTransaction(ctx, wrapper.BeginTransaction)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		require.NoError(t, tx.SetNamespace("test"))
		view, err := tx.Schema(OrdinarySchemaChanges)
		require.NoError(t, err)
		require.NoError(t, change(view), name)
		require.NoError(t, tx.StageSchemaChanges(), name)
		// A database decorator publishes a transaction without entity writes
		// directly, bypassing WALEngine.CommitTransaction.
		require.NoError(t, tx.PublishCommit(ctx, CommitPublication{}), name)
	}
	publishSchema("late range index", func(view *SchemaManager) error {
		return view.AddRangeIndex("late_range", "Person", "age")
	})
	publishSchema("late unique constraint", func(view *SchemaManager) error {
		return view.AddUniqueConstraint("late_unique", "Person", "email")
	})
	publishSchema("late vector index", func(view *SchemaManager) error {
		return view.AddVectorIndex("late_vector", "Person", "vec", 2, "cosine", ConstraintEntityNode)
	})
	publishSchema("drop snapshot index", func(view *SchemaManager) error {
		return view.DropIndex("person_name")
	})
	_, err = space.CreateNode(ctx, &Node{ID: "two", Labels: []string{"Person"}, Properties: map[string]any{"name": "bob"}})
	require.NoError(t, err)
	_, err = space.CreateNode(ctx, &Node{ID: "three", Labels: []string{"Person"}, Properties: map[string]any{"name": "carol"}})
	require.NoError(t, err)
	require.NoError(t, journal.Close())

	destination := newTestMemoryEngine(t)
	_, _, err = RecoverIntoEngine(ctx, destination, walDir, snapshot)
	require.NoError(t, err)
	definition, err := destination.GetSchemaForNamespace("test").ExportDefinition(ctx)
	require.NoError(t, err)

	constraints := map[string]bool{}
	for _, constraint := range definition.Constraints {
		constraints[constraint.Name] = true
	}
	require.True(t, constraints["late_unique"], "post-snapshot unique constraint must be recovered")
	rangeIndexes := map[string]bool{}
	for _, idx := range definition.RangeIndexes {
		rangeIndexes[idx.Name] = true
	}
	require.True(t, rangeIndexes["late_range"], "post-snapshot range index must be recovered")
	vectorIndexes := map[string]bool{}
	for _, idx := range definition.VectorIndexes {
		vectorIndexes[idx.Name] = true
	}
	require.True(t, vectorIndexes["late_vector"], "post-snapshot vector index must be recovered")
	propertyIndexes := map[string]bool{}
	for _, idx := range definition.PropertyIndexes {
		propertyIndexes[idx.Name] = true
	}
	require.False(t, propertyIndexes["person_name"], "post-snapshot drop must not resurrect the dropped index")

	recovered := NewNamespacedEngine(destination, "test")
	for _, node := range []*Node{
		{ID: "two", Labels: []string{"Person"}, Properties: map[string]any{"name": "bob"}},
		{ID: "three", Labels: []string{"Person"}, Properties: map[string]any{"name": "carol"}},
	} {
		_, err = recovered.GetNode(ctx, node.ID)
		require.NoError(t, err)
	}
	_, err = recovered.CreateNode(ctx, &Node{ID: "four", Labels: []string{"Person"}, Properties: map[string]any{"name": "dave", "email": "alice@example.com"}})
	require.Error(t, err, "recovered unique constraint must refuse a duplicate")
}
