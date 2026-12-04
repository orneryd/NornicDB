package storage

import (
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// A rebuild must recover definitions at the snapshot cut and definitions
// acknowledged afterwards. Derived index and uniqueness state can then be
// rebuilt from the recovered entities rather than silently disappearing.
func TestRecoveryRetainsSnapshotAndPostSnapshotSchema(t *testing.T) {
	cleanup := config.WithWALEnabled()
	defer cleanup()
	ctx := t.Context()
	source := newTestMemoryEngine(t)
	walDir := filepath.Join(t.TempDir(), "wal")
	journal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	wrapper := NewWALEngine(source, journal)
	space := NewNamespacedEngine(wrapper, "test")
	_, err = space.CreateNode(ctx, &Node{ID: "one", Labels: []string{"Doc"}, Properties: map[string]any{"id": "one", "kind": "text"}})
	require.NoError(t, err)
	schema := space.GetSchema()
	require.NoError(t, schema.ReplaceDefinitionDurable(ctx, space, &SchemaDefinition{
		Constraints:     []Constraint{{Name: "doc_id", Type: ConstraintUnique, Label: "Doc", Properties: []string{"id"}, OwnedIndex: "doc_id"}},
		PropertyIndexes: []SchemaPropertyIndexDef{{Name: "doc_kind", Label: "Doc", Properties: []string{"kind"}}},
	}))
	snapshot := filepath.Join(t.TempDir(), "snapshot.nds")
	require.NoError(t, SaveStreamingSnapshot(ctx, source, snapshot, SnapshotOptions{Sequence: journal.Sequence()}))
	require.NoError(t, schema.ReplaceDefinitionDurable(ctx, space, &SchemaDefinition{
		Constraints: []Constraint{{Name: "doc_id", Type: ConstraintUnique, Label: "Doc", Properties: []string{"id"}, OwnedIndex: "doc_id"}},
		PropertyIndexes: []SchemaPropertyIndexDef{
			{Name: "doc_kind", Label: "Doc", Properties: []string{"kind"}},
			{Name: "doc_id_late", Label: "Doc", Properties: []string{"id"}},
		},
	}))
	// Exercise the transaction-only DDL writer as well as the direct schema
	// persister: both are public routes to a post-snapshot definition.
	tx, err := schema.BeginSchemaTransaction(ctx, wrapper.BeginTransaction)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	view, err := tx.Schema(OrdinarySchemaChanges)
	require.NoError(t, err)
	require.NoError(t, view.AddPropertyIndex("doc_late_tx", "Doc", []string{"other"}))
	require.NoError(t, tx.StageSchemaChanges())
	require.NoError(t, wrapper.CommitTransaction(ctx, tx))
	require.NoError(t, journal.Close())

	destination := newTestMemoryEngine(t)
	_, _, err = RecoverIntoEngine(ctx, destination, walDir, snapshot)
	require.NoError(t, err)
	definition, err := destination.GetSchemaForNamespace("test").ExportDefinition(ctx)
	require.NoError(t, err)
	require.Len(t, definition.Constraints, 1, "recovered UNIQUE constraint")
	require.Len(t, definition.PropertyIndexes, 3, "indexes created after snapshot on direct and transaction routes")
	require.Error(t, destination.GetSchemaForNamespace("test").CheckUniqueConstraint(ctx, "Doc", "id", "one", "test:another"))
}

func TestRecoveryDoesNotResurrectDroppedNamespace(t *testing.T) {
	cleanup := config.WithWALEnabled()
	defer cleanup()
	ctx := t.Context()
	source := newTestMemoryEngine(t)
	walDir := filepath.Join(t.TempDir(), "wal")
	journal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	wrapper := NewWALEngine(source, journal)
	space := NewNamespacedEngine(wrapper, "retired")
	_, err = space.CreateNode(ctx, &Node{ID: "one", Labels: []string{"Doc"}, Properties: map[string]any{"id": "one"}})
	require.NoError(t, err)
	require.NoError(t, space.GetSchema().ReplaceDefinitionDurable(ctx, space, &SchemaDefinition{
		Constraints: []Constraint{{Name: "doc_id", Type: ConstraintUnique, Label: "Doc", Properties: []string{"id"}, OwnedIndex: "doc_id"}},
	}))
	snapshot := filepath.Join(t.TempDir(), "snapshot.nds")
	require.NoError(t, SaveStreamingSnapshot(ctx, source, snapshot, SnapshotOptions{Sequence: journal.Sequence()}))
	_, _, err = wrapper.DeleteByPrefix("retired:")
	require.NoError(t, err)
	require.NoError(t, journal.Close())
	destination := newTestMemoryEngine(t)
	_, _, err = RecoverIntoEngine(ctx, destination, walDir, snapshot)
	require.NoError(t, err)
	_, err = NewNamespacedEngine(destination, "retired").GetNode(ctx, "one")
	require.ErrorIs(t, err, ErrNotFound)
	definition, err := destination.GetSchemaForNamespace("retired").ExportDefinition(ctx)
	require.NoError(t, err)
	require.Empty(t, definition.Constraints)
}
