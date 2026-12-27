package storage

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNodeUniqueConstraintHasNoDuplicateValueTable(t *testing.T) {
	if _, duplicate := reflect.TypeFor[UniqueConstraint]().FieldByName("values"); duplicate {
		t.Fatal("node uniqueness constraint retains the backing index values twice")
	}
}

func TestNodeUniqueBackingIndexDirtyMissFallsBackAndReopensComplete(t *testing.T) {
	options := BadgerOptions{DataDir: t.TempDir(), LowMemory: true}
	open := func() *BadgerEngine {
		engine, err := NewBadgerEngineWithOptions(options)
		require.NoError(t, err)
		t.Cleanup(func() { _ = engine.Close() })
		return engine
	}
	ctx := t.Context()
	engine := open()
	store := NewNamespacedEngine(engine, "test")
	schema := store.GetSchema()
	require.NoError(t, schema.AddUniqueConstraint("doc_id", "Doc", "id"))
	require.NoError(t, RefreshUniqueConstraintValuesForEngine(ctx, store, schema))
	node := &Node{ID: "original", Labels: []string{"Doc"}, Properties: map[string]any{"id": "stable"}}
	_, err := store.CreateNode(ctx, node)
	require.NoError(t, err)

	require.NoError(t, schema.PropertyIndexDelete("Doc", "id", "test:original", "stable"))
	_, found, constrained, complete, err := schema.LookupUniqueConstraintValue(ctx, "Doc", "id", "stable")
	require.NoError(t, err)
	require.True(t, constrained)
	require.False(t, found)
	require.False(t, complete)
	_, err = store.CreateNode(ctx, &Node{ID: "duplicate", Labels: []string{"Doc"}, Properties: node.Properties})
	var conflict *ConstraintViolationError
	require.ErrorAs(t, err, &conflict, "an untrusted miss cannot admit a duplicate stored value")
	require.NoError(t, engine.Close())

	engine = open()
	schema = NewNamespacedEngine(engine, "test").GetSchema()
	index, owns := schema.ConstraintPropertyIndex("doc_id")
	require.True(t, owns)
	require.Same(t, index, schema.uniqueConstraints[nodePropertyKey{"Doc", "id"}].index)
	holder, found, constrained, complete, err := schema.LookupUniqueConstraintValue(ctx, "Doc", "id", "stable")
	require.NoError(t, err)
	require.Equal(t, NodeID("test:original"), holder)
	require.True(t, found && constrained && complete)
}

func TestNodeUniqueHavingLegacyStandaloneIndexSurvivesStandaloneDrop(t *testing.T) {
	ctx := t.Context()
	engine := newIsolatedBadgerEngine(t)
	store := NewNamespacedEngine(engine, "test")
	schema := store.GetSchema()
	node := &Node{ID: "owner", Labels: []string{"Doc"}, Properties: map[string]any{"id": "stable"}}
	_, err := store.CreateNode(ctx, node)
	require.NoError(t, err)
	def := &SchemaDefinition{
		Constraints:     []Constraint{{Type: ConstraintUnique, Name: "unique_id", Label: "Doc", Properties: []string{"id"}}},
		PropertyIndexes: []SchemaPropertyIndexDef{{Name: "legacy_standalone", Label: "Doc", Properties: []string{"id"}}},
	}
	require.NoError(t, schema.ReplaceDefinitionDurable(ctx, store, def))
	legacy, found, err := schema.GetPropertyIndex(ctx, "Doc", "id")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "legacy_standalone", legacy.Name)

	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	view, err := tx.Schema(OrdinarySchemaChanges)
	require.NoError(t, err)
	require.NoError(t, view.DropIndex("legacy_standalone"))
	require.NoError(t, tx.StageSchemaChanges())
	require.NoError(t, tx.Commit())

	index, owns := schema.ConstraintPropertyIndex("unique_id")
	require.True(t, owns)
	require.Same(t, index, schema.uniqueConstraints[nodePropertyKey{"Doc", "id"}].index)
	require.Empty(t, legacy.values, "the retired standalone index does not keep the same postings")
	stale, available, err := schema.CompositeIndexLookupAvailable(ctx, legacy, []any{"stable"}, true)
	require.NoError(t, err)
	require.False(t, available, "a seek holding the retired index has to read storage")
	require.Empty(t, stale)
	holder, found, constrained, complete, err := schema.LookupUniqueConstraintValue(ctx, "Doc", "id", "stable")
	require.NoError(t, err)
	require.Equal(t, NodeID("test:owner"), holder)
	require.True(t, found && constrained && complete)
	done, err := index.LookupFull(ctx, "stable")
	require.NoError(t, err)
	require.Equal(t, []NodeID{"test:owner"}, done)
}
