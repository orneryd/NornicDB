package storage

import (
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"reflect"
	"sync"
	"testing"
	"time"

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
		engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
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

	// Hold the retiring index while one check selects it and the schema
	// commit waits to transfer its map. Writer priority transfers the map
	// before the check can read, so the check must select the new owner.
	legacy.mu.Lock()
	var release sync.Once
	defer release.Do(legacy.mu.Unlock)
	checkCtx := &indexWaitContext{Context: ctx, entered: make(chan struct{})}
	checked := make(chan error, 1)
	go func() { checked <- schema.CheckUniqueConstraint(checkCtx, "Doc", "id", "stable", "replacement") }()
	select {
	case <-checkCtx.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("UNIQUE check never reached the retiring index")
	}
	committed := make(chan error, 1)
	go func() { committed <- tx.Commit() }()
	require.Eventually(t, func() bool {
		legacy.mu.mu.Lock()
		defer legacy.mu.mu.Unlock()
		return legacy.mu.waitingWriters != 0
	}, 5*time.Second, time.Millisecond, "the schema commit never reached the posting transfer")
	release.Do(legacy.mu.Unlock)
	select {
	case err := <-committed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the schema commit did not publish the replacement index")
	}
	select {
	case err := <-checked:
		require.Error(t, err, "a retired UNIQUE index cannot clear the known owner's claim")
	case <-time.After(5 * time.Second):
		t.Fatal("the UNIQUE check failed to reselect the replacement index")
	}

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
