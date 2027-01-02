package storage

import (
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// The pointer GetFulltextIndex returns stands for one declaration: every other change of
// the schema and a rollback leave it, and DROP with CREATE makes another one, also in
// one transaction and with the same definition.
func TestFulltextDeclarationIdentity(t *testing.T) {
	base := fixtureowner.Track(t, NewMemoryEngine(), ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	store := NewNamespacedEngine(base, "main")
	declared := func(name string) *FulltextIndex {
		index, _ := store.GetSchema().GetFulltextIndex(name)
		return index
	}
	change := func(commit bool, work func(schema *SchemaManager)) {
		t.Helper()
		tx, err := base.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		require.NoError(t, tx.SetNamespace("main"))
		schema, err := tx.Schema(OrdinarySchemaChanges)
		require.NoError(t, err)
		work(schema)
		require.NoError(t, tx.StageSchemaChanges())
		if commit {
			require.NoError(t, tx.Commit())
		} else {
			require.NoError(t, tx.Rollback())
		}
	}
	add := func(schema *SchemaManager, name string, properties ...string) {
		require.NoError(t, schema.AddFulltextIndex(name, []string{"Doc"}, properties, ConstraintEntityNode))
	}
	change(true, func(schema *SchemaManager) { add(schema, "docs", "text"); add(schema, "titles", "title") })
	docs, titles := declared("docs"), declared("titles")
	require.NotNil(t, docs)
	require.NotNil(t, titles)
	change(true, func(schema *SchemaManager) { add(schema, "more", "text") })
	change(true, func(schema *SchemaManager) { require.NoError(t, schema.DropIndex("more")) })
	again := func(schema *SchemaManager) { require.NoError(t, schema.DropIndex("docs")); add(schema, "docs", "text") }
	change(false, again)
	require.Same(t, docs, declared("docs"))
	require.Same(t, titles, declared("titles"))
	change(true, again)
	require.Equal(t, docs.Properties, declared("docs").Properties)
	require.NotSame(t, docs, declared("docs"), "declared anew with the same definition")
	require.Same(t, titles, declared("titles"))
	docs = declared("docs")

	// The whole schema is replaced: what is equal stays what it is.
	definition, err := store.GetSchema().ExportDefinition(t.Context())
	require.NoError(t, err)
	for i := range definition.FulltextIndexes {
		if definition.FulltextIndexes[i].Name == "titles" {
			definition.FulltextIndexes[i].Properties = []string{"title", "text"}
		}
	}
	require.NoError(t, store.GetSchema().ReplaceDefinitionDurable(t.Context(), store, definition))
	require.Same(t, docs, declared("docs"))
	require.NotSame(t, titles, declared("titles"))
}
