package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Observe the real stored-label reader without promoting a scoped capability
// that could bypass it. Both interfaces still delegate to the native store.
type schemaUniqueRefreshReader struct {
	storage.Engine
	storage.StoredEntityReader
	labels []string
}

func (r *schemaUniqueRefreshReader) StreamStoredNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	r.labels = append(r.labels, label)
	return r.StoredEntityReader.StreamStoredNodesByLabelProjected(ctx, label, properties, visit)
}

func TestCreateUniqueConstraintRefreshesOnlyItsLabel(t *testing.T) {
	fixture := newDDLPublicationFixture(t, "badger")
	ctx := t.Context()
	exec := fixture.executor()
	const oldLabel, newLabel, property = "ExistingUnique", "NewUnique", "key"
	seedDDLPopulation(t, exec, oldLabel, property, "old-a", "old-b")
	_, err := exec.Execute(ctx, "CREATE CONSTRAINT keep_unique FOR (n:ExistingUnique) REQUIRE n.key IS UNIQUE", nil)
	require.NoError(t, err)

	store := fixture.store.(*storage.NamespacedEngine)
	reader := &schemaUniqueRefreshReader{Engine: store, StoredEntityReader: store}
	scoped := NewStorageExecutor(reader)
	// The DDL execution owner performs real constraint validation, backfill
	// and value-cache preparation against the observed native reader.
	_, err = scoped.executeCreateConstraint(ctx, "CREATE CONSTRAINT make_unique FOR (n:NewUnique) REQUIRE n.key IS UNIQUE")
	require.NoError(t, err)
	require.NotEmpty(t, reader.labels, "new constraint must be prepared")
	require.NotContains(t, reader.labels, oldLabel, "an unrelated UNIQUE cache must not be rebuilt")
	require.Contains(t, reader.labels, newLabel)

	for _, check := range []struct {
		label, value string
		present      bool
	}{{oldLabel, "old-b", true}, {newLabel, "new-a", false}} {
		_, found, exists, complete, err := store.GetSchema().LookupUniqueConstraintValue(ctx, check.label, property, check.value)
		require.NoError(t, err)
		require.True(t, exists)
		require.True(t, complete)
		require.Equal(t, check.present, found)
	}
}
