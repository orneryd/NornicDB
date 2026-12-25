package storage

import (
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestOpenRecoveryRestoresMissingAcceptedSchema(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{wal: true})
	wal := engine.bufferedCommitWAL
	NewWALEngine(engine, wal)
	ctx := t.Context()
	view := NewNamespacedEngine(engine, "test")
	_, err := view.CreateNode(ctx, &Node{ID: "existing", Labels: []string{"Person"}, Properties: map[string]any{"email": "one@example.test"}})
	require.NoError(t, err)
	require.NoError(t, engine.FlushWriteBehind(ctx))

	// Native data represents the older copy, before the schema was published.
	// The accepted definition survives in the newer journal.
	prior, err := EncodeSchemaDefinition(&SchemaDefinition{Constraints: []Constraint{
		{Name: "retired_key", Type: ConstraintNodeKey, Label: "Person", Properties: []string{"removed"}},
	}})
	require.NoError(t, err)
	_, err = wal.appendDecidingLargeRecord(OpSchemaDefinition, SnapshotSchema{Namespace: "test", Definition: prior}, "test", nil)
	require.NoError(t, err)
	definition, err := EncodeSchemaDefinition(&SchemaDefinition{Constraints: []Constraint{
		{Name: "unique_email", Type: ConstraintUnique, Label: "Person", Properties: []string{"email"}},
	}})
	require.NoError(t, err)
	_, err = wal.appendDecidingLargeRecord(OpSchemaDefinition, SnapshotSchema{Namespace: "test", Definition: definition}, "test", nil)
	require.NoError(t, err)

	sequence := wal.Sequence()
	_, err = RecoverBufferedCommitsAtOpen(engine, wal)
	require.NoError(t, err)
	_, err = RecoverBufferedCommitsAtOpen(engine, wal)
	require.NoError(t, err)
	require.Equal(t, sequence, wal.Sequence(), "recovery must not append to its source journal")
	_, err = view.CreateNode(ctx, &Node{ID: "duplicate", Labels: []string{"Person"}, Properties: map[string]any{"email": "one@example.test"}})
	require.Error(t, err, "accepted uniqueness constraint must be enforced on the reopened store")
}
