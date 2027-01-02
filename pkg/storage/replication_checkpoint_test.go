package storage

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplicationCheckpointInstallsGraphAndSchemaAtVerifiedCut(t *testing.T) {
	ctx := t.Context()
	source, native := newSchemaSnapshotOwner(t)
	graph := NewNamespacedEngine(source, "test")
	_, err := graph.CreateNode(ctx, &Node{
		ID: "kept", Labels: []string{"Doc"}, Properties: map[string]any{"name": "one"},
	})
	require.NoError(t, err)
	_, err = graph.CreateNode(ctx, &Node{ID: "target", Labels: []string{"Destination"}})
	require.NoError(t, err)
	require.NoError(t, graph.CreateEdge(ctx, &Edge{ID: "edge", StartNode: "kept", EndNode: "target", Type: "LINKS"}))
	require.NoError(t, native.GetSchemaForNamespace("test").AddUniqueConstraint("doc_name", "Doc", "name"))

	var payload bytes.Buffer
	key := bytes.Repeat([]byte{42}, SnapshotEncryptionKeySize)
	checkpoint, err := source.WriteReplicationCheckpoint(ctx, &payload, SnapshotOptions{EncryptionKey: key})
	require.NoError(t, err)
	require.Positive(t, checkpoint.Sequence)
	_, err = graph.CreateNode(ctx, &Node{ID: "after", Labels: []string{"Doc"}})
	require.NoError(t, err)
	require.NoError(t, native.GetSchemaForNamespace("test").AddPropertyIndex("late_index", "Doc", []string{"late"}))

	dir := t.TempDir()
	destination, err := NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, WriteBehind: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = destination.Close() })

	badManifest := checkpoint
	badManifest.SHA256[0] ^= 1
	_, err = InstallReplicationCheckpoint(ctx, destination, bytes.NewReader(payload.Bytes()), key, badManifest)
	require.ErrorContains(t, err, "sequence or digest")
	_, err = destination.GetNode(ctx, "test:kept")
	require.ErrorIs(t, err, ErrNotFound)

	metadata, err := InstallReplicationCheckpoint(ctx, destination, bytes.NewReader(payload.Bytes()), key, checkpoint)
	require.NoError(t, err)
	require.Equal(t, checkpoint.Sequence, metadata.Sequence)
	_, err = InstallReplicationCheckpoint(ctx, destination, bytes.NewReader(payload.Bytes()), key, checkpoint)
	require.ErrorContains(t, err, "empty graph and schema")
	require.NoError(t, destination.Close())

	reopened, err := NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, WriteBehind: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	kept, err := reopened.GetNode(ctx, "test:kept")
	require.NoError(t, err)
	require.Equal(t, "one", kept.Properties["name"])
	edge, err := reopened.GetEdge(ctx, "test:edge")
	require.NoError(t, err)
	require.Equal(t, NodeID("test:kept"), edge.StartNode)
	require.Equal(t, NodeID("test:target"), edge.EndNode)
	_, err = reopened.GetNode(ctx, "test:after")
	require.ErrorIs(t, err, ErrNotFound)
	schema := reopened.GetSchemaForNamespace("test")
	constraints := schema.GetAllConstraints()
	require.Len(t, constraints, 1)
	require.Equal(t, "doc_name", constraints[0].Name)
	_, found, err := schema.GetPropertyIndex(ctx, "Doc", "late")
	require.NoError(t, err)
	require.False(t, found)
	_, err = reopened.CreateNode(ctx, &Node{
		ID: "test:duplicate", Labels: []string{"Doc"}, Properties: map[string]any{"name": "one"},
	})
	violation := asConstraintViolation(t, err)
	require.Equal(t, "Doc", violation.Label)
	require.Equal(t, []string{"name"}, violation.Properties)

	// Transfer a bounded prefix and resume on the exact source cursor.
	batch, err := source.ReadReplicationJournal(ctx, checkpoint.Sequence, 1, 1<<20)
	require.NoError(t, err)
	require.Len(t, batch.Entries, 1)
	require.Greater(t, batch.Through, checkpoint.Sequence)

	invalid := batch
	invalid.Through++
	cursor, err := ApplyReplicationJournal(ctx, reopened, checkpoint.Sequence, invalid)
	require.ErrorIs(t, err, ErrWALCorrupted)
	require.Equal(t, checkpoint.Sequence, cursor)
	_, err = reopened.GetNode(ctx, "test:after")
	require.ErrorIs(t, err, ErrNotFound)

	cursor, err = ApplyReplicationJournal(ctx, reopened, checkpoint.Sequence, batch)
	require.NoError(t, err)
	require.Equal(t, batch.Through, cursor)
	next, err := source.ReadReplicationJournal(ctx, cursor, 10, 1<<20)
	require.NoError(t, err)
	require.NotEmpty(t, next.Entries)
	cursor, err = ApplyReplicationJournal(ctx, reopened, cursor, next)
	require.NoError(t, err)
	require.Equal(t, next.Through, cursor)
	noMore, err := source.ReadReplicationJournal(ctx, cursor, 10, 1<<20)
	require.NoError(t, err)
	require.Empty(t, noMore.Entries)
	require.Equal(t, cursor, noMore.Through)
	_, err = source.ReadReplicationJournal(ctx, cursor+1, 10, 1<<20)
	require.ErrorIs(t, err, ErrReplicationCheckpointRequired)
	_, err = reopened.GetNode(ctx, "test:after")
	require.NoError(t, err)
	_, found, err = schema.GetPropertyIndex(ctx, "Doc", "late")
	require.NoError(t, err)
	require.True(t, found)
}
