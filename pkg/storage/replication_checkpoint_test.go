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

	// Both post-cut changes already have native journal records. Exercise
	// canonical replay into the still-private store, including the schema.
	tail, err := source.wal.NativeRestoreBoundary()
	require.NoError(t, err)
	require.Greater(t, tail, checkpoint.Sequence)
	var applied uint64
	require.NoError(t, source.wal.VisitEntriesAfter(ctx, checkpoint.Sequence, func(entry WALEntry) error {
		applied = entry.Sequence
		return ReplayWALEntry(ctx, reopened, entry)
	}))
	require.Equal(t, tail, applied)
	require.NoError(t, reopened.FlushWriteBehind(ctx))
	_, err = reopened.GetNode(ctx, "test:after")
	require.NoError(t, err)
	_, found, err = schema.GetPropertyIndex(ctx, "Doc", "late")
	require.NoError(t, err)
	require.True(t, found)

}
