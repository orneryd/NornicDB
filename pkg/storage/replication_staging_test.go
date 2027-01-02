package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplicationStagingRecoversGraphAndSchemaWithSourceGone(t *testing.T) {
	ctx := t.Context()
	source, native := newSchemaSnapshotOwner(t)
	primary := NewNamespacedEngine(source, "test")
	schema := native.GetSchemaForNamespace("test")
	_, err := primary.CreateNode(ctx, &Node{
		ID: "before", Labels: []string{"Doc"}, Properties: map[string]any{"key": "a"},
	})
	require.NoError(t, err)

	var snapshot bytes.Buffer
	key := bytes.Repeat([]byte{19}, SnapshotEncryptionKeySize)
	checkpoint, err := source.WriteReplicationCheckpoint(ctx, &snapshot, SnapshotOptions{EncryptionKey: key})
	require.NoError(t, err)

	identity := ReplicationSource{Primary: "a", Standby: "b", Epoch: "generation-1"}
	dir := t.TempDir()
	stage, err := CreateReplicationStaging(ctx, dir, identity, &snapshot, key, checkpoint)
	require.NoError(t, err)
	require.Equal(t, checkpoint.Sequence, stage.ReceivedCursor())

	_, err = primary.CreateNode(ctx, &Node{
		ID: "after", Labels: []string{"Doc"}, Properties: map[string]any{"key": "b"},
	})
	require.NoError(t, err)
	require.NoError(t, schema.AddUniqueConstraint("unique_doc_key", "Doc", "key"))
	batch, err := source.ReadReplicationJournal(ctx, checkpoint.Sequence, 32, 1<<20)
	require.NoError(t, err)
	require.Greater(t, batch.Through, checkpoint.Sequence)

	wrong := identity
	wrong.Epoch = "generation-2"
	require.ErrorContains(t, stage.Append(wrong, batch), "different source")
	require.Equal(t, checkpoint.Sequence, stage.ReceivedCursor())
	require.NoError(t, stage.Append(identity, batch))
	require.Equal(t, batch.Through, stage.ReceivedCursor())
	require.NoError(t, source.Close())
	unavailable := t.TempDir()
	require.NoError(t, os.Rename(native.dataDir, filepath.Join(unavailable, "graph")))
	require.NoError(t, os.Rename(source.wal.config.Dir, filepath.Join(unavailable, "journal")))
	require.NoDirExists(t, native.dataDir)
	require.NoDirExists(t, source.wal.config.Dir)

	// An interrupted next receive left a file on disk without an accepted
	// cursor. Recovery must only follow the committed history.
	require.NoError(t, os.WriteFile(stage.batchPath(batch.Through), []byte("incomplete"), 0600))
	_, err = OpenReplicationStaging(dir, wrong, key)
	require.ErrorContains(t, err, "source history")
	_, err = OpenReplicationStaging(dir, identity, bytes.Repeat([]byte{23}, SnapshotEncryptionKeySize))
	require.ErrorIs(t, err, ErrSnapshotEncryptionAuthentication)
	reopened, err := OpenReplicationStaging(dir, identity, key)
	require.NoError(t, err)
	require.Equal(t, batch.Through, reopened.ReceivedCursor())

	targetDir := t.TempDir()
	target, err := NewBadgerEngineWithOptions(BadgerOptions{DataDir: targetDir, WriteBehind: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = target.Close() })
	cut, err := reopened.Recover(ctx, target)
	require.NoError(t, err)
	require.Equal(t, batch.Through, cut)
	require.NoError(t, target.Close())

	restored, err := NewBadgerEngineWithOptions(BadgerOptions{DataDir: targetDir, WriteBehind: true})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	_, err = restored.GetNode(ctx, "test:before")
	require.NoError(t, err)
	_, err = restored.GetNode(ctx, "test:after")
	require.NoError(t, err)
	_, err = restored.CreateNode(ctx, &Node{ID: "test:duplicate", Labels: []string{"Doc"}, Properties: map[string]any{"key": "b"}})
	require.Equal(t, []string{"key"}, asConstraintViolation(t, err).Properties)

	path := reopened.batchPath(checkpoint.Sequence)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	raw[len(raw)-1] ^= 1
	require.NoError(t, os.WriteFile(path, raw, 0600))
	damaged, err := NewBadgerEngine(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, damaged.Close()) })
	cut, err = reopened.Recover(ctx, damaged)
	require.Error(t, err)
	require.Zero(t, cut)
	require.FileExists(t, filepath.Join(dir, stagingStateFile))
}
