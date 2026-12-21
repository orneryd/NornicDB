package storage

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestSnapshotCoveredWideVectorsHaveBoundedJournal(t *testing.T) {
	_, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	const id NodeID = "test:wide-snapshot-vector"
	_, err := wrapped.CreateNode(t.Context(), &Node{ID: id, Properties: map[string]any{"text": "stable"}})
	require.NoError(t, err)
	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	const chunks, dimensions = 200, 2048
	vectors := make([][]float32, chunks)
	rng := rand.New(rand.NewSource(222))
	for i := range vectors {
		vectors[i] = make([]float32, dimensions)
		for j := range vectors[i] {
			vectors[i][j] = rng.Float32()
		}
	}
	node.ChunkEmbeddings = vectors
	node.EmbedMeta = map[string]any{"has_embedding": true, "chunk_count": chunks, "embedding_dimensions": dimensions}
	require.NoError(t, wrapped.UpdateNodeEmbeddingSidecar(t.Context(), node))
	wal := wrapped.GetWAL()
	snapshotDir := t.TempDir()
	require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	after := wal.Sequence()
	node, err = wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = true
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	var journalBytes int
	for _, record := range records {
		if record.Sequence > after {
			journalBytes += len(record.Data)
		}
	}
	t.Logf("post-snapshot property SET journal payload bytes=%d for %d unchanged vectors of %d dimensions", journalBytes, chunks, dimensions)
	require.Less(t, journalBytes, 8<<10)
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()))
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, true, recovered.Properties["flag"])
	require.Equal(t, vectors, recovered.ChunkEmbeddings)
}

// A completed automatic snapshot contains the acknowledged managed image.
// The next property-only edit must not write that image to the WAL again.
func TestManagedVectorReferenceUsesCompletedSnapshot(t *testing.T) {
	engine, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	const id NodeID = "test:snapshot-covered-vector"
	seedPropertyUpdateVectorNode(t, engine, wrapped, id, 16)
	wal := wrapped.GetWAL()
	snapshotDir := t.TempDir()
	require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	entries, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	snapshotPath := filepath.Join(snapshotDir, entries[0].Name())
	after := wal.Sequence()
	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = int64(1)
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	var anchors, commits int
	for _, record := range records {
		if record.Sequence <= after {
			continue
		}
		switch record.Operation {
		case opManagedVectorAnchor:
			anchors++
		case OpEntityCommit:
			commits++
		}
	}
	require.Equal(t, 1, commits)
	require.Zero(t, anchors, "the snapshot already has the exact managed image")
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, wal.Config().Dir, snapshotPath)
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 1, recovered.Properties["flag"])
	requirePropertyUpdateVectors(t, recovered, 16)
}

func TestManagedVectorReferenceUsesCompletedSnapshotWithRetention(t *testing.T) {
	engine, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	wrapped.GetWAL().config.RetentionMaxSegments = 2
	const id NodeID = "test:retained-snapshot-vector"
	seedPropertyUpdateVectorNode(t, engine, wrapped, id, 16)
	wal := wrapped.GetWAL()
	snapshotDir := t.TempDir()
	require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	after := wal.Sequence()
	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = true
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	var anchors int
	for _, record := range records {
		if record.Sequence > after && record.Operation == opManagedVectorAnchor {
			anchors++
		}
	}
	require.Zero(t, anchors)
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()))
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), id)
	require.NoError(t, err)
	requirePropertyUpdateVectors(t, recovered, 16)
	require.Equal(t, true, recovered.Properties["flag"])
}

func TestManagedVectorReferenceUsesEncryptedCompletedSnapshot(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: dir, synchronous: true})
	engine.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
	key := encryptedWALTestKey(7)
	walConfig := encryptedWALTestConfig(filepath.Join(dir, "wal"), key)
	walConfig.RecordPolicy = WALRecordsLarge
	wal, err := NewWAL(walConfig.Dir, walConfig)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, wal.Close()) })
	engine.SetBufferedCommitWAL(wal)
	wrapped := NewWALEngine(engine, wal)
	const id NodeID = "test:encrypted-snapshot-vector"
	seedPropertyUpdateVectorNode(t, engine, wrapped, id, 16)
	snapshotDir := t.TempDir()
	require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	after := wal.Sequence()
	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = true
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	records, err := ReadWALEntriesFromDirWithKey(t.Context(), wal.Config().Dir, key)
	require.NoError(t, err)
	var anchors int
	for _, record := range records {
		if record.Sequence > after && record.Operation == opManagedVectorAnchor {
			anchors++
		}
	}
	require.Zero(t, anchors)
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngineWithKey(t.Context(), destination, wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()), key)
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), id)
	require.NoError(t, err)
	requirePropertyUpdateVectors(t, recovered, 16)
	require.Equal(t, true, recovered.Properties["flag"])
}

func TestManagedVectorReferenceUsesCompletedSnapshotAfterReopen(t *testing.T) {
	dir := t.TempDir()
	snapshotDir := filepath.Join(dir, "snapshots")
	lab := rrvOpen(t, dir)
	lab.create("alpha", nil, nil, nil)
	lab.sidecar(func(node *Node) {
		node.ChunkEmbeddings = rrvVectors(16, 1)
		node.EmbedMeta = rrvWorkerMeta(16)
	})
	require.NoError(t, lab.journal.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	require.NoError(t, lab.journal.Close())
	reopened := rrvOpen(t, dir)
	require.NoError(t, reopened.journal.EnableAutoCompaction(snapshotDir))
	after := reopened.wal.Sequence()
	node := reopened.node()
	node.Properties["flag"] = true
	require.NoError(t, reopened.journal.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, reopened.wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), reopened.wal.Config().Dir)
	require.NoError(t, err)
	var anchors, commits int
	for _, record := range records {
		if record.Sequence <= after {
			continue
		}
		switch record.Operation {
		case opManagedVectorAnchor:
			anchors++
		case OpEntityCommit:
			commits++
		}
	}
	require.Equal(t, 1, commits)
	require.Zero(t, anchors, "reopen must retain the completed snapshot proof")
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, reopened.wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()))
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), rrvNode)
	require.NoError(t, err)
	require.Equal(t, true, recovered.Properties["flag"])
	require.Equal(t, rrvVectors(16, 1), recovered.ChunkEmbeddings)
}

func TestManagedVectorReferenceReopenAfterEmbeddingAuditAnchors(t *testing.T) {
	dir := t.TempDir()
	snapshotDir := filepath.Join(dir, "snapshots")
	lab := rrvOpen(t, dir)
	lab.create("alpha", nil, nil, nil)
	lab.sidecar(func(node *Node) {
		node.ChunkEmbeddings = rrvVectors(16, 1)
		node.EmbedMeta = rrvWorkerMeta(16)
	})
	require.NoError(t, lab.journal.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	lab.sidecar(func(node *Node) {
		node.ChunkEmbeddings = rrvVectors(16, 2)
	})
	require.NoError(t, lab.journal.Close())

	reopened := rrvOpen(t, dir)
	require.NoError(t, reopened.journal.EnableAutoCompaction(snapshotDir))
	after := reopened.wal.Sequence()
	node := reopened.node()
	node.Properties["flag"] = true
	require.NoError(t, reopened.journal.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, reopened.wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), reopened.wal.Config().Dir)
	require.NoError(t, err)
	var anchors int
	for _, record := range records {
		if record.Sequence > after && record.Operation == opManagedVectorAnchor {
			anchors++
		}
	}
	require.Equal(t, 1, anchors, "an audit after the snapshot invalidates its persisted proof")
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, reopened.wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()))
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), rrvNode)
	require.NoError(t, err)
	require.Equal(t, rrvVectors(16, 2), recovered.ChunkEmbeddings)
	require.Equal(t, true, recovered.Properties["flag"])
}

func TestManagedVectorReferenceAfterSnapshotEmbeddingChangeAnchors(t *testing.T) {
	engine, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	const id NodeID = "test:changed-after-snapshot"
	seedPropertyUpdateVectorNode(t, engine, wrapped, id, 16)
	wal := wrapped.GetWAL()
	snapshotDir := t.TempDir()
	require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.ChunkEmbeddings[0][0] = 42
	require.NoError(t, wrapped.UpdateNodeEmbeddingSidecar(t.Context(), node))
	after := wal.Sequence()
	node, err = wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = int64(1)
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	var anchors int
	for _, record := range records {
		if record.Sequence > after && record.Operation == opManagedVectorAnchor {
			anchors++
		}
	}
	require.Equal(t, 1, anchors, "a post-snapshot embedding audit invalidates its predecessor proof")
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()))
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 1, recovered.Properties["flag"])
	require.Equal(t, float32(42), recovered.ChunkEmbeddings[0][0])
}

func TestManagedVectorReferenceSnapshotRacingEmbeddingChangeAnchors(t *testing.T) {
	engine, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	const id NodeID = "test:changed-while-snapshot-saving"
	seedPropertyUpdateVectorNode(t, engine, wrapped, id, 16)
	wal := wrapped.GetWAL()
	snapshotDir := t.TempDir()
	replacement, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	replacement.ChunkEmbeddings[0][0] = 43
	save := func(ctx context.Context, snapshot compactionSnapshot, path string) error {
		require.NotNil(t, snapshot.source, "the source must be pinned before mutation admission reopens")
		result := make(chan error, 1)
		go func() { result <- wrapped.UpdateNodeEmbeddingSidecar(ctx, replacement) }()
		require.NoError(t, <-result)
		return saveCompactionSnapshot(ctx, snapshot, path)
	}
	require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), save, snapshotDir, true))
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	after := wal.Sequence()
	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = int64(1)
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	var anchors int
	for _, record := range records {
		if record.Sequence > after && record.Operation == opManagedVectorAnchor {
			anchors++
		}
	}
	require.Equal(t, 1, anchors, "the pinned snapshot predates the embedding audit")
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()))
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 1, recovered.Properties["flag"])
	require.Equal(t, float32(43), recovered.ChunkEmbeddings[0][0])
}

func TestManagedVectorReferenceMissingSnapshotAfterReopenAnchors(t *testing.T) {
	dir := t.TempDir()
	snapshotDir := filepath.Join(dir, "snapshots")
	lab := rrvOpen(t, dir)
	lab.create("alpha", nil, nil, nil)
	lab.sidecar(func(node *Node) {
		node.ChunkEmbeddings = rrvVectors(16, 1)
		node.EmbedMeta = rrvWorkerMeta(16)
	})
	require.NoError(t, lab.journal.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
	require.NoError(t, lab.journal.Close())
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.NoError(t, os.Remove(filepath.Join(snapshotDir, files[0].Name())))
	reopened := rrvOpen(t, dir)
	require.NoError(t, reopened.journal.EnableAutoCompaction(snapshotDir))
	after := reopened.wal.Sequence()
	node := reopened.node()
	node.Properties["flag"] = true
	require.NoError(t, reopened.journal.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, reopened.wal.Sync())
	records, err := ReadWALEntriesFromDir(t.Context(), reopened.wal.Config().Dir)
	require.NoError(t, err)
	var anchors int
	for _, record := range records {
		if record.Sequence > after && record.Operation == opManagedVectorAnchor {
			anchors++
		}
	}
	require.Equal(t, 1, anchors, "a missing snapshot cannot authorize an omitted vector image")
}
