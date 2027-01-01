package storage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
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
	for cycle := range 4 {
		// The reported recurrence follows every automatic snapshot. A proof
		// from the previous cycle is retired; the newly completed snapshot
		// must cover the same vector image without another full WAL anchor.
		require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
		after := wal.Sequence()
		if cycle == 1 {
			// A worker can acknowledge another node between the snapshot
			// and this property edit. Its audit must not invalidate this
			// node's completed snapshot image.
			require.NoError(t, wal.AppendWithDatabase(OpUpdateEmbedding, WALNodeData{Node: &Node{ID: "unrelated"}}, "test"))
		}
		node, err = wrapped.GetNode(t.Context(), id)
		require.NoError(t, err)
		node.Properties["flag"] = int64(cycle + 1)
		require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
		require.NoError(t, wal.Sync())
		records, readErr := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
		require.NoError(t, readErr)
		var journalBytes, retainedBytes int
		for _, record := range records {
			retainedBytes += len(record.Data)
			if record.Sequence > after {
				journalBytes += len(record.Data)
			}
		}
		t.Logf("cycle %d post-snapshot property SET journal payload bytes=%d for %d unchanged vectors of %d dimensions", cycle+1, journalBytes, chunks, dimensions)
		require.Less(t, journalBytes, 8<<10)
		require.Less(t, retainedBytes, 8<<10, "snapshot retirement must bound the retained journal, not just the latest edit")
	}
	totalSnapshots, _ := wrapped.GetSnapshotStats()
	require.EqualValues(t, 4, totalSnapshots)
	files, err := os.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.NotEmpty(t, files)
	destination := openLargeCommitTestEngine(t, t.TempDir())
	result, _, err := RecoverIntoEngine(t.Context(), destination, wal.Config().Dir, filepath.Join(snapshotDir, files[len(files)-1].Name()))
	require.NoError(t, err)
	require.Zero(t, result.Failed, "%v", result.Errors)
	recovered, err := destination.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 4, recovered.Properties["flag"])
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

func TestManagedVectorReferenceSnapshotProofAfterReopen(t *testing.T) {
	for _, test := range []struct {
		name                 string
		auditBeforeClose     bool
		auditAfterOpen       bool
		unrelatedBeforeClose bool
		unrelatedAfterOpen   bool
		retention            bool
		wantVector           float32
	}{
		{name: "unchanged", wantVector: 1},
		{name: "own audit before close", auditBeforeClose: true, wantVector: 2},
		{name: "own audit before close with retention", auditBeforeClose: true, retention: true, wantVector: 2},
		{name: "own audit after WAL open before proof activation", auditAfterOpen: true, wantVector: 2},
		{name: "unrelated audit before close", unrelatedBeforeClose: true, wantVector: 1},
		{name: "unrelated audit after WAL open before proof activation", unrelatedAfterOpen: true, wantVector: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			snapshotDir := filepath.Join(dir, "snapshots")
			lab := rrvOpen(t, dir)
			if test.retention {
				lab.wal.config.RetentionMaxSegments = 2
			}
			lab.create("alpha", nil, nil, nil)
			lab.sidecar(func(node *Node) {
				node.ChunkEmbeddings = rrvVectors(16, 1)
				node.EmbedMeta = rrvWorkerMeta(16)
			})
			require.NoError(t, lab.journal.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshotDir, true))
			cutSequence := lab.wal.Sequence()
			if test.auditBeforeClose {
				lab.sidecar(func(node *Node) { node.ChunkEmbeddings = rrvVectors(16, 2) })
			}
			if test.unrelatedBeforeClose {
				require.NoError(t, lab.wal.AppendWithDatabase(OpUpdateEmbedding, WALNodeData{Node: &Node{ID: "unrelated"}}, "test"))
			}
			require.NoError(t, lab.journal.Close())

			reopened := rrvOpen(t, dir)
			if test.retention {
				reopened.wal.config.RetentionMaxSegments = 2
			}
			if test.auditAfterOpen {
				// The WAL loaded the manifest, but the server has not yet
				// activated its persisted snapshot proof.
				reopened.sidecar(func(node *Node) { node.ChunkEmbeddings = rrvVectors(16, 2) })
			}
			if test.unrelatedAfterOpen {
				require.NoError(t, reopened.wal.AppendWithDatabase(OpUpdateEmbedding, WALNodeData{Node: &Node{ID: "unrelated"}}, "test"))
			}
			if test.auditBeforeClose || test.auditAfterOpen {
				anchored, readErr := ReadWALEntriesFromDir(t.Context(), reopened.wal.Config().Dir)
				require.NoError(t, readErr)
				var afterCut int
				for _, record := range anchored {
					if record.Sequence > cutSequence && record.Operation == opManagedVectorAnchor {
						afterCut++
					}
				}
				require.Equal(t, 1, afterCut, "the changed image is anchored at acknowledgement")
			}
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
			require.Zero(t, anchors, "the property edit reuses the completed snapshot or acknowledged image")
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
			require.Equal(t, rrvVectors(16, test.wantVector), recovered.ChunkEmbeddings)
		})
	}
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
	beforeAck := wal.Sequence()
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
	var anchorsAtAck, anchorsAtEdit int
	for _, record := range records {
		if record.Operation != opManagedVectorAnchor {
			continue
		}
		if record.Sequence > beforeAck && record.Sequence <= after {
			anchorsAtAck++
		}
		if record.Sequence > after {
			anchorsAtEdit++
		}
	}
	require.Equal(t, 1, anchorsAtAck, "the post-snapshot embedding audit requires one new image at acknowledgement")
	require.Zero(t, anchorsAtEdit, "the property edit reuses the acknowledged image")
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
	for _, tc := range []struct {
		name             string
		retainedSegments int
		unrelatedAudit   bool
	}{
		{name: "truncate-own"},
		{name: "retention-own", retainedSegments: 2},
		{name: "truncate-unrelated", unrelatedAudit: true},
		{name: "retention-unrelated", retainedSegments: 2, unrelatedAudit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
			const id NodeID = "test:changed-while-snapshot-saving"
			seedPropertyUpdateVectorNode(t, engine, wrapped, id, 16)
			wal := wrapped.GetWAL()
			wal.config.RetentionMaxSegments = tc.retainedSegments
			snapshotDir := t.TempDir()
			replacement, err := wrapped.GetNode(t.Context(), id)
			require.NoError(t, err)
			replacement.ChunkEmbeddings[0][0] = 43
			save := func(ctx context.Context, snapshot compactionSnapshot, path string) error {
				require.NotNil(t, snapshot.source, "the source must be pinned before mutation admission reopens")
				if tc.unrelatedAudit {
					require.NoError(t, wal.AppendWithDatabase(OpUpdateEmbedding, WALNodeData{Node: &Node{ID: "unrelated"}}, "test"))
				} else {
					result := make(chan error, 1)
					go func() { result <- wrapped.UpdateNodeEmbeddingSidecar(ctx, replacement) }()
					require.NoError(t, <-result)
				}
				return saveCompactionSnapshot(ctx, snapshot, path)
			}
			require.NoError(t, wrapped.createSnapshotAndCompactAt(t.Context(), save, snapshotDir, true))
			files, err := os.ReadDir(snapshotDir)
			require.NoError(t, err)
			require.Len(t, files, 1)
			cutSequence, err := ReadSnapshotSequenceWithKey(t.Context(), filepath.Join(snapshotDir, files[0].Name()), wal.snapshotKey)
			require.NoError(t, err)
			ackRecords, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
			require.NoError(t, err)
			var anchorsAtAck int
			for _, record := range ackRecords {
				if record.Sequence > cutSequence && record.Operation == opManagedVectorAnchor {
					anchorsAtAck++
				}
			}
			if tc.unrelatedAudit {
				require.Zero(t, anchorsAtAck, "the unrelated audit did not change this node's image")
			} else {
				require.Equal(t, 1, anchorsAtAck, "the racing acknowledgement must retain its new image")
			}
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
			require.Zero(t, anchors, "the post-cut acknowledgement already anchors the image retained after truncation")
			destination := openLargeCommitTestEngine(t, t.TempDir())
			result, _, err := RecoverIntoEngine(t.Context(), destination, wal.Config().Dir, filepath.Join(snapshotDir, files[0].Name()))
			require.NoError(t, err)
			require.Zero(t, result.Failed, "%v", result.Errors)
			recovered, err := destination.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.EqualValues(t, 1, recovered.Properties["flag"])
			if tc.unrelatedAudit {
				requirePropertyUpdateVectors(t, recovered, 16)
			} else {
				require.Equal(t, float32(43), recovered.ChunkEmbeddings[0][0])
			}
		})
	}
}

func TestManagedVectorDirtyFilterNeverForgetsAnAudit(t *testing.T) {
	filter := new(walManagedVectorDirtyFilter)
	require.False(t, filter.contains(sha256.Sum256([]byte("untouched"))))
	for i := range 100_000 {
		var key [8]byte
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		filter.mark(sha256.Sum256(key[:]))
	}
	for i := range 100_000 {
		var key [8]byte
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		require.True(t, filter.contains(sha256.Sum256(key[:])), "audit %d was forgotten", i)
	}
	require.Equal(t, 1<<20, len(filter.bits), "audit retention has a fixed memory bound")
}

func TestManagedVectorTailIncludesUnderstatedSegmentRange(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	cfg := DefaultWALConfig()
	cfg.MaxEntries = 2
	wal, err := NewWAL(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, wal.Close()) })
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"cut": true}))
	require.NoError(t, wal.AppendWithDatabase(OpUpdateEmbedding, WALNodeData{Node: &Node{ID: "changed"}}, "test"))
	manifest, err := accessWALManifest(dir, walReadManifest, nil)
	require.NoError(t, err)
	require.Len(t, manifest.Segments, 1)
	manifest.Segments[0].LastSeq = 1 // The physical second record is newer than the claimed tail.
	_, err = accessWALManifest(dir, walPublishManifest, manifest)
	require.NoError(t, err)
	require.NoError(t, wal.ManageSnapshot(t.Context(), 1, WALSnapshotTruncate))
	entries, err := ReadWALEntriesFromDir(t.Context(), dir)
	require.NoError(t, err)
	audit := entries[len(entries)-1]
	require.Equal(t, OpUpdateEmbedding, audit.Operation)
	identities, count, named := managedVectorAuditIdentities(&audit)
	require.True(t, named)
	require.Positive(t, count)
	require.True(t, wal.managedVectorSnapshotDirty.contains(identities[0]), "the physical post-cut audit must remain visible to snapshot proof construction")
}

func TestRetainedPreSnapshotAnchorDoesNotBecomeAReopenProof(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	cfg := DefaultWALConfig()
	cfg.RetentionMaxSegments = 2
	wal, err := NewWAL(dir, cfg)
	require.NoError(t, err)
	image := managedAnchorBatchImage("test:retained-old-anchor", []float32{1, 2, 3})
	identity, digest := managedAnchorBatchProof(t, image)
	anchors := wal.newManagedVectorAnchorBatch()
	queued, err := anchors.anchored(t.Context(), image, identity, digest)
	require.NoError(t, err)
	require.True(t, queued)
	require.NoError(t, anchors.flush(t.Context()))
	cut := wal.Sequence()
	require.NoError(t, wal.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate))
	require.Equal(t, 1, managedAnchorRecordCount(t, dir), "retention keeps the physical old anchor for CDC")
	require.NoError(t, wal.Close())
	reopened, err := NewWAL(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.False(t, managedAnchorProofCached(reopened, identity, digest), "recovery skips the pre-snapshot record, so it cannot prove a later reference")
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
	missingSnapshot := filepath.Join(snapshotDir, files[0].Name())
	require.NoError(t, os.Remove(missingSnapshot))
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
	destination := openLargeCommitTestEngine(t, t.TempDir())
	_, _, err = RecoverIntoEngine(t.Context(), destination, reopened.wal.Config().Dir, missingSnapshot)
	require.Error(t, err, "recovery cannot silently omit a missing snapshot and its covered node bodies")
}
