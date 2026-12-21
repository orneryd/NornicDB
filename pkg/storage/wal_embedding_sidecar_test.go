package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestWALEngine_UpdateNodeEmbeddingSidecar pins AC1/AC5 at the WAL layer: the
// sidecar write is logged as OpUpdateEmbedding, never changes node counts,
// never rewrites the node record, and the persisted embedding reads back.
func TestWALEngine_UpdateNodeEmbeddingSidecar(t *testing.T) {
	base := newTestMemoryEngine(t)
	dir := t.TempDir()
	wal, err := NewWAL(dir, nil)
	require.NoError(t, err)
	engine := NewWALEngine(base, wal)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })

	wasEnabled := config.WithWALEnabled()
	defer wasEnabled()

	now := time.Now().UTC().Truncate(time.Millisecond)
	node := &Node{
		ID:         NodeID("nornic:test-sidecar-node"),
		Labels:     []string{"Test"},
		Properties: map[string]any{"k": "v"},
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	_, err = engine.CreateNode(t.Context(), node)
	require.NoError(t, err)

	err = engine.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, engine, node.ID, [][]float32{{0.1, 0.2, 0.3}}, map[string]any{"has_embedding": true, "chunk_count": 1}, now))
	require.NoError(t, err)

	got, err := engine.GetNode(t.Context(), node.ID)
	require.NoError(t, err)
	require.Equal(t, [][]float32{{0.1, 0.2, 0.3}}, got.ChunkEmbeddings)
	require.Equal(t, true, got.EmbedMeta["has_embedding"])
	require.Equal(t, now, got.UpdatedAt.UTC(), "worker writeback must not bump UpdatedAt")

	// Audit: the WAL records the sidecar write as OpUpdateEmbedding.
	require.NoError(t, wal.Close())
	entries, err := ReadWALEntries(t.Context(), filepath.Join(dir, "wal.log"), nil)
	require.NoError(t, err)
	var sawEmbeddingUpdate bool
	for _, entry := range entries {
		if entry.Operation == OpUpdateEmbedding {
			sawEmbeddingUpdate = true
		}
	}
	require.True(t, sawEmbeddingUpdate, "WAL must log the sidecar write as OpUpdateEmbedding; entries=%d ops=%v", len(entries), walOps(entries))
}

// A worker acknowledgement must make the vector image durable before an
// unrelated first property edit. Otherwise that edit unexpectedly journals
// the entire vector image and can produce a large commit spike.
func TestSidecarAcknowledgementAnchorsBeforeFirstPropertyEdit(t *testing.T) {
	base, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	const id NodeID = "test:first-edit-anchor"
	const chunks = 200
	seedPropertyUpdateVectorNode(t, base, wrapped, id, chunks)
	// A second worker acknowledgement must not invalidate the first node's
	// durable proof: a busy embedding queue commonly writes many nodes before
	// the first property edit arrives.
	seedPropertyUpdateVectorNode(t, base, wrapped, "test:other-anchor", 8)
	wal := wrapped.GetWAL()
	require.NoError(t, wal.Sync())
	before, err := os.Stat(wal.file.Name())
	require.NoError(t, err)

	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = true
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	after, err := os.Stat(wal.file.Name())
	require.NoError(t, err)
	require.Less(t, after.Size()-before.Size(), int64(32<<10), "the first property edit must not re-journal unchanged vectors")

	entries, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	var audit, anchor, update uint64
	for _, entry := range entries {
		switch entry.Operation {
		case OpUpdateEmbedding:
			audit = entry.Sequence
		case opManagedVectorAnchor:
			anchor = entry.Sequence
		case OpEntityCommit:
			update = entry.Sequence
		}
	}
	require.NotZero(t, audit)
	require.Greater(t, anchor, audit, "the acknowledged image must have a recovery anchor")
	require.Greater(t, update, anchor)

	recovered := openLargeCommitTestEngine(t, t.TempDir())
	for _, entry := range entries {
		require.NoError(t, ReplayWALEntry(t.Context(), recovered, entry), "replay sequence %d (%s)", entry.Sequence, entry.Operation)
	}
	got, err := recovered.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, true, got.Properties["flag"])
	requirePropertyUpdateVectors(t, got, chunks)
}

func walOps(entries []WALEntry) []OperationType {
	ops := make([]OperationType, 0, len(entries))
	for _, entry := range entries {
		ops = append(ops, entry.Operation)
	}
	return ops
}
