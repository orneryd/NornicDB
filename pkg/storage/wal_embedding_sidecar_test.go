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
	before, err := os.Stat(wal.physical.Handle().Name())
	require.NoError(t, err)

	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["flag"] = true
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	require.NoError(t, wal.Sync())
	after, err := os.Stat(wal.physical.Handle().Name())
	require.NoError(t, err)
	require.Less(t, after.Size()-before.Size(), int64(32<<10), "the first property edit must not re-journal unchanged vectors")
	for round := int64(0); round < 3; round++ {
		current, err := wrapped.GetNode(t.Context(), id)
		require.NoError(t, err)
		current.Properties["round"] = round
		beforeBytes := wal.Stats().BytesWritten
		require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: current}))
		require.Less(t, wal.Stats().BytesWritten-beforeBytes, int64(32<<10), "later edits must keep using the acknowledged vector image")
	}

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
	require.EqualValues(t, 2, got.Properties["round"])
	requirePropertyUpdateVectors(t, got, chunks)
}

func TestSidecarAcknowledgementReplacesSameNodeAnchor(t *testing.T) {
	base, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	const id NodeID = "test:replace-anchor"
	seedPropertyUpdateVectorNode(t, base, wrapped, id, 23)
	updated, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	updated.ChunkEmbeddings = largeRecordVectors(23, 2)
	require.NoError(t, wrapped.UpdateNodeEmbeddingSidecar(t.Context(), updated))

	wal := wrapped.GetWAL()
	before := wal.Stats().BytesWritten
	current, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	current.Properties["status"] = "ready"
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: current}))
	require.Less(t, wal.Stats().BytesWritten-before, int64(8<<10), "the edit must reference the latest acknowledged image")

	recovered := openLargeCommitTestEngine(t, t.TempDir())
	entries, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	for _, entry := range entries {
		require.NoError(t, ReplayWALEntry(t.Context(), recovered, entry), "replay sequence %d (%s)", entry.Sequence, entry.Operation)
	}
	got, err := recovered.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, "ready", got.Properties["status"])
	require.Equal(t, largeRecordVectors(23, 2), got.ChunkEmbeddings)
}

// NamespacedEngine exposes relative IDs to its callers. The WAL must anchor
// their canonical database-qualified identity after a successful sidecar
// acknowledgement, just as it does for a caller with a qualified ID.
func TestSidecarAcknowledgementAnchorsRelativeNodeID(t *testing.T) {
	for _, id := range []NodeID{"relative", "local:colon"} {
		t.Run(string(id), func(t *testing.T) {
			base := newTestMemoryEngine(t)
			base.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
			view := NewNamespacedEngine(base, "tenant")
			wal, err := NewWAL(t.TempDir(), nil)
			require.NoError(t, err)
			wrapped := NewWALEngine(view, wal)
			t.Cleanup(func() { require.NoError(t, wrapped.Close()) })
			defer config.WithWALEnabled()()

			_, err = wrapped.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha"}})
			require.NoError(t, err)
			writeback := embeddingWriteback(t, wrapped, id, largeRecordVectors(23, 1), map[string]any{"has_embedding": true, "chunk_count": 23}, time.Time{})
			require.Equal(t, id, writeback.ID, "the public namespaced view returns a relative ID")
			require.NoError(t, wrapped.UpdateNodeEmbeddingSidecar(t.Context(), writeback))

			entries, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
			require.NoError(t, err)
			var audit, anchor uint64
			for _, entry := range entries {
				switch entry.Operation {
				case OpUpdateEmbedding:
					require.Equal(t, "tenant", entry.Database, "the audit belongs to the namespaced store")
					audit = entry.Sequence
				case opManagedVectorAnchor:
					require.Equal(t, "tenant", entry.Database, "the anchor belongs to the namespaced store")
					anchor = entry.Sequence
				}
			}
			require.NotZero(t, audit)
			require.Greater(t, anchor, audit, "relative IDs must produce a durable anchor after the audit")

			before := wal.Stats().BytesWritten
			updated, err := wrapped.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Len(t, updated.ChunkEmbeddings, 23, "the live namespaced read must expose the acknowledged vectors")
			updated.Properties["status"] = true
			require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: updated}))
			require.Less(t, wal.Stats().BytesWritten-before, int64(8<<10), "the first edit should reference the acknowledged vectors")
			live, err := wrapped.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Len(t, live.ChunkEmbeddings, 23, "a property edit must keep the live managed vectors")

			recovered := openLargeCommitTestEngine(t, t.TempDir())
			recovered.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
			journal, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
			require.NoError(t, err)
			for _, entry := range journal {
				require.NoError(t, ReplayWALEntry(t.Context(), recovered, entry), "replay sequence %d (%s)", entry.Sequence, entry.Operation)
			}
			got, err := recovered.GetNode(t.Context(), NodeID("tenant:"+id))
			require.NoError(t, err)
			require.Equal(t, true, got.Properties["status"])
			require.Len(t, got.ChunkEmbeddings, 23)
		})
	}
}

func walOps(entries []WALEntry) []OperationType {
	ops := make([]OperationType, 0, len(entries))
	for _, entry := range entries {
		ops = append(ops, entry.Operation)
	}
	return ops
}
