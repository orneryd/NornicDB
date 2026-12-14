package storage

import (
	"context"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestTerminalFailureClearedByIdempotentBodyUpdate(t *testing.T) {
	for _, route := range []string{"direct", "transaction"} {
		t.Run(route, func(t *testing.T) {
			b := newSidecarTestBadger(t)
			defer b.Close()
			n := sidecarTestNode(t, b, "terminal-reset", map[string]any{"text": "same"}, time.Now())
			require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, b, n.ID, nil, map[string]any{"embedding_failed": true}, time.Time{})))
			body, err := b.GetNode(t.Context(), n.ID)
			require.NoError(t, err)
			if route == "direct" {
				require.NoError(t, b.UpdateNode(t.Context(), NodeUpdateRequest{After: body}))
			} else {
				tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: body, Policy: ClientNodeEdits}))
				require.NoError(t, tx.Commit())
			}
			got, err := b.GetNode(t.Context(), n.ID)
			require.NoError(t, err)
			require.Empty(t, got.EmbedMeta, "a body update clears terminal state even when properties and timestamp are unchanged")
		})
	}
}

func TestTransactionRetainedSidecarSurvivesVersionChange(t *testing.T) {
	for _, layout := range []string{"chunks", "empty", "failed"} {
		for _, writes := range []int{1, 3} {
			t.Run(layout+time.Duration(writes).String(), func(t *testing.T) {
				dir := t.TempDir()
				b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
				if b != nil {
					fixtureowner.Own(t, b)
				}
				require.NoError(t, err)
				b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
				at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				n := sidecarTestNode(t, b, "stamp", map[string]any{"text": "source"}, at)
				chunks := [][]float32{{.25, .5}, {.75, 1}}
				meta := map[string]any{"has_embedding": true, "chunk_count": 2}
				if layout != "chunks" {
					chunks = nil
					meta = map[string]any{"chunk_count": 0, "marker": "keep"}
				}
				if layout == "failed" {
					meta["embedding_failed"] = true
					meta["embedding_error"] = "permanent"
				}
				require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, b, n.ID, chunks, meta, time.Time{})))
				tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				for i := 1; i <= writes; i++ {
					v, e := tx.GetNode(t.Context(), n.ID)
					require.NoError(t, e)
					v.UpdatedAt = at.Add(time.Duration(i) * time.Second)
					v.Properties["other"] = int64(i)
					require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: v, Policy: ClientNodeEdits}))
				}
				require.NoError(t, tx.Commit())
				require.NoError(t, b.Close())
				b, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
				require.NoError(t, err)
				defer b.Close()
				got, err := b.GetNode(t.Context(), n.ID)
				require.NoError(t, err)
				if layout == "failed" {
					require.Empty(t, got.ChunkEmbeddings)
					require.Empty(t, got.EmbedMeta, "body updates clear terminal failure metadata")
				} else {
					require.Equal(t, chunks, got.ChunkEmbeddings)
					require.Equal(t, meta, got.EmbedMeta)
				}
				require.True(t, at.Add(time.Duration(writes)*time.Second).Equal(got.UpdatedAt))
			})
		}
	}
}

func TestTransactionRetainedSidecarConflictsWithWorker(t *testing.T) {
	t.Run("restamp", func(t *testing.T) { testRetainedSidecarConflict(t, false) })
	t.Run("unset", func(t *testing.T) { testRetainedSidecarConflict(t, true) })
}

func testRetainedSidecarConflict(t *testing.T, unset bool) {
	b := newSidecarTestBadger(t)
	defer b.Close()
	b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	n := sidecarTestNode(t, b, "conflict", map[string]any{"text": "source"}, at)
	require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, b, n.ID, [][]float32{{1, 2}}, map[string]any{"chunk_count": 1}, time.Time{})))
	tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	v, err := tx.GetNode(t.Context(), n.ID)
	require.NoError(t, err)
	v.UpdatedAt = at.Add(time.Second)
	if unset {
		v.UpdatedAt = time.Time{}
	}
	v.Properties["other"] = true
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: v, Policy: ClientNodeEdits}))
	require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, b, n.ID, [][]float32{{3, 4}}, map[string]any{"chunk_count": 1}, time.Time{})))
	require.ErrorIs(t, tx.Commit(), ErrConflict)
	got, err := b.GetNode(t.Context(), n.ID)
	require.NoError(t, err)
	require.Equal(t, [][]float32{{3, 4}}, got.ChunkEmbeddings)
	require.True(t, at.Equal(got.UpdatedAt))
	require.NotContains(t, got.Properties, "other")
}

func TestTransactionRetainedSidecarRejectsUnavailableMetadata(t *testing.T) {
	for _, failure := range []string{"writer", "snapshot", "staged"} {
		t.Run(failure, func(t *testing.T) {
			b := newSidecarTestBadger(t)
			defer b.Close()
			b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			n := sidecarTestNode(t, b, "errors", map[string]any{"text": "source"}, at)
			require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, b, n.ID, [][]float32{{1, 2}}, map[string]any{"chunk_count": 1}, time.Time{})))
			tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			v, err := tx.GetNode(t.Context(), n.ID)
			require.NoError(t, err)
			switch failure {
			case "writer":
				tx.badgerTx.Discard()
			case "snapshot":
				tx.snapshotTx.Discard()
			case "staged":
				tx.bufferSet(embeddingMetaKey(n.ID), []byte{0xc1})
			}
			v.UpdatedAt = at.Add(time.Second)
			v.Properties["other"] = true
			require.Error(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: v, Policy: ClientNodeEdits}))
			require.NoError(t, tx.Rollback())
			got, err := b.GetNode(t.Context(), n.ID)
			require.NoError(t, err)
			require.Equal(t, [][]float32{{1, 2}}, got.ChunkEmbeddings)
			require.True(t, at.Equal(got.UpdatedAt))
			require.NotContains(t, got.Properties, "other")
		})
	}
}

func TestTransactionRetainedSidecarMetadataStates(t *testing.T) {
	for _, state := range []string{"absent", "deleted", "nil", "stale", "writer"} {
		t.Run(state, func(t *testing.T) {
			b := newSidecarTestBadger(t)
			defer b.Close()
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			n := sidecarTestNode(t, b, "states", map[string]any{"text": "source"}, at)
			tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			switch state {
			case "deleted":
				tx.bufferDelete(embeddingMetaKey(n.ID))
			case "nil":
				v, e := encodeValue(map[string]any(nil))
				require.NoError(t, e)
				tx.bufferSet(embeddingMetaKey(n.ID), v)
			case "stale":
				v, e := encodeValue(map[string]any{embeddingContentUpdatedAtKey: at.Add(-time.Second).Format(time.RFC3339Nano)})
				require.NoError(t, e)
				tx.bufferSet(embeddingMetaKey(n.ID), v)
			case "writer":
				tx.badgerTx.Discard()
			}
			meta, fresh, err := tx.retainedSidecarMetadataLocked(n)
			if state == "writer" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.False(t, fresh)
			require.Nil(t, meta)
		})
	}
}

func TestTransactionRetainedSidecarUnsetUpdateTime(t *testing.T) {
	for _, tc := range []struct {
		name   string
		chunks [][]float32
		keys   int
	}{
		{"inline", chunkVectors(2, 4, .25), 0},
		{"separate", chunkVectors(32, 2048, .5), 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			open := func() *BadgerEngine {
				b, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
				require.NoError(t, err)
				b.SetEmbeddingsEnabled(true)
				b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
				return b
			}
			b := open()
			n := sidecarTestNode(t, b, "unstamped", map[string]any{"text": "source"}, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			meta := map[string]any{"has_embedding": true, "chunk_count": len(tc.chunks), "model": "worker"}
			require.NoError(t, b.UpdateNodeEmbeddingSidecar(ctx, embeddingWriteback(t, b, n.ID, tc.chunks, meta, time.Time{})))
			update := func(text string) {
				tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				node := &Node{ID: n.ID, Labels: n.Labels, Properties: map[string]any{"text": text, "flag": true}}
				require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
				if text == "source" && tc.keys > 0 {
					for key := range tx.pendingWrites {
						if key[0] == prefixEmbedding {
							require.Equal(t, string(embeddingMetaKey(n.ID)), key, "carried chunks must not be rewritten")
						}
					}
					for key := range tx.pendingDeletes {
						if key[0] == prefixEmbedding {
							require.Equal(t, string(embeddingMetaKey(n.ID)), key, "carried chunks must not be deleted")
						}
					}
				}
				require.NoError(t, tx.Commit())
			}
			update("source")
			check := func() {
				got, err := b.GetStoredNode(ctx, n.ID)
				require.NoError(t, err)
				require.True(t, got.UpdatedAt.IsZero())
				require.Equal(t, true, got.Properties["flag"])
				require.Len(t, got.ChunkEmbeddings, len(tc.chunks))
				require.True(t, sameChunkEmbeddings(tc.chunks, got.ChunkEmbeddings))
				// Body metadata uses the wire integer width for chunk_count.
				require.Len(t, got.EmbedMeta, len(meta))
				require.Equal(t, len(tc.chunks), chunkCountFromMeta(got.EmbedMeta))
				require.Equal(t, true, got.EmbedMeta["has_embedding"])
				require.Equal(t, "worker", got.EmbedMeta["model"])
			}
			check()
			require.NoError(t, b.Close())
			b = open()
			check()
			require.Equal(t, tc.keys, countQueryReadEmbeddingKeys(t, b, n.ID))

			update("changed")
			require.NoError(t, b.Close())
			b = open()
			got, err := b.GetStoredNode(ctx, n.ID)
			require.NoError(t, err)
			require.Equal(t, "changed", got.Properties["text"])
			require.Empty(t, got.ChunkEmbeddings)
			require.Empty(t, got.EmbedMeta)
			require.Zero(t, countQueryReadEmbeddingKeys(t, b, n.ID))
		})
	}
}
