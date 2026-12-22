package storage

import (
	"fmt"
	"os"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

const reportScaleVectorDims = 2048

func seedReportScaleVectorNode(t *testing.T, wrapped *WALEngine, id NodeID, count int) {
	t.Helper()
	_, err := wrapped.CreateNode(t.Context(), &Node{
		ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha"},
	})
	require.NoError(t, err)
	stored, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	image := CopyNode(stored)
	image.ChunkEmbeddings = make([][]float32, count)
	for i := range image.ChunkEmbeddings {
		vector := make([]float32, reportScaleVectorDims)
		for j := range vector {
			vector[j] = float32(1) + float32(i*reportScaleVectorDims+j)/7
		}
		image.ChunkEmbeddings[i] = vector
	}
	image.EmbedMeta = map[string]any{
		"has_embedding": true, "chunk_count": count, "embedding_dimensions": reportScaleVectorDims,
	}
	require.NoError(t, wrapped.UpdateNodeEmbeddingSidecar(t.Context(), image))
}

func requireReportScaleVectors(t *testing.T, node *Node, count int) {
	t.Helper()
	require.Len(t, node.ChunkEmbeddings, count)
	for i, vector := range node.ChunkEmbeddings {
		fixtureowner.RequireFloat32Vector(t, "managed chunk", vector, reportScaleVectorDims, func(j int) float32 {
			return float32(1) + float32(i*reportScaleVectorDims+j)/7
		})
	}
	require.EqualValues(t, count, node.EmbedMeta["chunk_count"])
}

func TestFirstPropertyEditAfterWideVectorAckKeepsJournalBounded(t *testing.T) {
	_, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	const id NodeID = "test:wide-first-edit"
	seedReportScaleVectorNode(t, wrapped, id, 200)
	wal := wrapped.GetWAL()
	before := wal.Stats().BytesWritten
	node, err := wrapped.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties["status"] = int64(1)
	require.NoError(t, wrapped.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
	editBytes := wal.Stats().BytesWritten - before
	t.Logf("N152222 wide_first_edit_journal_bytes=%d", editBytes)
	require.Less(t, editBytes, int64(32<<10), "the first edit must not journal 200 unchanged wide vectors")

	recovered := openLargeCommitTestEngine(t, t.TempDir())
	entries, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	for _, entry := range entries {
		require.NoError(t, ReplayWALEntry(t.Context(), recovered, entry), "replay sequence %d (%s)", entry.Sequence, entry.Operation)
	}
	got, err := recovered.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.Properties["status"])
	requireReportScaleVectors(t, got, 200)
}

// TestFirstMultiNodeEditAfterEmbeddingAckKeepsJournalBounded exercises the
// semantic transaction path that previously included every unchanged vector
// in the first multi-node edit after acknowledgement.
func TestFirstMultiNodeEditAfterEmbeddingAckKeepsJournalBounded(t *testing.T) {
	engine, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	wal := wrapped.GetWAL()
	nodeCount, extraVectors, editLimit := 10, 0, int64(32<<10)
	if os.Getenv("N152222_REPORT_SCALE") == "1" {
		// Four edits across 258 nodes with 6,058 2,048-dimensional vectors
		// match the report's commit shape. Keep
		// the regular package check small; run this scale explicitly.
		nodeCount, extraVectors, editLimit = 258, 124, int64(1<<20)
	}
	var ids []NodeID
	beforeSeed := wal.Stats().BytesWritten
	seedStarted := time.Now()
	for i := 0; i < nodeCount; i++ {
		id := NodeID(fmt.Sprintf("test:multi-%02d", i))
		ids = append(ids, id)
		vectors := 23
		if i < extraVectors {
			vectors++
		}
		if extraVectors == 0 {
			seedPropertyUpdateVectorNode(t, engine, wrapped, id, vectors)
		} else {
			seedReportScaleVectorNode(t, wrapped, id, vectors)
		}
	}
	seedDuration := time.Since(seedStarted)
	seedBytes := wal.Stats().BytesWritten - beforeSeed
	beforeUpdate := wal.Stats().BytesWritten
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	rounds := 1
	if extraVectors != 0 {
		rounds = 4
	}
	for round := 0; round < rounds; round++ {
		for _, id := range ids {
			node, err := tx.GetNode(t.Context(), id)
			require.NoError(t, err)
			node.Properties["status"] = int64(7 - (rounds - round - 1))
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node}))
		}
	}
	commitStarted := time.Now()
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: tx.ID})
	require.NoError(t, err)
	defer prepared.Abort()
	receipt, err := wrapped.SubmitEntityCommit(t.Context(), prepared, nil)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(t.Context()))
	commitDuration := time.Since(commitStarted)
	updateBytes := wal.Stats().BytesWritten - beforeUpdate
	t.Logf("N152222 seed_journal_bytes=%d first_update_journal_bytes=%d total_bytes=%d seed_ms=%d commit_ms=%d", seedBytes, updateBytes, seedBytes+updateBytes, seedDuration.Milliseconds(), commitDuration.Milliseconds())
	require.Less(t, updateBytes, editLimit, "the edit must reference the durable predecessor instead of journaling all unchanged vectors")
	recovered := openLargeCommitTestEngine(t, t.TempDir())
	entries, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	for _, entry := range entries {
		require.NoError(t, ReplayWALEntry(t.Context(), recovered, entry))
	}
	for i, id := range ids {
		node, err := wrapped.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.EqualValues(t, 7, node.Properties["status"])
		vectors := 23
		if i < extraVectors {
			vectors++
		}
		if extraVectors == 0 {
			requirePropertyUpdateVectors(t, node, vectors)
		} else {
			requireReportScaleVectors(t, node, vectors)
		}
		node, err = recovered.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.EqualValues(t, 7, node.Properties["status"])
		if extraVectors == 0 {
			requirePropertyUpdateVectors(t, node, vectors)
		} else {
			requireReportScaleVectors(t, node, vectors)
		}
	}
}
