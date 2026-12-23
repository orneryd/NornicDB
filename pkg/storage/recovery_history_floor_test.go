package storage

import (
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// TestRebuiltStoreRejectsHistoryBeforeReconstruction checks nodes and
// relationships. Below the reconstruction floor a relationship read
// reports unavailable history, and the rebuilt relationship itself still
// answers at a covered time. The snapshot sequence is zero because the journal
// holds only the later change.
func TestRebuiltStoreRejectsHistoryBeforeReconstruction(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())

	root := t.TempDir()
	options := func(dir string) BadgerOptions {
		return BadgerOptions{
			DataDir:       dir,
			EngineOptions: EngineOptions{RetentionPolicy: RetentionPolicy{MaxVersionsPerKey: 100}},
		}
	}
	source, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options(filepath.Join(root, "source"))))
	require.NoError(t, err)

	walDir := filepath.Join(root, "wal")
	wal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, wal.Close()) })

	start, end := NodeID("history:a"), NodeID("history:b")
	for _, node := range []*Node{
		{ID: start, Labels: []string{"Account"}, Properties: map[string]any{"id": "a", "balance": int64(100)}},
		{ID: end, Labels: []string{"Account"}, Properties: map[string]any{"id": "b", "balance": int64(100)}},
	} {
		_, err = source.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	edge := &Edge{ID: "history:owns", StartNode: start, EndNode: end, Type: "OWNS", Properties: map[string]any{"since": int64(1)}}
	require.NoError(t, source.CreateEdge(t.Context(), edge))
	earlier := time.Now().UTC()

	snapshotPath := filepath.Join(root, "snapshot.nds")
	require.NoError(t, SaveStreamingSnapshot(t.Context(), source, snapshotPath, SnapshotOptions{Sequence: 0}))

	updated := copyEdge(edge)
	updated.Properties = map[string]any{"since": int64(2)}
	require.NoError(t, source.UpdateEdge(t.Context(), EdgeUpdateRequest{After: updated}))
	require.NoError(t, wal.AppendWithDatabase(OpUpdateEdge, WALEdgeData{Edge: updated}, "history"))
	require.NoError(t, wal.Close())

	rebuilt, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options(filepath.Join(root, "rebuilt"))))
	require.NoError(t, err)
	result, _, err := RecoverIntoEngine(t.Context(), rebuilt, walDir, snapshotPath)
	require.NoError(t, err)
	require.Zero(t, result.Failed)
	require.Equal(t, 1, result.Applied)

	before := historicalOpen(t, source, earlier)
	previous, err := before.GetEdge(t.Context(), edge.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, previous.Properties["since"])

	after := historicalOpen(t, rebuilt, earlier)
	_, err = after.GetNode(t.Context(), start)
	require.ErrorIs(t, err, ErrHistoryNotRetained)
	_, err = after.GetNodesByLabel(t.Context(), "Account")
	require.ErrorIs(t, err, ErrHistoryNotRetained)
	_, err = after.GetEdge(t.Context(), edge.ID)
	require.ErrorIs(t, err, ErrHistoryNotRetained)

	covered := historicalOpen(t, rebuilt, time.Now().UTC())
	nodes, err := covered.GetNodesByLabel(t.Context(), "Account")
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	current, err := covered.GetEdge(t.Context(), edge.ID)
	require.NoError(t, err)
	require.EqualValues(t, 2, current.Properties["since"])
}
