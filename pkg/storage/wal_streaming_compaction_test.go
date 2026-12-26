package storage

import (
	"context"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestAutoCompactionWritesRecoverableStreamingSnapshot(t *testing.T) {
	defer config.WithWALEnabled()()
	root := t.TempDir()
	wal, err := NewWAL("", &WALConfig{Dir: filepath.Join(root, "wal"), SyncMode: "immediate"})
	require.NoError(t, err)
	engine := newTestMemoryEngine(t)
	walEngine := NewWALEngine(engine, wal)
	t.Cleanup(func() { require.NoError(t, walEngine.Close()) })
	walmart := NodeID("nornic:walmart")
	target := NodeID("nornic:target")
	_, err = walEngine.CreateNode(t.Context(), &Node{ID: walmart, Labels: []string{"Store"}})
	require.NoError(t, err)
	_, err = walEngine.CreateNode(t.Context(), &Node{ID: target, Labels: []string{"Store"}})
	require.NoError(t, err)
	require.NoError(t, walEngine.CreateEdge(t.Context(), &Edge{ID: "nornic:near", StartNode: walmart, EndNode: target, Type: "NEAR"}))

	walEngine.snapshotDir = filepath.Join(root, "snapshots")
	require.NoError(t, walEngine.createSnapshotAndCompact(walEngine.work.Context(), saveCompactionSnapshot))
	paths, err := filepath.Glob(filepath.Join(walEngine.snapshotDir, "snapshot-*.json"))
	require.NoError(t, err)
	require.Len(t, paths, 1)
	header, err := os.ReadFile(paths[0])
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(header), len(streamSnapshotMagic))
	require.Equal(t, streamSnapshotMagic, string(header[:len(streamSnapshotMagic)]))

	recovered, err := fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), wal.config.Dir, paths[0]))
	require.NoError(t, err)
	nodes, err := recovered.AllNodes(context.Background())
	require.NoError(t, err)
	edges, err := recovered.AllEdges(context.Background())
	require.NoError(t, err)
	require.Len(t, nodes, 2)
	require.Len(t, edges, 1)
}

func BenchmarkIdleAutoCompaction(b *testing.B) {
	defer config.WithWALEnabled()()
	root := b.TempDir()
	wal, err := NewWAL("", &WALConfig{Dir: filepath.Join(root, "wal"), SyncMode: "immediate"})
	require.NoError(b, err)
	walEngine := NewWALEngine(fixtureowner.Own(b, fixtureowner.Track(b, NewMemoryEngine(), ErrStorageClosed)), wal)
	b.Cleanup(func() { require.NoError(b, walEngine.Close()) })
	walEngine.snapshotDir = filepath.Join(root, "snapshots")
	_, err = walEngine.CreateNode(b.Context(), &Node{ID: "nornic:document"})
	require.NoError(b, err)
	require.NoError(b, walEngine.createSnapshotAndCompact(walEngine.work.Context(), saveCompactionSnapshot))

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := walEngine.createSnapshotAndCompact(walEngine.work.Context(), saveCompactionSnapshot); err != nil {
			b.Fatal(err)
		}
	}
}

// takePeriodicSnapshot uses the same writer and journal truncation as automatic
// compaction, returning the single snapshot made in this fresh fixture.
func takePeriodicSnapshot(t *testing.T, journal *WALEngine, root string) string {
	t.Helper()
	journal.snapshotDir = filepath.Join(root, "snapshots")
	require.NoError(t, os.MkdirAll(journal.snapshotDir, 0o755))
	require.NoError(t, journal.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot))
	entries, err := os.ReadDir(journal.snapshotDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	return filepath.Join(journal.snapshotDir, entries[0].Name())
}
