package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// snapshotDueLab is a journaled store whose automatic compaction the test runs
// one check at a time.
type snapshotDueLab struct {
	t         *testing.T
	root      string
	retention time.Duration
	syncMode  string
	*WALEngine
}

func newSnapshotDueLab(t *testing.T) *snapshotDueLab {
	t.Helper()
	t.Cleanup(config.WithWALEnabled())
	lab := &snapshotDueLab{t: t, root: t.TempDir()}
	lab.open()
	return lab
}

func (l *snapshotDueLab) open() {
	l.t.Helper()
	native, err := fixtureowner.TrackResult[*BadgerEngine](l.t, ErrStorageClosed)(NewBadgerEngine(filepath.Join(l.root, "store")))
	require.NoError(l.t, err)
	cfg := DefaultWALConfig()
	cfg.RetentionMaxAge = l.retention
	if l.syncMode != "" {
		cfg.SyncMode = l.syncMode
	}
	wal, err := NewWAL(filepath.Join(l.root, "wal"), cfg)
	require.NoError(l.t, err)
	engine := NewWALEngine(native, wal)
	l.t.Cleanup(func() { require.NoError(l.t, engine.Close()) })
	l.WALEngine = engine
	l.snapshotDir = filepath.Join(l.root, "snapshots")
}

func (l *snapshotDueLab) set(id string, properties map[string]any) {
	l.t.Helper()
	node := &Node{ID: NodeID("test:" + id), Labels: []string{"Doc"}, Properties: properties}
	if _, err := l.GetNode(l.t.Context(), node.ID); err == nil {
		require.NoError(l.t, l.UpdateNode(l.t.Context(), NodeUpdateRequest{After: node}))
		return
	}
	_, err := l.CreateNode(l.t.Context(), node)
	require.NoError(l.t, err)
}

// check runs one automatic check and returns the published snapshots, newest
// first.
func (l *snapshotDueLab) check() []RecoverySnapshotFile {
	l.t.Helper()
	require.NoError(l.t, l.createSnapshotAndCompact(l.t.Context(), saveCompactionSnapshot))
	files, err := RecoverySnapshotFiles(l.snapshotDir)
	if len(files) == 0 {
		return nil
	}
	require.NoError(l.t, err)
	return files
}

// changes counts the COMMITs that no snapshot has retired, pending their bytes.
func (l *snapshotDueLab) changes() int64 {
	l.wal.mu.Lock()
	defer l.wal.mu.Unlock()
	changes, _ := l.wal.sinceLocked(l.wal.snapshotCut)
	return changes
}

func (l *snapshotDueLab) pending() int64 {
	l.t.Helper()
	bytes, err := l.wal.PendingBytes()
	require.NoError(l.t, err)
	return bytes
}

func (l *snapshotDueLab) age(file RecoverySnapshotFile, by time.Duration) {
	l.t.Helper()
	at := time.Now().Add(-by)
	require.NoError(l.t, os.Chtimes(file.Path, at, at))
}

// One changed property is no reason to copy the store: the change stays in the
// journal, and the last snapshot together with the journal still holds it.
func TestSmallChangesWriteNoFullSnapshot(t *testing.T) {
	lab := newSnapshotDueLab(t)
	require.Empty(t, lab.check(), "a store nobody has written to gets no snapshot")
	for i := range 500 {
		lab.set(fmt.Sprintf("doc-%d", i), map[string]any{"text": strings.Repeat("prose ", 100), "rev": int64(0)})
	}
	first := lab.check()
	require.Len(t, first, 1, "the first change gives a store its first snapshot")

	for rev := int64(1); rev <= 5; rev++ {
		lab.set("doc-7", map[string]any{"text": "changed", "rev": rev})
		require.Equal(t, first, lab.check(), "one changed property leads to a complete copy of the store")
	}
	require.NoError(t, lab.wal.Sync())
	recovered, err := fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), lab.wal.config.Dir, first[0].Path))
	require.NoError(t, err)
	node, err := recovered.GetNode(t.Context(), "test:doc-7")
	require.NoError(t, err)
	require.EqualValues(t, 5, node.Properties["rev"])
	count, err := recovered.NodeCount(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 500, count)
}

// The journal since the last snapshot decides: the least amount in a small
// store, a share of the snapshot in a large one. The decision does not depend
// on the process that wrote the journal.
func TestEnoughChangesWriteTheNextSnapshot(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("first", map[string]any{"rev": int64(0)})
	require.Len(t, lab.check(), 1)
	require.NoError(t, lab.Close())
	lab.open()

	text := strings.Repeat("a line of a long text\n", 1<<20/22)
	journal := func() int64 {
		pending, err := lab.wal.PendingBytes()
		require.NoError(t, err)
		return pending
	}
	written := 0
	fill := func(bytes int64) {
		for ; journal() < bytes; written++ {
			lab.set(fmt.Sprintf("long-%d", written%4), map[string]any{"text": text, "rev": int64(written)})
		}
	}
	fill(snapshotMinBytes - 2<<20)
	require.Len(t, lab.check(), 1, "below the least amount")
	fill(snapshotMinBytes)

	// The same journal beside a snapshot so large that its share is not reached.
	newest := lab.check
	files, err := RecoverySnapshotFiles(lab.snapshotDir)
	require.NoError(t, err)
	share := func(journal int64) int64 { return int64(float64(journal) / snapshotByteShare) }
	require.NoError(t, os.Truncate(files[0].Path, share(journal()+1<<20)))
	require.Len(t, newest(), 1, "below the share of a large store")
	require.NoError(t, lab.Close())
	lab.open()
	require.Len(t, newest(), 1, "opening the store is no reason for a snapshot")
	require.NoError(t, os.Truncate(files[0].Path, share(journal())))
	require.Len(t, newest(), 2, "the journal has reached the share, though all of it was written before the store was opened")
	require.Less(t, journal(), int64(1<<20), "the snapshot retires the journal it covers")
}

// A start checks every COMMIT of the journal, so many small ones lead to a
// snapshot before their bytes would. A COMMIT counts once, however many entities
// it has, and the markers around a transaction do not count.
func TestManySmallChangesWriteTheNextSnapshot(t *testing.T) {
	lab := newSnapshotDueLab(t)
	const enough = snapshotMinChanges + 5_000
	nodes := make([]*Node, enough)
	for i := range nodes {
		nodes[i] = &Node{ID: NodeID(fmt.Sprintf("test:doc-%d", i))}
	}
	require.NoError(t, lab.BulkCreateNodes(t.Context(), nodes[100:]))
	require.Len(t, lab.check(), 1)
	require.NoError(t, lab.BulkCreateNodes(t.Context(), nodes[:100]))
	require.EqualValues(t, 1, lab.changes(), "one COMMIT")
	record := func(until int64) {
		for lab.changes() < until {
			require.NoError(t, lab.wal.Append(OpUpdateEmbedding, WALNodeData{Node: &Node{ID: "test:doc-1"}}))
		}
	}
	for range 100 {
		require.NoError(t, lab.wal.Append(OpTxCommit, WALTxData{TxID: "marker"}))
	}
	record(enough - 1)
	require.Less(t, lab.pending(), int64(snapshotMinBytes), "the fixture stays below the least amount of bytes")
	require.Len(t, lab.check(), 1, "fewer COMMITs than entities")
	record(enough)
	require.Len(t, lab.check(), 2)
	require.Zero(t, lab.changes())
}

func TestChangesWorthASnapshotFollowTheStoreWithinLimits(t *testing.T) {
	for entities, want := range map[int64]int64{0: 10_000, 9_999: 10_000, 35_000: 35_000, 1_000_000: 1_000_000, 90_000_000: 1_000_000} {
		require.Equal(t, want, changesWorthASnapshot(entities), "%d entities", entities)
	}
}

// Retention keeps segments that a snapshot covers. Only what lies behind its cut
// are changes since that snapshot.
func TestRetainedSegmentsAreNoReasonForASnapshot(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.retention = time.Hour
	require.NoError(t, lab.Close())
	lab.open()
	text := strings.Repeat("a line of a long text\n", 1<<20/22)
	for i := 0; lab.wal.bytes.Load() < snapshotMinBytes+1<<20; i++ {
		lab.set(fmt.Sprintf("long-%d", i%4), map[string]any{"text": text, "rev": int64(i)})
	}
	require.Len(t, lab.check(), 1)
	manifest, err := accessWALManifest(lab.wal.config.Dir, walReadManifest, nil)
	require.NoError(t, err)
	require.NotEmpty(t, manifest.Segments)
	require.Equal(t, manifest.SnapshotCoveredThrough, manifest.Segments[len(manifest.Segments)-1].LastSeq, "the cut lies between two files")
	for rev := range int64(3) {
		lab.set("small", map[string]any{"rev": rev})
		require.Len(t, lab.check(), 1, "one changed property leads to a complete copy of the store")
	}
	behind, err := lab.wal.PendingBytes()
	require.NoError(t, err)
	require.Less(t, behind, int64(16<<10))
	require.NoError(t, lab.Close())
	lab.open()
	reopened, err := lab.wal.PendingBytes()
	require.NoError(t, err)
	require.Equal(t, behind, reopened, "opening the journal finds the same records behind the cut")
	require.Len(t, lab.check(), 1)
}

func TestOldSnapshotIsReplacedAfterAnyChange(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("doc", map[string]any{"rev": int64(0)})
	files := lab.check()
	require.Len(t, files, 1)
	lab.age(files[0], snapshotMaxAge)
	require.Len(t, lab.check(), 1, "an unchanged store keeps its old snapshot")
	lab.age(files[0], snapshotMaxAge-time.Hour)
	lab.set("doc", map[string]any{"rev": int64(1)})
	require.Len(t, lab.check(), 1)
	require.NoError(t, lab.Close())
	lab.open()
	require.Len(t, lab.check(), 1, "opening the store is no reason for a snapshot")
	lab.age(files[0], snapshotMaxAge)
	require.Len(t, lab.check(), 2, "a change from before the restart gets into a snapshot without another write")
}

// The snapshots from before a native restore belong to the replaced store and
// cannot rebuild the restored one.
func TestRestoredStoreGetsItsOwnSnapshot(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("doc", map[string]any{"rev": int64(0)})
	require.Len(t, lab.check(), 1)
	lab.wal.RecordNativeRestore(NativeRestore{Through: lab.wal.Sequence()})
	lab.set("doc", map[string]any{"rev": int64(1)})
	require.Len(t, lab.check(), 2)
	lab.set("doc", map[string]any{"rev": int64(2)})
	require.Len(t, lab.check(), 2, "the snapshot of the restored store counts from now on")
}

// A snapshot that could not be written stays due, and the journal keeps every
// change until one succeeds.
func TestFailedSnapshotStaysDue(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("doc", map[string]any{"rev": int64(0)})
	files := lab.check()
	require.Len(t, files, 1)
	lab.age(files[0], snapshotMaxAge)
	lab.set("doc", map[string]any{"rev": int64(1)})
	before, err := lab.wal.PendingBytes()
	require.NoError(t, err)
	for range 2 {
		err := lab.createSnapshotAndCompact(t.Context(), func(context.Context, compactionSnapshot, string) error { return syscall.ENOSPC })
		require.ErrorIs(t, err, syscall.ENOSPC)
		after, err := lab.wal.PendingBytes()
		require.NoError(t, err)
		require.GreaterOrEqual(t, after, before)
	}
	require.Len(t, lab.check(), 2)
}
