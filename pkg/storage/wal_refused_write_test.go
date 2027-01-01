package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"go/ast"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fullDisk refuses what the journal writes while it is full. A real disk can take
// the beginning of a record before it does.
type fullDisk struct {
	file  *os.File
	full  bool
	torn  bool
	taken func() // called once, by the next write that the disk takes
}

func (d *fullDisk) Write(p []byte) (int, error) {
	if !d.full {
		if d.taken != nil {
			d.taken()
			d.taken = nil
		}
		return d.file.Write(p)
	}
	taken := 0
	if d.torn {
		taken, _ = d.file.Write(p[:len(p)/2])
	}
	return taken, syscall.ENOSPC
}

// refuseWrites puts a full disk under the active file of w.
func refuseWrites(w *WAL, torn bool) *fullDisk {
	w.mu.Lock()
	defer w.mu.Unlock()
	disk := &fullDisk{file: w.physical.Handle(), full: true, torn: torn}
	w.setWriterLocked(disk)
	return disk
}

// repairWriter is what the next check of the automatic compaction does once the
// disk has room again.
func repairWriter(t *testing.T, w *WAL, disk *fullDisk) {
	t.Helper()
	disk.full = false
	w.mu.Lock()
	defer w.mu.Unlock()
	require.NoError(t, w.settleWriterForRecoveryReadLocked())
}

// A refused write uses up a number, and no file has a record with it. If it was the
// last write before the file is sealed, the file is whole all the same: it is named
// after the record that is in it, and so is the snapshot that covers it.
func TestRefusedLastWriteLeavesAWholeFile(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for _, torn := range []bool{false, true} {
		t.Run(fmt.Sprintf("torn=%v", torn), func(t *testing.T) {
			dir := t.TempDir()
			wal, err := NewWAL(dir, nil)
			require.NoError(t, err)
			require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": 1}))
			require.NoError(t, wal.Sync())
			disk := refuseWrites(wal, torn)
			require.ErrorIs(t, wal.Append(OpCheckpoint, map[string]any{"i": 2}), syscall.ENOSPC)
			require.EqualValues(t, 1, wal.LastRecord(), "also while the disk is full")
			repairWriter(t, wal, disk)
			require.EqualValues(t, 2, wal.Sequence(), "the number has been given out")
			require.EqualValues(t, 1, wal.LastRecord(), "but no record has it")

			cut, err := wal.cutForSnapshot()
			require.NoError(t, err)
			require.EqualValues(t, 1, cut)
			manifest, err := accessWALManifest(dir, walReadManifest, nil)
			require.NoError(t, err)
			require.Len(t, manifest.Segments, 1)
			require.Equal(t, [3]uint64{1, 1, 1}, [3]uint64{manifest.Segments[0].FirstSeq, manifest.Segments[0].LastSeq, uint64(manifest.Segments[0].Records)})
			require.NoError(t, wal.Close())

			reopened, err := NewWAL(dir, nil)
			require.NoError(t, err)
			require.NoError(t, reopened.Append(OpCheckpoint, map[string]any{"i": 3}))
			require.NoError(t, reopened.Close())
			entries, err := ReadWALEntriesAfter(t.Context(), dir, cut, WALReadDirectory)
			require.NoError(t, err)
			require.Len(t, entries, 1, "a snapshot of that cut does not hide the next record")
		})
	}
}

// An embedding audit can be damaged and skipped, because it is made anew. The
// number of records says that nothing else is gone. The numbers themselves say
// nothing: one is missing in front of the audit, which a full disk has refused.
func TestSkippedLastAuditBehindARefusedWriteIsNoLoss(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for name, listed := range map[string]func(t *testing.T, dir string){
		"with a count":     func(*testing.T, string) {},
		"listed by v1.5.6": listedByV156,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			wal, err := NewWAL(dir, nil)
			require.NoError(t, err)
			require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": 1}))
			disk := refuseWrites(wal, false)
			require.ErrorIs(t, wal.Append(OpCheckpoint, map[string]any{"i": 2}), syscall.ENOSPC)
			repairWriter(t, wal, disk)
			require.NoError(t, wal.Append(OpUpdateEmbedding, WALNodeData{Node: &Node{ID: "test:a"}}))
			_, err = wal.cutForSnapshot()
			require.NoError(t, err)
			path := filepath.Join(walSegmentsDir(dir), wal.finished[0].name)
			require.NoError(t, wal.Close())
			listed(t, dir)
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			size := func(at int) int { return int(binary.LittleEndian.Uint32(raw[at+5:])) }
			audit := int(alignUp(int64(9 + size(0) + 4 + 8)))
			raw[audit+9+size(audit)] ^= 1 // its checksum
			require.NoError(t, os.WriteFile(path, raw, 0o600))

			entries, err := ReadWALEntriesFromDir(t.Context(), dir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			reopened, err := NewWAL(dir, nil)
			require.NoError(t, err)
			require.NoError(t, reopened.Close())
		})
	}
}

// A program that calls the functions of v1.5.6 itself can get a file that is named
// after a number whose record the disk has refused; the server of v1.5.6 writes a
// checkpoint first. The list says how long the file was, and that says whether
// anything is gone. Nobody has said it of a file that is not listed.
func TestFileNamedAfterARefusedNumberIsWholeAtItsListedLength(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for name, tc := range map[string]struct {
		unlisted bool
		damage   func(raw []byte, last int) []byte
		whole    bool
	}{
		"as it was written":            {whole: true, damage: func(raw []byte, _ int) []byte { return raw }},
		"its last record is gone":      {damage: func(raw []byte, last int) []byte { return raw[:last] }},
		"cut in its last record":       {damage: func(raw []byte, last int) []byte { return raw[:last+20] }},
		"its last record is zero":      {damage: func(raw []byte, last int) []byte { clear(raw[last:]); return raw }},
		"not listed, as after a crash": {unlisted: true, damage: func(raw []byte, _ int) []byte { return raw }},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			wal, err := NewWAL(dir, nil)
			require.NoError(t, err)
			for i := range 2 {
				require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": i}))
			}
			require.NoError(t, wal.Close())
			raw, err := os.ReadFile(walActivePath(dir))
			require.NoError(t, err)
			last := int(alignUp(int64(9 + binary.LittleEndian.Uint32(raw[5:]) + 4 + 8)))
			named := fmt.Sprintf("seg-%020d-%020d.wal", 1, 3)
			manifest := &WALManifest{Segments: []WALSegment{{FirstSeq: 1, LastSeq: 3, SizeBytes: int64(len(raw)), Path: named}}}
			if tc.unlisted {
				manifest.Segments = nil
			}
			_, err = accessWALManifest(dir, walPublishManifest, manifest)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(walSegmentsDir(dir), named), tc.damage(raw, last), 0o600))
			require.NoError(t, os.Remove(walActivePath(dir)))

			entries, err := ReadWALEntriesFromDir(t.Context(), dir)
			reopened, openErr := NewWAL(dir, nil)
			if !tc.whole {
				require.ErrorContains(t, err, named)
				require.ErrorContains(t, openErr, named)
				return
			}
			require.NoError(t, err)
			require.Len(t, entries, 2)
			require.NoError(t, openErr)
			require.EqualValues(t, 3, reopened.Sequence(), "a snapshot of that version can cover the number")
			require.NoError(t, reopened.Close())
		})
	}
}

// The marker of a native restore says up to where the journal belongs to the store
// that is gone. The next record is not part of that, whatever number it gets.
func TestNativeRestoreDoesNotCoverARefusedNumber(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	wal, err := NewWAL(t.TempDir(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, wal.Close()) })
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": 1}))
	disk := refuseWrites(wal, false)
	require.ErrorIs(t, wal.Append(OpCheckpoint, map[string]any{"i": 2}), syscall.ENOSPC)
	repairWriter(t, wal, disk)
	wal.RecordNativeRestore(NativeRestore{Through: wal.Sequence()})
	require.EqualValues(t, 1, wal.nativeRestore.Through)
}

// The first snapshot of a store can come after a first write that the disk has
// refused, and a power loss can take the checkpoint behind it. The next start gives
// the refused number to another record, and a rebuild has to bring that one back.
func TestSnapshotDoesNotCoverARefusedNumber(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	open := func(root string) (*WALEngine, *WAL) {
		native, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
		require.NoError(t, err)
		wal, err := NewWAL(filepath.Join(root, "wal"), nil)
		require.NoError(t, err)
		return NewWALEngine(native, wal), wal
	}
	root, lost := t.TempDir(), t.TempDir()
	engine, wal := open(root)
	disk := refuseWrites(wal, false)
	require.ErrorIs(t, wal.Append(OpCheckpoint, map[string]any{"i": 1}), syscall.ENOSPC)
	disk.full = false
	snapshots := filepath.Join(root, "snapshots")
	require.NoError(t, os.MkdirAll(snapshots, 0o700))
	require.NoError(t, engine.createSnapshotAndCompactAt(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
		err := saveCompactionSnapshot(ctx, snapshot, path)
		copyFiles(t, filepath.Join(root, "wal"), filepath.Join(lost, "wal"))
		copyFiles(t, snapshots, filepath.Join(lost, "snapshots"))
		return err
	}, snapshots, false))
	require.NoError(t, engine.Close())
	require.NoError(t, os.Truncate(walActivePath(filepath.Join(lost, "wal")), 0))

	engine, wal = open(lost)
	var writes []matrixWrite
	for _, id := range []string{"a", "b"} {
		_, err := engine.CreateNode(t.Context(), &Node{ID: NodeID("test:" + id), Properties: map[string]any{"rev": int64(1)}})
		require.NoError(t, err)
		writes = append(writes, matrixWrite{wal.Sequence(), id, 1})
	}
	require.EqualValues(t, 1, writes[0].through, "the refused number is given out again")
	require.NoError(t, engine.Close())
	require.NoError(t, newMatrixCases(t).rebuild(t, "behind the first snapshot", lost, writes, matrixDamage{name: "undamaged", left: len(writes)}, true))
}

// A repair that cannot read the journal has failed, and changes nothing about what
// its writer has written. The next one, with the file back, goes on.
func TestFailedRepairDoesNotCoverARefusedNumber(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	wal, err := NewWAL(dir, nil)
	require.NoError(t, err)
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": 1}))
	disk := refuseWrites(wal, true)
	require.ErrorIs(t, wal.Append(OpCheckpoint, map[string]any{"i": 2}), syscall.ENOSPC)
	disk.full = false
	away := filepath.Join(t.TempDir(), "wal.log")
	unreadable := func(repair func() error) {
		t.Helper()
		require.NoError(t, os.Rename(walActivePath(dir), away))
		require.ErrorIs(t, repair(), os.ErrNotExist)
		require.NoError(t, os.Rename(away, walActivePath(dir)))
		require.EqualValues(t, 1, wal.LastRecord())
	}
	boundary := func() error { _, err := wal.NativeRestoreBoundary(); return err }
	reload := func() error {
		wal.mu.Lock()
		defer wal.mu.Unlock()
		return wal.loadActiveFile()
	}
	unreadable(boundary)
	unreadable(reload)
	// The file goes while the repair is under way: its end has been checked, and the
	// disk takes the trial write, but the records cannot be read again.
	disk.taken = func() { require.NoError(t, os.Rename(walActivePath(dir), away)) }
	require.ErrorIs(t, boundary(), os.ErrNotExist)
	require.NoError(t, os.Rename(away, walActivePath(dir)))
	require.EqualValues(t, 1, wal.LastRecord())
	require.Error(t, wal.Append(OpCheckpoint, map[string]any{"i": 3}), "the writer is not repaired")
	require.NoError(t, boundary())
	unreadable(reload)
	wal.RecordNativeRestore(NativeRestore{Through: wal.Sequence()})
	require.EqualValues(t, 1, wal.nativeRestore.Through)
	require.NoError(t, wal.Close())
	reopened, err := NewWAL(dir, nil)
	require.NoError(t, err)
	require.EqualValues(t, 1, reopened.Sequence())
	require.NoError(t, reopened.Close())
}

// Two ways in which the last record is not the last one whose append has succeeded.
func TestLastRecordIsTheLastOneInTheFile(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	t.Run("two wait in the writer", func(t *testing.T) {
		cfg := DefaultWALConfig()
		cfg.SyncMode, cfg.DeferAppendFlush = "none", true
		wal, err := NewWAL(t.TempDir(), cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, wal.Close()) })
		for i := range 2 {
			require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": i}))
		}
		require.EqualValues(t, 2, wal.LastRecord())
		entries, err := ReadWALEntriesFromDir(t.Context(), wal.config.Dir)
		require.NoError(t, err)
		require.Len(t, entries, 2)
	})
	t.Run("one is in the file although its write has failed", func(t *testing.T) {
		wal, err := NewWAL(t.TempDir(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, wal.Close()) })
		require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": 1}))
		disk := &acceptedDiskFullTarget{file: wal.physical.Handle(), recordBeforeFailure: true}
		disk.full.Store(true)
		wal.mu.Lock()
		wal.setWriterLocked(disk)
		wal.mu.Unlock()
		require.ErrorIs(t, wal.Append(OpCheckpoint, map[string]any{"i": 2}), syscall.ENOSPC)
		disk.full.Store(false)
		require.EqualValues(t, 1, wal.LastRecord(), "a snapshot must not cover it: the store may not have it")
		boundary, err := wal.NativeRestoreBoundary()
		require.NoError(t, err)
		require.EqualValues(t, 2, boundary, "but it belongs to the store that a native restore replaces")
	})
}

// refusedWrite says what the disk refuses, and what happens after that. The store
// takes no write and no snapshot any more after a commit of its own whose record is
// refused, until the next start. After an accepted command it goes on.
type refusedWrite struct {
	accepted        bool
	repaired, later bool
	end             string
}

func (r refusedWrite) String() string {
	what := "a commit"
	if r.accepted {
		what = "an accepted command"
	}
	return fmt.Sprintf("%s, repaired=%v, later=%v, %s", what, r.repaired, r.later, r.end)
}

// refusedWriteStates copies the files of a store whose disk has been full for one
// write, at every point where it can end after that. before says how many writes
// are in the active file in front of the refused one. If the writer is not repaired,
// the disk stays full until the end.
func refusedWriteStates(t *testing.T, keep time.Duration, before int, torn bool, way refusedWrite) []matrixState {
	t.Helper()
	t.Cleanup(config.WithWALEnabled())
	root := t.TempDir()
	journal, snapshots := filepath.Join(root, "wal"), filepath.Join(root, "snapshots")
	require.NoError(t, os.MkdirAll(snapshots, 0o700))
	native, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(t, err)
	cfg := DefaultWALConfig()
	cfg.SyncMode, cfg.RetentionMaxAge = "immediate", keep
	wal, err := NewWAL(journal, cfg)
	require.NoError(t, err)
	engine := NewWALEngine(native, wal)
	t.Cleanup(func() { _ = engine.Close() }) // with a full disk it cannot succeed

	var states []matrixState
	var writes []matrixWrite
	var store []byte
	node := func(id string, rev int64) *Node {
		return &Node{ID: NodeID("test:" + id), Labels: []string{"Doc"}, Properties: map[string]any{"rev": rev}}
	}
	write := func(id string, rev int64) {
		_, err := engine.CreateNode(t.Context(), node(id, rev))
		require.NoError(t, err)
		writes = append(writes, matrixWrite{wal.sequence.Load(), id, rev})
	}
	copied := func(step string) {
		for _, name := range []string{step, step + "/" + listedBefore} {
			copyRoot := t.TempDir()
			copyFiles(t, journal, filepath.Join(copyRoot, "wal"))
			copyFiles(t, snapshots, filepath.Join(copyRoot, "snapshots"))
			if name != step {
				if _, err := os.Stat(walManifestPath(filepath.Join(copyRoot, "wal"))); err != nil {
					continue
				}
				listedByV156(t, filepath.Join(copyRoot, "wal"))
			}
			states = append(states, matrixState{name: name, root: copyRoot, keep: keep, writes: slices.Clone(writes), synced: wal.sequence.Load(), store: store})
		}
	}
	cut := func() {
		var image bytes.Buffer
		require.NoError(t, native.BackupTo(context.WithoutCancel(t.Context()), &image))
		store = image.Bytes()
	}

	write("a", 1)
	cut()
	require.NoError(t, engine.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshots, true))
	_, err = wal.cutForSnapshot() // an empty active file
	require.NoError(t, err)
	for i := range before {
		write(fmt.Sprintf("before-%d", i), 1)
	}
	disk := refuseWrites(wal, torn)
	var refusal error
	if way.accepted {
		tx, err := native.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		_, err = tx.CreateNode(t.Context(), node("refused", 1))
		require.NoError(t, err)
		prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "refused"})
		require.NoError(t, err)
		t.Cleanup(prepared.Abort)
		receipt, err := engine.SubmitEntityCommit(t.Context(), prepared, nil)
		require.NoError(t, err)
		refusal = receipt.WaitOutcome(t.Context()).Err
	} else {
		_, refusal = engine.CreateNode(t.Context(), node("refused", 1))
	}
	var pending *AcceptedCommitError
	require.ErrorAs(t, refusal, &pending)
	require.ErrorIs(t, pending.Err, syscall.ENOSPC)
	copied("killed with the disk full")
	if way.repaired {
		disk.full = false
		_, err = engine.recoverPendingEntityCommits(t.Context())
		require.NoError(t, err)
		copied("killed after the repair")
	}
	if way.later {
		write("behind", 1)
		copied("killed after a later write")
	}
	full := errors.New("no space left for the snapshot")
	switch {
	case way.end == "no snapshot" || !way.repaired:
	case !way.accepted:
		require.Error(t, engine.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, snapshots, true))
		copied("killed after the refused snapshot")
	default:
		wal.atStep = func(step walStep) error { copied("killed: " + string(step)); return nil }
		err := engine.createSnapshotAndCompactAt(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
			cut()
			copied("killed: the journal is sealed")
			if way.end != "a snapshot" {
				return full
			}
			if err := saveCompactionSnapshot(ctx, snapshot, path); err != nil {
				return err
			}
			copied("killed: the snapshot is published")
			return nil
		}, snapshots, true)
		wal.atStep = nil
		if way.end == "a snapshot" {
			require.NoError(t, err)
			write("behind the snapshot", 1)
			copied("killed after the snapshot and a write")
		} else {
			require.ErrorIs(t, err, full)
		}
	}
	if err := engine.Close(); way.accepted {
		require.NoError(t, err)
	}
	copied("stopped after " + way.end)
	return states
}

// A full disk can refuse the first, a middle or the last record of a file, and then
// the server can end in every way there is. The files are whole, so nothing may
// refuse them, and every acknowledged write is there: after a start, after a rebuild
// and after a rebuild behind the next write.
func TestRefusedWriteAtEachPlaceOfAFile(t *testing.T) {
	cases := newMatrixCases(t)
	all := cases.all
	cases.all = false // so many states: of the damages every matrixSample-th in each, others in the next
	for _, keep := range []time.Duration{0, time.Hour} {
		for _, torn := range []bool{false, true} {
			if !all && torn != (keep > 0) {
				continue
			}
			for before := range 2 {
				ways := []refusedWrite{{end: "no repair"}, {repaired: true, end: "no snapshot"}, {repaired: true, end: "a snapshot"}}
				for _, end := range []string{"no snapshot", "a snapshot", "a snapshot that fails"} {
					ways = append(ways, refusedWrite{accepted: true, repaired: true, end: end}, refusedWrite{accepted: true, repaired: true, later: true, end: end})
				}
				for _, way := range ways {
					for _, state := range refusedWriteStates(t, keep, before, torn, way) {
						state.name = fmt.Sprintf("retention=%v/torn=%v/%d in front, %v/%s", keep, torn, before, way, state.name)
						damages := func(string, []byte) []matrixDamage { return nil }
						if all {
							damages = journalDamages(t, state)
						}
						cases.each(t, state, damages, cases.verify)
					}
				}
			}
		}
	}
}

// Who asks what a scan of a journal file has counted or left out. Whether the file is
// whole is judged in missingRecords alone.
var knownCountReaders = map[string]string{
	"storage.missingRecords":           "the judgement",
	"storage.lastFinishedRecord":       "for missingRecords: the last record of a file without a count",
	"storage.walFile.add":              "counts a record",
	"storage.readWALFile":              "adds the skipped audits to the count",
	"storage.WAL.shouldRotateLocked":   "how many records a file may have",
	"storage.WAL.unreadLocked":         "whether the active file has any record",
	"storage.WALSegment.file":          "what the manifest knows of a file",
	"storage.WAL.moveToFinishedLocked": "lists the count of the sealed file",
	"storage.WAL.readRemaining":        "hands the count on to readFinishedWALFile; a skipped audit makes a vector proof void",
	"storage.WAL.readActiveLocked":     "a skipped audit makes a vector proof void",
	"storage.WAL.loadLastSequence":     "a skipped audit makes a vector proof void",
	"storage.countConvertedV4WAL":      "lists the count of a converted file",
}

// Who asks which numbers have been given out. That says nothing about what a file
// holds or a snapshot covers: lastRecordLocked does.
var knownCounterReaders = map[string]string{
	"storage.WAL.nextEntryLocked":             "gives out the next number",
	"storage.WAL.recoverPoisonedWriterLocked": "a number of a record that is in the file after all is used up",
	"storage.WAL.unreadLocked":                "a number that has not been given out yet cannot be retired",
	"storage.WAL.writePropertyEpochLocked":    "the control record in front of the next record",
	"storage.WALEngine.snapshotDue":           "whether there has been any write at all, be it one that a full disk has refused",
	"storage.WAL.Sequence":                    "for replication and statistics",
	"storage.WAL.Stats":                       "statistics",
	"storage.WAL.Checkpoint":                  "written into the checkpoint for people",
}

// This guards against a second judgement of whether a file is whole. It knows the
// fields and the counter by their names, and no more.
func TestOnlyOnePlaceSaysWhetherAJournalFileIsWhole(t *testing.T) {
	counts, counter := map[string]bool{}, map[string]bool{}
	eachProductFunction(t, func(name string, body *ast.BlockStmt) {
		inStorage, called := strings.HasPrefix(name, "storage."), map[ast.Node]bool{}
		ast.Inspect(body, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				called[call.Fun] = true
			}
			selector, ok := node.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if !inStorage {
				assert.False(t, selector.Sel.Name == "Sequence" && called[selector], "%s: a boundary in the journal is its LastRecord", name)
				return true
			}
			if selector.Sel.Name == "counted" || !called[selector] && slices.Contains([]string{"skipped", "stopped", "Records"}, selector.Sel.Name) {
				counts[name] = true
			}
			if of, ok := selector.X.(*ast.SelectorExpr); ok && of.Sel.Name == "sequence" && selector.Sel.Name == "Load" {
				counter[name] = true
			}
			return true
		})
	})
	for what, lists := range map[string][2]any{"counts": {counts, knownCountReaders}, "the counter": {counter, knownCounterReaders}} {
		found, known := lists[0].(map[string]bool), lists[1].(map[string]string)
		for name := range found {
			assert.Contains(t, known, name, "asks for %s: whether a file is whole is judged in missingRecords, what it holds is said by lastRecordLocked", what)
		}
		for name := range known {
			assert.True(t, found[name], "%s does not ask for %s any more: take it from the list", name, what)
		}
	}
}
