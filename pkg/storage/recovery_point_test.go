package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// recovered rebuilds the store from its recovery point and the journal, as if
// the native files were lost.
func (l *snapshotDueLab) recovered() *MemoryEngine {
	l.t.Helper()
	require.NoError(l.t, l.wal.Sync())
	dir := filepath.Join(l.t.TempDir(), "wal")
	copyFiles(l.t, l.wal.config.Dir, dir)
	engine, err := fixtureowner.OwnResult[*MemoryEngine](l.t, ErrStorageClosed)(RecoverFromWAL(l.t.Context(), dir, l.point().Path))
	require.NoError(l.t, err)
	return engine
}

func (l *snapshotDueLab) point() RecoveryPoint {
	l.t.Helper()
	point, err := l.recoveryPoint(l.t.Context(), l.snapshotDir)
	require.NoError(l.t, err)
	return point
}

// A record that cannot be read stops the retirement of the journal: everything
// behind it would be lost with it. Nothing is removed or rewritten, and the error
// names the file and the record. The store could not be recovered completely, so
// the next check writes a snapshot. It covers the damaged file, which frees the
// journal, and that is the only additional one.
func TestDamagedRecordStopsTheRetirementUntilASnapshotCoversIt(t *testing.T) {
	// frame returns where the n-th last record of raw begins and its payload length.
	frame := func(t *testing.T, path string, raw []byte, fromEnd int) (int, int) {
		entries, err := ReadWALEntries(t.Context(), path, nil)
		require.NoError(t, err)
		require.Greater(t, len(entries), fromEnd)
		start := int(entries[len(entries)-1-fromEnd].recordEnd)
		return start, int(binary.LittleEndian.Uint32(raw[start+5:]))
	}
	for _, sealed := range []bool{false, true} {
		for name, damage := range map[string]func(raw []byte, start, size int) []byte{
			"trailer":   func(raw []byte, start, size int) []byte { raw[start+13+size] ^= 1; return raw },
			"payload":   func(raw []byte, start, size int) []byte { raw[start+12] ^= 1; return raw },
			"cut short": func(raw []byte, start, size int) []byte { return raw[:start+20] },
		} {
			for _, retention := range []time.Duration{0, time.Hour} {
				t.Run(fmt.Sprintf("%s/sealed=%v/retention=%v", name, sealed, retention), func(t *testing.T) {
					lab := newSnapshotDueLab(t)
					require.NoError(t, lab.Close())
					lab.retention = retention
					lab.open()
					lab.set("a", map[string]any{"rev": int64(0)})
					require.Len(t, lab.check(), 1)
					lab.set("a", map[string]any{"rev": int64(1)})
					lab.age(lab.check()[0], snapshotMaxAge)

					var damaged string
					var raw []byte
					save := func(ctx context.Context, snapshot compactionSnapshot, path string) error {
						require.NoError(t, saveCompactionSnapshot(ctx, snapshot, path))
						lab.set("a", map[string]any{"rev": int64(2)})
						lab.set("b", map[string]any{"rev": int64(3)}) // stays intact behind the damage
						require.NoError(t, lab.wal.Sync())
						damaged = walActivePath(lab.wal.config.Dir)
						if sealed {
							_, err := lab.wal.cutForSnapshot()
							require.NoError(t, err)
							lab.set("c", map[string]any{"rev": int64(4)})
							manifest, err := accessWALManifest(lab.wal.config.Dir, walReadManifest, nil)
							require.NoError(t, err)
							damaged = filepath.Join(walSegmentsDir(lab.wal.config.Dir), manifest.Segments[len(manifest.Segments)-1].Path)
						}
						var err error
						raw, err = os.ReadFile(damaged)
						require.NoError(t, err)
						start, size := frame(t, damaged, raw, 2)
						raw = damage(raw, start, size)
						return os.WriteFile(damaged, raw, 0o600)
					}
					before, err := accessWALManifest(lab.wal.config.Dir, walReadManifest, nil)
					require.NoError(t, err)
					err = lab.createSnapshotAndCompact(t.Context(), save)
					require.ErrorIs(t, err, ErrWALCorrupted)
					require.ErrorContains(t, err, filepath.Base(damaged))
					require.ErrorContains(t, err, "after record")
					after, err := os.ReadFile(damaged)
					require.NoError(t, err)
					require.True(t, bytes.Equal(raw, after), "the damaged file stays as it is")
					manifest, err := accessWALManifest(lab.wal.config.Dir, walReadManifest, nil)
					require.NoError(t, err)
					require.Equal(t, before.RetiredThrough, manifest.RetiredThrough)
					require.Equal(t, before.SnapshotCoveredThrough, manifest.SnapshotCoveredThrough)

					// The journal goes on, and the next check heals it.
					files, err := RecoverySnapshotFiles(lab.snapshotDir)
					require.NoError(t, err)
					require.Len(t, files, 2)
					lab.set("d", map[string]any{"rev": int64(5)})
					require.Len(t, lab.check(), 3)
					require.Len(t, lab.check(), 3)
					if retention == 0 && sealed {
						require.NoFileExists(t, damaged)
					}
					lab.set("e", map[string]any{"rev": int64(6)})
					engine := lab.recovered()
					for id, rev := range map[string]int64{"a": 2, "b": 3, "d": 5, "e": 6} {
						node, err := engine.GetNode(t.Context(), NodeID("test:"+id))
						require.NoError(t, err)
						require.Equal(t, rev, node.Properties["rev"], id)
					}
					require.NoError(t, lab.Close())
					lab.open() // also with the damaged file that retention still keeps
				})
			}
		}
	}
}

// A disk that damages the journal again and again does not lead to a copy of the
// store at every check: two within an hour, then the log only reports it.
func TestRepeatedDamageLeadsToTwoSnapshotsAnHour(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("a", map[string]any{"rev": int64(0)})
	written, dying := 0, true
	check := func() error {
		return lab.createSnapshotAndCompact(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
			written++
			require.NoError(t, saveCompactionSnapshot(ctx, snapshot, path))
			if !dying {
				return nil
			}
			lab.set("a", map[string]any{"rev": int64(written)})
			require.NoError(t, lab.wal.Sync())
			raw, err := os.ReadFile(walActivePath(lab.wal.config.Dir))
			require.NoError(t, err)
			raw[len(raw)-20] ^= 1
			return os.WriteFile(walActivePath(lab.wal.config.Dir), raw, 0o600)
		})
	}
	require.ErrorIs(t, check(), ErrWALCorrupted)
	require.Equal(t, 1, written)
	for range 5 {
		require.ErrorIs(t, check(), ErrWALCorrupted)
	}
	require.Equal(t, 3, written)
	dying = false
	for i := range lab.damageSnapshots {
		lab.damageSnapshots[i] = lab.damageSnapshots[i].Add(-time.Hour)
	}
	require.NoError(t, check())
	require.Equal(t, 4, written)
	require.NoError(t, check())
	require.Equal(t, 4, written)
	node, err := lab.recovered().GetNode(t.Context(), "test:a")
	require.NoError(t, err)
	require.EqualValues(t, 3, node.Properties["rev"])
}

// A snapshot whose journal could not be retired is a complete recovery point. The
// next check repeats the retirement and nothing else, and copies do not pile up.
func TestFailedRetirementIsRepeatedWithoutAnotherSnapshot(t *testing.T) {
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("first snapshot=%v", first), func(t *testing.T) {
			lab := newSnapshotDueLab(t)
			lab.set("doc", map[string]any{"rev": int64(0)})
			want := 1
			if !first {
				files := lab.check()
				lab.age(files[0], snapshotMaxAge)
				lab.set("doc", map[string]any{"rev": int64(1)})
				want = 2
			}
			cut := lab.wal.snapshotCut
			lab.wal.atStep = func(step walStep) error { return map[walStep]error{walStepRetire: syscall.ENOSPC}[step] }
			for range 6 {
				require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot), syscall.ENOSPC)
			}
			files, err := RecoverySnapshotFiles(lab.snapshotDir)
			require.NoError(t, err)
			require.Len(t, files, want)
			require.Equal(t, cut, lab.wal.snapshotCut)
			require.NoError(t, lab.Close()) // a restart does not change that
			lab.open()
			require.Equal(t, files, lab.check())
			require.Greater(t, lab.wal.snapshotCut, cut)
			require.Zero(t, lab.changes())
		})
	}
}

// While every retirement fails, the snapshots stay within their number.
func TestFailedRetirementsDoNotPileUpSnapshots(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.wal.config.SnapshotRetentionMaxCount = 2
	lab.wal.atStep = func(step walStep) error { return map[walStep]error{walStepRetire: syscall.ENOSPC}[step] }
	for rev := range int64(6) {
		lab.set("doc", map[string]any{"rev": rev})
		require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot), syscall.ENOSPC)
		files, err := RecoverySnapshotFiles(lab.snapshotDir)
		require.NoError(t, err)
		require.LessOrEqual(t, len(files), 2)
		lab.age(files[0], snapshotMaxAge)
	}
	node, err := lab.recovered().GetNode(t.Context(), "test:doc")
	require.NoError(t, err)
	require.EqualValues(t, 5, node.Properties["rev"])
}

// No age and no number makes the store lose the one snapshot it can be recovered
// from.
func TestPruningKeepsTheRecoveryPoint(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.wal.config.SnapshotRetentionMaxAge = time.Millisecond
	lab.wal.beforeSnapshotLock = func() { time.Sleep(10 * time.Millisecond) }
	for rev := range int64(3) {
		lab.set("doc", map[string]any{"rev": rev})
		files := lab.check()
		require.Len(t, files, 1)
		require.Equal(t, files[0].Path, lab.point().Path)
		lab.age(files[0], snapshotMaxAge)
	}
}

// Without a valid snapshot the next check writes one, whether anything has
// changed or not.
func TestStoreWithoutARecoveryPointGetsOneAtOnce(t *testing.T) {
	t.Run("the newest snapshot is gone", func(t *testing.T) {
		lab := newSnapshotDueLab(t)
		for rev := range int64(2) {
			lab.set("doc", map[string]any{"rev": rev})
			lab.age(lab.check()[0], snapshotMaxAge)
		}
		files, err := RecoverySnapshotFiles(lab.snapshotDir)
		require.NoError(t, err)
		require.Len(t, files, 2)
		require.NoError(t, os.Remove(lab.point().Path))
		require.ErrorContains(t, lab.point().Refused, "older than retired journal sequence")
		require.ErrorContains(t, lab.point().Refused, filepath.Base(files[1].Path), "the older one is still there")
		require.Len(t, lab.check(), 2, "the older one cannot rebuild the store")
		require.NotEmpty(t, lab.point().Path)
	})
	t.Run("the newest snapshot is damaged", func(t *testing.T) {
		lab := newSnapshotDueLab(t)
		lab.set("doc", map[string]any{"rev": int64(0)})
		file := lab.check()[0]
		require.NoError(t, os.WriteFile(file.Path, []byte("NDS2 but nothing else"), 0o600))
		require.Len(t, lab.check(), 2)
		require.NotEqual(t, file.Path, lab.point().Path)
	})
	for _, through := range []uint64{0, 5} {
		t.Run(fmt.Sprintf("a native restore at sequence %d", through), func(t *testing.T) {
			lab := newSnapshotDueLab(t)
			want := 1
			if through > 0 {
				lab.set("old", map[string]any{"rev": int64(0)})
				require.Len(t, lab.check(), 1)
				through, want = lab.wal.Sequence(), 2
			}
			require.Len(t, lab.check(), want-1)
			lab.wal.RecordNativeRestore(NativeRestore{Through: through})
			require.Len(t, lab.check(), want, "without another write")
			require.Len(t, lab.check(), want)
		})
	}
}

// A forced snapshot of an empty store is no change, however old it gets.
func TestCheckpointAloneIsNoChange(t *testing.T) {
	lab := newSnapshotDueLab(t)
	require.NoError(t, lab.CreateRecoveryBaseline(t.Context(), lab.snapshotDir))
	files := lab.check()
	require.Len(t, files, 1)
	lab.age(files[0], 2*snapshotMaxAge)
	sequence := lab.wal.Sequence()
	written, _ := lab.GetSnapshotStats()
	require.Len(t, lab.check(), 1)
	require.Equal(t, sequence, lab.wal.Sequence(), "an idle check writes no checkpoint")
	again, _ := lab.GetSnapshotStats()
	require.Equal(t, written, again)
}

// The recovery point is chosen by what the snapshots hold, not by file times.
func TestRecoveryPointGoesByTheSequence(t *testing.T) {
	lab := newSnapshotDueLab(t)
	for rev := range int64(2) {
		lab.set("doc", map[string]any{"rev": rev})
		lab.age(lab.check()[0], snapshotMaxAge)
	}
	newest := lab.point()
	require.NoError(t, os.Chtimes(newest.Path, time.Now().Add(-time.Hour*1000), time.Now().Add(-time.Hour*1000)))
	require.Equal(t, newest.Path, lab.point().Path)
	require.Equal(t, newest.Sequence, lab.point().Sequence)
	later := NativeRestore{At: time.Now()}
	source := RecoverySource{SnapshotDir: lab.snapshotDir, JournalDir: lab.wal.config.Dir, Restore: &later}
	point, err := source.RecoveryPoint(t.Context())
	require.NoError(t, err)
	require.Empty(t, point.Path, "an old marker without a sequence goes by the time")
	require.True(t, strings.Contains(point.Refused.Error(), "native restore"))
	source = RecoverySource{SnapshotDir: filepath.Join(t.TempDir(), "none"), JournalDir: lab.wal.config.Dir}
	point, err = source.RecoveryPoint(t.Context())
	require.NoError(t, err)
	require.Empty(t, point.Path)
	require.NoError(t, point.Refused)
}

// A program that takes its snapshots itself has them pruned by the same choice as
// the product: by the number, because a clock that was set back gives the newest
// snapshot an old date.
func TestPruningForAProgramGoesByTheNumberNotTheDate(t *testing.T) {
	for _, keep := range []time.Duration{0, time.Hour} { // with retention the older one could be used as well
		t.Run(fmt.Sprintf("retention=%s", keep), func(t *testing.T) {
			lab := newSnapshotDueLab(t)
			require.NoError(t, lab.Close())
			lab.retention = keep
			lab.open()
			lab.set("doc", map[string]any{"rev": int64(1)})
			older := lab.check()[0]
			lab.set("doc", map[string]any{"rev": int64(2)})
			require.NoError(t, lab.CreateRecoveryBaseline(t.Context(), lab.snapshotDir))
			newest := lab.point()
			require.NotEqual(t, older.Path, newest.Path)
			lab.age(newest.RecoverySnapshotFile, time.Hour)
			require.Equal(t, newest.Path, lab.point().Path)

			cfg := *lab.wal.config
			cfg.SnapshotRetentionMaxCount = 1
			require.NoError(t, PruneOldSnapshotFiles(lab.snapshotDir, &cfg))
			files, err := RecoverySnapshotFiles(lab.snapshotDir)
			require.NoError(t, err)
			require.Len(t, files, 1)
			require.Equal(t, newest.Path, files[0].Path)
			node, err := lab.recovered().GetNode(t.Context(), "test:doc")
			require.NoError(t, err)
			require.EqualValues(t, 2, node.Properties["rev"])

			require.NoError(t, os.Truncate(newest.Path, 10))
			require.ErrorContains(t, PruneOldSnapshotFiles(lab.snapshotDir, &cfg), filepath.Base(newest.Path))
			require.FileExists(t, newest.Path, "without a usable snapshot nothing is deleted")
		})
	}
}

// A deleted entity gives up its number, and a later one takes it. The journal
// behind one snapshot covers a longer time now, so it can hold the same number for
// two entities. A start and a rebuild go by the names that each record brings along.
func TestReusedNumberInTheJournalDoesNotMixUpTwoEntities(t *testing.T) {
	lab := newSnapshotDueLab(t)
	require.NoError(t, lab.Close())
	lab.writeBehind = true
	lab.open()
	lab.set("stays", map[string]any{"rev": int64(1)})
	require.Len(t, lab.check(), 1)
	native := lab.engine.(*BadgerEngine)
	native.idDict.setFreelistTTL(time.Nanosecond)
	var atSnapshot bytes.Buffer
	require.NoError(t, native.BackupTo(t.Context(), &atSnapshot))

	const stays, gone, later = NodeID("test:stays"), NodeID("test:gone"), NodeID("test:later")
	bufferedWrite(t, native, func(tx *BadgerTransaction) error {
		if _, err := tx.CreateNode(t.Context(), &Node{ID: gone, Labels: []string{"Old"}, Properties: map[string]any{"rev": int64(2)}}); err != nil {
			return err
		}
		return tx.CreateEdge(t.Context(), &Edge{ID: "test:old", StartNode: gone, EndNode: stays, Type: "OLD"})
	})
	bufferedWrite(t, native, func(tx *BadgerTransaction) error { return tx.DeleteGraphNode(t.Context(), gone, CascadeEdges) })
	require.NoError(t, native.FlushWriteBehind(t.Context()))
	_, err := native.PruneMVCCVersions(t.Context(), MVCCPruneOptions{})
	require.NoError(t, err)
	bufferedWrite(t, native, func(tx *BadgerTransaction) error {
		if _, err := tx.CreateNode(t.Context(), &Node{ID: later, Labels: []string{"New"}, Properties: map[string]any{"rev": int64(3)}}); err != nil {
			return err
		}
		return tx.CreateEdge(t.Context(), &Edge{ID: "test:new", StartNode: stays, EndNode: later, Type: "NEW"})
	})

	require.NoError(t, lab.wal.Sync())
	entries, err := ReadWALEntriesAfter(t.Context(), lab.wal.config.Dir, lab.point().Sequence, WALReadDirectory)
	require.NoError(t, err)
	names := map[walNumericToken]map[string]bool{}
	for _, entry := range entries {
		if entry.Operation != OpBufferedCommit {
			continue
		}
		data, err := decodeBufferedWALRecord(entry)
		require.NoError(t, err)
		bindings, err := decodeWALNumericBindings(data.NumericBindings)
		require.NoError(t, err)
		for number, name := range bindings {
			if names[number] == nil {
				names[number] = map[string]bool{}
			}
			names[number][name] = true
		}
	}
	shared := 0
	for _, of := range names {
		if len(of) > 1 {
			shared++
		}
	}
	require.Equal(t, 2, shared, "the fixture has one node number and one relationship number with two names: %v", names)

	started, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(t, err)
	require.NoError(t, started.RestoreFrom(t.Context(), &atSnapshot))
	dir := filepath.Join(t.TempDir(), "wal")
	copyFiles(t, lab.wal.config.Dir, dir)
	journal, err := NewWAL(dir, DefaultWALConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, journal.Close()) }()
	_, err = RecoverBufferedCommitsAtOpenAfter(started, journal, nil)
	require.NoError(t, err)
	for what, engine := range map[string]Engine{"running": lab, "start": started, "rebuild": lab.recovered()} {
		_, err := engine.GetNode(t.Context(), gone)
		require.ErrorIs(t, err, ErrNotFound, what)
		content, err := matrixRead(t.Context(), engine)
		require.NoError(t, err, what)
		require.Equal(t, map[string]int64{"stays": 1, "later": 3}, content, what)
		node, err := engine.GetNode(t.Context(), later)
		require.NoError(t, err, what)
		require.Equal(t, []string{"New"}, node.Labels, what)
		old, err := engine.GetNodesByLabel(t.Context(), "Old")
		require.NoError(t, err, what)
		require.Empty(t, old, what)
		edges, err := engine.AllEdges(t.Context())
		require.NoError(t, err, what)
		require.Len(t, edges, 1, what)
		require.Equal(t, EdgeID("test:new"), edges[0].ID, what)
		require.Equal(t, stays, edges[0].StartNode, what)
		require.Equal(t, later, edges[0].EndNode, what)
	}
}
