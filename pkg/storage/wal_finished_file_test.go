package storage

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// lastFinished returns the newest finished file and where its records begin.
func (l *snapshotDueLab) lastFinished() (path string, segment WALSegment, starts []int) {
	l.t.Helper()
	manifest, err := accessWALManifest(l.wal.config.Dir, walReadManifest, nil)
	require.NoError(l.t, err)
	require.NotEmpty(l.t, manifest.Segments)
	segment = manifest.Segments[len(manifest.Segments)-1]
	path = filepath.Join(walSegmentsDir(l.wal.config.Dir), segment.Path)
	raw, err := os.ReadFile(path)
	require.NoError(l.t, err)
	for at := 0; at < len(raw); at += int(alignUp(int64(9 + binary.LittleEndian.Uint32(raw[at+5:]) + 4 + 8))) {
		starts = append(starts, at)
	}
	return path, segment, starts
}

// Only the active file can end in the middle of a record, after a crash. In a
// finished file that is damage, and there are acknowledged records behind it.
// Neither a start nor a rebuild may go on without them.
func TestFinishedFileIsReadToItsLastRecordOrRefused(t *testing.T) {
	size := func(raw []byte, at int) int { return int(binary.LittleEndian.Uint32(raw[at+5:])) }
	for name, tc := range map[string]struct {
		damage func(raw []byte, starts []int) []byte
		whole  bool
	}{
		"trailer of an earlier record": {damage: func(raw []byte, starts []int) []byte {
			raw[starts[1]+13+size(raw, starts[1])] ^= 1
			return raw
		}},
		"content of an earlier record": {damage: func(raw []byte, starts []int) []byte { raw[starts[1]+12] ^= 1; return raw }},
		"cut off in a record":          {damage: func(raw []byte, starts []int) []byte { return raw[:starts[2]+20] }},
		"cut off between two records":  {damage: func(raw []byte, starts []int) []byte { return raw[:starts[2]] }},
		"bytes behind the last record": {whole: true, damage: func(raw []byte, _ []int) []byte { return append(raw, raw[:20]...) }},
	} {
		t.Run(name, func(t *testing.T) {
			lab := newSnapshotDueLab(t)
			lab.set("a", map[string]any{"rev": int64(0)})
			snapshot := lab.check()[0]
			for rev := int64(1); rev <= 3; rev++ {
				lab.set("a", map[string]any{"rev": rev})
			}
			lab.set("b", map[string]any{"rev": int64(4)})
			_, err := lab.wal.cutForSnapshot()
			require.NoError(t, err)
			path, segment, starts := lab.lastFinished()
			dir, cfg := lab.wal.config.Dir, lab.wal.config
			require.NoError(t, lab.Close())
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, tc.damage(raw, starts), 0o600))

			rebuilt, err := fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), dir, snapshot.Path))
			_, readErr := ReadWALEntriesFromDir(t.Context(), dir)
			if tc.whole {
				require.NoError(t, err)
				require.NoError(t, readErr)
				node, err := rebuilt.GetNode(t.Context(), "test:b")
				require.NoError(t, err)
				require.EqualValues(t, 4, node.Properties["rev"])
				lab.open()
				return
			}
			wal, openErr := NewWAL(dir, cfg)
			if wal != nil {
				require.NoError(t, wal.Close())
			}
			into, _, intoErr := RecoverIntoEngine(t.Context(), newTestEngine(t), dir, snapshot.Path)
			require.Zero(t, into.Failed)
			for what, err := range map[string]error{"start": openErr, "rebuild": err, "rebuild into a store": intoErr, "reading the history": readErr} {
				require.Error(t, err, what)
				if name != "content of an earlier record" { // refused by its checksum, as before
					require.ErrorIs(t, err, ErrWALCorrupted, what)
					require.ErrorContains(t, err, segment.Path, what)
					require.ErrorContains(t, err, fmt.Sprintf("goes up to record %d", segment.LastSeq), what)
				}
			}
		})
	}
}

// An older writer could name a last number that was never written. Such a file is
// whole if it is read to its end and has its length, or had it before the format
// upgrade converted the file.
func TestFinishedFileWithARangeRecordedTooHighIsWhole(t *testing.T) {
	for _, converted := range []bool{false, true} {
		t.Run(fmt.Sprintf("converted=%v", converted), func(t *testing.T) { finishedFileWithARangeRecordedTooHigh(t, converted) })
	}
}

func finishedFileWithARangeRecordedTooHigh(t *testing.T, converted bool) {
	lab := newSnapshotDueLab(t)
	lab.set("a", map[string]any{"rev": int64(1)})
	_, err := lab.wal.cutForSnapshot()
	require.NoError(t, err)
	path, segment, _ := lab.lastFinished()
	manifest, err := accessWALManifest(lab.wal.config.Dir, walReadManifest, nil)
	require.NoError(t, err)
	require.NoError(t, lab.Close())
	name := strings.Replace(segment.Path, fmt.Sprintf("-%020d.wal", segment.LastSeq), fmt.Sprintf("-%020d.wal", segment.LastSeq+2), 1)
	require.NoError(t, os.Rename(path, filepath.Join(filepath.Dir(path), name)))
	manifest.Segments[len(manifest.Segments)-1].Path = name
	manifest.Segments[len(manifest.Segments)-1].LastSeq += 2
	if converted {
		manifest.Segments[len(manifest.Segments)-1].SizeBytes += 100
	}
	_, err = accessWALManifest(lab.wal.config.Dir, walPublishManifest, manifest)
	require.NoError(t, err)
	if converted {
		_, err := NewWAL(lab.wal.config.Dir, lab.wal.config)
		require.ErrorIs(t, err, ErrWALCorrupted, "nothing says that the file was converted")
		original := walSegmentsDir(lab.wal.config.Dir + v4WALBackupSuffix)
		require.NoError(t, os.MkdirAll(original, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(original, name), make([]byte, segment.SizeBytes+100), 0o600))
	}
	lab.open()
	require.GreaterOrEqual(t, lab.wal.Sequence(), segment.LastSeq+2, "the number stays reserved")
	require.Len(t, lab.check(), 1)
}

// Badger holds the data at the cut of every snapshot. A start depends neither on
// a snapshot being good nor on the history that retention keeps, and a rebuild
// finds everything or names what it cannot read.
func TestStartNeedsNeitherTheSnapshotNorCoveredHistory(t *testing.T) {
	for _, retention := range []time.Duration{0, time.Hour} {
		for _, retired := range []bool{true, false} {
			t.Run(fmt.Sprintf("retention=%v/retired=%v", retention, retired), func(t *testing.T) {
				lab := newSnapshotDueLab(t)
				require.NoError(t, lab.Close())
				lab.retention = retention
				lab.open()
				lab.set("a", map[string]any{"rev": int64(1)})
				if !retired {
					lab.wal.atStep = func(step walStep) error {
						if step == walStepRetire {
							return os.ErrPermission
						}
						return nil
					}
				}
				err := lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot)
				require.Equal(t, retired, err == nil, "%v", err)
				files, err := RecoverySnapshotFiles(lab.snapshotDir)
				require.NoError(t, err)
				lab.set("b", map[string]any{"rev": int64(2)})
				require.NoError(t, lab.Close())
				require.NoError(t, os.Truncate(files[0].Path, files[0].Size/2))
				if retention > 0 && retired {
					path, segment, starts := lab.lastFinished()
					require.LessOrEqual(t, segment.LastSeq, files[0].Sequence+1)
					raw, err := os.ReadFile(path)
					require.NoError(t, err)
					raw[starts[len(starts)-1]+12] ^= 1
					require.NoError(t, os.WriteFile(path, raw, 0o600))
				}
				lab.open()
				_, err = RecoverBufferedCommitsAtOpenAfter(lab.engine, lab.wal, nil)
				require.NoError(t, err)
				for id, rev := range map[string]int64{"a": 1, "b": 2} {
					node, err := lab.GetNode(t.Context(), NodeID("test:"+id))
					require.NoError(t, err)
					require.EqualValues(t, rev, node.Properties["rev"])
				}
				_, err = RecoverFromWAL(t.Context(), lab.wal.config.Dir, files[0].Path)
				require.ErrorContains(t, err, "failed to load snapshot")
				if !retired { // the whole journal is still there: it alone rebuilds the store
					engine, err := fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), lab.wal.config.Dir, ""))
					require.NoError(t, err)
					count, err := engine.NodeCount(t.Context())
					require.NoError(t, err)
					require.EqualValues(t, 2, count)
				}
			})
		}
	}
}

// Writers can be as fast as the reading. Then the retirement ends without a long
// reading under the lock, and a later check shortens the journal.
func TestRetirementNeverReadsMuchUnderTheLock(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("a", map[string]any{"rev": int64(1)})
	large := make([]byte, 1<<20)
	_, _ = rand.New(rand.NewSource(1)).Read(large)
	cut := lab.wal.snapshotCut
	lab.wal.atStep = func(step walStep) error {
		if step == walStepRead {
			for range walLockedTailMost>>20 + 2 {
				require.NoError(t, lab.wal.Append(OpCheckpoint, map[string]any{"data": large}))
			}
		}
		return nil
	}
	require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot), errWALOutrun)
	require.Equal(t, cut, lab.wal.snapshotCut)
	lab.wal.atStep = nil
	require.Len(t, lab.check(), 1, "the same snapshot serves the next check")
	require.Greater(t, lab.wal.snapshotCut, cut)
}

// A retired file that could not be deleted is only space on the disk, but it
// must not stay for good.
func TestRetiredFileThatCouldNotBeDeletedGoesLater(t *testing.T) {
	for _, reopened := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopened=%v", reopened), func(t *testing.T) {
			lab := newSnapshotDueLab(t)
			lab.set("a", map[string]any{"rev": int64(1)})
			lab.wal.atStep = func(step walStep) error {
				if step == walStepDelete {
					return os.ErrPermission
				}
				return nil
			}
			left := func() int {
				files, err := scanSegmentsFromDir(lab.wal.config.Dir)
				require.NoError(t, err)
				return len(files)
			}
			for range 2 {
				require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot), os.ErrPermission)
				require.Equal(t, 1, left())
			}
			lab.wal.atStep = nil
			if reopened {
				require.NoError(t, lab.Close())
				lab.open()
			}
			require.Len(t, lab.check(), 1)
			require.Zero(t, left())
		})
	}
}
