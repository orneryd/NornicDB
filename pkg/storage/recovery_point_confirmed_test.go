package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// A retirement that is repeated after a failure or a crash deletes journal for a
// snapshot that was written some time ago. If that file has been damaged since,
// the journal is what completes the older snapshot, and nothing of it may go.
func TestRetirementOfAnOlderSnapshotReadsItToTheEndFirst(t *testing.T) {
	damages := map[string]func([]byte) []byte{
		"one byte of a record": func(b []byte) []byte { b[len(b)/2] ^= 1; return b },
		"cut off":              func(b []byte) []byte { return b[:len(b)*2/3] },
		"without its end":      func(b []byte) []byte { return b[:len(b)-1] },
	}
	for name, damage := range damages {
		for _, reopened := range []bool{false, true} {
			for _, older := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/reopened=%v/older snapshot=%v", name, reopened, older), func(t *testing.T) {
					lab := newSnapshotDueLab(t)
					rev := int64(0)
					for range 200 {
						lab.set(fmt.Sprintf("doc-%d", rev), map[string]any{"rev": rev, "text": "a line of text"})
						rev++
					}
					if older {
						files := lab.check()
						lab.age(files[0], snapshotMaxAge)
						lab.set("doc-0", map[string]any{"rev": rev})
					}
					lab.wal.atStep = func(step walStep) error { return map[walStep]error{walStepRetire: syscall.ENOSPC}[step] }
					require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot), syscall.ENOSPC)
					files, err := RecoverySnapshotFiles(lab.snapshotDir)
					require.NoError(t, err)
					info, err := os.Stat(files[0].Path)
					require.NoError(t, err)
					content, err := os.ReadFile(files[0].Path)
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(files[0].Path, damage(content), 0o600))
					require.NoError(t, os.Chtimes(files[0].Path, info.ModTime(), info.ModTime()))
					if reopened {
						require.NoError(t, lab.Close())
						lab.open()
					}
					lab.wal.atStep = nil

					require.Len(t, lab.check(), map[bool]int{true: 3, false: 2}[older], "the damaged snapshot is no recovery point, so the next one is due")
					require.NotEqual(t, files[0].Path, lab.point().Path)
					node, err := lab.recovered().GetNode(t.Context(), "test:doc-0")
					require.NoError(t, err, "the store can still be rebuilt from its files")
					if older {
						require.EqualValues(t, rev, node.Properties["rev"])
					}
					count, err := lab.recovered().NodeCount(t.Context())
					require.NoError(t, err)
					require.EqualValues(t, 200, count)
				})
			}
		}
	}
}

// The rename of a snapshot can succeed and the sync of its directory fail. The
// file is there, but a power loss can still take its name away. So nothing is
// deleted for it before that sync has succeeded.
func TestNoJournalGoesForASnapshotWhoseNameMayBeLost(t *testing.T) {
	for _, reopened := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopened=%v", reopened), func(t *testing.T) {
			lab := newSnapshotDueLab(t)
			lab.set("doc", map[string]any{"rev": int64(1)})
			first := lab.check()
			require.Len(t, first, 1)
			lab.age(first[0], snapshotMaxAge)
			lab.set("doc", map[string]any{"rev": int64(2)})
			require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
				require.NoError(t, saveCompactionSnapshot(ctx, snapshot, path))
				return syscall.EIO // the sync of the directory
			}), syscall.EIO)
			files, err := RecoverySnapshotFiles(lab.snapshotDir)
			require.NoError(t, err)
			require.Len(t, files, 2)
			if reopened {
				require.NoError(t, lab.Close())
				lab.open()
			}
			lab.set("doc", map[string]any{"rev": int64(3)})
			rebuilt := func(from RecoverySnapshotFile) int64 {
				require.NoError(t, lab.wal.Sync())
				dir := filepath.Join(t.TempDir(), "wal")
				copyFiles(t, lab.wal.config.Dir, dir)
				engine, err := fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), dir, from.Path))
				require.NoError(t, err)
				node, err := engine.GetNode(t.Context(), "test:doc")
				require.NoError(t, err)
				return node.Properties["rev"].(int64)
			}

			cut := lab.wal.snapshotCut
			require.Equal(t, files[0].Path, lab.point().Path)
			lab.recovery.syncDir = func(string) error { return syscall.EIO }
			for range 2 {
				require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot), syscall.EIO)
				require.Equal(t, cut, lab.wal.snapshotCut)
				require.EqualValues(t, 3, rebuilt(first[0]), "the snapshot before it and the journal are still complete")
				require.False(t, lab.recovery.read[files[0].Path].confirmed, "read, but not on the disk yet")
			}

			synced := 0
			lab.recovery.syncDir = func(dir string) error { synced++; require.Equal(t, lab.snapshotDir, dir); return syncDir(dir) }
			lab.wal.atStep = func(step walStep) error {
				require.Equal(t, 1, synced, "nothing goes before the name is on the disk")
				return nil
			}
			require.Equal(t, files, lab.check(), "the file itself is good, so no other snapshot is needed")
			require.Greater(t, lab.wal.snapshotCut, cut)
			require.True(t, lab.recovery.read[files[0].Path].confirmed)
			require.EqualValues(t, 3, rebuilt(files[0]))
		})
	}
}

// Stores from older versions can have a snapshot in the JSON format. The rebuild
// reads it, so it is as good as any other.
func TestOldSnapshotFormatIsConfirmedAsTheRebuildReadsIt(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("doc", map[string]any{"rev": int64(1)})
	require.Len(t, lab.check(), 1)
	point := lab.point()
	snapshot, err := LoadSnapshot(t.Context(), point.Path)
	require.NoError(t, err)
	content, err := json.Marshal(snapshot)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(point.Path, content, 0o600))
	streaming, err := IsStreamingSnapshot(point.Path)
	require.NoError(t, err)
	require.False(t, streaming)
	confirmed, err := lab.recovery.confirmedPoint(t.Context())
	require.NoError(t, err)
	require.Equal(t, point.Path, confirmed.Path)
	require.Equal(t, point.Sequence, confirmed.Sequence)

	require.NoError(t, os.WriteFile(point.Path, content[:len(content)-1], 0o600))
	confirmed, err = lab.recovery.confirmedPoint(t.Context())
	require.NoError(t, err)
	require.Empty(t, confirmed.Path)
}

// The newest snapshot can be damaged while the one before it and the journal
// behind that one are complete. A look at the headers does not show it. The
// check after a start and a rebuild read the file, and then the older one counts.
func TestDamagedNewestSnapshotGivesWayToTheNextGoodOne(t *testing.T) {
	lab := newSnapshotDueLab(t)
	require.NoError(t, lab.Close())
	lab.retention = time.Hour // the journal behind the first snapshot stays
	lab.open()
	lab.set("doc", map[string]any{"rev": int64(1)})
	older := lab.check()[0]
	lab.age(older, snapshotMaxAge)
	lab.set("doc", map[string]any{"rev": int64(2)})
	newest := lab.check()[0]
	require.NotEqual(t, older.Path, newest.Path)
	lab.age(older, 0)
	content, err := os.ReadFile(newest.Path)
	require.NoError(t, err)
	content[len(content)/2] ^= 1
	require.NoError(t, os.WriteFile(newest.Path, content, 0o600))
	require.NoError(t, lab.Close())

	source := RecoverySource{SnapshotDir: lab.snapshotDir, JournalDir: lab.wal.config.Dir}
	point, err := source.RecoveryPoint(t.Context())
	require.NoError(t, err)
	require.Equal(t, newest.Path, point.Path, "its header is good")
	point, err = source.RebuildPoint(t.Context())
	require.NoError(t, err)
	require.Equal(t, older.Path, point.Path)
	rebuilt, err := fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), source.JournalDir, point.Path))
	require.NoError(t, err)
	node, err := rebuilt.GetNode(t.Context(), "test:doc")
	require.NoError(t, err)
	require.EqualValues(t, 2, node.Properties["rev"])

	lab.open()
	require.Len(t, lab.check(), 2, "the older one is good, so none is missing")
	require.Equal(t, older.Path, lab.point().Path)
}

// The header of a snapshot has no checksum, and a rebuild leaves out every record
// up to the number in it. The last frame repeats that number.
func TestChangedNumberInTheHeaderOfASnapshotIsNoticed(t *testing.T) {
	lab := newSnapshotDueLab(t)
	lab.set("doc", map[string]any{"rev": int64(1)})
	path := lab.check()[0].Path
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	const number = len(streamSnapshotMagic) + 1
	for at := number; at < number+8; at++ {
		damaged := bytes.Clone(content)
		damaged[at] ^= 1
		_, err := ReadSnapshot(t.Context(), bytes.NewReader(damaged), snapshotEndVisitor{})
		require.ErrorContains(t, err, "header has sequence", "byte %d", at)
	}
}
