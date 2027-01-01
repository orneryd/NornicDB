package storage

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// journalState is what the journal knows about its files, the active one last.
func journalState(w *WAL) (state struct {
	cut   uint64
	last  uint64
	files []walFile
}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	state.cut, state.last, state.files = w.snapshotCut, w.lastRecordLocked(), append(slices.Clone(w.finished), w.active)
	for i := range state.files {
		state.files[i].createdAt = time.Time{}
	}
	return state
}

// The running journal and the same files opened again agree on the last record and
// on every file: its records, the COMMITs among them and the bytes it takes on the disk. Whatever
// happens to the journal, the state has one transition for it.
func TestJournalStateMatchesTheFilesAfterEveryEvent(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for name, configure := range map[string]func(*WALConfig){
		"plain":     func(*WALConfig) {},
		"encrypted": func(cfg *WALConfig) { cfg.EncryptionKey = encryptedWALTestKey(7) },
		"retention": func(cfg *WALConfig) { cfg.RetentionMaxSegments = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultWALConfig()
			cfg.MaxEntries = 4
			configure(cfg)
			wal, err := NewWAL(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, wal.Close()) })
			dictionary := newTestEngine(t).propKeyDict
			commit := func(id string) {
				require.NoError(t, wal.AppendBufferedCommit(&bufferedCommit{txID: id, logicalTxID: id, namespace: "test", writes: map[string][]byte{id: []byte("value")}}, dictionary))
			}
			record := func(op OperationType) { require.NoError(t, wal.Append(op, map[string]any{"node": "one"})) }
			full := errors.New("no space left")
			for _, event := range []struct {
				name string
				do   func()
			}{
				{"a record", func() { record(OpCreateNode) }},
				{"markers and an anchor", func() { record(OpTxBegin); record(opManagedVectorAnchor); record(OpTxCommit) }},
				{"a COMMIT with a property epoch", func() { commit("a"); commit("b") }},
				{"a roll-over", func() {
					for range 5 {
						record(OpCreateNode)
					}
				}},
				{"a failed roll-over", func() {
					wal.atStep = func(step walStep) error { return map[walStep]error{walStepMoved: full}[step] }
					_, err := wal.cutForSnapshot()
					require.ErrorIs(t, err, full)
					wal.atStep = nil
				}},
				{"a retirement", func() {
					cut, err := wal.cutForSnapshot()
					require.NoError(t, err)
					record(OpCheckpoint)
					record(OpCreateNode)
					require.NoError(t, wal.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate))
				}},
				{"a retirement whose files stay", func() {
					cut, err := wal.cutForSnapshot()
					require.NoError(t, err)
					record(OpCreateNode)
					wal.atStep = func(step walStep) error { return map[walStep]error{walStepDelete: full}[step] }
					_ = wal.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate)
					wal.atStep = nil
				}},
				{"standalone retention", func() {
					for range 9 {
						record(OpCreateNode)
					}
					require.NoError(t, wal.ManageSnapshot(t.Context(), wal.Sequence()-2, WALSnapshotRetention))
				}},
				{"a repaired writer", func() {
					target := &acceptedDiskFullTarget{file: wal.physical.Handle()}
					target.full.Store(true)
					wal.mu.Lock()
					wal.setWriterLocked(target)
					wal.mu.Unlock()
					require.ErrorIs(t, wal.Append(OpCreateNode, map[string]any{"node": "refused"}), syscall.ENOSPC)
					target.full.Store(false)
					wal.mu.Lock()
					err := wal.settleWriterForRecoveryReadLocked()
					wal.mu.Unlock()
					require.NoError(t, err)
				}},
				{"a roll-over of a file with a gap in its numbers", func() {
					record(OpCreateNode)
					entries, err := readWALEntriesFromDir(t.Context(), dir, 0, wal.frameReader())
					require.NoError(t, err)
					last := len(entries) - 1
					require.Greater(t, entries[last].Sequence, entries[last-1].Sequence+1, "the refused record has used up its number")
					_, err = wal.cutForSnapshot()
					require.NoError(t, err)
					require.Less(t, wal.finished[len(wal.finished)-1].counted, int64(wal.finished[len(wal.finished)-1].end-wal.finished[len(wal.finished)-1].first+1))
					record(OpCreateNode)
				}},
			} {
				event.do()
				require.NoError(t, wal.Sync())
				copied := filepath.Join(t.TempDir(), "wal")
				copyFiles(t, dir, copied)
				reopened, err := NewWAL(copied, cfgFor(cfg, copied))
				require.NoError(t, err)
				live, read := journalState(wal), journalState(reopened)
				require.NoError(t, reopened.Close())
				require.Equal(t, read, live, "after %s", event.name)
				onDisk := map[string]int64{}
				for _, file := range live.files {
					path := walActivePath(dir)
					if file.name != "" {
						path = filepath.Join(walSegmentsDir(dir), file.name)
					}
					info, err := os.Stat(path)
					require.NoError(t, err)
					onDisk[file.name] = info.Size()
					require.Equal(t, info.Size(), file.bytes, "after %s", event.name)
				}
				require.Len(t, onDisk, len(live.files))
			}
		})
	}
}

func cfgFor(cfg *WALConfig, dir string) *WALConfig {
	other := *cfg
	other.Dir = dir
	return &other
}

// A COMMIT is one change, whatever records it writes.
func TestOnlyRecordsThatChangeTheStoreCount(t *testing.T) {
	for op, counts := range map[OperationType]bool{
		OpEntityCommit: true, OpBufferedCommit: true, OpUpdateEmbedding: true, OpSchemaDefinition: true, OpDeletePrefix: true, OpCreateNode: true,
		OpTxBegin: false, OpTxCommit: false, OpTxAbort: false, OpCheckpoint: false, opManagedVectorAnchor: false,
	} {
		require.Equal(t, counts, isWALChange(op), op)
	}
}

// Until the manifest lists the sealed file, a roll-over that fails (a full disk)
// is undone. After that it is finished, by the next append if need be. The
// journal takes records again as soon as the fault is gone, and loses none.
func TestFailedRollOverKeepsTheJournalUsable(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for _, tc := range []struct {
		step     walStep
		finished bool // the roll-over holds
		refused  bool // appends fail while the fault lasts
	}{
		{step: walStepMoved},
		{step: walStepListed, finished: true},
		{step: walStepOpen, finished: true, refused: true},
	} {
		t.Run(string(tc.step), func(t *testing.T) {
			dir := t.TempDir()
			wal, err := NewWAL(dir, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, wal.Close()) })
			require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"entry": 1}))
			wal.atStep = func(step walStep) error { return map[walStep]error{tc.step: syscall.ENOSPC}[step] }
			_, err = wal.cutForSnapshot()
			if tc.finished {
				require.NoError(t, err, "every record is in the sealed file")
			} else {
				require.ErrorIs(t, err, syscall.ENOSPC)
			}
			require.Len(t, journalState(wal).files, map[bool]int{false: 1, true: 2}[tc.finished])
			err = wal.Append(OpCheckpoint, map[string]any{"entry": 2})
			last := 2
			if tc.refused {
				require.ErrorIs(t, err, syscall.ENOSPC)
				last = 1
			} else {
				require.NoError(t, err)
			}
			manifest, err := accessWALManifest(dir, walReadManifest, nil)
			require.NoError(t, err)
			for _, segment := range manifest.Segments {
				require.FileExists(t, filepath.Join(walSegmentsDir(dir), segment.Path), "the manifest names a file that is there")
			}

			wal.atStep = nil
			require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"entry": last + 1}))
			_, err = wal.cutForSnapshot()
			require.NoError(t, err)
			require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"entry": last + 2}))
			require.NoError(t, wal.Sync())
			entries, err := ReadWALEntriesFromDir(t.Context(), dir)
			require.NoError(t, err)
			require.Len(t, entries, last+2)
			for i, entry := range entries {
				require.EqualValues(t, i+1, entry.Sequence)
			}
		})
	}
}

func copyFiles(t *testing.T, from, to string) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return os.MkdirAll(filepath.Join(to, rel), 0o700)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), raw, 0o600)
	}))
}
