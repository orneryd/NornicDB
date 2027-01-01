package storage

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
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
		is     error
		says   string
	}{
		"record taken out of the middle": {is: ErrWALCorrupted, says: "was written with", damage: func(raw []byte, starts []int) []byte {
			return append(raw[:starts[1]:starts[1]], raw[starts[2]:]...)
		}},
		"unknown format": {is: ErrWALUnsupportedVersion, damage: func(raw []byte, starts []int) []byte { raw[starts[1]+4] = 0xff; return raw }},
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
				require.ErrorContains(t, err, segment.Path, what)
				if tc.is != nil {
					require.ErrorIs(t, err, tc.is, what)
					require.ErrorContains(t, err, tc.says, what)
				} else if name != "content of an earlier record" { // refused by its checksum, as before
					require.ErrorIs(t, err, ErrWALCorrupted, what)
					require.ErrorContains(t, err, fmt.Sprintf("was written with %d records", segment.Records), what)
				}
			}
		})
	}
}

// Before v1.5.0 a manifest could name a last number that was never written. The
// format upgrade has converted those files and left the originals beside the
// journal, first under one name, then under another. The original says which
// record is the last one. The same file with a record missing is refused.
func TestConvertedFileIsMeasuredAgainstItsOriginal(t *testing.T) {
	const records = 3
	for _, version := range []uint8{1, 2, 3} {
		for _, named := range []uint64{records, records + 2} {
			for _, archived := range []bool{false, true} {
				t.Run(fmt.Sprintf("frame version %d/the manifest names %d of %d/archived=%v", version, named, records, archived), func(t *testing.T) {
					dir := filepath.Join(t.TempDir(), "wal")
					require.NoError(t, os.MkdirAll(walSegmentsDir(dir), 0o700))
					var original []byte
					for seq := uint64(1); seq <= records; seq++ {
						data := fmt.Appendf(nil, `{"tx_id":"tx-%d","note":%q}`, seq, strings.Repeat("the same words ", 200))
						original = append(original, priorWALRecord(t, version, WALEntry{Sequence: seq, Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Operation: OpTxBegin, Data: data, Checksum: crc32Checksum(data)})...)
					}
					name := fmt.Sprintf("seg-%020d-%020d.wal", 1, named)
					path := filepath.Join(walSegmentsDir(dir), name)
					require.NoError(t, os.WriteFile(path, original, 0o600))
					_, err := accessWALManifest(dir, walPublishManifest, &WALManifest{Segments: []WALSegment{{FirstSeq: 1, LastSeq: named, SizeBytes: int64(len(original)), Path: name}}})
					require.NoError(t, err)
					_, err = UpgradeWALV4(dir, WALV4UpgradeOptions{})
					require.NoError(t, err)
					if archived {
						require.NoError(t, os.Rename(dir+v4WALBackupSuffix, dir+v4WALArchiveSuffix+"a-unique-end"))
					}
					converted, err := os.ReadFile(path)
					require.NoError(t, err)
					var lost []byte // without its last record
					// This version lists how many records it has converted, earlier ones did not.
					for _, refusal := range []string{
						fmt.Sprintf("it was written with %d records and has %d, nothing can be read after record %d", records, records-1, records-1),
						fmt.Sprintf("goes up to record %d, but nothing can be read after record %d", records, records-1),
					} {
						entries, err := ReadWALEntriesFromDir(t.Context(), dir)
						require.NoError(t, err, "a converted file is whole")
						require.Len(t, entries, records)
						lost = converted[:entries[records-2].recordEnd]
						require.NoError(t, os.WriteFile(path, lost, 0o600))
						_, err = ReadWALEntriesFromDir(t.Context(), dir)
						require.ErrorIs(t, err, ErrWALCorrupted)
						require.ErrorContains(t, err, refusal)
						require.NoError(t, os.WriteFile(path, converted, 0o600))
						listedByV156(t, dir)
					}
					require.NoError(t, os.WriteFile(path, lost, 0o600))

					// An original that has lost its last record as well is no witness.
					beside, err := filepath.Glob(filepath.Join(dir+".*", "segments", name))
					require.NoError(t, err)
					require.Len(t, beside, 1)
					require.NoError(t, os.WriteFile(beside[0], original[:len(original)/records*(records-1)], 0o600))
					_, err = ReadWALEntriesFromDir(t.Context(), dir)
					require.ErrorIs(t, err, ErrWALCorrupted)
					require.ErrorContains(t, err, "the original of the journal file")
				})
			}
		}
	}
}

// takeOutRecord removes one complete frame from the middle of a journal file. All
// other frames, and with them the last record, stay as they are.
func takeOutRecord(t *testing.T, path string, n int) {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var starts []int
	for at := 0; at < len(raw); at += int(alignUp(int64(9 + binary.LittleEndian.Uint32(raw[at+5:]) + 4 + 8))) {
		starts = append(starts, at)
	}
	require.Less(t, n+1, len(starts), "the last record stays")
	require.NoError(t, os.WriteFile(path, append(raw[:starts[n]:starts[n]], raw[starts[n+1]:]...), 0o600))
}

// The count that the roll-over has listed is the measure for whatever rewrites a
// finished file: if a record gets lost there, the first reading refuses the file.
func TestRewrittenFileThatHasLostARecordIsRefused(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	key := encryptedWALTestKey(9)
	finished := func(t *testing.T, fill func(*WAL, int)) (dir, path string) {
		dir = t.TempDir()
		wal, err := NewWAL(dir, DefaultWALConfig())
		require.NoError(t, err)
		for i := range 4 {
			fill(wal, i)
		}
		_, err = wal.cutForSnapshot()
		require.NoError(t, err)
		require.EqualValues(t, 4, wal.finished[0].counted)
		require.NoError(t, wal.Close())
		return dir, filepath.Join(walSegmentsDir(dir), wal.finished[0].name)
	}
	record := func(wal *WAL, i int) { require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": i})) }
	for name, tc := range map[string]struct {
		key    []byte
		listed bool
		file   func(t *testing.T) (dir, path string)
	}{
		"closing its property epochs": {listed: true, file: func(t *testing.T) (dir, path string) {
			dictionary := newTestEngine(t).propKeyDict
			dir, path = finished(t, func(wal *WAL, i int) {
				id := fmt.Sprintf("commit-%d", i)
				require.NoError(t, wal.AppendBufferedCommit(&bufferedCommit{txID: id, logicalTxID: id, namespace: "test", writes: map[string][]byte{id: []byte("value")}}, dictionary))
			})
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, sealWALPropertyEpochFile(path, walFrameReader{}))
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NotEqual(t, before, after, "the fixture has an epoch to close")
			return dir, path
		}},
		"encrypting it": {listed: true, key: key, file: func(t *testing.T) (dir, path string) {
			dir, path = finished(t, record)
			require.NoError(t, EncryptWALDirectory(t.Context(), dir, key))
			return dir, path
		}},
		"nothing, listed by a version that did not count": {file: func(t *testing.T) (dir, path string) {
			dir, path = finished(t, record)
			listedByV156(t, dir)
			return dir, path
		}},
	} {
		t.Run(name, func(t *testing.T) {
			dir, path := tc.file(t)
			reader, err := walFrameReaderForKey(tc.key)
			require.NoError(t, err)
			_, err = readWALEntriesFromDir(t.Context(), dir, 0, reader)
			require.NoError(t, err)
			takeOutRecord(t, path, 2)
			_, err = readWALEntriesFromDir(t.Context(), dir, 0, reader)
			if !tc.listed {
				require.NoError(t, err, "as before: nobody has counted these")
				return
			}
			require.ErrorIs(t, err, ErrWALCorrupted)
			require.ErrorContains(t, err, filepath.Base(path))
			require.ErrorContains(t, err, "was written with 4 records and has 3")
		})
	}
}

// A damaged embedding audit is passed over, because it is made anew. It was
// written, so it counts: such a file is no file that has lost a record.
func TestSkippedEmbeddingAuditCountsAsARecord(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	wal, err := NewWAL(dir, DefaultWALConfig())
	require.NoError(t, err)
	for _, op := range []OperationType{OpCheckpoint, OpCheckpoint, OpUpdateEmbedding, OpCheckpoint} {
		require.NoError(t, wal.AppendWithDatabase(op, WALNodeData{Node: &Node{ID: "test:a"}}, "test"))
	}
	_, err = wal.cutForSnapshot()
	require.NoError(t, err)
	path := filepath.Join(walSegmentsDir(dir), wal.finished[0].name)
	require.NoError(t, wal.Close())
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	at := 0
	for range 2 {
		at += int(alignUp(int64(9 + binary.LittleEndian.Uint32(raw[at+5:]) + 4 + 8)))
	}
	raw[at+9+int(binary.LittleEndian.Uint32(raw[at+5:]))] ^= 1 // its checksum
	require.NoError(t, os.WriteFile(path, raw, 0o600))

	entries, err := ReadWALEntriesFromDir(t.Context(), dir)
	require.NoError(t, err)
	require.Len(t, entries, 3)
	takeOutRecord(t, path, 1)
	_, err = ReadWALEntriesFromDir(t.Context(), dir)
	require.ErrorContains(t, err, "was written with 4 records and has 3")
}

// Nobody notices a wrong number in a manifest from a version that wrote no
// checksum. The name of the file has its range too, and the higher end counts:
// otherwise a reader that starts behind the lower one passes over the file.
func TestRangeOfAFileComesFromItsNameIfTheManifestHasLess(t *testing.T) {
	dir := t.TempDir()
	wal, err := NewWAL(dir, DefaultWALConfig())
	require.NoError(t, err)
	for i := range 4 {
		require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": i}))
	}
	_, err = wal.cutForSnapshot()
	require.NoError(t, err)
	last := wal.finished[0].last
	require.NoError(t, wal.Close())
	listedByV156(t, dir)
	document, err := os.ReadFile(walManifestPath(dir))
	require.NoError(t, err)
	listed := fmt.Sprintf(`"last_seq": %d`, last)
	require.Contains(t, string(document), listed)
	require.NoError(t, os.WriteFile(walManifestPath(dir), []byte(strings.Replace(string(document), listed, fmt.Sprintf(`"last_seq": %d`, last-2), 1)), 0o600))

	entries, err := ReadWALEntriesAfter(t.Context(), dir, last-2, WALReadDirectory)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	reopened, err := NewWAL(dir, DefaultWALConfig())
	require.NoError(t, err)
	require.Equal(t, last, reopened.Sequence())
	require.NoError(t, reopened.Close())
}

// listedByV156 rewrites the manifest as v1.5.6 does: without the checksum and
// without the counts, which it does not know.
func listedByV156(t *testing.T, dir string) {
	t.Helper()
	document, err := os.ReadFile(walManifestPath(dir))
	require.NoError(t, err)
	document = regexp.MustCompile(`,\n *"(records|checksum)": \d+`).ReplaceAll(document, nil)
	require.NotContains(t, string(document), "records")
	require.NoError(t, os.WriteFile(walManifestPath(dir), document, 0o600))
}

// The format upgrade compares each converted file with its original before it
// replaces anything, and lists how many records it has.
func TestUpgradeThatWouldLoseARecordIsRefused(t *testing.T) {
	old := func(t *testing.T) (dir, path string) {
		dir = filepath.Join(t.TempDir(), "wal")
		require.NoError(t, os.MkdirAll(walSegmentsDir(dir), 0o700))
		var raw []byte
		for seq := uint64(1); seq <= 4; seq++ {
			data := fmt.Appendf(nil, `{"tx_id":"tx-%d"}`, seq)
			raw = append(raw, priorWALRecord(t, 3, WALEntry{Sequence: seq, Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Operation: OpTxBegin, Data: data, Checksum: crc32Checksum(data)})...)
		}
		name := fmt.Sprintf("seg-%020d-%020d.wal", 1, 4)
		path = filepath.Join(walSegmentsDir(dir), name)
		require.NoError(t, os.WriteFile(path, raw, 0o600))
		_, err := accessWALManifest(dir, walPublishManifest, &WALManifest{Segments: []WALSegment{{FirstSeq: 1, LastSeq: 4, SizeBytes: int64(len(raw)), Path: name}}})
		require.NoError(t, err)
		return dir, path
	}
	t.Run("the original has lost it", func(t *testing.T) {
		dir, path := old(t)
		takeOutRecord(t, path, 2)
		_, err := UpgradeWALV4(dir, WALV4UpgradeOptions{})
		require.ErrorIs(t, err, ErrWALCorrupted)
		require.ErrorContains(t, err, filepath.Base(path))
		require.NoDirExists(t, dir+v4WALBackupSuffix, "nothing has been replaced")
	})
	t.Run("the converted file has lost it", func(t *testing.T) {
		dir, path := old(t)
		_, err := UpgradeWALV4(dir, WALV4UpgradeOptions{})
		require.NoError(t, err)
		entries, err := ReadWALEntriesFromDir(t.Context(), dir)
		require.NoError(t, err)
		require.Len(t, entries, 4)
		takeOutRecord(t, path, 2)
		_, err = ReadWALEntriesFromDir(t.Context(), dir)
		require.ErrorIs(t, err, ErrWALCorrupted)
		require.ErrorContains(t, err, filepath.Base(path))
		require.ErrorContains(t, err, "was written with 4 records and has 3")
	})
}

// A record that is stored in several parts is one record, in the original as in the
// converted file. The parts counted one by one would refuse a healthy journal.
func TestUpgradeCountsARecordInPartsOnce(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	written := t.TempDir()
	cfg := DefaultWALConfig()
	cfg.RecordPolicy = WALRecordsLarge
	wal, err := NewWAL(written, cfg)
	require.NoError(t, err)
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"i": 1}))
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"text": strings.Repeat("a large record ", 17<<20/15)}))
	require.NoError(t, wal.Close())
	raw, err := os.ReadFile(walActivePath(written))
	require.NoError(t, err)
	first := int(alignUp(int64(9 + binary.LittleEndian.Uint32(raw[5:]) + 4 + 8)))
	require.Equal(t, walFormatVersionSpanned, raw[first+4], "the fixture has a record in parts")

	dir := filepath.Join(t.TempDir(), "wal")
	require.NoError(t, os.MkdirAll(walSegmentsDir(dir), 0o700))
	data := []byte(`{"tx_id":"tx-1"}`)
	old := priorWALRecord(t, 3, WALEntry{Sequence: 1, Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Operation: OpTxBegin, Data: data, Checksum: crc32Checksum(data)})
	old = append(old, raw[first:]...)
	name := fmt.Sprintf("seg-%020d-%020d.wal", 1, 2)
	require.NoError(t, os.WriteFile(filepath.Join(walSegmentsDir(dir), name), old, 0o600))
	_, err = accessWALManifest(dir, walPublishManifest, &WALManifest{Segments: []WALSegment{{FirstSeq: 1, LastSeq: 2, SizeBytes: int64(len(old)), Path: name}}})
	require.NoError(t, err)

	_, err = UpgradeWALV4(dir, WALV4UpgradeOptions{})
	require.NoError(t, err)
	manifest, err := accessWALManifest(dir, walReadManifest, nil)
	require.NoError(t, err)
	require.EqualValues(t, 2, manifest.Segments[0].Records)
	entries, err := ReadWALEntriesFromDir(t.Context(), dir)
	require.NoError(t, err)
	require.Len(t, entries, 2)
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
				_, err = fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), lab.wal.config.Dir, files[0].Path))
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
	large := make([]byte, 1<<20)
	_, _ = rand.New(rand.NewSource(1)).Read(large)
	const most = walLockedTailMost >> 20
	for name, tc := range map[string]struct {
		mebibytes int // that come in during each reading
		epochs    bool
		outrun    bool
	}{
		"more than the most":                          {mebibytes: most + 2, outrun: true},
		"less than the most":                          {mebibytes: most/4 + 2},
		"less, but its property epochs are open":      {mebibytes: most/4 + 2, epochs: true, outrun: true},
		"little enough, and property epochs to close": {mebibytes: 1, epochs: true},
	} {
		t.Run(name, func(t *testing.T) {
			lab := newSnapshotDueLab(t)
			lab.set("a", map[string]any{"rev": int64(1)})
			dictionary, commits := newTestEngine(t).propKeyDict, 0
			cut := lab.wal.snapshotCut
			lab.wal.atStep = func(step walStep) error {
				if step != walStepRead {
					return nil
				}
				if tc.epochs { // closing them reads the same files three more times
					commits++
					id := fmt.Sprintf("commit-%d", commits)
					require.NoError(t, lab.wal.AppendBufferedCommit(&bufferedCommit{txID: id, logicalTxID: id, namespace: "test", writes: map[string][]byte{id: []byte("value")}}, dictionary))
				}
				for range tc.mebibytes {
					require.NoError(t, lab.wal.Append(OpCheckpoint, map[string]any{"data": large}))
				}
				return nil
			}
			err := lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot)
			lab.wal.atStep = nil
			if tc.outrun {
				require.ErrorIs(t, err, errWALOutrun)
				require.Equal(t, cut, lab.wal.snapshotCut)
				snapshots := lab.check()
				if !tc.epochs { // those COMMITs count for the next snapshot
					require.Len(t, snapshots, 1, "the same snapshot serves the next check")
				}
			} else {
				require.NoError(t, err)
			}
			require.Greater(t, lab.wal.snapshotCut, cut)
		})
	}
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

// The files may be the last thing a store could be completed from by hand. They
// go only for a snapshot that has been read to its end, as at every retirement.
func TestRetiredFilesStayUntilASnapshotIsConfirmed(t *testing.T) {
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
			require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot), os.ErrPermission)
			point := lab.point()
			require.NoError(t, os.Truncate(point.Path, point.Size/2))
			lab.wal.atStep = nil
			if reopened {
				require.NoError(t, lab.Close())
				lab.open()
			}
			left := func() int {
				files, err := scanSegmentsFromDir(lab.wal.config.Dir)
				require.NoError(t, err)
				return len(files)
			}
			noRoom := func(context.Context, compactionSnapshot, string) error { return syscall.ENOSPC }
			require.ErrorIs(t, lab.createSnapshotAndCompact(t.Context(), noRoom), syscall.ENOSPC, "the damaged snapshot is none, so a new one is due")
			require.Positive(t, left(), "nothing goes for a damaged snapshot")
			require.Len(t, lab.check(), 2)
			require.Zero(t, left(), "they go for the new one")
			node, err := lab.recovered().GetNode(t.Context(), "test:a")
			require.NoError(t, err)
			require.EqualValues(t, 1, node.Properties["rev"])
		})
	}
}
