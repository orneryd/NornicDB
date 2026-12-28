package storage

import (
	"bytes"
	"context"
	"crypto/cipher"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// walLockObserver counts the records that are opened while w.mu is held, the
// lock every COMMIT needs.
type walLockObserver struct {
	cipher.AEAD
	wal         *WAL
	free, under int
}

func (o *walLockObserver) Open(dst, nonce, sealed, aad []byte) ([]byte, error) {
	if o.wal.mu.TryLock() {
		o.wal.mu.Unlock()
		o.free++
	} else {
		o.under++
	}
	return o.AEAD.Open(dst, nonce, sealed, aad)
}

// Shortening the journal reads every record it keeps. Doing that
// under the journal's lock holds up all COMMITs in proportion to its length.
func TestShorteningReadsSealedSegmentsBesideCommits(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	const perSegment, segments = 10, 20
	for name, tc := range map[string]struct {
		retained int
		buffered bool
	}{
		"dropped":      {},
		"retained":     {retained: 100},
		"write-behind": {buffered: true},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := encryptedWALTestConfig(dir, encryptedWALTestKey(4))
			cfg.MaxEntries, cfg.RetentionMaxSegments = perSegment, tc.retained
			wal, err := NewWAL(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, wal.Close()) })
			dictionary := newTestEngine(t).propKeyDict
			for i := range perSegment * segments {
				if !tc.buffered {
					appendEncryptedTestEntry(t, wal, fmt.Sprintf("record %d", i))
					continue
				}
				id := fmt.Sprintf("tx-%d", i)
				require.NoError(t, wal.AppendBufferedCommit(&bufferedCommit{txID: id, logicalTxID: id, namespace: "test", writes: map[string][]byte{id: []byte("value")}}, dictionary))
			}
			cut := wal.Sequence() / 2
			observer := &walLockObserver{AEAD: wal.cipher.aead, wal: wal}
			wal.cipher.aead = observer
			require.NoError(t, wal.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate))
			wal.cipher.aead = observer.AEAD
			require.GreaterOrEqual(t, observer.free, perSegment*(segments/2-1), "the sealed segments are read before the lock is taken")
			if !tc.buffered {
				require.Less(t, observer.free+observer.under, perSegment*segments, "covered segments are not read")
			}
			require.LessOrEqual(t, observer.under, 3*perSegment, "records of sealed segments were read under the lock that every COMMIT needs")
			entries, err := ReadWALEntriesAfterWithKey(t.Context(), dir, cut, WALReadDirectory, cfg.EncryptionKey)
			require.NoError(t, err)
			require.Len(t, entries, perSegment*segments-int(cut))
		})
	}
}

// Only the last few records are left to read under the lock, however many the
// active file holds: those before the cut are sealed there, those behind it
// when the shortening begins.
func TestShorteningSealsALargeActiveFile(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	const records = 300
	for name, tc := range map[string]struct{ before, behind, burst int }{
		"before the cut":                     {before: records},
		"behind the cut":                     {behind: records},
		"behind a small file across the cut": {before: 1, behind: records},
		"while a short first round is read":  {before: 1, burst: records},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := encryptedWALTestConfig(dir, encryptedWALTestKey(5))
			wal, err := NewWAL(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, wal.Close()) })
			write := func(n int) {
				for range n {
					appendEncryptedTestEntry(t, wal, strings.Repeat("r", 8<<10))
				}
			}
			write(tc.before)
			cut, err := wal.cutForSnapshot()
			require.NoError(t, err)
			require.EqualValues(t, tc.before, cut)
			write(tc.behind)
			appendEncryptedTestEntry(t, wal, "last")
			observer := &walLockObserver{AEAD: wal.cipher.aead, wal: wal}
			wal.cipher.aead = observer
			wal.beforeSnapshotLock = func() { write(tc.burst) }
			require.NoError(t, wal.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate))
			wal.cipher.aead = observer.AEAD
			require.LessOrEqual(t, observer.under, 5, "the records of the active file were read under the lock that every COMMIT needs")
			entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, cfg.EncryptionKey)
			require.NoError(t, err)
			require.Len(t, entries, tc.behind+tc.burst+1, "the records before the cut are dropped, the others are kept")
		})
	}
}

// Records that arrive while a snapshot shortens the journal stay in it, each
// once, whether they land in a file the shortening has read or in a later one.
func TestShorteningKeepsRecordsOfConcurrentAppenders(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for _, retained := range []int{0, 1} {
		t.Run(fmt.Sprintf("retained=%d", retained), func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultWALConfig()
			cfg.MaxFileSize, cfg.RetentionMaxSegments = 4<<20, retained
			wal, err := NewWAL(dir, cfg)
			require.NoError(t, err)
			value := strings.Repeat("v", 64<<10)
			stop, writers := make(chan struct{}), sync.WaitGroup{}
			for range 4 {
				writers.Add(1)
				go func() {
					defer writers.Done()
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						default:
						}
						if err := wal.Append(OpCheckpoint, map[string]any{"value": value}); err != nil {
							t.Error(err)
							return
						}
					}
				}()
			}
			var cut uint64
			for range 8 {
				for before := wal.Sequence(); wal.Sequence() < before+100; {
					require.False(t, t.Failed())
				}
				cut, err = wal.cutForSnapshot()
				require.NoError(t, err)
				require.NoError(t, wal.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate))
			}
			close(stop)
			writers.Wait()
			last := wal.Sequence()
			require.NoError(t, wal.Sync())
			entries, err := ReadWALEntriesAfter(t.Context(), dir, cut, WALReadDirectory)
			require.NoError(t, err)
			require.Len(t, entries, int(last-cut))
			for i, entry := range entries {
				require.Equal(t, cut+1+uint64(i), entry.Sequence)
			}
			live := journalState(wal)
			require.NoError(t, wal.Close())
			reopened, err := NewWAL(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			require.Equal(t, last, reopened.Sequence())
			require.Equal(t, live, journalState(reopened))
		})
	}
}

// What was read before the lock counts only for the very same files.
func TestShorteningNoticesFilesChangedBeforeTheLock(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	open := func(t *testing.T) (*WAL, string) {
		dir := t.TempDir()
		cfg := DefaultWALConfig()
		cfg.MaxEntries = 2
		wal, err := NewWAL(dir, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, wal.Close()) })
		for i := range 5 {
			require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"entry": i + 1}))
		}
		return wal, dir
	}
	t.Run("sealed meanwhile", func(t *testing.T) {
		wal, dir := open(t)
		wal.beforeSnapshotLock = func() {
			for i := range 4 {
				require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"late": i}))
			}
		}
		require.NoError(t, wal.ManageSnapshot(t.Context(), 3, WALSnapshotTruncate))
		entries, err := ReadWALEntriesAfter(t.Context(), dir, 3, WALReadDirectory)
		require.NoError(t, err)
		require.Len(t, entries, 6)
		require.EqualValues(t, 6, wal.Stats().EntryCount)
	})
	t.Run("replaced meanwhile", func(t *testing.T) {
		wal, dir := open(t)
		manifest, err := accessWALManifest(dir, walReadManifest, nil)
		require.NoError(t, err)
		kept := filepath.Join(walSegmentsDir(dir), manifest.Segments[1].Path)
		original, err := os.ReadFile(kept)
		require.NoError(t, err)
		damaged := bytes.Clone(original)
		damaged[12] ^= 1
		replace := func(data []byte) {
			require.NoError(t, os.WriteFile(kept+".new", data, 0o600))
			require.NoError(t, os.Rename(kept+".new", kept))
		}
		wal.beforeSnapshotLock = func() { replace(damaged) }
		require.ErrorIs(t, wal.ManageSnapshot(t.Context(), 2, WALSnapshotTruncate), ErrWALChecksumFailed, "a file of the same length is another file")
		require.FileExists(t, filepath.Join(walSegmentsDir(dir), manifest.Segments[0].Path), "nothing is retired then")
		replace(original)
		wal.beforeSnapshotLock = nil
		require.NoError(t, wal.ManageSnapshot(t.Context(), 2, WALSnapshotTruncate))
		require.FileExists(t, kept)
	})
}

// A server that stops while the journal is shortened finishes that. The new
// snapshot is on the disk already, and without the shorter journal the next
// start would write it again.
func TestShorteningFinishesDuringAStop(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	cfg := DefaultWALConfig()
	cfg.MaxEntries = 2
	wal, err := NewWAL(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, wal.Close()) })
	for i := range 7 {
		require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"entry": i}))
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	require.NoError(t, wal.ManageSnapshot(ctx, 4, WALSnapshotTruncate))
	entries, err := ReadWALEntriesFromDir(t.Context(), dir)
	require.NoError(t, err)
	require.Len(t, entries, 3)
}

// countingReaderAt counts the reads that reach the file.
type countingReaderAt struct {
	io.ReaderAt
	calls int
}

func (r *countingReaderAt) ReadAt(p []byte, offset int64) (int, error) {
	r.calls++
	return r.ReaderAt.ReadAt(p, offset)
}

func TestBlockReaderReadsAheadAndStopsAtTheEnd(t *testing.T) {
	data := make([]byte, 100<<10)
	for i := range data {
		data[i] = byte(i * 7)
	}
	file := &countingReaderAt{ReaderAt: bytes.NewReader(data)}
	headers := walBlockReader{file: file, block: make([]byte, 16<<10)}
	var header [9]byte
	for offset := 0; offset+len(header) <= len(data); offset += 512 {
		n, err := headers.ReadAt(header[:], int64(offset))
		require.NoError(t, err)
		require.Equal(t, data[offset:offset+n], header[:])
	}
	require.LessOrEqual(t, file.calls, 8, "200 headers of small records come from a few blocks")
	n, err := headers.ReadAt(header[:], int64(len(data)-4))
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, data[len(data)-4:], header[:n])
	n, err = headers.ReadAt(header[:], int64(len(data)))
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, n)
	n, err = headers.ReadAt(header[:], 3)
	require.NoError(t, err)
	require.Equal(t, data[3:3+n], header[:], "a read in front of the block")
	large := make([]byte, 40<<10)
	n, err = headers.ReadAt(large, 1000)
	require.NoError(t, err)
	require.Equal(t, data[1000:1000+n], large, "a read that is larger than the block is complete")
	n, err = headers.ReadAt(large, int64(len(data)-100))
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, data[len(data)-100:], large[:n])

	// A disk that cannot read on is no reason to refuse what lies before.
	broken := walBlockReader{file: brokenBehind{ReaderAt: bytes.NewReader(data), end: 1000}, block: make([]byte, 16<<10)}
	n, err = broken.ReadAt(header[:], 990)
	require.NoError(t, err)
	require.Equal(t, data[990:990+n], header[:])
	_, err = broken.ReadAt(header[:], 995)
	require.ErrorIs(t, err, syscall.EIO)
}

// brokenBehind is a file whose disk cannot read any byte from end on.
type brokenBehind struct {
	io.ReaderAt
	end int64
}

func (r brokenBehind) ReadAt(p []byte, offset int64) (int, error) {
	if offset+int64(len(p)) > r.end {
		n, _ := r.ReaderAt.ReadAt(p[:max(0, r.end-offset)], offset)
		return n, syscall.EIO
	}
	return r.ReaderAt.ReadAt(p, offset)
}
