package storage

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// A segment roll-over fsyncs the active handle, then closes and replaces it.
// Sync drains the bufio writer under w.mu and then fsyncs the *captured*
// handle after releasing w.mu, so a roll-over can retire that handle between
// its two steps. The roll-over fsyncs the handle before closing it, so every
// record Sync flushed is already durable when the handle is retired: being
// retired is not a sync failure, and Sync must not report the handle's
// os.ErrClosed as its own failure.
//
// This drives the exported Append/Sync/Close paths, with MaxEntries making
// every append seal a segment, and requires that no Sync call reports an error
// and that every acknowledged record survives a reopen.
//
// Which Sync call observes a retirement depends on the scheduler and on the
// retirement owner reaching syncMu first, so this test exercises the race
// through contention and repetition rather than forcing one interleaving.
func TestWALSyncReportsNoFailureWhileSegmentsRotate(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())

	dir := filepath.Join(t.TempDir(), "wal")
	cfg := DefaultWALConfig()
	cfg.Dir = dir
	// batch: Append itself never fsyncs, Sync does. The hour-long interval
	// keeps the background loop out of the way so this test observes only its
	// own Sync calls, whose errors it can attribute.
	cfg.SyncMode = "batch"
	cfg.BatchSyncInterval = time.Hour
	// Every append seals a segment, so roll-overs overlap the Sync calls.
	cfg.MaxEntries = 1
	// The record reaches the kernel only when Sync or the roll-over flushes.
	cfg.DeferAppendFlush = true

	wal, err := NewWAL("", cfg)
	require.NoError(t, err)

	const (
		records = 64
		syncers = 4
		// Bounds the work each syncer adds while the appends run, so a slow
		// filesystem cannot turn the contention into an unbounded fsync loop.
		maxSyncsPerWorker = 1000
	)
	var (
		errsMu   sync.Mutex
		syncErrs []error
		stop     = make(chan struct{})
		workers  sync.WaitGroup
	)
	for i := 0; i < syncers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := 0; i < maxSyncsPerWorker; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := wal.Sync(); err != nil {
					errsMu.Lock()
					syncErrs = append(syncErrs, err)
					errsMu.Unlock()
					return
				}
			}
		}()
	}

	for i := 1; i <= records; i++ {
		require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"entry": i}))
	}
	close(stop)
	workers.Wait()

	errsMu.Lock()
	reported := append([]error(nil), syncErrs...)
	errsMu.Unlock()
	require.Empty(t, reported, "Sync reported a failure for an active handle that a segment roll-over had already fsynced and retired")
	require.NoError(t, wal.Close())

	manifest, err := accessWALManifest(dir, walReadManifest, nil)
	require.NoError(t, err)
	require.Len(t, manifest.Segments, records, "every append must have sealed a segment")

	reopened, err := NewWAL("", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.Equal(t, uint64(records), reopened.Sequence())

	entries, err := ReadWALEntriesFromDir(t.Context(), dir)
	require.NoError(t, err)
	require.Len(t, entries, records)
	for i, entry := range entries {
		require.Equal(t, uint64(i+1), entry.Sequence)
	}
	// The journal keeps accepting records after the roll-overs and the reopen.
	require.NoError(t, reopened.Append(OpCheckpoint, map[string]any{"entry": records + 1}))
}

// A retired active handle is not a sync failure, but a journal that was closed
// is: Sync keeps reporting ErrWALClosed for its own closed state and never the
// handle's os.ErrClosed. This keeps a correction from passing the roll-over
// case by returning nil, or a closed-file error, for every retirement.
func TestWALSyncOnClosedJournalReportsWALClosed(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())

	dir := filepath.Join(t.TempDir(), "wal")
	cfg := DefaultWALConfig()
	cfg.Dir = dir
	cfg.SyncMode = "batch"
	cfg.BatchSyncInterval = time.Hour

	wal, err := NewWAL("", cfg)
	require.NoError(t, err)
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"entry": 1}))
	require.NoError(t, wal.Close())

	require.ErrorIs(t, wal.Sync(), ErrWALClosed)
	require.NotErrorIs(t, wal.Sync(), os.ErrClosed)
}

func TestWALImmediateAsyncDrainsAppendsThroughRotationOnClose(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	cfg := DefaultWALConfig()
	cfg.SyncMode = "immediate"
	cfg.MaxEntries = 2
	wal, err := NewWAL(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wal.Close() })

	releaseSync := holdPhysicalSync(t, wal)
	syncBlocked := true
	defer func() {
		if syncBlocked {
			releaseSync()
		}
	}()
	results := make(chan error, 2)
	appendRecord := func(payload byte) {
		results <- wal.AppendWithDatabase(OpEntityCommit, &walEntityCommitData{Payload: []byte{payload}}, "test")
	}
	go appendRecord(1)
	require.Eventually(t, func() bool {
		wal.mu.Lock()
		defer wal.mu.Unlock()
		return wal.appendAckRunning && wal.appendAcks.sync == nil
	}, time.Second, time.Millisecond)
	go appendRecord(2)
	require.Eventually(t, func() bool { return wal.Sequence() == 2 }, time.Second, time.Millisecond)
	closed := make(chan error, 1)
	go func() { closed <- wal.Close() }()
	require.Eventually(t, wal.work.Closing, time.Second, time.Millisecond)
	select {
	case err := <-results:
		t.Fatalf("append returned while sync was blocked: %v", err)
	default:
	}
	select {
	case err := <-closed:
		t.Fatalf("close returned while sync was blocked: %v", err)
	default:
	}
	releaseSync()
	syncBlocked = false
	for range 2 {
		require.NoError(t, <-results)
	}
	require.NoError(t, <-closed)
	manifest, err := accessWALManifest(dir, walReadManifest, nil)
	require.NoError(t, err)
	require.Len(t, manifest.Segments, 1)
	require.Equal(t, uint64(2), manifest.Segments[0].LastSeq)
	entries, err := ReadWALEntriesFromDir(t.Context(), dir)
	require.NoError(t, err)
	require.Len(t, entries, 2)
}

func TestWALImmediateAsyncReportsSyncFailure(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	cfg := DefaultWALConfig()
	cfg.SyncMode = "immediate"
	wal, err := NewWAL(t.TempDir(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wal.Close() })

	releaseSync := holdPhysicalSync(t, wal)
	held := true
	defer func() {
		if held {
			releaseSync()
		}
	}()
	result := make(chan error, 1)
	go func() {
		result <- wal.AppendWithDatabase(OpEntityCommit, &walEntityCommitData{Payload: []byte{1}}, "test")
	}()
	require.Eventually(t, func() bool {
		wal.mu.Lock()
		defer wal.mu.Unlock()
		return wal.appendAckRunning && wal.appendAcks.sync == nil
	}, time.Second, time.Millisecond)
	require.NoError(t, wal.physical.Handle().Close())
	releaseSync()
	held = false
	require.ErrorIs(t, <-result, os.ErrClosed)
}

func TestWALSyncPreservesCurrentHandleFailure(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	cfg := DefaultWALConfig()
	cfg.SyncMode = "batch"
	cfg.BatchSyncInterval = 0
	wal, err := NewWAL(t.TempDir(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wal.Close() })
	// A broken current handle is not a successfully retired segment.
	require.NoError(t, wal.physical.Handle().Close())
	require.ErrorIs(t, wal.Sync(), os.ErrClosed)
}

// Hold the HBDB sync gate without coupling these tests to its mutex.
func holdPhysicalSync(t *testing.T, wal *WAL) func() {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = wal.physical.SerializeSync(func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	stop := sync.OnceFunc(func() { close(release); <-done })
	t.Cleanup(stop)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("WAL sync gate did not reach the test barrier")
	}
	return stop
}
