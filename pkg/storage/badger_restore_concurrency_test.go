package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// restoreFixture writes a backup of nodes whose properties go through the
// property-key dictionary, and returns its path.
func restoreFixture(t *testing.T, nodes int) string {
	t.Helper()
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()
	for i := 0; i < nodes; i++ {
		_, err := source.CreateNode(t.Context(), &Node{
			ID:         NodeID(fmt.Sprintf("restore:n%d", i)),
			Labels:     []string{"Doc"},
			Properties: map[string]interface{}{"name": fmt.Sprintf("doc %d", i), "rank": i, fmt.Sprintf("key%d", i%7): true},
		})
		require.NoError(t, err)
	}
	path := filepath.Join(t.TempDir(), "nornicdb.backup")
	require.NoError(t, source.Backup(path))
	return path
}

// Readers that run while a restore replaces the store neither crash nor see
// a half-restored store: each read sees the store before or after the
// restore, or is told the store is restoring (#1020).
func TestBadgerEngine_RestoreWithConcurrentReaders(t *testing.T) {
	const nodes = 200
	backup := restoreFixture(t, nodes)
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer engine.Close()
	require.NoError(t, engine.Restore(backup))

	stop := make(chan struct{})
	var reads, restoring atomic.Int64
	var failures sync.Map
	var wg sync.WaitGroup
	reader := func(read func() error) {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			err := read()
			switch {
			case err == nil:
				reads.Add(1)
			case errors.Is(err, ErrStorageRestoring):
				restoring.Add(1)
			default:
				failures.Store(err.Error(), true)
			}
		}
	}
	for worker := 0; worker < 4; worker++ {
		worker := worker
		wg.Add(3)
		go reader(func() error {
			node, err := engine.GetNode(t.Context(), NodeID(fmt.Sprintf("restore:n%d", worker*37%nodes)))
			if err != nil {
				return err
			}
			if node.Properties["name"] != fmt.Sprintf("doc %d", worker*37%nodes) {
				return fmt.Errorf("node read with the wrong properties: %v", node.Properties)
			}
			return nil
		})
		go reader(func() error {
			all, err := engine.AllNodes(context.Background())
			if err != nil {
				return err
			}
			if len(all) != nodes {
				return fmt.Errorf("read %d nodes of %d", len(all), nodes)
			}
			return nil
		})
		go reader(func() error {
			engine.RefreshPendingEmbeddingsIndex()
			return nil
		})
	}
	for i := 0; i < 5; i++ {
		require.NoError(t, engine.Restore(backup))
	}
	close(stop)
	wg.Wait()

	failures.Range(func(key, _ any) bool {
		t.Errorf("read failed during restore: %v", key)
		return true
	})
	require.Positive(t, reads.Load())
	node, err := engine.GetNode(t.Context(), "restore:n5")
	require.NoError(t, err)
	require.Equal(t, "doc 5", node.Properties["name"])
}

// Restore waits for an open transaction; reads that start meanwhile are
// turned away with ErrStorageRestoring, and the restore runs once the
// transaction ends.
func TestBadgerEngine_RestoreWaitsForOpenTransaction(t *testing.T) {
	backup := restoreFixture(t, 3)
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer engine.Close()
	_, err = engine.CreateNode(t.Context(), &Node{ID: "restore:before", Labels: []string{"Doc"}})
	require.NoError(t, err)

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	restored := make(chan error, 1)
	go func() { restored <- engine.Restore(backup) }()
	require.Eventually(t, func() bool {
		_, err := engine.GetNode(t.Context(), "restore:uncached")
		return errors.Is(err, ErrStorageRestoring)
	}, 5*time.Second, time.Millisecond, "store reads are turned away while the restore waits")
	_, err = engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.ErrorIs(t, err, ErrStorageRestoring)
	require.ErrorContains(t, err, "the database is being restored")
	select {
	case err := <-restored:
		t.Fatalf("restore ran with a transaction open: %v", err)
	default:
	}

	require.NoError(t, tx.Rollback())
	require.NoError(t, <-restored)
	_, err = engine.GetNode(t.Context(), "restore:before")
	require.ErrorIs(t, err, ErrNotFound)
	node, err := engine.GetNode(t.Context(), "restore:n1")
	require.NoError(t, err)
	require.Equal(t, "doc 1", node.Properties["name"])
}

// A transaction still open after the wait leaves the store as it was.
func TestBadgerEngine_RestoreBusyChangesNothing(t *testing.T) {
	backup := restoreFixture(t, 3)
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer engine.Close()
	_, err = engine.CreateNode(t.Context(), &Node{ID: "restore:kept", Labels: []string{"Doc"}})
	require.NoError(t, err)
	previous := restoreReadDrainTimeout
	restoreReadDrainTimeout = 50 * time.Millisecond
	t.Cleanup(func() { restoreReadDrainTimeout = previous })

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	err = engine.Restore(backup)
	require.ErrorContains(t, err, "restore not started: reads or transactions were still open after 50ms")
	require.NoError(t, tx.Rollback())

	_, err = engine.GetNode(t.Context(), "restore:kept")
	require.NoError(t, err, "reads resume and the store is unchanged")
	_, err = engine.GetNode(t.Context(), "restore:n1")
	require.ErrorIs(t, err, ErrNotFound)
}

// Restore on a closed engine reports it and touches nothing.
func TestBadgerEngine_RestoreClosedEngine(t *testing.T) {
	backup := restoreFixture(t, 1)
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	if engine != nil {
		fixtureowner.Own(t, engine)
	}
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	require.ErrorIs(t, engine.Restore(backup), ErrStorageClosed)
}

// While reads are held, every entry point that opens a Badger read is turned
// away, and a transaction's snapshot refresh keeps its current snapshot.
func TestManagedBadgerReadsHeld(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer engine.Close()
	_, err = engine.CreateNode(t.Context(), &Node{ID: "held:n", Labels: []string{"Doc"}})
	require.NoError(t, err)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	snapshot := tx.snapshotTx

	db := engine.db
	db.oracle.mu.Lock()
	db.oracle.readsHeld = true
	db.oracle.mu.Unlock()
	noop := func(*badger.Txn) error { return nil }
	require.ErrorIs(t, db.View(noop), ErrStorageRestoring)
	require.ErrorIs(t, db.Update(noop), ErrStorageRestoring)
	_, err = db.Backup(&bytes.Buffer{}, 0)
	require.ErrorIs(t, err, ErrStorageRestoring)
	_, _, err = db.beginTxn(false)
	require.ErrorIs(t, err, ErrStorageRestoring)
	require.ErrorIs(t, engine.withUpdate(context.Background(), updateRequest{}, noop), ErrStorageRestoring)
	tx.mu.Lock()
	err = tx.advanceSnapshotLocked(context.Background(), false)
	tx.mu.Unlock()
	require.ErrorIs(t, err, ErrStorageRestoring)
	require.Same(t, snapshot, tx.snapshotTx, "the transaction keeps its snapshot")
	require.NoError(t, db.viewHeld(noop), "the loaders read past the hold")
	db.oracle.releaseReads()

	require.NoError(t, db.View(noop))
	_, err = tx.GetNode(t.Context(), "held:n")
	require.NoError(t, err)
}

// viewHeld on a closed Badger handle reports it.
func TestManagedBadgerViewHeldClosed(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	if engine != nil {
		fixtureowner.Own(t, engine)
	}
	require.NoError(t, err)
	db := engine.db
	require.NoError(t, engine.Close())
	require.ErrorIs(t, db.viewHeld(func(*badger.Txn) error { return nil }), badger.ErrDBClosed)
}

func TestRestoreQueryAdmissionThroughRebuild(t *testing.T) {
	backup := restoreFixture(t, 1)
	engine := newIsolatedBadgerEngine(t)
	resume, err := engine.DeferRestoreQueryAdmission()
	require.NoError(t, err)
	defer resume()
	_, err = engine.DeferRestoreQueryAdmission()
	require.ErrorIs(t, err, ErrStorageRestoring)
	require.NoError(t, engine.CheckQueryAdmission(), "the live store remains available during validation")
	require.NoError(t, engine.Restore(backup))
	require.ErrorIs(t, engine.CheckQueryAdmission(), ErrStorageRestoring)
	// A transaction opening after physical reads resume must not be
	// mistaken for an existing reader and bypass the query gate.
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	if tx != nil {
		_ = tx.Rollback()
	}
	require.ErrorIs(t, err, ErrStorageRestoring)
	// Derived-state maintenance must be able to read the replacement.
	_, err = engine.GetNode(t.Context(), "restore:n0")
	require.NoError(t, err)
	resume()
	require.NoError(t, engine.CheckQueryAdmission())
	require.NoError(t, engine.Restore(backup))
	require.NoError(t, engine.CheckQueryAdmission(), "standalone restore releases admission itself")
}

func TestNativeRestoreGuardPrecedesDropAndFollowsValidation(t *testing.T) {
	backup := restoreFixture(t, 1)
	engine := newIsolatedBadgerEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "restore:old", Labels: []string{"Old"}})
	require.NoError(t, err)
	blocked := errors.New("cannot persist restore intent")
	calls := 0
	resume, err := engine.GuardNativeRestore(func() error {
		calls++
		return blocked
	})
	require.NoError(t, err)
	defer resume()
	require.Error(t, engine.RestoreFrom(t.Context(), bytes.NewReader([]byte("invalid"))))
	require.Zero(t, calls)
	require.ErrorIs(t, engine.Restore(backup), blocked)
	require.Equal(t, 1, calls)
	resume()
	_, err = engine.GetNode(t.Context(), "restore:old")
	require.NoError(t, err)
	_, err = engine.GetNode(t.Context(), "restore:n0")
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, engine.Restore(backup))
	require.Equal(t, 1, calls)
}
