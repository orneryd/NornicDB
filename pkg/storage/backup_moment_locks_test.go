package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requireNoBackupHold(t *testing.T, stores ...*BadgerEngine) {
	t.Helper()
	for _, store := range stores {
		store.db.oracle.mu.Lock()
		readers := len(store.db.oracle.readers)
		store.db.oracle.mu.Unlock()
		require.Zero(t, readers, "a view is still open")
		if store.writeBehind != nil {
			require.Zero(t, store.writeBehind.bypass.Load(), "commits still go past the buffer")
		}
	}
}

// largeCommitHeld begins a commit of several Badger batches in store and stops
// between two of them until the returned function is called. before runs when the
// transaction is ready to commit.
func largeCommitHeld(t *testing.T, store *BadgerEngine, before func()) (finish func()) {
	t.Helper()
	tx, err := store.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	stageLargeCreate(t, tx, 6000)
	before()
	reached, resume, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var held atomic.Bool // the hook also sees the batches of other stores
	restore := setLargeCommitBatchHook(func(int) error {
		if held.CompareAndSwap(false, true) {
			close(reached)
			<-resume
		}
		return nil
	})
	go func() { done <- tx.Commit() }()
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("the commit did not need several batches")
	}
	finish = sync.OnceFunc(func() {
		close(resume)
		require.NoError(t, <-done)
		restore()
	})
	t.Cleanup(finish)
	return finish
}

// A commit that takes long holds up neither the backup nor the writes of the
// other stores, and is not in the backup.
func TestBackupDoesNotWaitForALargeCommit(t *testing.T) {
	root, other := newBackupMomentStore(t, false), openLargeCommitTestEngine(t, t.TempDir())
	_, err := other.CreateNode(t.Context(), &Node{ID: "test:value", Properties: map[string]any{"v": int64(5)}})
	require.NoError(t, err)
	finish := largeCommitHeld(t, other, func() {})
	id, path := uuid.NewString(), filepath.Join(t.TempDir(), "full.backup")
	endsBesideIt(t, "a backup", func() error {
		return WriteDatabaseBackupArchive(t.Context(), path, map[string]Engine{"": root, id: other})
	})
	endsBesideIt(t, "a write to the other store", func() error { setBackupValue(t, root, "test:value", 1); return nil })
	require.Equal(t, map[string]int64{"": 0, id: 5}, archiveValues(t, newTestEngine(t), path, nil))
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	archive, err := ReadDatabaseBackupArchive(file)
	require.NoError(t, err)
	member, err := archive.OpenMember(id, nil)
	require.NoError(t, err)
	target := newTestEngine(t)
	require.NoError(t, target.RestoreFrom(t.Context(), member))
	require.Zero(t, countBigNodes(t, target), "nothing of the commit under way")
	finish()
	require.Equal(t, 6000, countBigNodes(t, other))
	requireNoBackupHold(t, root, other)
}

// With write-behind the backup has to wait until the large commit lets the
// buffer be applied. Only the backup waits, not a write to another store.
func TestBackupWithWriteBehindWaitsForALargeCommitAlone(t *testing.T) {
	root, other := newBackupMomentStore(t, true), newBackupMomentStore(t, true)
	finish := largeCommitHeld(t, other, func() { setBackupValue(t, other, "test:value", 3) })
	require.Positive(t, other.writeBehind.PendingOps())
	id, path, done := uuid.NewString(), filepath.Join(t.TempDir(), "full.backup"), make(chan error, 1)
	go func() {
		done <- WriteDatabaseBackupArchive(t.Context(), path, map[string]Engine{"": root, id: other})
	}()
	for value := int64(1); value <= 20; value++ {
		endsBesideIt(t, "a write to the other store", func() error { setBackupValue(t, root, "test:value", value); return nil })
	}
	select {
	case err := <-done:
		t.Fatalf("the backup ended without the acknowledged write: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	finish()
	require.NoError(t, <-done)
	require.Equal(t, map[string]int64{"": 20, id: 3}, archiveValues(t, newTestEngine(t), path, nil))
	requireNoBackupHold(t, root, other)
}

// A backup that ends early, wherever that is, holds nothing any more and leaves
// the file that was there before.
func TestCanceledBackupOfSeveralStoresHoldsNothing(t *testing.T) {
	for _, writeBehind := range []bool{false, true} {
		root, other := newBackupMomentStore(t, writeBehind), newBackupMomentStore(t, writeBehind)
		path := filepath.Join(t.TempDir(), "existing.backup")
		require.NoError(t, os.WriteFile(path, []byte("previous backup"), 0o600))
		canceled := 0
		for step := int64(1); step <= 200; step++ {
			setBackupValue(t, other, "test:value", step)
			require.NoError(t, other.FlushWriteBehind(t.Context()))
			parent, cancel := context.WithCancel(t.Context())
			err := WriteDatabaseBackupArchive(&stepContext{Context: parent, n: step, at: cancel}, path, map[string]Engine{"": root, uuid.NewString(): other})
			cancel()
			requireNoBackupHold(t, root, other)
			if err == nil {
				break
			}
			require.ErrorIs(t, err, context.Canceled)
			requireOnlyPreviousBackup(t, path)
			canceled++
		}
		require.Greater(t, canceled, 5)
	}
}

// A store that cannot take part ends the backup with the reason.
func TestBackupOfSeveralStoresNeedsAllOfThem(t *testing.T) {
	root, other := newBackupMomentStore(t, false), newBackupMomentStore(t, false)
	path := filepath.Join(t.TempDir(), "full.backup")
	backup := func(store Engine) error {
		return WriteDatabaseBackupArchive(t.Context(), path, map[string]Engine{"": root, uuid.NewString(): store})
	}
	require.ErrorIs(t, backup(cancelingBackupStore{cancel: func() {}}), ErrNotImplemented)
	require.True(t, other.db.oracle.holdReads(0))
	require.ErrorIs(t, backup(other), ErrStorageRestoring)
	other.db.oracle.releaseReads()
	require.NoError(t, backup(other))
	require.NoError(t, other.Close())
	require.ErrorIs(t, backup(other), ErrStorageClosed)
	requireNoBackupHold(t, root)
}

// Backups with common stores in different orders, writers whose listeners write to
// the next store, and stores that come and go meanwhile: nobody waits for ever.
func TestBackupMomentClosesNoCircle(t *testing.T) {
	const count = 12
	stores := make([]*BadgerEngine, count)
	for i := range stores {
		stores[i] = newBackupMomentStore(t, i%3 == 0)
	}
	var listening sync.RWMutex // a flusher can still deliver when the writers have ended
	ended := false
	for i, store := range stores {
		next := stores[(i+1)%count]
		store.OnNodeUpdated(func(node *Node) {
			v, _ := node.Properties["v"].(int64)
			if node.ID != "test:value" || v == 0 {
				return // also the write below, which arrives here inside the listener of another store
			}
			listening.RLock()
			defer listening.RUnlock()
			if !ended {
				setBackupValue(t, next, "test:direct", v)
			}
		})
	}
	mark := lockHolds.mark()
	stop := make(chan struct{})
	var running sync.WaitGroup
	repeat := func(work func(n int64)) {
		running.Go(func() {
			for n := int64(1); ; n++ {
				select {
				case <-stop:
					return
				default:
					work(n)
				}
			}
		})
	}
	for i := range stores {
		repeat(func(n int64) { setBackupValue(t, stores[i], "test:value", n) })
	}
	for i := range 3 {
		order := slices.Clone(stores)
		if i == 1 {
			slices.Reverse(order)
		}
		repeat(func(int64) {
			views, err := takeBackupMoment(t.Context(), order...)
			if err != nil {
				t.Error(err)
				return
			}
			views.release()
		})
	}
	repeat(func(n int64) { // a store that is created, backed up with the others and closed under the backup
		if n > 30 { // each stays registered until the test ends
			time.Sleep(10 * time.Millisecond)
			return
		}
		passing, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
		if err != nil {
			t.Error(err)
			return
		}
		done := make(chan error, 1)
		go func() {
			views, err := takeBackupMoment(context.Background(), append(slices.Clone(stores), passing)...)
			if err == nil {
				err = views[count].writeTo(context.Background(), io.Discard)
				views.release()
			}
			done <- err
		}()
		if err := passing.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil && !errors.Is(err, ErrStorageClosed) {
			t.Error(err)
		}
	})
	time.Sleep(3 * time.Second)
	close(stop)
	quiet := make(chan struct{})
	go func() {
		running.Wait()
		listening.Lock()
		ended = true
		listening.Unlock()
		close(quiet)
	}()
	select {
	case <-quiet:
	case <-time.After(60 * time.Second):
		t.Fatal("somebody waits for ever")
	}
	for _, store := range stores {
		require.NoError(t, store.FlushWriteBehind(t.Context()))
	}
	require.Empty(t, lockHolds.since(mark), "a listener ran under a lock")
	requireNoBackupHold(t, stores...)
}

// Clients that each update a node of their own, with asynchronous writes, beside one
// backup after the other: no commit fails, and every store keeps the last value.
func TestAsynchronousClientsBesideBackups(t *testing.T) {
	const clients = 8
	stores := []*BadgerEngine{newBackupMomentStore(t, true), newBackupMomentStore(t, true)}
	id := func(client int) NodeID { return NodeID(fmt.Sprintf("test:client%d", client)) }
	for _, store := range stores {
		store.writeBehind.SetDelayBounds(time.Millisecond, 5*time.Millisecond)
		for client := range clients {
			_, err := store.CreateNode(t.Context(), &Node{ID: id(client), Properties: map[string]any{"v": int64(0)}})
			require.NoError(t, err)
		}
	}
	var last [clients]int64
	stop := make(chan struct{})
	var running sync.WaitGroup
	for client := range clients {
		running.Go(func() {
			for value := int64(1); ; value++ {
				select {
				case <-stop:
					return
				default:
				}
				for _, store := range stores {
					bufferedWrite(t, store, func(tx *BadgerTransaction) error {
						node, err := tx.GetNode(context.Background(), id(client))
						if err == nil && node.Properties["v"] != value-1 {
							err = fmt.Errorf("client %d reads %v after it wrote %d", client, node.Properties["v"], value-1)
						}
						if err != nil {
							return err
						}
						node.Properties["v"] = value
						return tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
					})
				}
				last[client] = value
			}
		})
	}
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		views, err := takeBackupMoment(t.Context(), stores...)
		if !assert.NoError(t, err) {
			break
		}
		views.release()
	}
	close(stop)
	running.Wait()
	for _, store := range stores {
		require.NoError(t, store.FlushWriteBehind(t.Context()))
		for client := range clients {
			node, err := store.GetNode(t.Context(), id(client))
			require.NoError(t, err)
			require.Positive(t, last[client])
			require.Equal(t, last[client], node.Properties["v"], "client %d", client)
		}
	}
}
