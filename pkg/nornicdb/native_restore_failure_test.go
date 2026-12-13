package nornicdb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type panicNativeRestoreEngine struct{ storage.Engine }

func (*panicNativeRestoreEngine) Restore(string) error { panic("synthetic native restore panic") }

func TestNativeRestorePanicReleasesDatabaseLock(t *testing.T) {
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	db := &DB{storage: &panicNativeRestoreEngine{Engine: base}}
	path := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, os.WriteFile(path, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0}, 0600))
	require.PanicsWithValue(t, "synthetic native restore panic", func() { _ = db.Restore(context.Background(), path) })
	if !db.mu.TryRLock() {
		// Release the leaked lock so the fixture can close after reporting the
		// original failure; this is test-only cleanup.
		db.mu.Unlock()
		t.Fatal("native restore left the database write lock held after panic")
	}
	db.mu.RUnlock()
}

func TestNativeRestoreRejectsTruncatedBackupWithoutChangingLiveData(t *testing.T) {
	ctx := context.Background()
	source, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	sourceNode, err := source.CreateNode(ctx, []string{"Source"}, map[string]any{"name": "from backup"})
	require.NoError(t, err)
	backupPath := filepath.Join(t.TempDir(), "source.backup")
	require.NoError(t, source.Backup(ctx, backupPath))
	require.NoError(t, source.Close())
	backup, err := os.ReadFile(backupPath)
	require.NoError(t, err)
	require.Greater(t, len(backup), 100)
	badPath := filepath.Join(t.TempDir(), "truncated.backup")
	require.NoError(t, os.WriteFile(badPath, backup[:len(backup)/2], 0600))

	targetDir := t.TempDir()
	target, err := Open(targetDir, plaintextTestConfig())
	require.NoError(t, err)
	live, err := target.CreateNode(ctx, []string{"Live"}, map[string]any{"name": "must survive"})
	require.NoError(t, err)
	require.Error(t, target.Restore(ctx, badPath))
	node, err := target.GetNode(ctx, live.ID)
	require.NoError(t, err)
	require.Equal(t, "must survive", node.Properties["name"])
	require.NoError(t, target.Close())

	reopened, err := Open(targetDir, plaintextTestConfig())
	require.NoError(t, err)
	defer reopened.Close()
	node, err = reopened.GetNode(ctx, live.ID)
	require.NoError(t, err)
	require.Equal(t, "must survive", node.Properties["name"])
	require.NoError(t, reopened.Restore(ctx, backupPath))
	node, err = reopened.GetNode(ctx, sourceNode.ID)
	require.NoError(t, err)
	require.Equal(t, "from backup", node.Properties["name"])
}

// Pause the storage owner while the native-restore write hold is taken.
// HTTP and Bolt must reach the live store while it validates the input.
type validatingRestoreEngine struct {
	storage.Engine
	started, release chan struct{}
}

func (e *validatingRestoreEngine) Restore(string) error {
	close(e.started)
	<-e.release
	return errors.New("incomplete backup")
}

func TestNativeRestoreDoesNotBlockQuerySetup(t *testing.T) {
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	engine := &validatingRestoreEngine{Engine: base, started: make(chan struct{}), release: make(chan struct{})}
	db := &DB{config: plaintextTestConfig(), storage: engine}
	path := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, os.WriteFile(path, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0}, 0600))
	done := make(chan error, 1)
	go func() { done <- db.Restore(t.Context(), path) }()
	select {
	case <-engine.started:
	case err := <-done:
		t.Fatalf("restore ended before validation: %v", err)
	}
	setup := make(chan bool, 1)
	go func() {
		setup <- db.GetStorage() == engine && db.GetCypherExecutor() == nil && db.GetEmbedQueue() == nil && db.IsAsyncWritesEnabled() == db.config.Database.AsyncWritesEnabled
	}()
	var admitted bool
	select {
	case admitted = <-setup:
	case <-time.After(2 * time.Second):
	}
	close(engine.release)
	require.ErrorContains(t, <-done, "incomplete backup")
	require.True(t, admitted, "query setup blocked behind native validation")
}

func TestNativeRestoreRejectsCachedQueryDuringReplacement(t *testing.T) {
	config := plaintextTestConfig()
	config.Database.AsyncWritesEnabled = false
	ctx := t.Context()
	db, err := Open(t.TempDir(), config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	path := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, db.Backup(ctx, path))
	_, err = db.CreateNode(ctx, []string{"Item"}, map[string]any{"name": "before"})
	require.NoError(t, err)
	exec := db.GetCypherExecutor()
	const query = "MATCH (n:Item) RETURN count(n) AS c"
	for range 2 {
		result, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err)
		require.EqualValues(t, 1, result.Rows[0][0])
	}
	// An active reader keeps replacement in the drain phase.
	engine := storage.UnwrapEngine(db.GetBaseStorageForManager()).(*storage.BadgerEngine)
	tx, err := engine.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.GetNode(ctx, "test:missing")
	require.ErrorIs(t, err, storage.ErrNotFound)
	done := make(chan error, 1)
	go func() { done <- db.Restore(ctx, path) }()
	require.Eventually(t, func() bool {
		_, err := engine.GetNode(ctx, "test:missing")
		return errors.Is(err, storage.ErrStorageRestoring)
	}, 5*time.Second, time.Millisecond)
	_, queryErr := exec.Execute(ctx, query, nil)
	_, embeddedErr := db.ExecuteCypher(ctx, query, nil)
	_, cypherErr := db.Cypher(ctx, query, nil)
	require.NoError(t, tx.Rollback())
	require.NoError(t, <-done)
	require.ErrorIs(t, queryErr, storage.ErrStorageRestoring)
	require.ErrorIs(t, embeddedErr, storage.ErrStorageRestoring)
	require.ErrorIs(t, cypherErr, storage.ErrStorageRestoring)
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.EqualValues(t, 0, result.Rows[0][0])
}
