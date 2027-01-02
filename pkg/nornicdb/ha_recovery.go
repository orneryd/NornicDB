package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// activateHAStage reconstructs the received graph in private storage before
// passing it through the database's ordinary native replacement owner. The
// restored graph and schema are synced before the replicator can publish its
// new role.
func (db *DB) activateHAStage(ctx context.Context, stage *storage.ReplicationStaging, checkpointOnly bool) (_ uint64, outcome error) {
	db.mu.RLock()
	target, _ := storage.UnwrapEngine(db.baseStorage).(*storage.BadgerEngine)
	embedQueue := db.embedQueue
	cfg := db.config
	db.mu.RUnlock()
	if target == nil || cfg == nil || cfg.Database.DataDir == "" {
		return 0, fmt.Errorf("native HA activation requires persistent database storage")
	}
	dir, err := os.MkdirTemp(cfg.Database.DataDir, ".ha-materialize-")
	if err != nil {
		return 0, err
	}
	defer func() { outcome = errors.Join(outcome, os.RemoveAll(dir)) }()
	opts, _ := resolveDurabilityOptions(dir, cfg)
	if len(db.isolatedStoreEncryptionKey) != 0 {
		opts.EncryptionKey = db.isolatedStoreEncryptionKey
		opts.EncryptionSuite = cfg.Database.EncryptionSuite
	}
	scratch, err := storage.NewBadgerEngineWithOptions(opts)
	if err != nil {
		return 0, err
	}
	defer func() { outcome = errors.Join(outcome, scratch.Close()) }()
	recoverStage := stage.Recover
	if checkpointOnly {
		recoverStage = stage.RecoverCheckpoint
	}
	cut, err := recoverStage(ctx, scratch)
	if err != nil {
		return 0, err
	}
	if embedQueue != nil {
		release := embedQueue.holdForRestore(restoreEmbeddingDrainTimeout)
		defer release()
	}
	err = db.restoreNativeStore(embedQueue, func() error {
		input, output := io.Pipe()
		done := make(chan error, 1)
		go func() {
			err := scratch.BackupTo(ctx, output)
			_ = output.CloseWithError(err)
			done <- err
		}()
		restoreErr := target.RestoreFrom(ctx, input)
		_ = input.CloseWithError(restoreErr)
		return errors.Join(restoreErr, <-done)
	})
	if err != nil {
		return 0, err
	}
	return cut, nil
}
