package storage

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// backupMomentStore is a store whose backup can be fixed first and written
// later. The method returns nil if the store cannot.
type backupMomentStore interface{ backupMomentEngine() *BadgerEngine }

func (b *BadgerEngine) backupMomentEngine() *BadgerEngine { return b }

func (w *WALEngine) backupMomentEngine() *BadgerEngine {
	if store, ok := w.engine.(backupMomentStore); ok {
		return store.backupMomentEngine()
	}
	return nil
}

// backupView is one store as it was at the moment of its backup. Until it is
// released, the store keeps the versions the view reads.
type backupView struct {
	engine  *BadgerEngine
	db      *managedBadgerDB
	readTs  uint64
	release func()
}

type backupViews []*backupView

func (views backupViews) release() {
	for _, view := range views {
		view.release()
	}
}

// backupMomentMu admits one moment at a time. The moment is the only place that
// holds the oracles of several stores, so two backups with common stores cannot
// wait for each other. Nobody else can close a circle with it either: whoever
// holds an oracle calls nothing that waits for another store, only its own
// store's notification queue (reserveCommitNotification) and Badger. The lock
// order is backupMomentMu, then the oracles in any order, then nothing.
var backupMomentMu sync.Mutex

// takeBackupMoment fixes what a backup of these stores holds: the state of all
// of them at one moment. A client that writes to one store and, once that is
// acknowledged, to another never finds the second write in the backup without
// the first.
//
// A commit becomes visible under its store's oracle and is acknowledged after
// that. So the moment holds the oracles of all stores together, just long enough
// to register one read in each: microseconds, for which a commit that is about to
// become visible and a new read wait. The moment itself waits for no commit: one
// that is under way becomes visible afterwards and is not in the backup.
//
// Write-behind acknowledges a commit before Badger has it. The buffers are
// therefore applied first, and there is no moment while one of them holds a commit
// (register). Busy writers could fill them again before every attempt; bypass sends
// new commits to Badger directly until the moment is taken, so that it comes.
//
// The caller releases the views, which are in the order of the engines.
func takeBackupMoment(ctx context.Context, engines ...*BadgerEngine) (backupViews, error) {
	flush := func() error {
		for _, b := range engines {
			if err := b.FlushWriteBehind(ctx); err != nil {
				return localizedError(localization.StorageClientBackupFailed(err), err)
			}
		}
		return nil
	}
	if err := flush(); err != nil {
		return nil, err
	}
	views := make(backupViews, len(engines))
	var oracles []*commitOracle
	for i, b := range engines {
		db, err := b.beginHelperTxn()
		if err != nil {
			return nil, localizedError(localization.StorageClientStorageClosed(), err)
		}
		defer b.work.Leave()
		if w := b.writeBehind; w != nil {
			w.bypass.Add(1)
			defer w.bypass.Add(-1)
		}
		views[i] = &backupView{engine: b, db: db}
		if !slices.Contains(oracles, db.oracle) {
			oracles = append(oracles, db.oracle)
		}
	}
	for {
		// Commits that chose the buffer before the bypass can still enter it.
		if err := flush(); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if taken, err := views.register(oracles); taken || err != nil {
			return views, err
		}
	}
}

// register reads every store's published state while no store can publish. It
// reports false, and registers nothing, if a buffer holds an acknowledged commit.
func (views backupViews) register(oracles []*commitOracle) (bool, error) {
	backupMomentMu.Lock()
	defer backupMomentMu.Unlock()
	for _, o := range oracles {
		o.mu.Lock()
		defer o.mu.Unlock()
		if err := o.readAdmissionLocked(); err != nil {
			return false, err
		}
	}
	for _, view := range views {
		if w := view.engine.writeBehind; w != nil && w.readEpoch.Load()&1 != 0 {
			return false, nil
		}
	}
	for _, view := range views {
		view.readTs = view.db.oracle.registerReadLocked()
		view.release = sync.OnceFunc(func() { view.db.oracle.endRead(view.readTs) })
	}
	return true, nil
}

// writeTo streams the view. It is admitted as engine work, so Close keeps the
// handle alive until the output finishes.
func (view *backupView) writeTo(ctx context.Context, dst io.Writer) error {
	if _, err := view.engine.beginHelperTxn(); err != nil {
		return localizedError(localization.StorageClientStorageClosed(), err)
	}
	defer view.engine.work.Leave()
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeBadgerBackup(ctx, view, dst)
}

// takeDatabaseBackupMoment is takeBackupMoment for the members of an archive.
func takeDatabaseBackupMoment(ctx context.Context, stores []Engine) (backupViews, error) {
	engines := make([]*BadgerEngine, len(stores))
	for i, store := range stores {
		if member, ok := store.(backupMomentStore); ok {
			engines[i] = member.backupMomentEngine()
		}
		if engines[i] == nil {
			return nil, fmt.Errorf("a store of type %T has no native backup: %w", store, ErrNotImplemented)
		}
	}
	return takeBackupMoment(ctx, engines...)
}
