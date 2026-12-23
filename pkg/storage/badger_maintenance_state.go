package storage

import (
	"context"
	"errors"

	"github.com/dgraph-io/badger/v4"
)

const (
	// Older clean stops attest to counts only. Verify their indexes once.
	cleanWithCounts                      byte = 1
	cleanWithNodeIndexes                 byte = 2
	cleanWithLiveEdgeHeads               byte = 3
	cleanWithNodeIndexesAndLiveEdgeHeads byte = 4
)

var cleanShutdownMarkerKey = []byte{prefixMVCCMeta, prefixMVCCMetaCleanShutdown}

// ConsumeCleanShutdownMarker atomically reads and removes the durable clean
// shutdown marker. Removing it before serving traffic makes an ungraceful exit
// conservative: the next startup cannot mistake the crashed run for a clean one.
func (b *BadgerEngine) ConsumeCleanShutdownMarker(ctx context.Context) (bool, error) {
	b.cleanShutdownMu.Lock()
	defer b.cleanShutdownMu.Unlock()
	clean := b.startupCleanShutdown
	observed, err := b.takeCleanShutdownMarker(ctx)
	if err != nil {
		return false, err
	}
	if !b.startupCleanShutdownChecked {
		clean = observed
	}
	b.startupCleanShutdown = false
	b.startupCleanShutdownChecked = true
	if clean {
		// Releases before v1.5.6 certified a clean stop without checking
		// whether a live relationship body had a tombstoned MVCC head. That
		// state makes reads and writes disagree until an unclean restart. Run
		// the same repair as unclean startup once, then certify it in the next
		// marker instead of scanning every clean restart.
		if !b.startupLiveEdgeHeadsVerified.Load() {
			if err := b.repairLiveEdgeHeads(ctx); err != nil {
				return false, err
			}
		}
		// The marker also certifies the temporal index format.
		current, err := b.temporalIndexFormatIsCurrent()
		if err != nil {
			return false, err
		}
		if current {
			b.temporalIndexReady.Store(true)
		} else if err := b.RebuildTemporalIndexes(ctx); err != nil {
			return false, err
		}
	}
	return clean, nil
}

func (b *BadgerEngine) takeCleanShutdownMarker(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !b.work.Enter() {
		return false, ErrStorageClosed
	}
	defer b.work.Leave()
	clean := false
	markerPresent := false
	err := b.db.updateMetadataContext(ctx, func(txn *badger.Txn) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		item, err := txn.Get(cleanShutdownMarkerKey)
		switch {
		case err == nil:
			markerPresent = true
			b.startupNodeIndexesVerified = false
			b.startupLiveEdgeHeadsVerified.Store(false)
			if err := item.Value(func(v []byte) error {
				if len(v) != 1 {
					return nil
				}
				switch v[0] {
				case cleanWithCounts:
					clean = true
				case cleanWithNodeIndexes:
					clean = true
					b.startupNodeIndexesVerified = true
				case cleanWithLiveEdgeHeads:
					clean = true
					b.startupLiveEdgeHeadsVerified.Store(true)
				case cleanWithNodeIndexesAndLiveEdgeHeads:
					clean = true
					b.startupNodeIndexesVerified = true
					b.startupLiveEdgeHeadsVerified.Store(true)
				}
				return nil
			}); err != nil {
				return err
			}
			return txn.Delete(cleanShutdownMarkerKey)
		case errors.Is(err, badger.ErrKeyNotFound):
			return nil
		default:
			return err
		}
	})
	if err != nil {
		return false, err
	}
	if markerPresent {
		if err := b.db.Sync(); err != nil {
			return false, err
		}
	}
	return clean, nil
}

// MarkCleanShutdown durably records that all writers were stopped and flushed.
// It must be called only at the end of an orderly owner shutdown.
func (b *BadgerEngine) MarkCleanShutdown(ctx context.Context) error {
	b.cleanShutdownMu.Lock()
	defer b.cleanShutdownMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !b.work.Enter() {
		return ErrStorageClosed
	}
	defer b.work.Leave()
	if err := b.db.updateMetadataContext(ctx, func(txn *badger.Txn) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		mark := cleanWithCounts
		if b.startupNodeIndexesVerified {
			mark = cleanWithNodeIndexes
		}
		if b.startupLiveEdgeHeadsVerified.Load() {
			if b.startupNodeIndexesVerified {
				mark = cleanWithNodeIndexesAndLiveEdgeHeads
			} else {
				mark = cleanWithLiveEdgeHeads
			}
		}
		return txn.Set(cleanShutdownMarkerKey, []byte{mark})
	}); err != nil {
		return err
	}
	if err := b.db.Sync(); err != nil {
		return err
	}
	b.startupCleanShutdownChecked = false
	return nil
}
