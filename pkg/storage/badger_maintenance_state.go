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

// shutdownMark is what the mark of the last stop vouches for. Without a mark, nothing.
type shutdownMark struct {
	clean         bool
	nodeIndexes   bool
	liveEdgeHeads bool
}

// readShutdownMark reads the mark and leaves it where it is. present is also true for one
// of an unknown kind.
func readShutdownMark(txn *badger.Txn) (mark shutdownMark, present bool, err error) {
	item, err := txn.Get(cleanShutdownMarkerKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return mark, false, nil
	}
	if err != nil {
		return mark, false, err
	}
	err = item.Value(func(value []byte) error {
		if len(value) != 1 || value[0] < cleanWithCounts || value[0] > cleanWithNodeIndexesAndLiveEdgeHeads {
			return nil
		}
		mark.clean = true
		mark.nodeIndexes = value[0] == cleanWithNodeIndexes || value[0] == cleanWithNodeIndexesAndLiveEdgeHeads
		mark.liveEdgeHeads = value[0] == cleanWithLiveEdgeHeads || value[0] == cleanWithNodeIndexesAndLiveEdgeHeads
		return nil
	})
	return mark, true, err
}

// startupChecks says what the reading of the store at its opening has to compare, before
// the mark of the last stop is taken away. A migration may have written nodes,
// relationships and derived keys after that stop: the mark says nothing about them.
//
// The version heads are compared at every opening, for no mark can vouch for them: releases
// up to v1.5.6 set heads back at every start after a kill and at every restore, and stopped
// in order after that.
func (b *BadgerEngine) startupChecks(verifyNodeIndexes bool) (storeChecks, error) {
	var mark shutdownMark
	if err := b.db.View(func(txn *badger.Txn) error {
		var err error
		mark, _, err = readShutdownMark(txn)
		return err
	}); err != nil {
		return storeChecks{}, err
	}
	clean := mark.clean && !b.migrationDidRun
	labelsReady, err := b.labelCountReady()
	if err != nil {
		return storeChecks{}, err
	}
	typesReady, err := b.edgeTypeCountReady()
	if err != nil {
		return storeChecks{}, err
	}
	labelIndex := verifyNodeIndexes && (!clean || !mark.nodeIndexes)
	return storeChecks{
		labels:     !clean || !labelsReady || labelIndex,
		labelIndex: labelIndex,
		types:      !clean || !typesReady,
		heads:      true,
	}, nil
}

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
	if b.startupCleanShutdownChecked {
		// The repair of the heads belongs to this start and takes what its opening found.
		b.headsToRepair.Store(b.headsAtOpening.Swap(nil))
	} else {
		clean = observed
	}
	b.startupCleanShutdown = false
	b.startupCleanShutdownChecked = true
	if clean {
		// The opening has compared the MVCC heads. Only its findings are looked
		// at again; without any, this reads nothing.
		if b.headsToRepair.Load() != nil || !b.startupLiveEdgeHeadsVerified.Load() {
			if err := b.RebuildMVCCHeads(ctx); err != nil {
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
	var mark shutdownMark
	markerPresent := false
	err := b.db.updateMetadataContext(ctx, func(txn *badger.Txn) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		if mark, markerPresent, err = readShutdownMark(txn); err != nil || !markerPresent {
			return err
		}
		b.startupNodeIndexesVerified = mark.nodeIndexes
		b.startupLiveEdgeHeadsVerified.Store(mark.liveEdgeHeads)
		return txn.Delete(cleanShutdownMarkerKey)
	})
	if err != nil {
		return false, err
	}
	if markerPresent {
		if err := b.db.Sync(); err != nil {
			return false, err
		}
	}
	return mark.clean, nil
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
	b.headsAtOpening.Store(nil)
	b.headsToRepair.Store(nil)
	return nil
}
