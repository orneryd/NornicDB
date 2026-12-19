package storage

import (
	"context"

	"github.com/dgraph-io/badger/v4"
)

// A snapshot and journal restore the graph without its original MVCC
// history. Use the existing retention marker so a cutoff older than the
// reconstruction reports ErrHistoryNotRetained instead of an absent entity.
// Only recovery calls this, with a quiescent destination.
func (b *BadgerEngine) recordRebuiltEntityHistoryFloors(ctx context.Context) error {
	for _, kind := range []struct{ head, body byte }{
		{prefixMVCCNodeHead, prefixMVCCNode}, {prefixMVCCEdgeHead, prefixMVCCEdge},
	} {
		scan := storedRecordScan{prefix: kind.head, batchSize: b.mvccPruneChunk()}
		_, err := b.forEachStoredRecordInChunks(ctx, scan, func(txn *badger.Txn, key, value []byte) (int, bool, error) {
			if len(key) != 9 {
				return 0, false, ErrInvalidData
			}
			head, err := decodeMVCCHead(value)
			if err != nil || head.Tombstoned {
				return 0, false, err
			}
			// The scan supplies an owned copy of the head key. The history
			// key is the same numeric ID under the entity prefix.
			key[0] = kind.body
			err = txn.Set(mvccPruneFloorKey(key), encodeMVCCSortVersion(head.FloorVersion))
			return 1, true, err
		})
		if err != nil {
			return err
		}
	}
	return b.loadMVCCFloorKeys(b.db)
}
