package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/dgraph-io/badger/v4"
)

// storedRecordScan describes one index rebuild's scan of stored records.
type storedRecordScan struct {
	prefix    byte // node or edge bodies
	keyPrefix []byte
	batchSize int          // writes per read-write transaction
	logEvery  int          // processed records between progress logs
	log       *slog.Logger // progress log (nil: none)
	message   string       // progress log message
	unit      string       // progress log attribute (nodes, edges)
}

// chunkBudget bounds one transaction of a maintenance pass that runs beside writes: size
// is the budget of this attempt, limit the one a new chunk starts with.
type chunkBudget struct{ limit, size int }

func newChunkBudget(limit int) chunkBudget { return chunkBudget{limit: limit, size: limit} }

// retry reports whether a chunk that failed with err, and so wrote nothing, is read
// again with half the budget. After a conflict that holds for this chunk only, so it
// finishes ahead of further writes. A chunk that outgrew Badger's transaction limit
// lowers the budget of the later ones too; one record that does not fit can't be split.
func (c *chunkBudget) retry(err error) bool {
	conflict := errors.Is(err, badger.ErrConflict)
	if !conflict && (!errors.Is(err, badger.ErrTxnTooBig) || c.size <= 1) {
		return false
	}
	c.size = max(1, c.size/2)
	if !conflict {
		c.limit = c.size
	}
	return true
}

func (c *chunkBudget) next() { c.size = c.limit }

// forEachStoredRecordInChunks visits every key under scan.prefix for an index
// rebuild. It runs read-write transactions that commit once visit has made
// about scan.batchSize writes, and resumes from the next key, so a rebuild's
// dictionary allocations and index writes commit together in bounded
// batches. visit returns how many writes it made and whether the record
// counts as processed; the scan returns the processed count and logs it
// every scan.logEvery records.
//
// The rebuild runs while the engine serves writes, and every write keeps its
// own index entries. A chunk's transaction tracks the records it reads: one
// that a write committed over in the meantime fails with a conflict, writes
// nothing, and is read again, halved so it finishes ahead of further writes.
//
// A chunk can also outgrow Badger's per-request transaction limit, which is
// only reported as the transaction is built: such a chunk wrote nothing
// either, so it is read again from the same cursor with half the write
// budget, and that smaller bound holds for the later chunks too. A single
// record that does not fit on its own cannot be split, so its error is
// returned unchanged.
func (b *BadgerEngine) forEachStoredRecordInChunks(ctx context.Context, scan storedRecordScan, visit func(txn *badger.Txn, key, value []byte) (writes int, processed bool, err error)) (int, error) {
	prefix := scan.keyPrefix
	if len(prefix) == 0 {
		prefix = []byte{scan.prefix}
	}
	processed := 0
	budget := newChunkBudget(scan.batchSize)
	var cursor []byte
	for {
		if err := ctx.Err(); err != nil {
			return processed, err
		}
		counted := 0
		var next []byte
		// These visitors rewrite secondary indexes and policy metadata. The
		// stored bodies they read are inputs, not affected body/cache facts.
		err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
			defer it.Close()
			start := cursor
			if len(start) == 0 {
				start = prefix
			}
			writes := 0
			for it.Seek(start); it.ValidForPrefix(prefix) && writes < budget.size; it.Next() {
				item := it.Item()
				key := item.KeyCopy(nil)
				if err := item.Value(func(value []byte) error {
					n, ok, err := visit(txn, key, value)
					writes += n
					if ok {
						counted++
					}
					return err
				}); err != nil {
					return err
				}
			}
			if it.ValidForPrefix(prefix) {
				next = it.Item().KeyCopy(nil)
			}
			maintenancePause(pauseIndexBackfillChunk)
			return nil
		})
		if err != nil {
			if budget.retry(err) {
				continue
			}
			return processed, err
		}
		budget.next()
		if scan.log != nil && scan.logEvery > 0 && (processed+counted)/scan.logEvery > processed/scan.logEvery {
			scan.log.Info(scan.message, scan.unit, processed+counted)
		}
		processed += counted
		if next == nil {
			return processed, nil
		}
		cursor = next
	}
}

// edgeTypeIndexRebuildBatchSize bounds the writes of one rebuild transaction.
const edgeTypeIndexRebuildBatchSize = 5000

// rebuildEdgeTypeIndex drops the relationship-type index (prefix 0x06) and
// writes it again from the stored edges. The V2-to-V3 upgrade uses it: older
// stores keyed the index by the lower-cased type (#862).
func (b *BadgerEngine) rebuildEdgeTypeIndex(ctx context.Context) (int, error) {
	if err := b.db.DropPrefix(ctx, prefixDropOptions{engine: b}, []byte{prefixEdgeTypeIndex}); err != nil {
		return 0, fmt.Errorf("clear edge-type index before rebuild: %w", err)
	}
	scan := storedRecordScan{prefix: prefixEdge, batchSize: edgeTypeIndexRebuildBatchSize}
	return b.forEachStoredRecordInChunks(ctx, scan, func(txn *badger.Txn, key, value []byte) (int, bool, error) {
		if len(key) <= 1 {
			return 0, false, nil
		}
		edgeID := EdgeID(key[1:])
		edge, err := b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), value, edgeID)
		if err != nil {
			return 0, false, fmt.Errorf("decode edge for edge-type index: %w", err)
		}
		if edge.Type == "" {
			return 0, true, nil
		}
		typeKey, err := b.edgeTypeIndexKeyString(txn, edge.Type, edgeID)
		if err == nil {
			err = txn.Set(typeKey, []byte{})
		}
		if err != nil {
			return 0, false, fmt.Errorf("write edge-type index for %q: %w", edgeID, err)
		}
		return 1, true, nil
	})
}
