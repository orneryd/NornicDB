package storage

import (
	"context"
	"slices"
	"sync"

	"github.com/orneryd/hbdb"
)

// A filter may reject a row before hydration. Keep only one bounded window
// while allowing readers at the same cut to decode disjoint subranges.
// The caller joins every reader before visiting a row: a transaction visitor
// can release its lock, run another statement and even close the snapshot.
type filteredScanRow struct {
	node *Node
	err  error
}

func (b *BadgerEngine) streamFilteredCandidates(ctx context.Context, db *managedBadgerDB, txn *badger.Txn, opts StreamNodesOptions, next func() (NodeID, bool), buffered map[int]bufferedEntityState, visit func(*Node) error) error {
	const window = nodeSelectionBatchNodes
	ids := make([]NodeID, 0, window)
	rows := make([]filteredScanRow, window)
	records := make([]selectedNodeRecord, 0, window)
	now := DecayScoringTime()
	offset := 0
	for {
		ids, records = ids[:0], records[:0]
		clear(rows)
		for len(ids) < window {
			if err := ctx.Err(); err != nil {
				return err
			}
			id, ok := next()
			if !ok {
				break
			}
			pos := len(ids)
			ids = append(ids, id)
			if !nodeIDInScope(id, opts.Prefix) {
				continue
			}
			if state, found := buffered[offset+pos]; found {
				if !state.deleted && state.node != nil && opts.keepsResidentNode(state.node) {
					rows[pos].node = opts.copyResidentNode(state.node)
				}
				continue
			}
			records = append(records, selectedNodeRecord{position: pos})
		}
		if len(ids) == 0 {
			return ctx.Err()
		}
		r := newNodeSelectionRead(b, NodeSelection{IDs: ids}, nil)
		r.lookups.Store(!slices.IsSorted(ids) || len(ids) < 32)
		helpers := 0
		if db != nil && len(records) == window && opts.ParallelPropertyFilter {
			helpers = nodeSelectionHelpers.takeAvailable(min(nodeSelectionWorkers-1, window/64-1))
		}
		if err := r.filterWindow(ctx, db, txn, opts, now, records, rows, helpers); err != nil {
			return err
		}
		for _, row := range rows[:len(ids)] {
			if err := ctx.Err(); err != nil {
				return err
			}
			if row.err != nil {
				return row.err
			}
			if row.node != nil {
				if err := visit(row.node); err != nil {
					return err
				}
			}
		}
		offset += len(ids)
		if len(ids) < window {
			return ctx.Err()
		}
	}
}

// Input positions survive stale postings and skipped bodies. Each worker
// reports its error at the first unread position, so an earlier visitor stop
// takes precedence over a later read failure.
func (r *nodeSelectionRead) filterWindow(ctx context.Context, db *managedBadgerDB, txn *badger.Txn, opts StreamNodesOptions, now int64, records []selectedNodeRecord, rows []filteredScanRow, helpers int) error {
	if len(records) == 0 {
		return nil
	}
	ts := txn.ReadTs()
	read := func(tx *badger.Txn, part []selectedNodeRecord) error {
		decoder := newProjectedNodeDecoder(r.engine, tx, opts)
		w := r.worker(tx, opts.Prefix, nil)
		w.filterItem = func(pos int, item *badger.Item) error {
			node, err := r.engine.readStreamNodeItem(ctx, tx, item, opts, nodeBodyCacheNoAdmit, decoder, now, false)
			if err != nil {
				return storedNodeScanError(ctx, r.ids[pos], err)
			}
			rows[pos].node = node
			return nil
		}
		rest, err := w.read(ctx, part)
		if err != nil && len(rest) > 0 {
			rows[rest[0].position].err = err
			return nil
		}
		return err
	}
	if helpers == 0 {
		return read(txn, records)
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	panics := make([]any, helpers)
	for i := range helpers {
		first, last := len(records)*(i+1)/(helpers+1), len(records)*(i+2)/(helpers+1)
		wg.Go(func() {
			defer nodeSelectionHelpers.give()
			defer func() { panics[i] = recover() }()
			failure := recoverBadgerClosedPanic(func() error {
				view := db.newTxnAt(ts, false)
				defer view.Discard()
				return read(view, records[first:last])
			})
			if failure != nil {
				rows[records[first].position].err = failure
			}
		})
	}
	err := read(txn, records[:len(records)/(helpers+1)])
	wg.Wait()
	for _, v := range panics {
		if v != nil {
			panic(v)
		}
	}
	return err
}

func (b *BadgerEngine) streamFilteredLabel(ctx context.Context, txn *badger.Txn, opts StreamNodesOptions, it labelIndexReader, visit func(*Node) error) error {
	err := b.streamFilteredCandidates(ctx, opts.filterDB, txn, opts, func() (NodeID, bool) {
		if !it.Next() {
			return "", false
		}
		return it.NodeID(), true
	}, nil, visit)
	if err != nil {
		return err
	}
	return it.Err()
}

func idCandidates(ids []NodeID) func() (NodeID, bool) {
	return func() (NodeID, bool) {
		if len(ids) == 0 {
			return "", false
		}
		id := ids[0]
		ids = ids[1:]
		return id, true
	}
}
