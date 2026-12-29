package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	math "github.com/orneryd/nornicdb/pkg/math/libm"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// managedBadgerDB is the engine's Badger handle. Badger runs in managed mode
// (badger.OpenManaged): NornicDB assigns every commit timestamp and decides
// which timestamps readers may see, so one transaction can be written as
// several Badger batches and still become visible all at once (#703).
//
// Visibility contract:
//   - Every read (View, transaction snapshots, Backup) reads at the published
//     timestamp: the highest timestamp at or below which every assigned commit
//     has finished. Reads never wait for a commit.
//   - An ordinary commit takes the next timestamp, writes its single Badger
//     batch, and returns once the published timestamp covers it, so the
//     committer always reads its own write. This is the behaviour Badger's own
//     oracle had before managed mode.
//   - A commit larger than one Badger batch (Badger's ErrTxnTooBig limit, 15% of
//     the memtable) holds commitGate exclusively, writes a durable intent
//     record, then writes its batches under consecutive timestamps while the
//     intent's timestamp stays unfinished. The published timestamp therefore
//     stays below all of them until the last batch, which also deletes the
//     intent, is written: readers see none of the commit and then all of it.
//     A failed large commit is undone by rollbackSince; a crash in the middle
//     leaves the intent behind and the next open rolls the commit back.
//
// Managed mode also makes NornicDB responsible for telling Badger which old
// versions compaction may drop and when committed-transaction conflict state
// may be forgotten (SetDiscardTs). The oracle tracks every open read
// timestamp, and advanceDiscardTs never moves past the oldest one.
//
// The methods below shadow the *badger.DB methods that panic or read
// unpublished data in managed mode (View, Update, NewTransaction,
// NewWriteBatch, NewStream, Backup, Load, GetSequence), and DropPrefix, which
// fails concurrent writes. RunValueLogGC participates in the commit gate.
// Everything else (Size, Flatten, Sync, Close, ...) is Badger's.
type managedBadgerDB struct {
	*badger.DB
	// Badger rewrites Opts().ValueThreshold after opening in memory, but
	// transaction admission still enforces the original threshold.
	valueThreshold int64
	cacheOwner     *BadgerEngine
	oracle         *commitOracle
	// commitGate orders ordinary commits against large commits. An ordinary
	// commit holds it shared only while it assigns its timestamp and writes;
	// a large commit holds it exclusively from its first batch until it has
	// published or rolled back, so no other commit lands between its batches.
	commitGate trackedRWMutex
	// publishDiscard is the discard-publish seam: nil means m.DB.SetDiscardTs.
	// Tests replace it to assert that published discard timestamps are
	// strictly increasing; the production value is always SetDiscardTs.
	publishDiscard func(ts uint64)
}

// largeCommitIntentKey marks a large commit in progress. It is written, at
// the timestamp the large commit reserved first, before any of its batches,
// and deleted by its last batch. Finding it at open means a crash interrupted
// a large commit: every version newer than the intent's own is rolled back.
var largeCommitIntentKey = []byte{prefixMVCCMeta, prefixMVCCMetaLargeCommitIntent}

// openManagedBadger opens Badger in managed mode, initialises the commit
// oracle from the highest version on disk (so stores written by earlier
// releases, which let Badger assign timestamps, continue seamlessly), and
// rolls back a large commit that a crash interrupted.
func openManagedBadger(opts badger.Options) (*managedBadgerDB, error) {
	opts, err := withProcessBadgerReadCache(opts)
	if err != nil {
		return nil, err
	}
	db, err := badger.OpenManaged(opts)
	if err != nil {
		return nil, err
	}
	m := &managedBadgerDB{DB: db, valueThreshold: opts.ValueThreshold, oracle: newCommitOracle(db.MaxVersion())}
	if err := m.recoverInterruptedLargeCommit(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("rolling back interrupted large commit: %w", err)
	}
	return m, nil
}

// recoverInterruptedLargeCommit rolls back a large commit whose intent record
// survived a crash. It runs at open, before any reader or writer exists.
func (m *managedBadgerDB) recoverInterruptedLargeCommit() error {
	txn := m.DB.NewTransactionAt(math.MaxUint64, false)
	defer txn.Discard()
	item, err := txn.Get(largeCommitIntentKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return m.rollbackSince(item.Version())
}

// View runs fn in a read-only transaction at the published timestamp.
func (m *managedBadgerDB) View(fn func(txn *badger.Txn) error) error {
	if m.DB.IsClosed() {
		return badger.ErrDBClosed
	}
	readTs, err := m.oracle.beginRead()
	if err != nil {
		return err
	}
	defer m.oracle.endRead(readTs)
	txn := m.DB.NewTransactionAt(readTs, false)
	defer txn.Discard()
	return fn(txn)
}

// viewHeld is View for the loaders that rebuild the engine's in-memory state
// from Badger: at open, before anything else reads, and in Restore, while
// holdReads turns every other read away. It reads past the hold.
func (m *managedBadgerDB) viewHeld(fn func(txn *badger.Txn) error) error {
	if m.DB.IsClosed() {
		return badger.ErrDBClosed
	}
	readTs := m.oracle.beginReadHeld()
	defer m.oracle.endRead(readTs)
	txn := m.DB.NewTransactionAt(readTs, false)
	defer txn.Discard()
	return fn(txn)
}

// updateHeld is update for the loaders that rebuild stored state in Restore,
// while holdReads turns every other read away: it reads past the hold. It
// commits through the same writer as update with the owning context its
// caller selected, so a fold that runs under it stops at admission on that
// context instead of committing under an unowned root.
func (m *managedBadgerDB) updateHeld(ctx context.Context, fn func(txn *badger.Txn) error) error {
	if m.DB.IsClosed() {
		return badger.ErrDBClosed
	}
	readTs := m.oracle.beginReadHeld()
	defer m.oracle.endRead(readTs)
	txn := m.DB.NewTransactionAt(readTs, true)
	defer txn.Discard()
	if err := fn(txn); err != nil {
		return err
	}
	return m.commit(ctx, txn, nil)
}

// heldViewer is viewHeld for the loaders that take a badgerViewer.
type heldViewer struct{ db *managedBadgerDB }

func (v heldViewer) View(fn func(txn *badger.Txn) error) error { return v.db.viewHeld(fn) }

// Update runs fn in a read-write transaction at the published timestamp and
// commits it as one ordinary commit. Badger's per-batch size limit applies.
func (m *managedBadgerDB) Update(fn func(txn *badger.Txn) error) error {
	return m.update(context.Background(), fn, nil)
}

// updateMetadata is the metadata-only adapter for badgerKV's callback shape.
// idDictionary.persistCounters selects this method value instead of db.Update
// so managed counter writes publish metadata scope rather than invalidating
// entity caches. Request-bearing callers use updateMetadataContext directly.
func (m *managedBadgerDB) updateMetadata(fn func(txn *badger.Txn) error) error {
	return m.updateMetadataContext(context.Background(), fn)
}

func (m *managedBadgerDB) updateMetadataContext(ctx context.Context, fn func(txn *badger.Txn) error) error {
	return m.update(ctx, fn, &commitPublication{metadata: true})
}

func (m *managedBadgerDB) update(ctx context.Context, fn func(txn *badger.Txn) error, publication *commitPublication) error {
	if m.DB.IsClosed() {
		return badger.ErrDBClosed
	}
	readTs, err := m.oracle.beginRead()
	if err != nil {
		return err
	}
	defer m.oracle.endRead(readTs)
	txn := m.DB.NewTransactionAt(readTs, true)
	defer txn.Discard()
	if err := fn(txn); err != nil {
		return err
	}
	return m.commit(ctx, txn, publication)
}

// beginTxn opens a transaction at the published timestamp and registers the
// timestamp as an open read, which keeps compaction from dropping the
// versions it reads. The caller must call endRead(readTs) once it has
// discarded or committed every transaction opened at readTs. While Restore
// holds reads (holdReads), it opens nothing and returns ErrStorageRestoring.
func (m *managedBadgerDB) beginTxn(update bool) (*badger.Txn, uint64, error) {
	readTs, err := m.oracle.beginRead()
	if err != nil {
		return nil, 0, err
	}
	return m.DB.NewTransactionAt(readTs, update), readTs, nil
}

// newTxnAt opens another transaction at a read timestamp the caller already
// holds open with beginTxn.
func (m *managedBadgerDB) newTxnAt(readTs uint64, update bool) *badger.Txn {
	return m.DB.NewTransactionAt(readTs, update)
}

// endRead releases a read timestamp returned by beginTxn.
func (m *managedBadgerDB) endRead(readTs uint64) {
	m.oracle.endRead(readTs)
}

// commit commits txn as one ordinary commit: it takes the next timestamp
// under the shared commit gate, writes, and waits until the published
// timestamp covers the write so the caller reads its own write afterwards.
func (m *managedBadgerDB) commit(ctx context.Context, txn *badger.Txn, publication *commitPublication) error {
	ts, err := m.commitShared(ctx, txn, publication, nil)
	if err != nil {
		return err
	}
	return m.oracle.waitPublished(context.Background(), ts)
}

// RunValueLogGC can submit native writes while relocating values. It shares
// the commit gate so it cannot rotate the memtable while a reservation is
// being written and synced under the exclusive gate.
func (m *managedBadgerDB) RunValueLogGC(ctx context.Context, discardRatio float64) error {
	if err := m.commitGate.RLockContext(ctx); err != nil {
		return err
	}
	defer m.commitGate.RUnlock()
	return m.DB.RunValueLogGC(discardRatio)
}

// commitShared writes txn as one ordinary commit and registers its publication.
// published, when set, is told as soon as the commit can no longer be taken back.
func (m *managedBadgerDB) commitShared(ctx context.Context, txn *badger.Txn, publish *commitPublication, published func()) (uint64, error) {
	syncMetadata := publish != nil && publish.syncMetadata
	if syncMetadata {
		// Keep this memtable active until its metadata WAL is synced.
		if err := m.commitGate.LockContext(ctx); err != nil {
			return 0, err
		}
		defer m.commitGate.Unlock()
	} else {
		if err := m.commitGate.RLockContext(ctx); err != nil {
			return 0, err
		}
		defer m.commitGate.RUnlock()
	}
	m.advanceDiscardTs()
	if publish != nil && publish.owner != nil {
		if err := publish.owner.prepareStoredEntityPublication(ctx); err != nil {
			return 0, err
		}
	}
	var ts uint64
	var err error
	if publish != nil && publish.owner != nil {
		ts, err = m.oracle.assign(publish.owner.reserveNotification)
	} else {
		ts, err = m.oracle.assign()
	}
	if err != nil {
		return 0, err
	}
	defer m.oracle.finish(ts)
	var scope cacheWriteScope
	if publish != nil && publish.owner != nil {
		scope = publish.owner.cacheScope()
	} else if publish != nil && publish.cacheScope != nil {
		scope = *publish.cacheScope
	} else if publish != nil && publish.metadata {
		scope.known = true
	}
	actionCtx := ctx
	if publish != nil && publish.metadata {
		actionCtx = WithPublicationDecision(ctx, nil)
	}
	var journal *commitWriter
	if publish != nil && !publish.metadata && publish.owner != nil && publish.owner.entityWAL != nil {
		journal = publish.owner
	}
	err = m.commitDurableWrite(txn, ts, scope, actionCtx, journal, published)
	m.reportNodeChanges(ts, scope)
	if err != nil {
		return ts, err
	}
	if syncMetadata {
		if err := m.syncMVCCReservation(); err != nil {
			return ts, err
		}
	}
	if publish != nil && publish.owner != nil {
		publish.owner.durableVersion = ts
	}
	m.oracle.stage.register(ts, publish)
	return ts, nil
}

// advanceDiscardTs lets compaction drop versions no open read can see any
// more, and lets Badger forget conflict state of commits every open
// transaction already observed. Called on every commit, as Badger's own
// oracle did.
//
// The accept (advanceDiscard) and the publish (SetDiscardTs) run under one
// critical section: two concurrent commits can otherwise accept 2333 and
// 2330 in that order and publish them in the reverse order (the second
// goroutine is preempted between accept and publish), which feeds Badger a
// decreasing discard timestamp and trips its
// cleanupCommittedTransactions assert (fatal). Badger's setDiscardTs only
// takes Badger's oracle lock, which never calls back into our mutex, so the
// two-level lock order is acyclic.
func (m *managedBadgerDB) advanceDiscardTs() {
	m.oracle.mu.Lock()
	if ts, ok := m.oracle.advanceDiscardLocked(); ok {
		if m.publishDiscard != nil {
			m.publishDiscard(ts)
		} else {
			m.DB.SetDiscardTs(ts)
		}
	}
	m.oracle.mu.Unlock()
}

// prefixDropOptions preserves the engine-aware rebuild boundary while raw
// managed-handle callers retain their existing panic/error policy.
type prefixDropMode uint8

const (
	// Ordinary deletion retains versions used by admitted queries and backups.
	retainPrefixSnapshots prefixDropMode = iota
	// Purge is reserved for bootstrap/restore with readers excluded, and for
	// the disposable compaction marker that no graph snapshot can observe.
	purgePrefixVersions
)

type prefixDropOptions struct {
	mode              prefixDropMode
	engine            *BadgerEngine
	metadata          bool   // caller proves the exact prefix cannot contain graph cache state
	deletedEdgePrefix string // empty when there is no scoped relationship invalidation
}

// DropPrefix removes the ranges at one managed publication cut. Ordinary
// engine deletion retains snapshot-visible versions through the atomic writer.
// Physical purges require the caller's explicit exclusion/metadata proof;
// bootstrap before engine attachment also has no admitted engine snapshots.
// The caller must not hold the commit gate.
func (m *managedBadgerDB) DropPrefix(ctx context.Context, options prefixDropOptions, prefixes ...[]byte) error {
	if options.engine != nil {
		if err := options.engine.ensureOpen(false); err != nil {
			return err
		}
	}
	if b := m.cacheOwner; b != nil && options.mode == retainPrefixSnapshots {
		// Physical Badger DropPrefix destroys versions even for registered
		// readers. Use the existing atomic, rollback-capable writer so a
		// pinned query or backup keeps its admitted snapshot through DROP.
		return b.commitEngineWrite(ctx, func(cw *commitWriter) error {
			lc, err := m.beginLargeCommitContext(ctx)
			if err != nil {
				return err
			}
			cw.large = lc
			cw.metadata = options.metadata
			lc.cacheScope = func() cacheWriteScope {
				scope := cw.cacheScope()
				scope.deletedEdgePrefix = options.deletedEdgePrefix
				return scope
			}
			lc.originalReadTs = lc.intentTs - 1
			// The exclusive commit gate defines the cut, independent of when
			// commitEngineWrite opened its first (blind deletion) batch.
			read := m.DB.NewTransactionAt(lc.originalReadTs, false)
			defer read.Discard()
			var cancel bulkReadCancellation
			for _, prefix := range prefixes {
				it := read.NewIterator(badgerPrefixIteratorOptions(prefix))
				err := func() error {
					defer it.Close()
					for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
						if err := cancel.check(ctx); err != nil {
							return err
						}
						key := it.Item().KeyCopy(nil)
						if err := cw.write(cw.ctx, func(txn *badger.Txn) error { return txn.Delete(key) }); err != nil {
							return err
						}
					}
					return nil
				}()
				if err != nil {
					return err
				}
			}
			return nil
		})
	}
	drop := func() error {
		if err := m.commitGate.LockContext(ctx); err != nil {
			return err
		}
		defer m.commitGate.Unlock()
		ts, err := m.oracle.assign()
		if err != nil {
			return err
		}
		defer m.oracle.finish(ts)
		scope := cacheWriteScope{known: options.metadata}
		err = m.durableAction(ts, scope, WithPublicationDecision(ctx, nil), nil, func() error { return m.DB.DropPrefix(prefixes...) })
		m.reportNodeChanges(ts, scope)
		return err
	}
	if options.engine != nil {
		return recoverBadgerClosedPanic(drop)
	}
	return drop()
}

// DropAll publishes its destructive boundary through the same oracle as
// ordinary writes. Restore may load older versions, but cannot revive a proof
// from the store it replaced.
func (m *managedBadgerDB) DropAll(ctx context.Context) error {
	if err := m.commitGate.LockContext(ctx); err != nil {
		return err
	}
	defer m.commitGate.Unlock()
	ts, err := m.oracle.assign()
	if err != nil {
		return err
	}
	defer m.oracle.finish(ts)
	err = m.durableAction(ts, cacheWriteScope{}, WithPublicationDecision(ctx, nil), nil, m.DB.DropAll)
	m.reportNodeChanges(ts, cacheWriteScope{})
	return err
}

// NewTransaction is not available on the managed handle: a transaction must
// register its read timestamp. Use beginTxn / endRead.
func (m *managedBadgerDB) NewTransaction(update bool) *badger.Txn {
	panic("storage: use managedBadgerDB.beginTxn; NewTransaction does not register its read timestamp")
}

// NewStream is not available on the managed handle; Backup is the only
// stream user and reads at the published timestamp.
func (m *managedBadgerDB) NewStream() *badger.Stream {
	panic("storage: NewStream is not available on the managed Badger handle")
}

// GetSequence is not supported by Badger in managed mode.
func (m *managedBadgerDB) GetSequence(key []byte, bandwidth uint64) (*badger.Sequence, error) {
	panic("storage: GetSequence is not available on the managed Badger handle")
}

// Backup streams every key visible at the published timestamp, with versions
// newer than since, to w.
func (m *managedBadgerDB) Backup(w io.Writer, since uint64) (uint64, error) {
	readTs, err := m.oracle.beginRead()
	if err != nil {
		return 0, err
	}
	defer m.oracle.endRead(readTs)
	return m.backupAt(readTs, w, since)
}

// backupAt is Backup at a read timestamp that the caller has registered.
func (m *managedBadgerDB) backupAt(readTs uint64, w io.Writer, since uint64) (uint64, error) {
	stream := m.DB.NewStreamAt(readTs)
	// Each Badger producer reserves a 32 MiB output buffer, even for an
	// empty range. Backup has one serial encoder and destination. Feed it
	// from one producer and send each nonempty buffer directly: combining
	// buffers also duplicates their contents during protobuf decode/encode.
	// MaxSize is a soft coalescing threshold, not a record size limit.
	stream.NumGo = 1
	stream.MaxSize = 0
	stream.LogPrefix = "DB.Backup"
	stream.SinceTs = since
	return stream.Backup(w, since)
}

// Load restores a backup written by Backup. Restored entries keep their
// original versions, so the oracle moves past the highest one and publishes
// it; the load holds the commit gate exclusively so no commit overlaps.
func (m *managedBadgerDB) Load(ctx context.Context, r io.Reader, maxPendingWrites int) error {
	if err := m.commitGate.LockContext(ctx); err != nil {
		return err
	}
	defer m.commitGate.Unlock()
	ts, err := m.oracle.assign()
	if err != nil {
		return err
	}
	defer m.oracle.finish(ts)
	err = m.durableAction(ts, cacheWriteScope{}, WithPublicationDecision(ctx, nil), nil, func() error { return m.DB.Load(r, maxPendingWrites) })
	m.reportNodeChanges(ts, cacheWriteScope{})
	if err != nil {
		return err
	}
	m.oracle.advanceTo(m.DB.MaxVersion())
	return nil
}

// batchWriter is the one place that splits writes into Badger batches. Writes
// go into the open batch; when a write does not fit (badger.ErrTxnTooBig) the
// batch is committed, a new one is opened, and the write is retried there.
// Maintenance writes (managedWriteBatch), engine and transaction commits
// (commitWriter), large-commit batches and large-commit rollback all write
// through it and differ only in their batchTarget. Not safe for concurrent
// use.
type batchWriter struct {
	txn *badger.Txn
	// to opens and commits batches. A writer without one writes into txn
	// only: a write that does not fit returns badger.ErrTxnTooBig.
	to batchTarget
}

// batchTarget is where a batchWriter's batches come from and go to.
type batchTarget interface {
	openBatch() *badger.Txn
	commitBatch(ctx context.Context, txn *badger.Txn) error
}

// write runs op against the open batch, moving to a new batch once if op
// does not fit. op must be repeatable: after it did not fit, it runs again,
// from the start, in the new batch. An op that does not fit an empty batch
// returns badger.ErrTxnTooBig.
func (w *batchWriter) write(ctx context.Context, op func(txn *badger.Txn) error) error {
	if w.txn == nil {
		w.txn = w.to.openBatch()
	}
	err := op(w.txn)
	if !errors.Is(err, badger.ErrTxnTooBig) || w.to == nil {
		return err
	}
	if err := w.flush(ctx); err != nil {
		return err
	}
	w.txn = w.to.openBatch()
	return op(w.txn)
}

// flush commits the open batch, if any. The writer stays usable.
func (w *batchWriter) flush(ctx context.Context) error {
	if w.txn == nil {
		return nil
	}
	txn := w.txn
	w.txn = nil
	defer txn.Discard()
	return w.to.commitBatch(ctx, txn)
}

// discard drops the open batch without committing it.
func (w *batchWriter) discard() {
	if w.txn != nil {
		w.txn.Discard()
		w.txn = nil
	}
}

// openBatch opens a maintenance batch. Its writes are blind (it reads
// nothing), so its read timestamp needs no registration.
func (m *managedBadgerDB) openBatch() *badger.Txn {
	return m.DB.NewTransactionAt(m.oracle.published.Load(), true)
}

// commitBatch persists dictionary metadata without acknowledging an entity commit.
// It retains the selected preparation lifetime and waits for ordered publication.
func (m *managedBadgerDB) commitBatch(ctx context.Context, txn *badger.Txn) error {
	ts, err := m.commitShared(ctx, txn, &commitPublication{metadata: true}, nil)
	if err != nil {
		return err
	}
	return m.oracle.waitPublished(ctx, ts)
}

// NewWriteBatch returns a batched writer for bulk maintenance writes (index
// rebuilds, namespace drops). See managedWriteBatch.
func (m *managedBadgerDB) NewWriteBatch(ctx context.Context) *managedWriteBatch {
	wb := &managedWriteBatch{db: m, ctx: ctx}
	wb.w.to = wb
	return wb
}

// managedWriteBatch replaces badger.WriteBatch, which managed mode only
// offers at one fixed timestamp. Each full batch is committed as an ordinary
// commit, so it becomes visible when written, as with Badger's WriteBatch.
// Unlike Badger's WriteBatch, Flush commits what is pending and leaves the
// writer usable, so callers may flush periodically (#819: DROP DATABASE
// flushed every 50,000 keys and kept writing to the finished Badger batch,
// failing with "This transaction has been discarded" and leaving the
// database half-dropped). Not safe for concurrent use.
type managedWriteBatch struct {
	w          batchWriter
	db         *managedBadgerDB
	ctx        context.Context
	projection physicalCacheProjection
}

func (wb *managedWriteBatch) openBatch() *badger.Txn { return wb.db.openBatch() }
func (wb *managedWriteBatch) commitBatch(ctx context.Context, txn *badger.Txn) error {
	scope := wb.projection.scope()
	err := wb.db.commit(ctx, txn, &commitPublication{cacheScope: &scope, metadata: true})
	wb.projection = physicalCacheProjection{}
	return err
}

// Set writes key = value.
func (wb *managedWriteBatch) Set(key, value []byte) error {
	return wb.w.write(wb.ctx, func(txn *badger.Txn) error {
		wb.projection.add(wb.db.cacheOwner, key, value)
		return txn.Set(key, value)
	})
}

// Delete deletes key.
func (wb *managedWriteBatch) Delete(key []byte) error {
	return wb.w.write(wb.ctx, func(txn *badger.Txn) error {
		wb.projection.add(wb.db.cacheOwner, key, nil)
		return txn.Delete(key)
	})
}

// Flush commits the pending writes. The writer stays usable.
func (wb *managedWriteBatch) Flush() error { return wb.w.flush(wb.ctx) }

// Cancel discards writes not yet flushed.
func (wb *managedWriteBatch) Cancel() { wb.w.discard() }

// largeCommit writes one transaction that is larger than a single Badger
// batch. beginLargeCommit takes the commit gate exclusively; finish or abort
// releases it. Not safe for concurrent use.
type largeCommit struct {
	ctx              context.Context
	cacheScope       func() cacheWriteScope
	finalTxn         *badger.Txn
	finalPublication *commitPublication
	originalReadTs   uint64
	db               *managedBadgerDB
	// intentTs is the timestamp the intent record was written at. It stays
	// unfinished in the oracle until the commit publishes or rolls back,
	// which holds the published timestamp below every batch.
	intentTs uint64
	// lastTs is the timestamp of the latest written batch. The next batch
	// reads at it, so the transaction sees its own earlier batches; no other
	// commit can be newer while the gate is held.
	lastTs uint64
	// batches counts the batches written, the intent record excluded.
	batches int
}

// beginLargeCommitContext takes the commit gate exclusively and durably
// records the intent of a large commit.
func (m *managedBadgerDB) beginLargeCommitContext(ctx context.Context, onAssign ...func()) (*largeCommit, error) {
	if err := m.commitGate.LockContext(ctx); err != nil {
		return nil, err
	}
	intentTs, err := m.oracle.assign(onAssign...)
	if err != nil {
		m.commitGate.Unlock()
		return nil, err
	}
	lc := &largeCommit{db: m, ctx: ctx, intentTs: intentTs, lastTs: intentTs}
	txn := m.DB.NewTransactionAt(intentTs-1, true)
	defer txn.Discard()
	var val [8]byte
	binary.BigEndian.PutUint64(val[:], intentTs)
	err = txn.Set(largeCommitIntentKey, val[:])
	if err == nil {
		err = m.commitDurableWrite(txn, intentTs, cacheWriteScope{known: true}, WithPublicationDecision(ctx, nil), nil, nil)
	}
	if err == nil {
		// The intent must be durable before any batch is.
		err = m.syncIfPersistent()
	}
	if err != nil {
		if abortErr := lc.abort(); abortErr != nil {
			err = fmt.Errorf("%w (rolling back: %v)", err, abortErr)
		}
		return nil, err
	}
	return lc, nil
}

// openBatch opens the transaction for the next batch. It reads at the latest
// written batch, so it sees every earlier batch of this commit; no other
// commit can be newer while the gate is held.
func (lc *largeCommit) openBatch() *badger.Txn {
	return lc.db.DB.NewTransactionAt(lc.lastTs, true)
}

// commitBatch writes txn as the next batch of the large commit. A conflict
// on the first batch comes back as badger.ErrConflict.
//
// Cache-revocation phase boundary: every batch before finalTxn is a
// preparation batch. It is durable but unpublished (intentTs stays
// unfinished), so nothing it wrote is visible at the published timestamp and it
// supersedes no cached body a reader may still hold. Its scope therefore names
// no facts: readers keep the preimage they are entitled to, and the commit's
// facts stay retained in the scope provider until the one batch that also
// deletes the intent (finalTxn) revokes all of them. That batch runs after
// every earlier batch is durable and before release finishes the intent
// timestamp, so the single revocation carries the commit's latest data
// timestamp: a fill that started before publication keeps an older source
// timestamp and the durable floor rejects it. A large commit without a scope
// provider keeps the zero (unknown) scope, so it still takes full invalidation;
// nothing here narrows the invalidation of a commit that cannot name its facts.
func (lc *largeCommit) commitBatch(ctx context.Context, txn *badger.Txn) error {
	ts, err := lc.db.oracle.assign()
	if err != nil {
		return err
	}
	// intentTs is still unfinished, so finishing ts publishes nothing.
	lc.db.oracle.finish(ts)
	var scope cacheWriteScope
	if lc.cacheScope != nil {
		scope = cacheWriteScope{known: true}
		if txn == lc.finalTxn {
			scope = lc.cacheScope()
		}
	}
	if txn != lc.finalTxn {
		ctx = WithPublicationDecision(ctx, nil)
	}
	var journal *commitWriter
	if txn == lc.finalTxn && lc.finalPublication != nil && lc.finalPublication.owner != nil && lc.finalPublication.owner.entityWAL != nil {
		journal = lc.finalPublication.owner
	}
	if err := lc.db.commitDurableWrite(txn, ts, scope, ctx, journal, nil); err != nil {
		return err
	}
	lc.lastTs = ts
	lc.batches++
	return runLargeCommitBatchHook(lc.batches)
}

// finish writes the last batch together with the intent's deletion,
// publishes the whole commit and releases the gate. On error the caller must
// abort. published is told as soon as the gate is released: from then on the
// commit can no longer be rolled back, and the gate may be another writer's.
func (lc *largeCommit) finish(w *batchWriter, publish *commitPublication, published func()) error {
	lc.finalPublication = publish
	if publish != nil && publish.owner != nil {
		if err := publish.owner.prepareStoredEntityPublication(lc.ctx); err != nil {
			return err
		}
	}

	// Every earlier batch must be durable before the intent's deletion is.
	err := lc.db.syncIfPersistent()
	if err == nil {
		err = w.write(lc.ctx, func(txn *badger.Txn) error { return txn.Delete(largeCommitIntentKey) })
	}
	if err == nil {
		// Deleting the intent may spill a preparation batch; only the actual
		// transaction that now holds its deletion decides logical success.
		lc.finalTxn = w.txn
		err = w.flush(lc.ctx)
	}
	if err != nil {
		return err
	}
	lc.reportNodeChanges()
	lc.db.oracle.stage.register(lc.intentTs, publish)
	if publish != nil && publish.owner != nil {
		publish.owner.durableVersion = lc.lastTs
	}
	lc.release()
	if published != nil {
		published()
	}
	if publish != nil {
		lc.db.oracle.stage.apply(lc.intentTs)
	}
	return nil
}

// abort rolls back every batch written so far and releases the gate; it is
// called at most once, instead of finish. If the rollback itself fails, the
// intent stays and the oracle refuses further commits until restart, where
// open completes the rollback; reads continue at the last published
// timestamp, at which none of the batches are visible.
func (lc *largeCommit) abort() error {
	// A closed DB panics inside Badger; the gate must be released either way.
	if err := recoverBadgerClosedPanic(func() error { return lc.db.rollbackSince(lc.intentTs) }); err != nil {
		lc.db.oracle.fail(err)
		lc.db.commitGate.Unlock()
		return err
	}
	lc.release()
	return nil
}

func (lc *largeCommit) release() {
	lc.db.oracle.finish(lc.intentTs)
	lc.db.commitGate.Unlock()
}

// rollbackSince restores every key that has a version newer than sinceTs to
// its value at sinceTs, and deletes the large-commit intent, all at one new
// timestamp. Only a large commit writes after its intent while it holds the
// commit gate (and no one writes at open), so this undoes exactly that
// commit. It is idempotent: a crash part-way leaves the intent, and repeating
// the rollback restores the same values.
//
// Property-key dictionary entries are not rolled back. A token belongs to
// the engine-wide in-memory dictionary from the moment it is allocated, and
// the dictionary keeps it when the commit that allocated it fails, so its
// persisted copy must stay too; an unused token is harmless (see
// propertyKeyDictionary).
func (m *managedBadgerDB) rollbackSince(sinceTs uint64) error {
	// Compensation completes independently of the failed operation: it must
	// neither inherit its cancellation nor repeat its publication decision.
	ctx := context.Background()
	restoreTs, err := m.oracle.assign()
	if err != nil {
		return err
	}
	defer m.oracle.finish(restoreTs)

	prior := m.DB.NewTransactionAt(sinceTs, false)
	defer prior.Discard()
	scan := m.DB.NewTransactionAt(math.MaxUint64, false)
	defer scan.Discard()
	it := scan.NewIterator(badger.IteratorOptions{AllVersions: true, SinceTs: sinceTs})
	defer it.Close()

	// Every restore batch is written at restoreTs, which is published only
	// after the intent's deletion, in the last batch, is written.
	batches := &restoreBatches{db: m, sinceTs: sinceTs, restoreTs: restoreTs}
	w := &batchWriter{to: batches}
	defer w.discard()

	var last []byte
	for it.Rewind(); it.Valid(); it.Next() {
		key := it.Item().Key()
		if last != nil && bytes.Equal(key, last) {
			continue
		}
		last = append(last[:0], key...)
		if bytes.Equal(last, largeCommitIntentKey) || isPropertyKeyDictionaryKey(last) {
			continue
		}
		restore, err := restoreWrite(prior, last, func(key, value []byte) {
			batches.projection.add(m.cacheOwner, key, value)
		})
		if err == nil {
			err = w.write(ctx, restore)
		}
		if err != nil {
			return err
		}
	}
	err = m.syncIfPersistent()
	if err == nil {
		err = w.write(ctx, func(txn *badger.Txn) error { return txn.Delete(largeCommitIntentKey) })
	}
	if err == nil {
		err = w.flush(ctx)
	}
	return err
}

// restoreWrite returns the write that puts key back to its state in prior:
// its value there, or a deletion when it did not exist there.
func restoreWrite(prior *badger.Txn, key []byte, project func([]byte, []byte)) (func(txn *badger.Txn) error, error) {
	key = append([]byte(nil), key...)
	item, err := prior.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return func(txn *badger.Txn) error {
			project(key, nil)
			return txn.Delete(key)
		}, nil
	}
	var value []byte
	if err == nil {
		value, err = item.ValueCopy(nil)
	}
	if err != nil {
		return nil, err
	}
	e := badger.NewEntry(key, value).WithMeta(item.UserMeta())
	e.ExpiresAt = item.ExpiresAt()
	return func(txn *badger.Txn) error {
		project(key, value)
		return txn.SetEntry(e)
	}, nil
}

func (m *managedBadgerDB) syncIfPersistent() error {
	if m.DB.Opts().InMemory {
		return nil
	}
	return m.DB.Sync()
}

// commitOracle assigns commit timestamps and tracks which are published and
// which are still read. See managedBadgerDB for the contract.
type commitOracle struct {
	// published is the highest timestamp at or below which every assigned
	// commit has finished; reads use it.
	published atomic.Uint64

	mu        sync.Mutex
	changed   sync.Cond     // broadcast when published advances or the oracle fails
	wake      chan struct{} // the same owner notification, selectable by cancellable preparation
	nextTs    uint64
	inflight  map[uint64]struct{}
	readers   map[uint64]int
	discardTs uint64
	failed    error
	// readsHeld turns new reads away while Restore replaces the store
	// (holdReads); changed is broadcast when the last open read ends.
	readsHeld bool

	// A restored store needs physical reads for its derived-state rebuild.
	// Keep queries, including cache hits, out until that work is complete.
	queriesHeld         atomic.Bool
	deferQueryAdmission bool
	beforeReplacement   func() error

	stage publicationStage
}

func newCommitOracle(maxVersion uint64) *commitOracle {
	o := &commitOracle{
		nextTs:   maxVersion + 1,
		inflight: make(map[uint64]struct{}),
		readers:  make(map[uint64]int),
	}
	o.changed.L = &o.mu
	o.published.Store(maxVersion)
	return o
}

// beginRead returns the published timestamp and registers it as read. While
// reads are held (holdReads) it registers nothing and returns
// ErrStorageRestoring: a transient error, returned at once rather than after
// a wait, so a read nested in one that is already open can't deadlock the
// restore that waits for the outer one.
func (o *commitOracle) beginRead() (uint64, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.readAdmissionLocked(); err != nil {
		return 0, err
	}
	return o.registerReadLocked(), nil
}

func (o *commitOracle) readAdmissionLocked() error {
	if o.readsHeld {
		return localizedError(localization.StorageClientRestoring(), ErrStorageRestoring)
	}
	return nil
}

// beginReadHeld is beginRead for viewHeld: it reads past a hold.
func (o *commitOracle) beginReadHeld() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.registerReadLocked()
}

func (o *commitOracle) registerReadLocked() uint64 {
	ts := o.published.Load()
	o.readers[ts]++
	return ts
}

func (o *commitOracle) endRead(ts uint64) {
	o.mu.Lock()
	if n := o.readers[ts]; n <= 1 {
		delete(o.readers, ts)
	} else {
		o.readers[ts] = n - 1
	}
	if o.readsHeld && len(o.readers) == 0 {
		o.broadcastLocked()
	}
	o.mu.Unlock()
}

// holdReads turns new reads away (beginRead returns ErrStorageRestoring) and
// waits up to timeout for the open ones to end: views, engine writes and
// open transactions. It reports whether they did; when they didn't, reads
// are let in again.
func (o *commitOracle) holdReads(timeout time.Duration) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.queriesHeld.Store(true)
	o.readsHeld = true
	deadline := time.Now().Add(timeout)
	wake := time.AfterFunc(timeout, func() {
		o.mu.Lock()
		o.broadcastLocked()
		o.mu.Unlock()
	})
	defer wake.Stop()
	for len(o.readers) > 0 {
		if !time.Now().Before(deadline) {
			o.releaseReadsLocked()
			return false
		}
		o.changed.Wait()
	}
	return true
}

// releaseReads lets reads in again after holdReads.
func (o *commitOracle) releaseReads() {
	o.mu.Lock()
	o.releaseReadsLocked()
	o.mu.Unlock()
}

func (o *commitOracle) releaseReadsLocked() {
	o.readsHeld = false
	if !o.deferQueryAdmission {
		o.queriesHeld.Store(false)
	}
}

// assign returns the next commit timestamp, unfinished until finish.
func (o *commitOracle) assign(onAssign ...func()) (uint64, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failed != nil {
		return 0, o.failed
	}
	ts := o.nextTs
	o.nextTs++
	o.inflight[ts] = struct{}{}
	for _, reserve := range onAssign {
		reserve()
	}
	return ts, nil
}

// finish marks ts written (or abandoned) and advances published as far as
// every lower timestamp is finished.
func (o *commitOracle) finish(ts uint64) {
	o.mu.Lock()
	delete(o.inflight, ts)
	published := o.nextTs - 1
	for pending := range o.inflight {
		if pending-1 < published {
			published = pending - 1
		}
	}
	if published > o.published.Load() {
		o.published.Store(published)
		o.broadcastLocked()
	}
	o.mu.Unlock()
}

// advanceTo moves the oracle past ts (restored data) and publishes it.
func (o *commitOracle) advanceTo(ts uint64) {
	o.mu.Lock()
	if ts >= o.nextTs {
		o.nextTs = ts + 1
	}
	if len(o.inflight) == 0 && o.nextTs-1 > o.published.Load() {
		o.published.Store(o.nextTs - 1)
		o.broadcastLocked()
	}
	o.mu.Unlock()
}

// waitPublished waits until ts is published, so a committer reads its own
// write. It only waits behind commits that were assigned an earlier
// timestamp and are still writing.
// A preparation waiter supplies its context. Accepted user actions supply an
// explicit unbounded completion context so cancellation cannot turn an
// accepted physical success into a rollback. All callers supply a nonnil context.
func (o *commitOracle) waitPublished(ctx context.Context, ts uint64) error {
	for {
		if o.published.Load() >= ts {
			return nil
		}
		o.mu.Lock()
		if o.failed != nil {
			err := o.failed
			o.mu.Unlock()
			return err
		}
		if o.published.Load() >= ts {
			o.mu.Unlock()
			return nil
		}
		if o.wake == nil {
			o.wake = make(chan struct{})
		}
		wake := o.wake
		o.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (o *commitOracle) broadcastLocked() {
	o.changed.Broadcast()
	if o.wake != nil {
		close(o.wake)
		o.wake = nil
	}
}

// oldestReadCut returns the read-retention boundary for index repair. With no
// readers, unfinished physical actions can still exceed a prospective BEGIN's
// published cut. The same boundary owns Badger version retirement below.
func (o *commitOracle) oldestReadCut() (uint64, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.oldestReadCutLocked()
}

// oldestReadCutLocked requires o.mu and changes no oracle state.
func (o *commitOracle) oldestReadCutLocked() (uint64, bool) {
	ts := o.published.Load()
	for r := range o.readers {
		if r < ts {
			ts = r
		}
	}
	return ts, len(o.readers) != 0
}

// advanceDiscardLocked is advanceDiscard for a caller already holding o.mu.
// It returns a new discard timestamp when the oldest open read (or, with
// none open, the published timestamp) has moved forward.
func (o *commitOracle) advanceDiscardLocked() (uint64, bool) {
	ts, _ := o.oldestReadCutLocked()
	if ts <= o.discardTs {
		return 0, false
	}
	o.discardTs = ts
	return ts, true
}

// advanceDiscard returns a new discard timestamp when the oldest open read
// (or, with none open, the published timestamp) has moved forward. Prefer
// advanceDiscardTs, which publishes under the same critical section; this
// form exists for callers that only inspect the oracle.
func (o *commitOracle) advanceDiscard() (uint64, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.advanceDiscardLocked()
}

// fail stops all further commits after a large commit could be neither
// completed nor rolled back. Reads continue at the last published timestamp.
func (o *commitOracle) fail(cause error) {
	o.mu.Lock()
	if o.failed == nil {
		o.failed = localizedError(localization.StorageTransactionLargeCommitUnrecoverable(cause), cause)
	}
	o.broadcastLocked()
	o.mu.Unlock()
}

// badgerKV is the transaction surface shared by the engine's managed handle
// and a plain *badger.DB opened by offline tools and tests: helpers that only
// run whole View / Update transactions accept either.
type badgerKV interface {
	View(fn func(txn *badger.Txn) error) error
	Update(fn func(txn *badger.Txn) error) error
}

// badgerViewer is the read side of badgerKV, for the loaders.
type badgerViewer interface {
	View(fn func(txn *badger.Txn) error) error
}

// failure returns the error that stopped commits, if any (see fail).
func (o *commitOracle) failure() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.failed
}

// restoreBatches is the batchTarget of rollbackSince: every batch is written
// at the one restore timestamp.
type restoreBatches struct {
	db                 *managedBadgerDB
	sinceTs, restoreTs uint64
	projection         physicalCacheProjection
}

func (r *restoreBatches) openBatch() *badger.Txn {
	return r.db.DB.NewTransactionAt(r.sinceTs, true)
}

func (r *restoreBatches) commitBatch(ctx context.Context, txn *badger.Txn) error {
	err := r.db.commitDurableWrite(txn, r.restoreTs, r.projection.scope(), ctx, nil, nil)
	r.projection = physicalCacheProjection{}
	return err
}

// largeCommitBatchHook lets storage tests observe the store between the
// batches of a large commit and fail the commit there. Nil in production.
var (
	largeCommitBatchHook   func(batch int) error
	largeCommitBatchHookMu sync.RWMutex
)

// setLargeCommitBatchHook installs hook and returns a restore func.
func setLargeCommitBatchHook(hook func(batch int) error) func() {
	largeCommitBatchHookMu.Lock()
	previous := largeCommitBatchHook
	largeCommitBatchHook = hook
	largeCommitBatchHookMu.Unlock()
	return func() {
		largeCommitBatchHookMu.Lock()
		largeCommitBatchHook = previous
		largeCommitBatchHookMu.Unlock()
	}
}

func runLargeCommitBatchHook(batch int) error {
	largeCommitBatchHookMu.RLock()
	hook := largeCommitBatchHook
	largeCommitBatchHookMu.RUnlock()
	if hook == nil {
		return nil
	}
	return hook(batch)
}

// CheckQueryAdmission reports the transient restore error for new queries,
// including ones that can answer entirely from cache. It does not pin a
// transaction or replace the oracle's physical read gate.
func (b *BadgerEngine) CheckQueryAdmission() error {
	b.mu.RLock()
	db := b.db
	b.mu.RUnlock()
	if db == nil {
		return nil
	}
	return db.oracle.checkQueryAdmission()
}

func (o *commitOracle) checkQueryAdmission() error {
	if o.queriesHeld.Load() {
		return localizedError(localization.StorageClientRestoring(), ErrStorageRestoring)
	}
	return nil
}

// DeferRestoreQueryAdmission extends the query hold from native replacement
// through the caller's index and MVCC rebuilds. Call before Restore and defer
// the returned release on success. Validation still admits queries.
func (b *BadgerEngine) DeferRestoreQueryAdmission() (func(), error) {
	return b.GuardNativeRestore(nil)
}

// GuardNativeRestore extends the query hold as DeferRestoreQueryAdmission does.
// After backup validation and reader drain, beforeReplacement must durably
// record intent or return an error to abort before the first destructive write.
// The callback may perform file I/O but must not reenter the engine.
//
//	release, err := engine.GuardNativeRestore(recordRestoreIntent)
//	if err != nil { return err }
//	defer release()
//	return engine.Restore(path)
func (b *BadgerEngine) GuardNativeRestore(beforeReplacement func() error) (func(), error) {
	b.mu.RLock()
	db := b.db
	b.mu.RUnlock()
	if db == nil {
		return nil, ErrStorageClosed
	}
	o := db.oracle
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.deferQueryAdmission || o.readsHeld {
		return nil, localizedError(localization.StorageClientRestoring(), ErrStorageRestoring)
	}
	o.deferQueryAdmission = true
	o.beforeReplacement = beforeReplacement
	return sync.OnceFunc(func() {
		o.mu.Lock()
		o.deferQueryAdmission = false
		o.beforeReplacement = nil
		o.queriesHeld.Store(o.readsHeld)
		o.mu.Unlock()
	}), nil
}
