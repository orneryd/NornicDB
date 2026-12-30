package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/orneryd/hbdb"
)

// Bound the hint independently of the workload or Badger's batch limit.
const maxStagedWriteReservation = 32 * 1024

// commitWriter writes one atomic commit of any size. The engine's own writes
// (withUpdate, commitEngineWrite repeatable units) and a transaction's commit
// (BadgerTransaction.Commit) all go through it.
//
// Writes go in units through the embedded batchWriter. While they fit, they
// stay in the commit's first Badger transaction and the commit is an ordinary
// one-batch commit. When a unit does not fit, the commit becomes a large
// commit (see managedBadgerDB): the full batch is written as its first batch,
// the unit is repeated in the next, and so on; finish writes the last batch
// and publishes everything at once. The first batch is the transaction that
// carries the commit's conflict-tracked reads, so Badger's conflict check of
// everything the commit read runs before anything else is written.
//
// Bookkeeping that is keyed by the Badger transaction moves with the
// batches: numeric-ID counter high-water marks follow the open batch, and
// property-key tokens are made durable before the first batch that can
// reference them, in a separate commit ahead of the batch. That holds for a
// large commit too: another commit may use the token before it is published,
// and keep it when it fails.
type commitWriter struct {
	positionalCountsHeld  bool
	ctx                   context.Context
	entityOperations      []Operation
	entityLogicalID       string
	entityMode            EntityCommitMode
	entityCapture         changeCaptureDecision
	entityJournalAccepted bool
	entityWAL             *WAL
	entityJournalData     []byte
	schemaJournal         *SnapshotSchema
	prefixJournal         string
	durableVersion        uint64
	cacheImages           commitCacheImages
	rawCache              physicalCacheProjection
	metadata              bool
	written               func()
	declaredCache         *cacheWriteScope
	publish               func(*commitCacheImages)
	stored                *storedEntityCommit
	publishKeys           []any
	notification          *commitNotification
	batchWriter
	engine              *BadgerEngine
	embeddingOutcome    *Node
	db                  *managedBadgerDB
	large               *largeCommit
	pendingEmbeddingIDs map[NodeID]struct{}
	// chunkDecodes is the committing transaction's chunk-decode memo, which
	// the publication capture decodes chunk values through
	// (embeddingChunkDecodes); the transaction binds it when it flushes its
	// writes into the writer (flushBufferedWrites). Nil for a writer no
	// transaction owns.
	chunkDecodes *embeddingChunkDecodes
	// prev is the batch most recently written, whose counters the next
	// batch takes over.
	prev *badger.Txn
	// besideLarge: see commitPublication.besideLarge.
	besideLarge bool
	// hasLargeTurn: the writer has the turn of large commits before it is one
	// (takeLargeTurn), and with hasRestGate it also keeps out the writes that wait
	// for a large commit. When it becomes large both belong to that; otherwise it
	// gives them back in releaseLargeTurn.
	hasLargeTurn, hasRestGate bool
	// beforeLarge, when set, runs once before the commit waits for the turn of
	// large commits, afterLarge once it is one. A large commit takes the count
	// lock at its end, so nobody may wait for the turn while holding that lock.
	beforeLarge, afterLarge func(context.Context) error
	// onBatch, when set, is told about every batch the writer opens.
	onBatch func(next *badger.Txn)

	// published is set the moment the commit can no longer be taken back, before
	// any code of its publication runs: an ordinary commit once it is written, a
	// large one once its block has landed. From then on abort does
	// nothing, and the owner completes the commit instead of giving it back.
	published bool
	completed bool // the owner has begun to complete the published commit
}

func (b *BadgerEngine) newCommitWriter(ctx context.Context, db *managedBadgerDB, txn *badger.Txn) *commitWriter {
	cw := &commitWriter{ctx: ctx, engine: b, db: db, entityMode: CommitModeDirect}
	cw.batchWriter = batchWriter{txn: txn, to: cw}
	return cw
}

// commitBatch writes a full batch as the next batch of the large commit,
// turning the commit into one first.
func (cw *commitWriter) commitBatch(ctx context.Context, txn *badger.Txn) error {
	cw.collectPendingEmbeddingAdds(txn)
	if cw.large == nil {
		if cw.beforeLarge != nil {
			if err := cw.beforeLarge(cw.ctx); err != nil {
				return err
			}
		}
		lc, err := cw.db.beginLargeCommitContext(ctx, largeCommitOptions{hasTurn: cw.hasLargeTurn, hasRestGate: cw.hasRestGate, onLand: cw.reserveNotification})
		cw.hasLargeTurn, cw.hasRestGate = false, false // begin took them over, also when it failed
		if err != nil {
			return err
		}
		lc.originalReadTs = txn.ReadTs()
		lc.cacheScope = cw.cacheScope
		cw.large = lc
		if cw.afterLarge != nil {
			if err := cw.afterLarge(cw.ctx); err != nil {
				return err
			}
		}
	}
	if err := cw.commitTokens(ctx, txn); err != nil {
		return err
	}
	cw.prev = txn
	return cw.large.commitBatch(ctx, txn)
}

// openBatch opens the next batch of the large commit.
func (cw *commitWriter) openBatch() *badger.Txn {
	next := cw.large.openBatch()
	cw.engine.idDict.moveTxnCounters(cw.prev, next)
	if cw.onBatch != nil {
		cw.onBatch(next)
	}
	return next
}

// takeLargeTurn is for a writer that may still become large and is about to take a
// count lock, or knows that it will be.
func (cw *commitWriter) takeLargeTurn(ctx context.Context) error {
	if cw.hasLargeTurn || cw.large != nil {
		return nil
	}
	if err := cw.db.largeTurn.LockContext(ctx); err != nil {
		return err
	}
	cw.hasLargeTurn = true
	return nil
}

// takeRestGate needs the turn.
func (cw *commitWriter) takeRestGate(ctx context.Context) error {
	if err := cw.db.restGate.LockContext(ctx); err != nil {
		return err
	}
	cw.hasRestGate = true
	return nil
}

func (cw *commitWriter) releaseLargeTurn() {
	if cw.hasRestGate {
		cw.hasRestGate = false
		cw.db.restGate.Unlock()
	}
	if cw.hasLargeTurn {
		cw.hasLargeTurn = false
		cw.db.largeTurn.Unlock()
	}
}

// commitTokens makes the property-key tokens staged against txn durable ahead
// of it, in a commit of their own. They are never rolled back.
func (cw *commitWriter) commitTokens(ctx context.Context, txn *badger.Txn) error {
	dict := cw.engine.propKeyDict
	if err := dict.persistTxnCounters(ctx, cw.db, dict.flushTxnCounters(txn)); err != nil {
		return fmt.Errorf("%w: %w", errPersistingTokens, err)
	}
	return nil
}

// finish commits: an ordinary commit after persisting its property-key
// tokens, or a large commit's last batch, publishing it. On error the
// caller must abort. The listeners are told nothing then, even if the commit
// is written and stands: it is not visible (waitPublished).
func (cw *commitWriter) finish() (err error) {
	defer func() {
		if err != nil {
			cw.cancelNotification()
		}
		if err != nil && cw.entityJournalAccepted {
			err = cw.acceptedNativeWALError(err)
		}
	}()
	encoder, err := cw.prepareNativeWAL()
	if cw.entityWAL != nil {
		defer func() { cw.entityJournalData = nil; cw.entityWAL = nil; cw.schemaJournal = nil; cw.prefixJournal = "" }()
	}
	if encoder != nil {
		defer putValueEncoder(encoder)
	}
	if err != nil {
		return err
	}
	cw.collectPendingEmbeddingAdds(cw.txn)
	if cw.large == nil {
		if err := cw.commitTokens(cw.ctx, cw.txn); err != nil {
			return err
		}
		if err := cw.commitOutcome(); err != nil {
			return err
		}
		return nil
	}
	err = cw.commitTokens(cw.ctx, cw.txn)
	if err == nil {
		err = cw.large.finish(&cw.batchWriter, cw.publication(), cw.markPublished)
	}
	return err
}

// abort rolls back the batches a large commit already wrote. The open batch
// belongs to the caller, which discards it. An error means the rollback
// failed and the engine refuses writes until restart (commitOracle.fail). A
// published commit stands.
func (cw *commitWriter) abort() error {
	if cw.published {
		return nil
	}
	cw.cancelNotification()
	cw.engine.pendingEmbeddingAdds.Delete(cw.txn)
	if cw.large == nil {
		return nil
	}
	lc := cw.large
	cw.large = nil
	if err := lc.abort(); err != nil {
		return cw.db.oracle.failure()
	}
	return nil
}

// errPersistingTokens marks a commit that failed while making its
// property-key tokens durable. Commit reports it as is, as before the
// commit writer existed.
var errPersistingTokens = errors.New("persisting property key dictionary")

func (cw *commitWriter) commitOutcomeBatch() (uint64, error) {
	return cw.db.commitShared(cw.ctx, cw.txn, cw.publication(), cw.markPublished)
}

func (cw *commitWriter) markPublished() {
	cw.published = true
	if cw.written != nil {
		cw.written()
	}
}

// publication is the memory-only delta associated with this physical commit.
func (cw *commitWriter) publication() *commitPublication {
	if !cw.besideLarge && cw.schemaJournal == nil && cw.publish == nil && cw.notification == nil && cw.declaredCache == nil && !cw.metadata && len(cw.rawCache.facts) == 0 && len(cw.pendingEmbeddingIDs)+len(cw.publishKeys) == 0 {
		return nil
	}
	keys := cw.publishKeys
	for id := range cw.pendingEmbeddingIDs {
		keys = append(keys, id)
	}
	// A schema definition can be the only authoritative copy on normal
	// reopen. Use the same exclusive file and directory sync as sequence
	// reservations, including for implicit statements. Keep ordinary data
	// writes on the shared gate and preserve schema journal publication.
	return &commitPublication{keys: keys, owner: cw, run: cw.runPublication, metadata: cw.metadata, syncMetadata: cw.schemaJournal != nil, besideLarge: cw.besideLarge}
}

func (cw *commitWriter) cacheScope() cacheWriteScope {
	known := cw.metadata || len(cw.publishKeys) > 0 || len(cw.rawCache.facts) > 0
	if cw.declaredCache != nil {
		known = cw.declaredCache.complete()
	}
	return cacheWriteScope{known: known && !cw.rawCache.unknown, facts: writerCacheFacts{cw: cw}}
}

type writerCacheFacts struct{ cw *commitWriter }

func (facts writerCacheFacts) VisitAffectedFacts(visit func(AffectedFact)) {
	publicationKeys(facts.cw.publishKeys).VisitAffectedFacts(visit)
	facts.cw.rawCache.VisitAffectedFacts(visit)
	if scope := facts.cw.declaredCache; scope != nil && scope.facts != nil {
		scope.facts.VisitAffectedFacts(visit)
	}
}

// runPublication applies the published commit to the derived state in memory.
// The accounting's callback is foreign code: if it panics, the engine's own
// state still follows the commit, and the panic surfaces afterwards.
func (cw *commitWriter) runPublication() {
	defer cw.publishDerivedState()
	if cw.stored != nil && cw.stored.publish != nil {
		cw.stored.publish()
	}
}

func (cw *commitWriter) publishDerivedState() {
	cw.publishPendingEmbeddingAdds()
	if cw.publish != nil {
		cw.cacheImages.version = cw.durableVersion
		cw.publish(&cw.cacheImages)
	}
	cw.publishCacheImages()
}

func (cw *commitWriter) reserveNotification() { cw.engine.reserveCommitNotification(cw.notification) }

// cancelNotification leaves queue retirement to the caller after its locks release.
func (cw *commitWriter) cancelNotification() {
	if cw.notification != nil {
		cw.notification.ops = nil
	}
}
