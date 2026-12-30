package storage

import (
	"context"
	"errors"
	"time"

	"github.com/orneryd/hbdb"
)

// writerReads is what a transaction has read through its Badger transaction
// (BadgerTransaction.badgerTx) since that began.
//
// Badger records every key such a read asks for, found or not, and of a range the
// keys its iterator returned. At the commit it compares them with everything that
// was committed since, and it holds the lock every commit needs meanwhile. That is
// cheap for a few hundred commits. It is not for a transaction that has read much
// and stayed open beside many: 40,000 keys against 37,000 commits took Badger 15
// seconds, and every other save waited for them.
//
// Badger does not give out what it recorded, so the transaction notes the keys
// itself. Whoever reads through badgerTx before the commit notes the key (note) or
// says that it cannot (incomplete); TestMain compares the notes with Badger's own
// number at every commit of this package's tests. The names of properties and the
// numbers of nodes that decoding a record may look up are left out: such an entry
// is never changed.
type writerReads struct {
	noted []writerRead
	// incomplete: something was read that is not noted. Badger alone decides then.
	incomplete bool
	// commits is how many commits the store had begun when the reads began.
	commits uint64
}

type writerRead struct {
	key     string
	present bool
}

// writerRenewalRule says when a transaction compares its reads itself, and for how
// long. Badger needs about 10 ns for one key and one commit, and holds everybody up
// for that. A lookup of the key costs a few microseconds, and holds up nobody. So
// it pays from about a thousand commits on, and not before Badger would need a
// tenth of a second.
//
// The transaction has read the keys not long ago, so they are in memory as a rule.
// If they are not, the comparison ends when it has taken as long as Badger's would
// have, and Badger decides: the client waits at most about twice as long as it
// always did.
type writerRenewalRule struct {
	commits, compared uint64
	perComparison     time.Duration // 0: without a limit
}

// writerRenewal is only changed by this package's tests.
var writerRenewal = writerRenewalRule{commits: 1_000, compared: 10_000_000, perComparison: 10 * time.Nanosecond}

var errWriterReadsTooSlow = errors.New("comparing the reads takes longer than Badger would")

// writerRenewals bounds the rounds beside writers that never pause. After the
// last one Badger compares what is left, as it always did.
const writerRenewals = 3

func (r *writerReads) renewalPays(commits uint64) bool {
	since := commits - r.commits
	return !r.incomplete && since >= writerRenewal.commits && since*uint64(len(r.noted)) >= writerRenewal.compared
}

// noteWriterReadLocked notes one key that was asked for through badgerTx, with
// what that returned.
func (tx *BadgerTransaction) noteWriterReadLocked(key []byte, err error) {
	if !tx.writerReads.incomplete {
		tx.writerReads.noted = append(tx.writerReads.noted, writerRead{key: string(key), present: err == nil})
	}
}

func (tx *BadgerTransaction) writerReadsIncompleteLocked() {
	tx.writerReads.incomplete, tx.writerReads.noted = true, nil
}

// beginWriterReadsLocked is called whenever badgerTx is a new Badger transaction.
func (tx *BadgerTransaction) beginWriterReadsLocked() {
	tx.writerReads = writerReads{commits: tx.badgerDB.oracle.begunCommits()}
}

// writerReadsHook lets this package's tests compare the notes with what Badger
// recorded, at every commit. Nil in production.
var writerReadsHook func(tx *BadgerTransaction)

// settleWriterLocked is the last step before the commit writes: from here on nothing
// waits for the journal, a schema or another commit's decision.
//
// A commit that will be large takes its turn now and not with its first full batch.
// Whatever holds no entity locks waits from here on, version pruning with its
// thousands of commits a second among it, so that few commits are left for Badger
// to compare.
func (tx *BadgerTransaction) settleWriterLocked(ctx context.Context, cw *commitWriter) error {
	if tx.willBeLargeLocked() {
		if err := cw.takeLargeTurn(ctx); err != nil {
			return err
		}
		if err := cw.takeRestGate(ctx); err != nil {
			return err
		}
	}
	if err := tx.renewWriterLocked(ctx); err != nil {
		return err
	}
	cw.txn = tx.badgerTx
	return nil
}

// willBeLargeLocked tells whether the staged writes alone fill half a Badger batch;
// the history, index and count entries of the commit come on top. A commit it does
// not foresee takes its turn when its first batch is full.
func (tx *BadgerTransaction) willBeLargeLocked() bool {
	if int64(len(tx.pendingWrites)+len(tx.pendingDeletes)) > tx.badgerDB.MaxBatchCount()/2 {
		return true
	}
	size, limit := int64(0), tx.badgerDB.MaxBatchSize()/2
	for key, value := range tx.pendingWrites {
		if int64(len(value)) < tx.badgerDB.valueThreshold {
			size += int64(len(value))
		}
		if size += int64(len(key)); size > limit {
			return true
		}
	}
	return false
}

// renewWriterLocked compares what the transaction has read with what was committed
// since, without holding anybody up, and goes on with a Badger transaction of the
// present. That one reads every key again, so Badger still compares all of them with
// whatever is committed from its timestamp on: a change is found here or there. The
// caller holds the entity authority of the commit and has validated it; nothing is
// written to badgerTx yet, and this is its last use before that. A conflict is the one Badger reports.
//
// The transaction's snapshot stays as it is. Its open read keeps every version since
// the beginning (commitOracle.oldestReadCut), and Badger's record of the commits.
func (tx *BadgerTransaction) renewWriterLocked(ctx context.Context) error {
	if writerReadsHook != nil {
		writerReadsHook(tx)
	}
	if tx.engine.writeBehindEnabled() {
		return nil // see rebaseBadgerAfterDrainLocked
	}
	for range writerRenewals {
		oracle := tx.badgerDB.oracle
		commits := oracle.begunCommits()
		if !tx.writerReads.renewalPays(commits) {
			return nil
		}
		// Every commit counted later is newer than this timestamp or was compared.
		next := tx.badgerDB.newTxnAt(oracle.published.Load(), true)
		var limit time.Duration
		if per := writerRenewal.perComparison; per > 0 {
			limit = per * time.Duration((commits-tx.writerReads.commits)*uint64(len(tx.writerReads.noted)))
		}
		if err := compareWriterReads(ctx, next, tx.writerReads.noted, tx.badgerTx.ReadTs(), limit); err != nil {
			next.Discard()
			if errors.Is(err, errWriterReadsTooSlow) {
				return nil
			}
			return err
		}
		if tx.engine.idDict != nil {
			tx.engine.idDict.moveTxnCounters(tx.badgerTx, next)
		}
		if tx.engine.propKeyDict != nil {
			tx.engine.propKeyDict.moveTxnCounters(tx.badgerTx, next)
		}
		tx.badgerTx.Discard()
		tx.badgerTx = next
		tx.writerReads.commits = commits
	}
	return nil
}

// compareWriterReads reads the noted keys through next and returns
// badger.ErrConflict when one of them has changed after since. With a limit it
// gives up after that time.
func compareWriterReads(ctx context.Context, next *badger.Txn, noted []writerRead, since uint64, limit time.Duration) error {
	start := time.Now()
	var reader badger.PointReader
	var cancel bulkReadCancellation
	var key []byte
	for i := range noted {
		if err := cancel.check(ctx); err != nil {
			return err
		}
		if limit > 0 && i%256 == 0 && time.Since(start) > limit {
			return errWriterReadsTooSlow
		}
		read := &noted[i]
		key = append(key[:0], read.key...)
		item, err := reader.Get(next, key)
		if err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if (err == nil) != read.present || err == nil && item.Version() > since {
			return badger.ErrConflict
		}
		if err == nil || key[0] == prefixNode || key[0] == prefixEdge {
			// A node or relationship that was made and deleted again leaves a
			// version head, which the validation before this has compared.
			continue
		}
		if changed, err := writtenAfter(next, key, since); err != nil || changed {
			if err == nil {
				err = badger.ErrConflict
			}
			return err
		}
	}
	return nil
}

// writtenAfter reports whether an absent key was written after since: made and
// deleted again.
func writtenAfter(txn *badger.Txn, key []byte, since uint64) (bool, error) {
	opts := badgerIteratorOptions()
	opts.AllVersions, opts.SinceTs = true, since
	it := txn.NewKeyIterator(key, opts)
	defer it.Close()
	it.Rewind()
	return it.Valid(), nil
}
