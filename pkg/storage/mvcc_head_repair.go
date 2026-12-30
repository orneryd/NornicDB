package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
)

const (
	headRepairBatch = 512
	// givenUpNamed is how many of each kind the log names whose earlier states are lost, and
	// givenUpPerLine how many of them in one line.
	givenUpNamed   = 10000
	givenUpPerLine = 100
)

// RebuildMVCCHeads compares every version head with what is stored and repairs those that
// are wrong (storedVersions). It leaves the others alone: a version that somebody has seen
// keeps its number and its time. At a start the reading at the opening has compared them
// already, and only its findings are looked at again. A restore calls it as well.
//
// It is a maintenance write (beginMaintenanceWrite): no write runs across it, and every
// write-behind commit acknowledged before it is applied first.
func (b *BadgerEngine) RebuildMVCCHeads(ctx context.Context) error {
	lifecycle, err := b.beginMaintenanceWrite(ctx, nil)
	if err != nil {
		return err
	}
	defer lifecycle.finish()
	found := b.headsToRepair.Swap(nil)
	if found == nil {
		reading, err := b.checkStore(ctx, storeChecks{heads: true})
		if err != nil {
			return err
		}
		found = reading.heads
		if err := b.removeUnreadableHeads(ctx, found); err != nil {
			return err
		}
	}
	if err := b.repairHeads(ctx, found); err != nil {
		return err
	}
	b.startupLiveEdgeHeadsVerified.Store(true)
	return nil
}

// repairHeads decides again for each finding, from what is stored now: commits may have
// come from the journal since. Each batch is one write, so a kill in between leaves heads
// that are right and heads that the next start finds. A record that cannot be read keeps
// only its own head from being repaired; it is the error in the end.
func (b *BadgerEngine) repairHeads(ctx context.Context, found *headFindings) error {
	var suspected int64
	var damage []error
	for kind := range found.of {
		suspected += found.of[kind].found.Load()
		if err := found.of[kind].err; err != nil {
			damage = append(damage, err)
		}
	}
	var done atomic.Int64
	step := BeginStartStep(b.log, "repairing version heads", func() []any { return []any{"done", done.Load()} }, "heads", suspected)
	defer step.End()
	for kind := range headKinds {
		repairs := headRepairs{b: b, ctx: ctx, kind: kind, oldRecords: found.of[kind].oldRecords.Load(), done: &done}
		err := repairs.all(&found.of[kind])
		repairs.nameGivenUp() // also those before an error: their new versions are stored
		if err != nil {
			return err
		}
		damage = append(damage, repairs.damage...)
		repairs.log()
	}
	return errors.Join(damage...)
}

type headRepairs struct {
	b    *BadgerEngine
	ctx  context.Context
	kind headKind
	// oldRecords: there are version records with the name in their key.
	oldRecords bool

	batch  []string
	made   [headRepairActs]int64
	damage []error
	done   *atomic.Int64
	// givenUp are those whose earlier states are lost and that no line of the log names yet.
	givenUp []string
	named   int64
}

// all takes each node or relationship once: those with a number by it, and those without one
// by going through what is stored.
func (r *headRepairs) all(found *kindFindings) error {
	for number, some := found.wrong.from(0, anyNumber); some; number, some = found.wrong.from(number+1, anyNumber) {
		if err := r.number(number); err != nil {
			return err
		}
	}
	if found.unnumbered.Load() {
		if err := r.unnumbered(); err != nil {
			return err
		}
	}
	return r.flush()
}

func (r *headRepairs) number(number uint64) error {
	id, known := r.kind.idOf(r.b.idDict, number)
	if !known {
		return nil // retired since
	}
	if own, known := r.kind.numberOf(r.b.idDict, id); !known || own != number {
		return nil // it comes with its own number, or as something stored without one
	}
	return r.id(id)
}

func (r *headRepairs) id(id string) error {
	r.batch = append(r.batch, id)
	if len(r.batch) < headRepairBatch {
		return nil
	}
	return r.flush()
}

// unnumbered goes through everything stored and takes what has no number.
func (r *headRepairs) unnumbered() error {
	prefix := []byte{r.kind.bodies()}
	for from := prefix; from != nil; {
		var ids []string
		if err := r.b.withView(func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
			defer it.Close()
			var cancel bulkReadCancellation
			for it.Seek(from); it.ValidForPrefix(prefix); it.Next() {
				if err := cancel.check(r.ctx); err != nil {
					return err
				}
				key := it.Item().Key()
				if len(ids) == headRepairBatch {
					from = bytes.Clone(key)
					return nil
				}
				if len(key) > 1 {
					id := string(key[1:])
					if _, known := r.kind.numberOf(r.b.idDict, id); !known {
						ids = append(ids, id)
					}
				}
			}
			from = nil
			return nil
		}); err != nil {
			return err
		}
		for _, id := range ids {
			if err := r.id(id); err != nil {
				return err
			}
		}
	}
	return nil
}

// plannedHead is what one wrong head becomes.
type plannedHead struct {
	id       string
	repair   headRepair
	head     MVCCHead
	versions storedVersions
}

// flush reads first and then writes. Nothing else writes meanwhile.
func (r *headRepairs) flush() error {
	if len(r.batch) == 0 {
		return nil
	}
	maintenancePause(pauseHeadRepair)
	var planned []plannedHead
	if err := r.b.withView(func(txn *badger.Txn) error {
		for _, id := range r.batch {
			if err := r.ctx.Err(); err != nil {
				return err
			}
			plan, err := r.plan(txn, id)
			if isDamagedVersions(err) {
				r.damage = append(r.damage, fmt.Errorf("version head of %s %q: %w", r.kind, id, err))
				continue
			}
			if err != nil {
				return err
			}
			r.made[plan.repair]++
			if plan.repair != headIsRight && plan.repair != headIsLeft {
				planned = append(planned, plan)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(planned) > 0 {
		if err := r.b.withUpdate(r.ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
			for i := range planned {
				if err := r.write(txn, &planned[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	for i := range planned {
		if planned[i].repair == headOfLaterChange && r.named+int64(len(r.givenUp)) < givenUpNamed {
			if r.givenUp = append(r.givenUp, planned[i].id); len(r.givenUp) == givenUpPerLine {
				r.nameGivenUp()
			}
		}
	}
	r.done.Add(int64(len(r.batch)))
	r.batch = r.batch[:0]
	return nil
}

func (r *headRepairs) plan(txn *badger.Txn, id string) (plannedHead, error) {
	plan := plannedHead{id: id}
	var err error
	if plan.versions, err = r.b.storedVersionsInTxn(txn, r.kind, id, r.oldRecords); err != nil {
		return plan, err
	}
	plan.repair, plan.head, err = plan.versions.repair(func(record []byte) (recordedVersion, error) {
		return r.kind.newest(r.b, txn, id, plan.versions.stored, record)
	})
	if err == nil && plan.repair != headIsRight && plan.repair != headIsLeft && namespaceForNodeID(NodeID(id)) == "" {
		err = damagedVersions(errors.New("it belongs to no database"))
	}
	return plan, err
}

func (r *headRepairs) write(txn *badger.Txn, plan *plannedHead) error {
	b, kind, id, head := r.b, r.kind, plan.id, plan.head
	namespace := namespaceForNodeID(NodeID(id))
	key, err := kind.headKey(b, txn, id)
	if err != nil {
		return err
	}
	if plan.repair == headIsRemoved {
		return txn.Delete(key)
	}
	// The database must not give a number again that is known here, whatever else is lost.
	at := time.Now().UTC()
	for _, known := range [...]MVCCVersion{plan.versions.last, plan.versions.head.Version, head.Version} {
		if known.CommitSequence == 0 {
			continue
		}
		if known.CommitTimestamp.After(at) {
			at = known.CommitTimestamp // the clock was set back
		}
		if err := b.prepareRecoveredMVCCVersion(r.ctx, namespace, known); err != nil {
			return err
		}
	}
	switch plan.repair {
	case headOfNewVersion, headOfLaterChange:
		if head.Version, err = b.allocateHistoricalMVCCVersion(r.ctx, txn, namespace, at); err != nil {
			return err
		}
	case headOfDeletion:
		// Without the record of the deletion the clean-up would never take the head away.
		if err := kind.recordDeletion(b, txn, id, head.Version); err != nil {
			return err
		}
	}
	encoded, err := encodeMVCCHead(head)
	if err != nil {
		return err
	}
	return txn.Set(key, encoded)
}

// nameGivenUp writes their IDs into the log. Later nothing in the store tells which ones
// they were, and only who knows them can look for their earlier states in a backup.
func (r *headRepairs) nameGivenUp() {
	if len(r.givenUp) == 0 {
		return
	}
	if r.b.log != nil {
		r.b.log.Warn("the earlier states of these are lost", "kind", r.kind.String(), "ids", r.givenUp)
	}
	r.named += int64(len(r.givenUp))
	r.givenUp = nil
}

func (r *headRepairs) log() {
	if r.b.log == nil {
		return
	}
	made := r.made
	if made[headIsPutBack] > 0 || made[headOfLaterChange] > 0 || made[headIsLeft] > 0 {
		r.b.log.Warn("an earlier start after a kill, or a restore, had set versions back to an older one. Kept versions of those put back can be read again. Of the others nobody can tell any more which version is stored: their earlier states are lost",
			"kind", r.kind.String(), "put_back", made[headIsPutBack], "earlier_states_lost", made[headOfLaterChange], "left_alone", made[headIsLeft])
	}
	if more := made[headOfLaterChange] - r.named; more > 0 {
		r.b.log.Warn("the earlier states of more than these are lost: the others are not named", "kind", r.kind.String(), "named", r.named, "not_named", more)
	}
	repaired := made[headIsKnown] + made[headOfNewVersion] + made[headOfDeletion] + made[headIsRemoved]
	if repaired > 0 || len(r.damage) > 0 {
		r.b.log.Warn("version heads were wrong and have been repaired", "kind", r.kind.String(),
			"version_recovered", made[headIsKnown], "new_version", made[headOfNewVersion],
			"not_stored_marked_deleted", made[headOfDeletion], "removed", made[headIsRemoved],
			"not_repaired", len(r.damage))
	}
}

// storedVersionsInTxn collects what the store says about one node or relationship. Records
// of old releases, which have its name in their key instead of the number, are looked for
// if there are any in the store.
func (b *BadgerEngine) storedVersionsInTxn(txn *badger.Txn, kind headKind, id string, oldRecords bool) (storedVersions, error) {
	var versions storedVersions
	switch _, err := txn.Get(kind.body(id)); {
	case err == nil:
		versions.stored = true
	case !errors.Is(err, badger.ErrKeyNotFound):
		return versions, err
	}
	if oldRecords {
		if err := versions.recordsOf(txn, append(append([]byte{kind.records()}, id...), 0)); err != nil {
			return versions, err
		}
	}
	number, known := kind.numberOf(b.idDict, id)
	if !known {
		return versions, nil
	}
	if err := versions.recordsOf(txn, binary.BigEndian.AppendUint64([]byte{kind.records()}, number)); err != nil {
		return versions, err
	}
	item, err := txn.Get(kind.head(number))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return versions, nil
	}
	if err != nil {
		return versions, err
	}
	return versions, item.Value(func(value []byte) error {
		head, err := decodeMVCCHead(value)
		versions.head, versions.headState = head, headRead
		if err != nil {
			versions.headState = headUnreadable
		}
		return nil
	})
}

func (v *storedVersions) recordsOf(txn *badger.Txn, prefix []byte) error {
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()
	for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
		if key := it.Item().Key(); len(key) == len(prefix)+16 {
			if err := v.record(key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (k headKind) headKey(b *BadgerEngine, txn *badger.Txn, id string) ([]byte, error) {
	if k == nodeHeads {
		return b.mvccNodeHeadKeyString(txn, NodeID(id))
	}
	return b.mvccEdgeHeadKeyString(txn, EdgeID(id))
}

func (k headKind) recordDeletion(b *BadgerEngine, txn *badger.Txn, id string, version MVCCVersion) error {
	if k == nodeHeads {
		return b.writeNodeMVCCTombstoneInTxn(txn, NodeID(id), version)
	}
	return b.writeEdgeMVCCTombstoneInTxn(txn, EdgeID(id), version)
}

// removeUnreadableHeads takes away the heads that the opening could not read. Everything
// that asks for the versions of their nodes and relationships would end with an error,
// the journal and the opening itself among them. Without a head they are findings like
// any other.
func (b *BadgerEngine) removeUnreadableHeads(ctx context.Context, found *headFindings) error {
	if found.of[nodeHeads].unreadable == nil && found.of[relationshipHeads].unreadable == nil {
		return nil
	}
	defer func() {
		// Without them the newest version of their databases can be looked up.
		b.mvccByNamespaceMu.Lock()
		defer b.mvccByNamespaceMu.Unlock()
		maps.DeleteFunc(b.mvccReadVersions, func(_ string, versions *namespaceVersions) bool { return versions.err != nil })
	}()
	for kind := range found.of {
		for numbers := found.of[kind].unreadable; len(numbers) > 0; {
			batch := numbers[:min(len(numbers), headRepairBatch)]
			numbers = numbers[len(batch):]
			if err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
				for _, number := range batch {
					if err := txn.Delete(headKind(kind).head(number)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
			if b.log != nil {
				b.log.Warn("version heads that cannot be read were taken away; they get new ones", "kind", headKind(kind).String(), "heads", len(batch))
			}
		}
	}
	return nil
}
