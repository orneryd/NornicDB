package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// storedVersions is what a store says about the versions of one node or relationship:
// whether it is stored, its version head, and its version records. By default there are
// only records of deletions; with history kept, also one of each version that was
// replaced.
//
// This is the one place that says when a head is wrong, and what it becomes. A number and
// a time never go backwards, and a head that is right is never written.
//
// What is stored has a right head when the head can be read, does not say "deleted", and
// is newer than the newest record. If it is missing, cannot be read, says "deleted" or is
// older, the newest record is asked: one that was kept as the difference from the next
// version says which version that was. The commit that wrote the record wrote that version
// too, so it is what is stored if both are still of the same commit. Badger keeps the number
// of the commit for each key, also in a backup and a restore. The time of the last change
// proves nothing: it belongs to the caller, who may keep the one that was read. If what is
// stored has another number, nobody knows its version any more, and it becomes a new one,
// with the next number of its database. That happens to what was written again later, and to
// a save that was too large for one of Badger's commits: this writes the records first and
// what is stored in later ones, which looks the same as a change after it.
//
// The time of a new version is that of the repair. That is the first moment for which it is
// known that this is the state, and it is not claimed for any time before.
//
// A head that is exactly as new as the newest record is what the rebuild of earlier releases
// left at every start after a kill and at every restore (N152-1239): a record is written only
// for a version that was replaced, so the head belongs to an earlier state than the stored
// one. The present is read rightly with it, but at the time of the record and after it the
// present state is given as well, and the states before it are not found. If the record names
// the next version, it was replaced for certain and the head is wrong for certain. It is put
// back to that version if this is what is stored. If something was written later, the states
// up to then are lost, since they could only be read from the one that the record names, and
// what is stored becomes a new version. A whole copy names no version, so the head stays.
// Stores from before v1.1.0 have such a copy of the present version too; with the same time
// of the last change the head is taken to be right, otherwise the log counts it. Nothing
// recorded is ever deleted here.
//
// What is not stored has a right head when the head says "deleted" and is not older than
// the newest record, or when it is that of the newest record. Otherwise the newest record
// decides, if it is as new as the head or there is no head that can be read: the head
// becomes the one of that record, deleted or not. If there is no such record, a head that
// says it is there becomes "deleted" in the same version, with the record of a deletion,
// and one that cannot be read goes.
type storedVersions struct {
	stored bool

	head      MVCCHead
	headState headState

	recorded    bool // there are version records
	first, last MVCCVersion
	lastRecord  []byte // the key of the newest one
}

type headState byte

const (
	headMissing headState = iota
	headUnreadable
	headRead
)

type headRepair byte

const (
	headIsRight       headRepair = iota
	headIsLeft                   // as new as the newest record, a whole copy of another state
	headIsPutBack                // as new as the newest record, which names the stored version
	headOfLaterChange            // as new as a record that was replaced; what is stored becomes a new version
	headIsKnown                  // the version records say what it was
	headOfNewVersion             // what is stored becomes a new version
	headOfDeletion               // deleted, in the version that the head has
	headIsRemoved                // there is nothing it could be the head of
	headRepairActs
)

// recordedVersion is what the newest version record says.
type recordedVersion struct {
	deleted bool
	// next is the version that replaced it, if the record is the difference from that.
	next MVCCVersion
	// nextIsStored: that version is what is stored, for both are of the same commit.
	nextIsStored bool
	// asStored: the record is a whole copy, last changed at the same time as what is stored.
	asStored bool
}

// behind: there is no head that is as new as the newest record.
func (v *storedVersions) behind() bool {
	return v.recorded && (v.headState != headRead || v.head.Version.Compare(v.last) < 0)
}

// rightForStored is asked for everything that is stored, most of which has no records.
func (v *storedVersions) rightForStored() bool {
	return v.headState == headRead && !v.head.Tombstoned && (!v.recorded || v.head.Version.Compare(v.last) > 0)
}

// repair says what has to be done, and what the head becomes. A new version has no number
// and no time yet, and no first version if nothing is recorded. The newest record is read
// only if it decides.
func (v *storedVersions) repair(newest func(record []byte) (recordedVersion, error)) (headRepair, MVCCHead, error) {
	if v.stored {
		return v.repairForStored(newest)
	}
	behind := v.behind()
	if v.headState == headRead && v.head.Tombstoned && !behind {
		return headIsRight, v.head, nil
	}
	if v.recorded && (behind || v.head.Version.Compare(v.last) == 0) {
		record, err := newest(v.lastRecord)
		if err != nil {
			return headIsRight, v.head, err
		}
		if !behind && !record.deleted {
			return headIsRight, v.head, nil
		}
		return headIsKnown, MVCCHead{Version: v.last, Tombstoned: record.deleted, FloorVersion: v.first}, nil
	}
	if v.headState == headUnreadable {
		return headIsRemoved, MVCCHead{}, nil
	}
	if v.headState == headRead && !v.head.Tombstoned {
		deleted := v.head
		deleted.Tombstoned = true
		return headOfDeletion, deleted, nil
	}
	return headIsRight, v.head, nil
}

func (v *storedVersions) repairForStored(newest func(record []byte) (recordedVersion, error)) (headRepair, MVCCHead, error) {
	if v.rightForStored() {
		return headIsRight, v.head, nil
	}
	if !v.recorded {
		return headOfNewVersion, MVCCHead{}, nil
	}
	asNewAsRecord := v.headState == headRead && !v.head.Tombstoned && !v.behind()
	record, err := newest(v.lastRecord)
	if err != nil && (asNewAsRecord || !isDamagedVersions(err)) {
		return headIsRight, v.head, err
	}
	known := record.nextIsStored && record.next.Compare(v.last) > 0
	switch {
	case asNewAsRecord && record.next.IsZero():
		if record.asStored {
			return headIsRight, v.head, nil
		}
		return headIsLeft, v.head, nil
	case asNewAsRecord && known:
		return headIsPutBack, MVCCHead{Version: record.next, FloorVersion: v.head.FloorVersion}, nil
	case asNewAsRecord:
		return headOfLaterChange, MVCCHead{FloorVersion: v.head.FloorVersion}, nil
	case known && (v.headState != headRead || record.next.Compare(v.head.Version) >= 0):
		return headIsKnown, MVCCHead{Version: record.next, FloorVersion: v.first}, nil
	}
	return headOfNewVersion, MVCCHead{FloorVersion: v.first}, nil
}

func (v *storedVersions) record(key []byte) error {
	version, err := extractMVCCVersionFromKey(key)
	if err != nil {
		return err
	}
	if !v.recorded || version.Compare(v.first) < 0 {
		v.first = version
	}
	if !v.recorded || version.Compare(v.last) > 0 {
		v.last = version
		v.lastRecord = append(v.lastRecord[:0], key...)
	}
	v.recorded = true
	return nil
}

// headKind distinguishes nodes from relationships, which keep their heads and version
// records in the same way.
type headKind byte

const (
	nodeHeads headKind = iota
	relationshipHeads
	headKinds
)

func (k headKind) String() string { return [headKinds]string{"node", "relationship"}[k] }

func (k headKind) bodies() byte  { return [headKinds]byte{prefixNode, prefixEdge}[k] }
func (k headKind) heads() byte   { return [headKinds]byte{prefixMVCCNodeHead, prefixMVCCEdgeHead}[k] }
func (k headKind) records() byte { return [headKinds]byte{prefixMVCCNode, prefixMVCCEdge}[k] }

func (k headKind) body(id string) []byte { return append([]byte{k.bodies()}, id...) }

func (k headKind) head(number uint64) []byte {
	if k == nodeHeads {
		return mvccNodeHeadKey(number)
	}
	return mvccEdgeHeadKey(number)
}

func (k headKind) idOf(ids *idDictionary, number uint64) (string, bool) {
	if k == nodeHeads {
		id, known := ids.lookupNodeIDByNum(number)
		return string(id), known
	}
	id, known := ids.lookupEdgeIDByNum(number)
	return string(id), known
}

func (k headKind) numberOf(ids *idDictionary, id string) (uint64, bool) {
	if k == nodeHeads {
		return ids.lookupNodeNumID(NodeID(id))
	}
	return ids.lookupEdgeNumID(EdgeID(id))
}

// recordID is the node or relationship of a version record in either layout of its key.
func (k headKind) recordID(b *BadgerEngine, key []byte) (string, bool, error) {
	if k == nodeHeads {
		id, _, known, err := b.nodeVersionKeyIdentity(key)
		return string(id), known, err
	}
	id, _, known, err := b.edgeVersionKeyIdentity(key)
	return string(id), known, err
}

// newest reads the newest version record of a node or relationship, and compares it with
// what is stored, if there is something.
func (k headKind) newest(b *BadgerEngine, txn *badger.Txn, id string, stored bool, record []byte) (recordedVersion, error) {
	var version recordedVersion
	item, err := txn.Get(record)
	if err != nil {
		return version, err
	}
	var copied time.Time // when a whole copy was last changed
	if err := item.Value(func(value []byte) (err error) {
		version, copied, err = k.decodeRecord(value)
		return damagedVersions(err)
	}); err != nil || !stored || version.deleted {
		return version, err
	}
	body, err := txn.Get(k.body(id))
	if err != nil {
		return version, err
	}
	if !version.next.IsZero() {
		version.nextIsStored = body.Version() == item.Version()
		return version, nil
	}
	changed, err := k.lastChanged(b, txn, id, body)
	version.asStored = copied.Equal(changed)
	return version, err
}

func (k headKind) decodeRecord(value []byte) (version recordedVersion, copied time.Time, err error) {
	if k == nodeHeads {
		record, err := decodeMVCCNodeRecord(value)
		version.deleted = record.Tombstoned
		if record.undo != nil {
			version.next = record.undo.Next
		}
		if record.Node != nil {
			copied = lastChange(record.Node.CreatedAt, record.Node.UpdatedAt)
		}
		return version, copied, err
	}
	record, err := decodeMVCCEdgeRecord(value)
	version.deleted = record.Tombstoned
	if record.undo != nil {
		version.next = record.undo.Next
	}
	if record.Edge != nil {
		copied = lastChange(record.Edge.CreatedAt, record.Edge.UpdatedAt)
	}
	return version, copied, err
}

// lastChanged is when what is stored says that it was last changed.
func (k headKind) lastChanged(b *BadgerEngine, txn *badger.Txn, id string, stored *badger.Item) (at time.Time, err error) {
	err = stored.Value(func(body []byte) error {
		if k == nodeHeads {
			node, err := b.decodeNodeProjected(txn, namespaceForNodeID(NodeID(id)), body, map[string]struct{}{})
			if err != nil {
				return damagedVersions(err)
			}
			at = lastChange(node.CreatedAt, node.UpdatedAt)
			return nil
		}
		var edge Edge
		if _, _, _, err := decodeEdgeCompactHeaderInto(body, edgeFormatCompactV2, &edge); err != nil {
			return damagedVersions(err)
		}
		at = lastChange(edge.CreatedAt, edge.UpdatedAt)
		return nil
	})
	return at, err
}

// lastChange is the time of the last change: that of the creation if there was none since,
// the zero time if neither is stored.
func lastChange(created, updated time.Time) time.Time {
	if updated.IsZero() {
		return created
	}
	return updated
}

// damagedVersionsError keeps one head from being repaired, not the others.
type damagedVersionsError struct{ error }

func (e *damagedVersionsError) Unwrap() error { return e.error }

func damagedVersions(err error) error {
	if err == nil {
		return nil
	}
	return &damagedVersionsError{err}
}

func isDamagedVersions(err error) bool {
	var damaged *damagedVersionsError
	return errors.As(err, &damaged)
}

// headFindings are the heads that a reading of the store has found to be wrong.
type headFindings struct {
	of [headKinds]kindFindings
}

type kindFindings struct {
	stored *numberSet // the numbers of what is stored
	// wrong are the numbers of what has a wrong head, or may have. This is the one place that
	// says so for everything that has a number, whatever was found out about it and how often.
	wrong *numberSet
	found atomic.Int64
	// unnumbered: something is stored for which the dictionary has no number. Only this is
	// looked for once more (headRepairs.unnumbered).
	unnumbered atomic.Bool
	// oldRecords: there are version records with the name in their key.
	oldRecords atomic.Bool

	mu         sync.Mutex
	unreadable []uint64 // whose heads cannot be read
	damage     []byte   // the key of the first record that cannot be read
	err        error
}

func newHeadFindings(ids *idDictionary) *headFindings {
	f := &headFindings{}
	nodes, relationships := ids.numberRanges()
	for kind, highest := range [headKinds]uint64{nodes, relationships} {
		f.of[kind].stored, f.of[kind].wrong = newNumberSet(highest), newNumberSet(highest)
	}
	return f
}

// release gives back what only the reading needed.
func (f *headFindings) release() {
	for kind := range f.of {
		f.of[kind].stored = nil
	}
}

func (f *kindFindings) exists(number uint64, known bool) {
	if !known {
		f.unnumbered.Store(true)
		return
	}
	f.stored.add(number)
}

func (f *kindFindings) suspect(number uint64) {
	if f.wrong.add(number) {
		f.found.Add(1)
	}
}

func (f *kindFindings) cannotRead(number uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unreadable = append(f.unreadable, number)
}

// fail keeps the error of the first record, in the order of the keys.
func (f *kindFindings) fail(record []byte, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil || bytes.Compare(record, f.damage) < 0 {
		f.damage, f.err = bytes.Clone(record), err
	}
}

// headComparison goes through the numbers of one part of the heads, and at the same time
// through what is stored and through the version records. Of the records only those from the
// version of the head on decide, and mostly there is none. So a long history is not gone
// through: after a few records the reading goes to the version of the head at once.
type headComparison struct {
	b       *BadgerEngine
	txn     *badger.Txn
	kind    headKind
	found   *kindFindings
	records *badger.Iterator
	to      []byte // the first record key that belongs to the next part, nil in the last
	end     uint64 // its number
	at      uint64 // the first number that is still to be compared
	prefix  []byte // of the records of the number at hand
	cancel  bulkReadCancellation
}

// newHeadComparison begins at the start of the part. Its keys are those of heads with the
// whole number, or the prefix alone.
func (r *storeReading) newHeadComparison(txn *badger.Txn, kind headKind, part storedKeyPart) *headComparison {
	c := &headComparison{b: r.b, txn: txn, kind: kind, found: &r.heads.of[kind]}
	from := append([]byte{kind.records()}, part.from[1:]...)
	if len(from) == 1+8 {
		c.at = binary.BigEndian.Uint64(from[1:])
	}
	if part.to != nil {
		c.to = append([]byte{kind.records()}, part.to[1:]...)
		c.end = binary.BigEndian.Uint64(c.to[1:])
	}
	c.records = txn.NewIterator(badgerPrefixIteratorOptions(from[:1]))
	c.records.Seek(from)
	return c
}

func (c *headComparison) close() { c.records.Close() }

// head compares the next head, after everything before it that has none.
func (c *headComparison) head(ctx context.Context, number uint64, head MVCCHead, state headState) error {
	if err := c.headless(ctx, number, true); err != nil {
		return err
	}
	return c.compare(ctx, number, head, state)
}

// rest compares everything behind the last head of the part.
func (c *headComparison) rest(ctx context.Context) error {
	return c.headless(ctx, c.end, c.to != nil)
}

// headless compares everything below the number, if there is one, that is stored or has
// version records.
func (c *headComparison) headless(ctx context.Context, below uint64, bounded bool) error {
	if !bounded {
		below = anyNumber
	}
	for {
		number, some, err := c.nextRecorded(ctx)
		if err != nil {
			return err
		}
		// What is stored is looked for up to the next record only. Behind it the next round
		// looks, or that of the next head.
		limit := below
		if some = some && number < below; some {
			limit = number
		}
		if stored, ok := c.found.stored.from(c.at, limit); ok {
			number, some = stored, true
		}
		if !some {
			return nil
		}
		if err := c.compare(ctx, number, MVCCHead{}, headMissing); err != nil {
			return err
		}
	}
}

// nextRecorded is the number of the next version record of something that the dictionary
// knows.
func (c *headComparison) nextRecorded(ctx context.Context) (uint64, bool, error) {
	for ; c.records.ValidForPrefix([]byte{c.kind.records()}); c.records.Next() {
		if err := c.cancel.check(ctx); err != nil {
			return 0, false, err
		}
		key := c.records.Item().Key()
		if c.to != nil && bytes.Compare(key, c.to) >= 0 {
			break
		}
		if len(key) != 1+8+16 {
			c.oldRecord(key)
			continue
		}
		number := binary.BigEndian.Uint64(key[1:])
		if _, known := c.kind.idOf(c.b.idDict, number); known {
			return number, true, nil
		}
	}
	return 0, false, nil
}

// oldRecord is a version record with the name in its key instead of the number. It does
// not lie beside the others, so the repair looks at everything there is.
func (c *headComparison) oldRecord(key []byte) {
	id, _, err := c.kind.recordID(c.b, key)
	if err != nil {
		c.found.fail(key, err)
		return
	}
	c.found.oldRecords.Store(true)
	if number, known := c.kind.numberOf(c.b.idDict, id); known {
		c.found.suspect(number)
	}
}

func (c *headComparison) compare(ctx context.Context, number uint64, head MVCCHead, state headState) error {
	if err := c.cancel.check(ctx); err != nil {
		return err
	}
	if number+1 > c.at {
		c.at = number + 1
	}
	versions := storedVersions{stored: c.found.stored.has(number), head: head, headState: state}
	c.prefix = binary.BigEndian.AppendUint64(append(c.prefix[:0], c.kind.records()), number)
	if err := c.recordsFrom(&versions); err != nil {
		return err
	}
	if versions.stored {
		// What a wrong one becomes is found out when it is repaired.
		if !versions.rightForStored() {
			c.found.suspect(number)
		}
		return nil
	}
	repair, _, err := versions.repair(func(record []byte) (recordedVersion, error) {
		return c.kind.newest(c.b, c.txn, "", false, record)
	})
	if err != nil {
		if !isDamagedVersions(err) {
			return err
		}
		id, _ := c.kind.idOf(c.b.idDict, number)
		c.found.fail(versions.lastRecord, fmt.Errorf("newest version record of %s %q: %w", c.kind, id, err))
		return nil
	}
	if repair != headIsRight {
		c.found.suspect(number)
	}
	return nil
}

// recordSteps is how many records are passed one by one before the reading goes to a place
// directly. They lie next to each other, so passing about as many takes no longer than
// fetching what lies at another place.
const recordSteps = 128

// recordsFrom takes the records of the number at hand that are not older than its head, and
// leaves the reading behind them all. If there is no head that can be read, or if something
// is stored, one of them is enough.
func (c *headComparison) recordsFrom(versions *storedVersions) error {
	if !c.records.ValidForPrefix(c.prefix) {
		return nil
	}
	head := append(bytes.Clone(c.prefix), encodeMVCCSortVersion(versions.head.Version)...)
	for older := 0; versions.headState == headRead && c.records.ValidForPrefix(c.prefix) && bytes.Compare(c.records.Item().Key(), head) < 0; older++ {
		if older == recordSteps {
			c.records.Seek(head)
			break
		}
		c.records.Next()
	}
	for passed := 0; c.records.ValidForPrefix(c.prefix); passed++ {
		enough := versions.recorded && (versions.stored || versions.headState != headRead)
		if enough && passed >= recordSteps {
			c.records.Seek(append(bytes.Clone(c.prefix), bytes.Repeat([]byte{0xff}, 17)...))
			return nil
		}
		if key := c.records.Item().Key(); !enough && len(key) == 1+8+16 {
			if err := versions.record(key); err != nil {
				return err
			}
		}
		c.records.Next()
	}
	return nil
}
