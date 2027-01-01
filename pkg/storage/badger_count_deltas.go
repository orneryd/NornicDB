package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/pkg/util"
)

// errMalformedDerivedCount marks a persisted base count that cannot be
// decoded. Readers repair the pair from authoritative state and retry, as the
// pre-delta read-modify-write path did (PR #1043 item #2).
var errMalformedDerivedCount = errors.New("derived count value malformed")

// Derived-count delta keys (PR #1043 write-path item #2).
//
// Label and edge-type counts are derived data: instead of one
// read-modify-write count key per label under a global mutex (which was 99%
// of durable-path lock wait), every committed delta is appended as its own
// unique key in the same transaction as the write that justifies it. Blind
// appends never conflict, so concurrent commits to any labels and types
// proceed without a count mutex. Reads sum the base count plus the deltas
// visible in their snapshot; folds collapse deltas back into the base.
//
// Delta keys are unique via an engine-local monotonic suffix. Folding at
// engine open removes every persisted delta before new writes, so suffix
// reuse across restarts cannot collide.

const countDeltaFoldThreshold = 64

// countDeltaKeySize includes the two prefix bytes, separators and version suffix.
func countDeltaKeySize(namespace, name string) int {
	return 12 + len(namespace) + len(name)
}

func countDeltaKey(kind byte, namespace, name string, suffix uint64) []byte {
	key := make([]byte, 0, util.SafePreallocCap(countDeltaKeySize(namespace, name)))
	key = append(key, prefixMVCCMeta, kind)
	key = append(key, namespace...)
	key = append(key, 0)
	key = append(key, name...)
	key = append(key, 0)
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], suffix)
	return append(key, buf[:]...)
}

// countDeltaPrefixFor returns the iteration prefix of every delta of one
// namespace/name pair.
func countDeltaPrefixFor(kind byte, namespace, name string) []byte {
	key := make([]byte, 0, util.SafePreallocSum(3, len(namespace), len(name)))
	key = append(key, prefixMVCCMeta, kind)
	key = append(key, namespace...)
	key = append(key, 0)
	key = append(key, name...)
	return append(key, 0)
}

// countDeltaAllPrefix returns the iteration prefix of every delta of one
// kind across all namespaces and names.
func countDeltaAllPrefix(kind byte) []byte {
	return []byte{prefixMVCCMeta, kind}
}

// countDeltaNamespacePrefix returns the iteration prefix of every delta of
// one kind in one namespace (the trailing separator excludes namespaces that
// are string prefixes of this one).
func countDeltaNamespacePrefix(kind byte, namespace string) []byte {
	key := make([]byte, 0, util.SafePreallocSum(3, len(namespace)))
	key = append(key, prefixMVCCMeta, kind)
	key = append(key, namespace...)
	return append(key, 0)
}

// countDeltaKindLabel / countDeltaKindEdgeType are the second bytes of the
// delta keys, kept distinct from the base count keys.
const (
	countDeltaKindLabel    = prefixMVCCMetaLabelCountDelta
	countDeltaKindEdgeType = prefixMVCCMetaEdgeTypeCountDelta
)

func encodeCountDelta(delta int64) []byte {
	return encodeDerivedCount(delta)
}

func decodeCountDelta(val []byte) (int64, error) {
	return decodeDerivedCount(val)
}

// sumCountDeltasInTxn sums the persisted deltas of one namespace/name pair
// visible in txn.
// Author: storage-format-owners lane (Codex), 1 November 2026.
func sumCountDeltasInTxn(ctx context.Context, txn *badger.Txn, kind byte, namespace, name string) (int64, int, error) {
	prefix := countDeltaPrefixFor(kind, namespace, name)
	var total int64
	var seen int
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()
	var cancel bulkReadCancellation
	for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
		if err := cancel.check(ctx); err != nil {
			return 0, seen, err
		}
		seen++
		if err := it.Item().Value(func(val []byte) error {
			delta, decodeErr := decodeCountDelta(val)
			if decodeErr != nil {
				return decodeErr
			}
			total += delta
			return nil
		}); err != nil {
			return 0, seen, err
		}
	}
	return total, seen, nil
}

// sumCountDeltasByNamesInTxn sums the persisted deltas of one kind for the
// names the filter accepts (a label or an edge type) across all namespaces
// visible in txn.
func sumCountDeltasByNamesInTxn(ctx context.Context, txn *badger.Txn, kind byte, wanted func(namespaceLabel) bool) (int64, error) {
	var total int64
	prefix := countDeltaAllPrefix(kind)
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()
	var cancel bulkReadCancellation
	for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
		if err := cancel.check(ctx); err != nil {
			return 0, err
		}
		candidate, ok := countDeltaLabelKeyParts(it.Item().Key())
		if !ok || !wanted(candidate) {
			continue
		}
		if err := it.Item().Value(func(val []byte) error {
			delta, decodeErr := decodeCountDelta(val)
			if decodeErr != nil {
				return decodeErr
			}
			total += delta
			return nil
		}); err != nil {
			return 0, err
		}
	}
	return total, nil
}

// countDeltaLabelKeyParts splits one persisted delta key into its
// (namespace, name) pair.
func countDeltaLabelKeyParts(key []byte) (namespaceLabel, bool) {
	namespace, name, ok := countDeltaKeyParts(key)
	if !ok {
		return namespaceLabel{}, false
	}
	return namespaceLabel{namespace: namespace, label: name}, true
}

// hasAnyCountDeltasInDB reports whether any persisted delta of one kind
// exists. It lets open- and close-time folding skip opening an update
// transaction (and the tail hook it fires) when there is nothing to fold.
func (b *BadgerEngine) hasAnyCountDeltasInDB(kind byte) (bool, error) {
	var found bool
	err := b.db.View(func(txn *badger.Txn) error {
		prefix := countDeltaAllPrefix(kind)
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		it.Rewind()
		if it.ValidForPrefix(prefix) {
			found = true
		}
		return nil
	})
	return found, err
}

// countDeltaFoldChunk bounds how many delta keys one fold transaction may
// touch, so a large backlog (a single-statement corpus replay leaves one
// delta key per commit, hundreds of thousands for one label or type) never
// overflows one Badger batch (ErrTxnTooBig).
const countDeltaFoldChunk = 10000

// countDeltaKeyParts splits a delta key of one kind into its namespace and
// name. ok is false for a malformed key.
func countDeltaKeyParts(key []byte) (namespace, name string, ok bool) {
	if len(key) < 3 {
		return "", "", false
	}
	sep := bytesIndexByte(key[2:], 0)
	if sep < 0 {
		return "", "", false
	}
	nameSep := bytesIndexByte(key[2+sep+1:], 0)
	if nameSep < 0 {
		return "", "", false
	}
	return string(key[2 : 2+sep]), string(key[2+sep+1 : 2+sep+1+nameSep]), true
}

// countFoldSource selects the lifecycle owner of a count fold. The zero
// value uses normal engine admission; a supplied database is owned by Close
// or Restore, with held selecting Restore's already-acquired database hold.
type countFoldSource struct {
	db   *managedBadgerDB
	held bool
}

// foldCountDeltaKeys folds one bounded set of delta keys into their base keys
// in one transaction under source lifecycle ownership. Each chunk atomically
// sums and deletes exactly the keys it was handed and adds the sums to the base
// keys, so a crash between chunks leaves the remaining deltas to fold at the
// next open (or the next read past the fold threshold). Keys are collected
// up front, so a delta appended by a concurrent commit after collection is
// never deleted without being summed.
//
// ctx is the fold phase that owns this fold and is handed to whichever
// admission owner source selects, so a fold that stops at admission writes
// nothing and leaves every delta key to the next fold.
func (b *BadgerEngine) foldCountDeltaKeys(ctx context.Context, source countFoldSource, baseKey func(string, string) []byte, keys [][]byte) error {
	sums := make(map[namespaceLabel]int64)
	write := func(txn *badger.Txn) error {
		for _, key := range keys {
			ns, name, ok := countDeltaKeyParts(key)
			if !ok {
				continue
			}
			item, err := txn.Get(key)
			if err == badger.ErrKeyNotFound {
				continue
			}
			if err != nil {
				return err
			}
			var delta int64
			if err := item.Value(func(val []byte) error {
				var decodeErr error
				delta, decodeErr = decodeCountDelta(val)
				return decodeErr
			}); err != nil {
				return err
			}
			sums[namespaceLabel{namespace: ns, label: name}] += delta
			if err := txn.Delete(key); err != nil {
				return err
			}
		}
		for p, sum := range sums {
			if sum == 0 {
				continue
			}
			base, err := readDerivedCountInTxn(txn, baseKey(p.namespace, p.label))
			if err != nil {
				return err
			}
			next := base + sum
			if next < 0 {
				return fmt.Errorf("derived count underflow for %s:%s", p.namespace, p.label)
			}
			if next == 0 {
				if err := txn.Delete(baseKey(p.namespace, p.label)); err != nil {
					return err
				}
			} else if err := txn.Set(baseKey(p.namespace, p.label), encodeDerivedCount(next)); err != nil {
				return err
			}
		}
		return nil
	}
	if source.db == nil {
		return b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true, counts: true}, write)
	}
	if source.held {
		return source.db.updateHeld(ctx, write)
	}
	return source.db.update(ctx, write, nil)
}

// foldCountDeltaKeysChunked folds keys in bounded transactions.
func (b *BadgerEngine) foldCountDeltaKeysChunked(ctx context.Context, source countFoldSource, baseKey func(string, string) []byte, keys [][]byte) error {
	for start := 0; start < len(keys); start += countDeltaFoldChunk {
		end := start + countDeltaFoldChunk
		if end > len(keys) {
			end = len(keys)
		}
		if err := b.foldCountDeltaKeys(ctx, source, baseKey, keys[start:end]); err != nil {
			return err
		}
	}
	return nil
}

// foldCountDeltasOn collapses the persisted deltas of one namespace/name pair
// (or every delta of one kind when namespace is empty) in bounded
// transactions. The same kernel selects normal engine admission, Restore
// ownership or the post-close database handle from source.
func (b *BadgerEngine) foldCountDeltasOn(ctx context.Context, source countFoldSource, kind byte, baseKey func(string, string) []byte, namespace, name string) error {
	var keys [][]byte
	view := b.withView
	if source.db != nil {
		view = source.db.View
		if source.held {
			view = source.db.viewHeld
		}
	}
	if err := view(func(txn *badger.Txn) error {
		var prefix []byte
		if namespace == "" {
			prefix = countDeltaAllPrefix(kind)
		} else {
			prefix = countDeltaPrefixFor(kind, namespace, name)
		}
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
			keys = append(keys, it.Item().KeyCopy(nil))
		}
		return nil
	}); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	return b.foldCountDeltaKeysChunked(ctx, source, baseKey, keys)
}

// foldCountDeltasChunked collapses the persisted deltas of one
// namespace/name pair in bounded transactions. It replaces the single-
// transaction fold for reads past the fold threshold, where a single pair
// may hold hundreds of thousands of deltas.
func (b *BadgerEngine) foldCountDeltasChunked(ctx context.Context, kind byte, baseKey func(string, string) []byte, namespace, name string) error {
	return b.foldCountDeltasOn(ctx, countFoldSource{}, kind, baseKey, namespace, name)
}

// discardCountDeltas removes every persisted delta of one kind in bounded
// transactions without folding it into its base count. The recovery completion
// owner uses it when the committed bodies, not the replayed delta set, are the
// accounting authority: a transported record carries entity bodies but no
// destination-local count deltas, so a semantic record replayed beside it
// appends deltas whose sibling deltas were never applied. That set cannot be
// folded (it underflows); the authoritative recount that follows supersedes it.
//
// Only one chunk of keys is held at a time and each chunk is deleted in its own
// metadata transaction, so the walk costs countDeltaFoldChunk keys of memory
// whatever the backlog is, and ctx is polled while the chunk is scanned. The
// walk resumes at the last key it deleted, so a chunk that fails to commit
// leaves its own keys and every later key for the next attempt, exactly as the
// chunked fold owner leaves the chunks it has not folded.
//
// Superseding a delta set is sound only where the recount that follows owns the
// count family: recovery completes on a quiescent destination, before it serves
// traffic, with no concurrent writer appending a delta this walk has already
// passed. That is the precondition here, not a claim of concurrent writer
// safety.
func (b *BadgerEngine) discardCountDeltas(ctx context.Context, kind byte) error {
	mu := b.namedCountMutex(kind)
	mu.Lock()
	defer mu.Unlock()
	var cursor []byte
	for {
		keys, err := b.countDeltaKeyChunkFrom(ctx, kind, cursor)
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return nil
		}
		if err := b.discardCountDeltaKeys(ctx, keys); err != nil {
			return err
		}
		cursor = keys[len(keys)-1]
	}
}

// countDeltaKeyChunkFrom reads at most countDeltaFoldChunk delta keys of one
// kind in key order, starting at cursor (the first delta of the kind when
// cursor is empty), and polls ctx while it scans.
func (b *BadgerEngine) countDeltaKeyChunkFrom(ctx context.Context, kind byte, cursor []byte) ([][]byte, error) {
	prefix := countDeltaAllPrefix(kind)
	var keys [][]byte
	var cancel bulkReadCancellation
	err := b.withView(func(txn *badger.Txn) error {
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		start := prefix
		if len(cursor) > 0 {
			start = cursor
		}
		for it.Seek(start); it.ValidForPrefix(prefix); it.Next() {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			keys = append(keys, it.Item().KeyCopy(nil))
			if len(keys) == countDeltaFoldChunk {
				return nil
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return keys, nil
}

// discardCountDeltaKeys deletes one bounded set of delta keys in one metadata
// transaction.
func (b *BadgerEngine) discardCountDeltaKeys(ctx context.Context, keys [][]byte) error {
	return b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true, counts: true}, func(txn *badger.Txn) error {
		for _, key := range keys {
			if err := txn.Delete(key); err != nil {
				return err
			}
		}
		return nil
	})
}

// foldRestoredCountDeltas folds every derived-count delta a restore loaded,
// past the restore's read hold.
func (b *BadgerEngine) foldRestoredCountDeltas(ctx context.Context, db *managedBadgerDB) error {
	b.labelCountWriteMu.Lock()
	err := b.foldCountDeltasOn(ctx, countFoldSource{db: db, held: true}, countDeltaKindLabel, labelCountKey, "", "")
	b.labelCountWriteMu.Unlock()
	if err != nil {
		return err
	}
	b.edgeTypeCountWriteMu.Lock()
	defer b.edgeTypeCountWriteMu.Unlock()
	return b.foldCountDeltasOn(ctx, countFoldSource{db: db, held: true}, countDeltaKindEdgeType, edgeTypeCountKey, "", "")
}

// readDerivedCountInTxn reads one persisted base count (0 when absent).
func readDerivedCountInTxn(txn *badger.Txn, key []byte) (int64, error) {
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var count int64
	if err := item.Value(func(val []byte) error {
		decoded, decodeErr := decodeDerivedCount(val)
		if decodeErr != nil {
			return fmt.Errorf("%w: %v", errMalformedDerivedCount, decodeErr)
		}
		count = decoded
		return nil
	}); err != nil {
		return 0, err
	}
	return count, nil
}

func bytesIndexByte(data []byte, needle byte) int {
	for i, c := range data {
		if c == needle {
			return i
		}
	}
	return -1
}
