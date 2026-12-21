package storage

import (
	"crypto/sha256"
	"hash/maphash"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/math/vector"
)

// What one transaction's embeddingChunkDecodes keeps is bounded whatever the
// node IDs: at most maxChunkDecodes entries, each one decoded vector of at most
// maxChunkDecodeValueBytes bytes (maxChunkDecodeValueBytes/4 values). An entry
// is found by an 8-byte hash of its chunk key; the key itself, which contains
// the node ID, is not kept. A decode that succeeds replaces the entry its key
// hash had with the new value, unless the value or its vector is beyond its
// size bound or the memo holds maxChunkDecodes other entries: then that entry
// is dropped and the value is not kept, so each later read of it decodes it
// again. The memo holds at most 192 MiB of vectors, plus its fixed-size
// digests and map, and about 40 MiB for 8,192 chunks of 1,024 values.
const (
	maxChunkDecodes          = 8192
	maxChunkDecodeValueBytes = 24 << 10
)

// chunkDecodeSeed hashes chunk keys for every memo of this process.
var chunkDecodeSeed = maphash.MakeSeed()

// embeddingChunkDecodes remembers the vectors one transaction decoded from
// stored chunk values (NOR-412, bug 35). An update's commit can read a
// node's separately stored chunks several times: the predecessor read of its
// write target, then the before and after images of the stored-entity
// captures, at preparation (always for a prepared commit, and for a buffered
// one when its namespace has a stored-entity observer) and at publication
// (when it has one). For a chunk the commit leaves as it is, each of those
// reads returns the same stored bytes.
//
// decode answers with a copy of an earlier vector only when the current
// stored value has the same SHA-256 digest. decodeEmbedding is a pure
// function of those bytes. Public images retain independent vectors; only
// the transaction's private predecessor can share its first decode with the
// memo. Two
// chunk keys with the same hash share one entry, so one can displace the
// other; that costs a read at most one decode. A SHA-256 digest of the stored
// bytes guards reuse without retaining a second full copy of every chunk.
// A nil *embeddingChunkDecodes decodes every value, as every read did before.
// The zero value is ready to use and allocates nothing until it keeps a
// value, so a commit that reads no chunk allocates nothing for it.
type embeddingChunkDecodes struct {
	mu        sync.Mutex
	byKeyHash map[uint64]decodedEmbeddingChunk
}

// decodeEveryChunkValue, set only by tests, makes every memo decode each
// value as every read did before it, so a test can compare what a commit
// produces with and without it.
var decodeEveryChunkValue atomic.Bool

// chunkDecodeObserved, set only by tests, is told of every value a memo
// decodes (reused false) and of every decode it saves (reused true).
var chunkDecodeObserved atomic.Pointer[func(reused bool)]

func observeChunkDecode(reused bool) {
	if observe := chunkDecodeObserved.Load(); observe != nil {
		(*observe)(reused)
	}
}

type decodedEmbeddingChunk struct {
	digest [sha256.Size]byte
	vector []float32
	// shared marks the write target's private predecessor. Its first decode
	// already belongs to that predecessor, so later images must copy it.
	shared bool
}

// decode returns decodeEmbedding(value) for the chunk value stored under key.
// The memo retains a digest, not the caller's value bytes.
func (d *embeddingChunkDecodes) decode(key, value []byte) ([]float32, error) {
	return d.decodeValue(key, value, retainOwnedChunk)
}

// decodeBorrowed accepts bytes valid only for the duration of a Badger Item
// callback. The memo retains only their digest when it keeps the vector.
func (d *embeddingChunkDecodes) decodeBorrowed(key, value []byte) ([]float32, error) {
	return d.decodeValue(key, value, retainBorrowedChunk)
}

type chunkDecodeMode uint8

const (
	retainBorrowedChunk chunkDecodeMode = iota
	retainOwnedChunk
	// retainPredecessorChunk lets the transaction's private write target and
	// the memo share the first decode. The memo never lends this vector to a
	// second mutable image.
	retainPredecessorChunk
	// takeFinalChunk transfers a matching memo entry to the final image.
	// A miss has no later capture to reuse its decoded vector.
	takeFinalChunk
)

func (d *embeddingChunkDecodes) decodeValue(key, value []byte, mode chunkDecodeMode) ([]float32, error) {
	if d == nil || decodeEveryChunkValue.Load() {
		return decodeEmbedding(value)
	}
	keyHash := maphash.Bytes(chunkDecodeSeed, key)
	d.mu.Lock()
	entry, found := d.byKeyHash[keyHash]
	if found && entry.digest == sha256.Sum256(value) {
		vector := entry.vector
		if mode == takeFinalChunk {
			delete(d.byKeyHash, keyHash)
		}
		if mode != takeFinalChunk || entry.shared {
			// Complete the copy before another reader can take and mutate it.
			vector = slices.Clone(vector)
		}
		d.mu.Unlock()
		observeChunkDecode(true)
		return vector, nil
	}
	d.mu.Unlock()
	vector, err := decodeEmbedding(value)
	if err != nil {
		return nil, err
	}
	observeChunkDecode(false)
	if mode == takeFinalChunk {
		return vector, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.byKeyHash, keyHash)
	if len(value) <= maxChunkDecodeValueBytes && len(vector) <= maxChunkDecodeValueBytes/4 && len(d.byKeyHash) < maxChunkDecodes {
		if d.byKeyHash == nil {
			d.byKeyHash = make(map[uint64]decodedEmbeddingChunk)
		}
		entryVector := vector
		if mode != retainPredecessorChunk {
			entryVector = slices.Clone(vector)
		}
		d.byKeyHash[keyHash] = decodedEmbeddingChunk{digest: sha256.Sum256(value), vector: entryVector, shared: mode == retainPredecessorChunk}
	}
	return vector, nil
}

// detachVerifiedChunks builds an independently mutable image of a complete
// range already verified at the capture's snapshot. The memo owns its vectors
// exclusively until removal. A hash collision or stale entry can supply storage
// only if every coordinate bit (including signed zero) equals the pinned image.
func (d *embeddingChunkDecodes) detachVerifiedChunks(id NodeID, pinned [][]float32) [][]float32 {
	owned := make([][]float32, len(pinned))
	for i, chunk := range pinned {
		if d != nil && len(chunk) <= maxChunkDecodeValueBytes/4 {
			key := maphash.Bytes(chunkDecodeSeed, embeddingKey(id, i))
			d.mu.Lock()
			entry, exists := d.byKeyHash[key]
			if exists && (entry.vector == nil) == (chunk == nil) && vector.EqualRaw(chunk, entry.vector) {
				delete(d.byKeyHash, key)
				d.mu.Unlock()
				owned[i] = entry.vector
				if entry.shared {
					owned[i] = slices.Clone(entry.vector)
				}
				continue
			}
			d.mu.Unlock()
		}
		owned[i] = slices.Clone(chunk)
	}
	return owned
}

// release drops every remembered value. The memo stays usable.
func (d *embeddingChunkDecodes) release() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.byKeyHash = nil
}
