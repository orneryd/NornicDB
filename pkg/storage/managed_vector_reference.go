package storage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"

	"github.com/orneryd/nornicdb/pkg/config"
)

// managedVectorReference names the exact coordinates omitted from one semantic
// UPDATE. Metadata remains complete in the update. Change is its zero-based
// operation index, so references never depend on map iteration order.
type managedVectorReference struct {
	Change uint32
	Digest [sha256.Size]byte
}

// The snapshot proof needs a conservative record of nodes whose managed
// image changed after its cut. Four independent positions in the already
// hashed identity bound this filter to 1 MiB per active journal, regardless
// of how many distinct nodes an embedding burst acknowledges. A false
// positive writes an extra full anchor; a false negative is impossible.
const walManagedVectorDirtyBytes = 1 << 20

type walManagedVectorDirtyFilter struct {
	bits [walManagedVectorDirtyBytes]byte
}

func (f *walManagedVectorDirtyFilter) mark(identity [sha256.Size]byte) {
	for i := 0; i < 4; i++ {
		bit := binary.LittleEndian.Uint32(identity[i*4:]) & (walManagedVectorDirtyBytes*8 - 1)
		f.bits[bit/8] |= 1 << (bit % 8)
	}
}

func (f *walManagedVectorDirtyFilter) contains(identity [sha256.Size]byte) bool {
	if f == nil {
		return false
	}
	for i := 0; i < 4; i++ {
		bit := binary.LittleEndian.Uint32(identity[i*4:]) & (walManagedVectorDirtyBytes*8 - 1)
		if f.bits[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

// managedVectorFingerprint identifies coordinates by float bits and array
// shape. It does not identify embedding metadata: the semantic record carries
// that metadata in full. Nil and empty arrays, chunk boundaries, signed zero
// and NaN payloads remain distinct. Cancellation is checked between bounded
// blocks, independently of the size of one vector.
func managedVectorFingerprint(ctx context.Context, chunks [][]float32) ([sha256.Size]byte, error) {
	var result [sha256.Size]byte
	if err := ctx.Err(); err != nil {
		return result, err
	}
	digest := sha256.New()
	_, _ = digest.Write([]byte("nornicdb/managed-vector-image/v1\x00"))
	var header [9]byte
	if chunks != nil {
		header[0] = 1
	}
	binary.LittleEndian.PutUint64(header[1:], uint64(len(chunks)))
	_, _ = digest.Write(header[:])
	var block [4096]byte
	for _, chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		header[0] = 0
		if chunk != nil {
			header[0] = 1
		}
		binary.LittleEndian.PutUint64(header[1:], uint64(len(chunk)))
		_, _ = digest.Write(header[:])
		for start := 0; start < len(chunk); {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			count := min(len(chunk)-start, len(block)/4)
			for offset, value := range chunk[start : start+count] {
				binary.LittleEndian.PutUint32(block[offset*4:], math.Float32bits(value))
			}
			_, _ = digest.Write(block[:count*4])
			start += count
		}
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	digest.Sum(result[:0])
	return result, nil
}

// walManagedAnchorCache is bounded proof reuse, not recovery authority. A miss
// causes a new complete anchor before any reference is emitted. Hash keys avoid
// retaining caller ID strings. The WAL mutex owns every access; no entity,
// vector slice, property value or variable-size backing array is retained.
const (
	walManagedAnchorCacheSlots = 64
	walManagedAnchorBuckets    = 64
)

type walManagedAnchorSlot struct {
	identity   [sha256.Size]byte
	digest     [sha256.Size]byte
	generation uint64
	valid      bool
}

// Choose a bucket with bits from the hashed node identity. An identity
// still needs a complete match. A busy bucket cannot evict unrelated
// proofs, and an idle WAL pays only for the pointers.
type walManagedAnchorCache struct {
	buckets    [walManagedAnchorBuckets]*walManagedAnchorBucket
	auditEpoch [walManagedAnchorBuckets]uint64
}

type walManagedAnchorBucket struct {
	slots [walManagedAnchorCacheSlots]walManagedAnchorSlot
	next  uint8
}

func (c *walManagedAnchorCache) contains(identity, digest [sha256.Size]byte, generation uint64) bool {
	cache := c.buckets[identity[sha256.Size-1]%walManagedAnchorBuckets]
	if cache == nil {
		return false
	}
	for index := range cache.slots {
		slot := &cache.slots[index]
		if slot.valid && slot.identity == identity && slot.generation == generation && slot.digest == digest {
			return true
		}
	}
	return false
}

func (c *walManagedAnchorCache) remember(identity, digest [sha256.Size]byte, generation uint64) {
	slot := &c.buckets[identity[sha256.Size-1]%walManagedAnchorBuckets]
	if *slot == nil {
		*slot = new(walManagedAnchorBucket)
	}
	cache := *slot
	for index := range cache.slots {
		if cache.slots[index].valid && cache.slots[index].identity == identity {
			cache.slots[index] = walManagedAnchorSlot{identity: identity, digest: digest, generation: generation, valid: true}
			return
		}
	}
	cache.slots[cache.next] = walManagedAnchorSlot{identity: identity, digest: digest, generation: generation, valid: true}
	cache.next = (cache.next + 1) % walManagedAnchorCacheSlots
}

// invalidate removes only the audited node's proof. Embedding a different
// node cannot make this node's already durable anchor disappear from the WAL.
func (c *walManagedAnchorCache) invalidate(identity [sha256.Size]byte) {
	bucket := identity[sha256.Size-1] % walManagedAnchorBuckets
	c.auditEpoch[bucket]++
	cache := c.buckets[bucket]
	if cache == nil {
		return
	}
	for index := range cache.slots {
		if cache.slots[index].valid && cache.slots[index].identity == identity {
			cache.slots[index] = walManagedAnchorSlot{}
			return
		}
	}
}

// retainProof observes only WAL records newer than a snapshot cut while the
// truncation preflight is already visiting them. Audits invalidate earlier
// anchors in that retained tail; a later v2 anchor restores the proof.
func (c *walManagedAnchorCache) retainProof(entry *WALEntry) {
	if entry == nil {
		return
	}
	switch entry.Operation {
	case OpUpdateEmbedding:
		identities, count, named := managedVectorAuditIdentities(entry)
		if !named {
			*c = walManagedAnchorCache{}
			return
		}
		for i := 0; i < count; i++ {
			c.invalidate(identities[i])
		}
	case opManagedVectorAnchor:
		var proof walManagedVectorAnchorProofPayload
		if decodeRecoveryPayload(entry.Data, &proof) == nil && proof.Version == managedVectorAnchorProofVersion &&
			proof.ProofIdentity != ([sha256.Size]byte{}) && proof.ProofDigest != ([sha256.Size]byte{}) {
			c.remember(proof.ProofIdentity, proof.ProofDigest, 0)
		}
	}
}

func (c *walManagedAnchorCache) rebase(generation uint64) {
	for _, bucket := range c.buckets {
		if bucket == nil {
			continue
		}
		for index := range bucket.slots {
			if bucket.slots[index].valid {
				bucket.slots[index].generation = generation
			}
		}
	}
}

// ManagedVectorReferences carries validated predecessor image references from
// a decoded transaction into accepted staging. A predecessor is recoverable
// from a full WAL anchor or a completed snapshot and its following WAL. Its
// zero value means full images. Callers cannot construct arbitrary references.
type ManagedVectorReferences struct{ entries []managedVectorReference }

// recordManagedVectorSnapshot enables snapshot-backed predecessor references
// only after the snapshot is durable and the covered WAL has been retired.
// Named embedding audits racing the snapshot dirty only their own images.
// An opaque audit leaves the proof unavailable and a full anchor is the safe
// fallback. Older manifests have no marker and continue using anchors.
func (w *WAL) recordManagedVectorSnapshot(ctx context.Context, path string, sequence, generationBefore uint64) error {
	if sequence == 0 {
		return nil
	}
	actual, err := ReadSnapshotSequenceWithKey(ctx, path, w.snapshotKey)
	if err != nil {
		return err
	}
	if actual != sequence {
		return fmt.Errorf("wal: snapshot vector proof sequence %d differs from completed snapshot %d: %w", sequence, actual, ErrInvalidData)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	current := w.managedVectorGeneration.Load()
	var dirty *walManagedVectorDirtyFilter
	if current != generationBefore+1 {
		// The snapshot's pinned cut predates one or more embedding audits.
		// Reconstruct their exact node identities from the retained tail
		// under the WAL lock. An opaque audit cannot authorize any snapshot
		// reference; a named audit dirties only its own image. This pass is
		// needed only when a worker raced snapshot serialization.
		if err := w.syncLocked(); err != nil {
			return fmt.Errorf("wal: cannot flush post-snapshot vector audits: %w", err)
		}
		opaque := false
		if err := w.visitManagedVectorTailLocked(ctx, sequence, func(entry WALEntry) error {
			if entry.Operation != OpUpdateEmbedding {
				return nil
			}
			identities, count, named := managedVectorAuditIdentities(&entry)
			if !named {
				opaque = true
				return nil
			}
			if dirty == nil {
				dirty = new(walManagedVectorDirtyFilter)
			}
			for i := 0; i < count; i++ {
				dirty.mark(identities[i])
			}
			return nil
		}); err != nil {
			return fmt.Errorf("wal: cannot establish post-snapshot vector audits: %w", err)
		}
		if opaque {
			w.walLog.Warn("managed vector snapshot proof unavailable after an opaque audit", "snapshot_sequence", sequence)
			return nil
		}
	}
	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return err
	}
	if max(manifest.RetiredThrough, manifest.SnapshotCoveredThrough) > sequence {
		// A newer retirement won while this snapshot was being finalized.
		// Its missing journal prefix cannot be certified by the older file.
		return nil
	}
	if max(manifest.RetiredThrough, manifest.SnapshotCoveredThrough) < sequence {
		return fmt.Errorf("wal: snapshot vector proof is not a retired WAL cut: %w", ErrInvalidData)
	}
	name := filepath.Base(path)
	manifest.ManagedVectorSnapshotSequence = sequence
	manifest.ManagedVectorSnapshotName = name
	if _, err := accessWALManifest(w.config.Dir, walPublishManifest, manifest); err != nil {
		return err
	}
	w.managedVectorSnapshotSequence = sequence
	w.managedVectorSnapshotName = name
	w.managedVectorSnapshotCandidate = true
	w.managedVectorSnapshotReady = true
	w.managedVectorSnapshotDirty = dirty
	return nil
}

// activateManagedVectorSnapshot checks the saved recovery artifact before a
// reopened journal can use its persisted proof. A missing, renamed or wrong
// snapshot simply falls back to a full anchor for new writes.
func (w *WAL) activateManagedVectorSnapshot(ctx context.Context, dir string) {
	w.mu.Lock()
	sequence, name := w.managedVectorSnapshotSequence, w.managedVectorSnapshotName
	candidate := w.managedVectorSnapshotCandidate
	w.mu.Unlock()
	if !candidate || name == "" || filepath.Base(name) != name {
		return
	}
	actual, err := ReadSnapshotSequenceWithKey(ctx, filepath.Join(dir, name), w.snapshotKey)
	if err != nil || actual != sequence {
		return
	}
	w.mu.Lock()
	if w.managedVectorSnapshotCandidate && w.managedVectorSnapshotSequence == sequence && w.managedVectorSnapshotName == name {
		w.managedVectorSnapshotReady = true
	}
	w.mu.Unlock()
}

// managedReferences proves the predecessor for every image a transaction
// omits and returns the references its record can carry instead of those
// coordinates. It journals a full anchor when no completed snapshot covers
// the image.
//
// The anchors of one call go through the anchor batch owner
// (managedVectorAnchorBatch): prepared by the anchor's canonical preparation
// owner, numbered, framed and written by the journal's batch writer in bounded
// batches, and committed before this call returns. A reference is emitted only
// when its predecessor is durable in the journal or a completed recovery
// snapshot. No proof of an anchor reaches the cache before it is on disk.
//
// Later updates of the same node may use the committed predecessor's anchor
// when their coordinates still match its fingerprint. Each update keeps its
// own properties and any coordinates that differ from the anchored image.
func (w *WAL) managedReferences(ctx context.Context, operations []Operation, admission func() error) (ManagedVectorReferences, error) {
	return w.managedReferencesWithFrame(ctx, operations, admission, nil)
}

func (w *WAL) managedReferencesWithFrame(ctx context.Context, operations []Operation, admission func() error, frame func(int) []byte) (ManagedVectorReferences, error) {
	var references ManagedVectorReferences
	if !config.IsWALEnabled() {
		return references, nil
	}
	checkedAdmission := false
	anchors := w.newManagedVectorAnchorBatch()
	anchors.borrowFrame = frame
	// Index existing proofs only when a staged update needs one. A commit with
	// one update per node keeps the existing anchor path and allocation cost.
	var anchoredImages map[NodeID][sha256.Size]byte
	for index := range operations {
		operation := &operations[index]
		if operation.Type != OpUpdateNode || operation.Node == nil || operation.OldNode == nil || len(operation.Node.ChunkEmbeddings) == 0 {
			continue
		}
		if !operation.nodeAnchorEligible {
			if len(references.entries) == 0 {
				continue
			}
			if anchoredImages == nil {
				anchoredImages = make(map[NodeID][sha256.Size]byte, len(references.entries))
				for _, reference := range references.entries {
					anchoredImages[operations[reference.Change].Node.ID] = reference.Digest
				}
			}
			proof, anchored := anchoredImages[operation.Node.ID]
			if !anchored {
				continue
			}
			digest, err := managedVectorFingerprint(ctx, operation.Node.ChunkEmbeddings)
			if err != nil {
				anchors.discard()
				return ManagedVectorReferences{}, err
			}
			if digest != proof {
				continue
			}
			references.entries = append(references.entries, managedVectorReference{Change: uint32(index), Digest: digest})
			continue
		}
		before, err := managedVectorFingerprint(ctx, operation.OldNode.ChunkEmbeddings)
		if err != nil {
			anchors.discard()
			return ManagedVectorReferences{}, err
		}
		after, err := managedVectorFingerprint(ctx, operation.Node.ChunkEmbeddings)
		if err != nil {
			anchors.discard()
			return ManagedVectorReferences{}, err
		}
		if before != after {
			continue
		}
		// Removing vectors must not skip admission formerly triggered by the
		// full record's size. Validate the complete replay image before even an
		// anchor is appended, through the existing native admission owner.
		if !checkedAdmission {
			if err := admission(); err != nil {
				anchors.discard()
				return ManagedVectorReferences{}, err
			}
			checkedAdmission = true
		}
		identity := sha256.Sum256([]byte(operation.Node.ID))
		anchored, err := anchors.anchored(ctx, operation.OldNode, identity, before)
		if err != nil {
			anchors.discard()
			return ManagedVectorReferences{}, err
		}
		if !anchored {
			continue
		}
		if anchoredImages != nil {
			anchoredImages[operation.Node.ID] = before
		}
		references.entries = append(references.entries, managedVectorReference{Change: uint32(index), Digest: before})
	}
	// Every anchor an emitted reference relies on is durable before the
	// reference leaves this owner.
	if err := anchors.flush(ctx); err != nil {
		return ManagedVectorReferences{}, err
	}
	return references, nil
}

// resolve binds omitted coordinates only to the exact predecessor visible in
// this accepted transaction. Receipt observation happens before this call, so a
// duplicate replay never needs an image already replaced by the same command.
//
// The whole sequence resolves against the transaction's committed predecessor,
// before any operation is staged: every reference names the coordinates the
// store held before the command, so several updates of one node in the same
// command that carry that same image each bind it, and each keeps its own
// properties.
func (references ManagedVectorReferences) resolve(ctx context.Context, tx *BadgerTransaction, operations []Operation) ([]Operation, error) {
	if len(references.entries) == 0 {
		return operations, nil
	}
	resolved := append([]Operation(nil), operations...)
	for _, reference := range references.entries {
		if int(reference.Change) >= len(resolved) {
			return nil, ErrInvalidData
		}
		operation := &resolved[reference.Change]
		if operation.Type != OpUpdateNode || operation.Node == nil || operation.Node.ChunkEmbeddings != nil {
			return nil, ErrInvalidData
		}
		predecessor, err := tx.GetNode(ctx, operation.Node.ID)
		if err != nil {
			return nil, fmt.Errorf("WAL vector predecessor %q: %w", operation.Node.ID, err)
		}
		digest, err := managedVectorFingerprint(ctx, predecessor.ChunkEmbeddings)
		if err != nil {
			return nil, err
		}
		if digest != reference.Digest {
			return nil, fmt.Errorf("WAL vector predecessor %q does not match its recorded image: %w", operation.Node.ID, ErrInvalidData)
		}
		image := *operation.Node
		image.ChunkEmbeddings = predecessor.ChunkEmbeddings
		operation.Node = &image
	}
	return resolved, nil
}
