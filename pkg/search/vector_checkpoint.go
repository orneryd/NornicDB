package search

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/internal/rowcodes"
	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A rejected derived checkpoint can be rebuilt. Operational errors retain
// their original cause and must not turn explicit disk storage into RAM.
var errVectorCheckpointRejected = errors.New("search: vector checkpoint rejected")

func rejectVectorCheckpoint(err error) error {
	return fmt.Errorf("%w: %w", errVectorCheckpointRejected, err)
}

func isRejectedCheckpoint(err error) bool {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) && !os.IsNotExist(pathErr) {
		return false // An operational error takes precedence over joined rejection.
	}
	return errors.Is(err, errVectorCheckpointRejected)
}

// vectorCheckpointCommit is the recoverable publication decision. All paths
// are derived from the configured base, never taken from disk metadata. The
// new metadata and, for a replacement, the new payload are durable BEFORE this
// record is published. Recovery completes that one decision before opening a
// payload. No shutdown/defer is needed to obtain a coherent pair after a crash.
type vectorCheckpointCommit struct {
	Version        int
	MetadataDigest string
	ReplacePayload bool
}

// vectorCheckpointHook is a package-test crash seam at the actual protocol
// boundaries. It does not provide an alternate writer or recovery path.
var vectorCheckpointHook func(string, string)

func vectorCheckpointBoundary(base, phase string) {
	if vectorCheckpointHook != nil {
		vectorCheckpointHook(base, phase)
	}
}

// vectorFileHasVectors reports whether the vector file at path holds more than its
// header: a store can have an empty one, opened for a relationship.
func vectorFileHasVectors(path string) bool {
	if path == "" {
		return false
	}
	info, err := security.RootedStat(path + ".vec")
	return err == nil && info.Size() > vecHeaderSize
}

func vectorMetadataDigest(meta VectorFileStoreMeta) (string, error) {
	meta.MetadataDigest = ""
	// The wire form omits empty containers, so an omitted optional field and a
	// present empty one must hash the same. Keys and ordered values stay
	// significant; this only removes nil/empty ambiguity from the digest.
	if len(meta.IDToOrdinal) == 0 {
		meta.IDToOrdinal = nil
	}
	if len(meta.NodeLabels) == 0 {
		meta.NodeLabels = nil
	}
	if len(meta.NodeTypes) == 0 {
		meta.NodeTypes = nil
	}
	if len(meta.NodeNamedVectors) == 0 {
		meta.NodeNamedVectors = nil
	}
	if len(meta.NodePropertyVectors) == 0 {
		meta.NodePropertyVectors = nil
	}
	if len(meta.NodeChunkVectors) == 0 {
		meta.NodeChunkVectors = nil
	}
	// The typed-state JSON owner sorts map keys, including nested association
	// maps. Label/chunk slices deliberately keep their semantic order.
	data, err := convert.PropertyJSON.MarshalState(meta)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func vectorPayloadDigest(file *os.File, size int64) (string, error) {
	if size < vecHeaderSize {
		return "", rejectVectorCheckpoint(fmt.Errorf("invalid vector payload length %d", size))
	}
	digest, n, err := checkpointStreamDigest(io.NewSectionReader(file, 0, size))
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return "", rejectVectorCheckpoint(err)
		}
		return "", err
	}
	if n != size {
		return "", rejectVectorCheckpoint(io.ErrUnexpectedEOF)
	}
	return digest, nil
}

func decodeVectorCheckpoint(path string, cipher *storage.SearchCheckpointCipher) (VectorFileStoreMeta, error) {
	var meta VectorFileStoreMeta
	f, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err != nil {
		return meta, err
	}
	err = decodeSearchCheckpoint(f.File, &meta, cipher)
	closeErr := f.Close()
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return meta, err
		}
		return meta, rejectVectorCheckpoint(err)
	}
	if closeErr != nil {
		return meta, closeErr
	}
	if meta.Version != vecFileVersion || meta.Dimensions <= 0 || meta.DataSlots < 0 {
		return meta, rejectVectorCheckpoint(fmt.Errorf("invalid vector metadata version/dimensions/slots: %d/%d/%d", meta.Version, meta.Dimensions, meta.DataSlots))
	}
	digest, err := vectorMetadataDigest(meta)
	if err != nil {
		return meta, rejectVectorCheckpoint(err)
	}
	if meta.MetadataDigest == "" || meta.MetadataDigest != digest || meta.PayloadDigest == "" {
		return meta, rejectVectorCheckpoint(errors.New("vector metadata integrity mismatch"))
	}
	seen := make(map[int64]struct{}, len(meta.IDToOrdinal))
	for id, ordinal := range meta.IDToOrdinal {
		if ordinal < 0 || ordinal >= meta.DataSlots {
			return meta, rejectVectorCheckpoint(fmt.Errorf("ordinal %d for %q outside %d slots", ordinal, id, meta.DataSlots))
		}
		if _, duplicate := seen[ordinal]; duplicate {
			return meta, rejectVectorCheckpoint(fmt.Errorf("duplicate vector ordinal %d", ordinal))
		}
		seen[ordinal] = struct{}{}
	}
	meta.rowLengths = openVectorRowLengths(meta.SealedRowLengths, meta.PayloadDigest, meta.DataSlots)
	meta.SealedRowLengths = nil
	return meta, nil
}

// publishVectorCheckpoint is the sole tuple publisher, used by Save,
// compaction and population relocation. Appends preserve every old committed
// slot, so a metadata-only publication need not copy that immutable prefix.
// Replacements stage the entire payload and use the same completion record.
func publishVectorCheckpoint(base string, meta *VectorFileStoreMeta, replacement bool, cipher *storage.SearchCheckpointCipher) error {
	digest, err := vectorMetadataDigest(*meta)
	if err != nil {
		return err
	}
	meta.MetadataDigest = digest
	meta.SealedRowLengths = meta.rowLengths.seal(meta.PayloadDigest)
	if err := writeSearchCheckpoint(base+".meta.next", meta, cipher); err != nil {
		return err
	}
	if err := storage.SyncDir(filepath.Dir(base)); err != nil {
		return err
	}
	vectorCheckpointBoundary(base, "prepared")
	decision := vectorCheckpointCommit{Version: 1, MetadataDigest: digest, ReplacePayload: replacement}
	if err := writeSearchCheckpoint(base+".checkpoint", &decision, cipher.For("vectors.checkpoint")); err != nil {
		return err
	}
	if err := storage.SyncDir(filepath.Dir(base)); err != nil {
		return err
	}
	vectorCheckpointBoundary(base, "decided")
	return recoverVectorCheckpoint(base, cipher)
}

func recoverVectorCheckpoint(base string, cipher *storage.SearchCheckpointCipher) error {
	f, err := security.OpenRootedFile(base+".checkpoint", os.O_RDONLY, 0)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var decision vectorCheckpointCommit
	err = decodeSearchCheckpoint(f.File, &decision, cipher.For("vectors.checkpoint"))
	closeErr := f.Close()
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return err
		}
		return rejectVectorCheckpoint(err)
	}
	if closeErr != nil {
		return closeErr
	}
	if decision.Version != 1 || decision.MetadataDigest == "" {
		return rejectVectorCheckpoint(errors.New("invalid vector publication decision"))
	}
	metaPath := base + ".meta.next"
	meta, err := decodeVectorCheckpoint(metaPath, cipher)
	if os.IsNotExist(err) {
		metaPath = base + ".meta"
		meta, err = decodeVectorCheckpoint(metaPath, cipher)
	}
	if err != nil {
		return err
	}
	if meta.MetadataDigest != decision.MetadataDigest {
		return rejectVectorCheckpoint(errors.New("vector publication metadata does not match decision"))
	}
	if decision.ReplacePayload {
		if _, err := security.RootedStat(base + ".vec.next"); err == nil {
			if err := security.RenameRootedFile(base+".vec.next", base+".vec"); err != nil {
				return err
			}
		} else if !os.IsNotExist(err) {
			return err
		}
	}
	vectorCheckpointBoundary(base, "payload")
	if err := storage.SyncDir(filepath.Dir(base)); err != nil {
		return err
	}
	// Load is still the sole installer. Recovery only verifies and completes
	// the already durable pair decision; it never installs an ordinal map.
	payload, err := security.OpenRootedFile(base+".vec", os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	size := vectorFileBytes(meta.DataSlots, meta.Dimensions, cipher)
	digest, readErr := vectorPayloadDigest(payload.File, size)
	err = errors.Join(readErr, payload.Close())
	if err != nil {
		return err
	}
	if digest != meta.PayloadDigest {
		return rejectVectorCheckpoint(errors.New("vector publication payload does not match metadata"))
	}
	if metaPath != base+".meta" {
		if err := security.RenameRootedFile(metaPath, base+".meta"); err != nil {
			return err
		}
	}
	vectorCheckpointBoundary(base, "metadata")
	if err := storage.SyncDir(filepath.Dir(base)); err != nil {
		return err
	}
	if err := security.RemoveRootedPath(base + ".checkpoint"); err != nil {
		return err
	}
	vectorCheckpointBoundary(base, "committed")
	return storage.SyncDir(filepath.Dir(base))
}

// content is what the codes of the vector file are tied to.
func (meta *VectorFileStoreMeta) content() rowcodes.Content {
	return rowcodes.ContentOf(meta.PayloadDigest, meta.DataSlots)
}

// publishContent publishes a content of the vector file, for a save as for a replacement, after
// it has named it to the codes that go with it. lost says that these cannot be used any more.
func (v *VectorFileStore) publishContent(base string, meta *VectorFileStoreMeta, replacement bool, codes *rowcodes.File, last rowcodes.Content) (lost, err error) {
	if codes != nil {
		lost = codes.Follow(last, meta.content())
	}
	return lost, publishVectorCheckpoint(base, meta, replacement, v.metadataCipher)
}

// noteContentLocked notes the committed content. The caller holds mu.
func (v *VectorFileStore) noteContentLocked(meta *VectorFileStoreMeta) {
	v.checkpointLoaded = true
	v.checkpointDigest = meta.MetadataDigest
	v.committed = meta.content()
}

// replaceCheckpointLocked publishes an already synced .vec.next and then
// switches the active handle and tuple together. checkpointMu, appendMu and mu
// are held.
// Independent read leases keep their old inode/mapping; no old bytes are
// truncated or rewritten. A failed publication is not usable for further
// writes and its prepared files remain available for constructor recovery.
// sameRows says that every row has the number that it had: then its code stays.
func (v *VectorFileStore) replaceCheckpointLocked(base string, meta VectorFileStoreMeta, sameRows bool) error {
	staged, err := security.OpenRootedFile(base+".vec.next", os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	meta.PayloadDigest, err = vectorPayloadDigest(staged.File, vectorFileBytes(meta.DataSlots, meta.Dimensions, v.metadataCipher))
	err = errors.Join(err, staged.Close())
	if err != nil {
		return err
	}
	if err := v.releaseQueryReadMapLocked(); err != nil {
		return err
	}
	// Portable file replacement cannot retain the active append handle.
	// Owned iteration handles/mappings keep their original file independently.
	if err := v.file.Close(); err != nil {
		return err
	}
	v.file = nil
	codes := v.codes
	if !sameRows {
		codes = nil
	}
	lost, err := v.publishContent(base, &meta, true, codes, v.committed)
	if lost != nil {
		v.loseRowCodesLocked(codes, lost)
	}
	if err != nil {
		v.publicationErr = err
		return err
	}
	file, err := security.OpenRootedFile(base+".vec", os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		v.publicationErr = err
		return err
	}
	v.file = file
	v.rowErr = v.newRowFailure()
	// A compacted file has its own header, and in an encrypted store its own
	// row key.
	if err := v.readHeader(); err != nil {
		v.publicationErr = err
		return err
	}
	v.vecPath, v.metaPath = base+".vec", base+".meta"
	if sameRows { // also of those that were replaced: a search under way asks for their keys
		v.noteContentLocked(&meta)
	} else {
		v.installCheckpointLocked(meta)
	}
	return nil
}

// relocateCheckpoint is used for both private population preparation and
// canonical population publication. It copies exact committed bytes, without
// decoding/normalizing vectors or moving metadata independently. A sealed file
// keeps its header and with it its row key: nonces are random, so appends to
// the copy never repeat one.
//
// The codes of the vectors are not copied but moved: a build that is cut off makes the
// vector file anew, and with it the codes.
func (v *VectorFileStore) relocateCheckpoint(base string) error {
	v.checkpointMu.Lock()
	defer v.checkpointMu.Unlock()
	v.appendMu.Lock()
	defer v.appendMu.Unlock()
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.checkpointHealthLocked(); err != nil {
		return err
	}
	tables, err := v.nodeTablesLocked()
	if err != nil {
		return err
	}
	meta := v.checkpointMetadataLocked(tables)
	if err := v.stageCheckpointPrefixLocked(base, meta); err != nil {
		return err
	}
	if err := v.replaceCheckpointLocked(base, meta, true); err != nil {
		return err
	}
	v.moveRowCodesLocked()
	return nil
}

func (v *VectorFileStore) stageCheckpointPrefixLocked(base string, meta VectorFileStoreMeta) error {
	if err := security.EnsureRootedParent(base+".vec.next", 0o755); err != nil {
		return err
	}
	file, err := security.CreateRootedFile(base+".vec.next", 0o644)
	if err != nil {
		return err
	}
	size := vectorFileBytes(meta.DataSlots, meta.Dimensions, v.metadataCipher)
	_, copyErr := io.CopyN(file, io.NewSectionReader(v.file.File, 0, size), size)
	if copyErr == nil {
		copyErr = file.Sync()
	}
	err = errors.Join(copyErr, file.Close())
	if err != nil {
		_ = security.RemoveRootedPath(base + ".vec.next")
	}
	return err
}

// installCheckpointLocked is the one in-memory tuple installation, after Load
// admission or a successful owned publication, whose file has the tables of the nodes.
// The rows get the numbers of meta. The caller holds mu.
func (v *VectorFileStore) installCheckpointLocked(meta VectorFileStoreMeta) {
	v.idToOrdinal = meta.IDToOrdinal
	if v.idToOrdinal == nil {
		v.idToOrdinal = make(map[string]int64)
	}
	v.rowLengths = meta.rowLengths
	v.rowKeys, v.rowDead = make([]vectorEntryID, meta.DataSlots), make([]bool, meta.DataSlots)
	for i := range v.rowDead {
		v.rowDead[i] = true
	}
	for id, ordinal := range v.idToOrdinal {
		v.rowKeys[ordinal], v.rowDead[ordinal] = vectorEntryIdentity(id), false
	}
	v.layout++
	_ = v.useCodesLocked(nil).Remove()
	v.maker.Retry()
	v.nextOrdinal, v.buildIndexedCount = meta.DataSlots, meta.BuildIndexedCount
	v.nodeMetadataPersisted, v.nodeTypesPersisted = meta.NodeMetadataPersisted, meta.NodeTypesPersisted
	v.generation = meta.Generation
	v.noteContentLocked(&meta)
	v.obsoleteCount = meta.DataSlots - int64(len(v.idToOrdinal))
	v.publicationErr = nil
}

func (v *VectorFileStore) checkpointHealth() error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.checkpointHealthLocked()
}

// checkpointHealthLocked preserves a failed publication's cause even when
// replacement has retired the append handle. The caller holds mu.
func (v *VectorFileStore) checkpointHealthLocked() error {
	if v.publicationErr != nil {
		return v.publicationErr
	}
	if err := v.rowErr.err(); err != nil {
		return err
	}
	if v.closed || v.file == nil {
		return errVecFileClosed
	}
	return nil
}

// vectorCheckpointSuffixes are the files of the tuple protocol.
var vectorCheckpointSuffixes = []string{".checkpoint", ".vec", ".meta", ".vec.next", ".meta.next", ".checkpoint.tmp", ".meta.next.tmp", ".vec" + rowcodes.Suffix}

// removeVectorCheckpoint retires every file in the tuple protocol and the codes, so that the
// next store there begins empty. Nothing else deletes a vector file. Callers must first retire
// the live store through its lifecycle owner.
func removeVectorCheckpoint(base string) error {
	var result error
	for _, suffix := range vectorCheckpointSuffixes {
		if err := security.RemoveRootedPath(base + suffix); err != nil && !os.IsNotExist(err) {
			result = errors.Join(result, err)
		}
	}
	return result
}
