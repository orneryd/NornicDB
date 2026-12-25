package search

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"
	"slices"

	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// vectorRowLengths has the length each row's vector had before it was
// normalized, by ordinal, four bytes a row. The row and its length give the
// vector back up to rounding. 1 says that the row itself stands for the vector
// (rawVectorNeeded). 0 says that the length is not known, and then only the
// stored node can tell: a row saved by a version that kept no lengths, a zero
// vector, and one too short or too long to be normalized in float32.
type vectorRowLengths []float32

// rowLength is the length to keep for vec.
func rowLength(vec []float32) float32 {
	if !rawVectorNeeded(vec) {
		if length := vectorLength(vec); !(length > 0) {
			return 0
		}
		return 1
	}
	if length := vectorLength(vec); normalizesInFloat32(length) {
		return float32(length)
	}
	return 0
}

// normalizesInFloat32 reports whether a vector of this length keeps its
// direction when it is normalized with a float32 sum of squares.
func normalizesInFloat32(length float64) bool { return length > 1e-15 && length < 1e15 }

func (l vectorRowLengths) at(ordinal int64) float32 {
	if ordinal < 0 || ordinal >= int64(len(l)) {
		return 0
	}
	return l[ordinal]
}

func (l *vectorRowLengths) set(ordinal int64, length float32) {
	if missing := ordinal + 1 - int64(len(*l)); missing > 0 {
		*l = append(*l, make([]float32, missing)...)
	}
	(*l)[ordinal] = length
}

// upTo returns a copy for the first slots rows.
func (l vectorRowLengths) upTo(slots int64) vectorRowLengths {
	return slices.Clone(l[:min(int64(len(l)), slots)])
}

// seal returns the lengths as .meta stores them: a digest that binds them to the
// payload with this digest, then the lengths. nil when none is known.
func (l vectorRowLengths) seal(payloadDigest string) []byte {
	if !slices.ContainsFunc(l, func(length float32) bool { return length != 0 }) {
		return nil
	}
	sealed := make([]byte, sha256.Size, sha256.Size+4*len(l))
	for _, length := range l {
		sealed = binary.LittleEndian.AppendUint32(sealed, math.Float32bits(length))
	}
	copy(sealed, rowLengthsDigest(payloadDigest, sealed[sha256.Size:]))
	return sealed
}

// openVectorRowLengths returns the lengths that seal stored for the payload with
// this digest and slots rows. Any others are not known, which is never wrong.
func openVectorRowLengths(sealed []byte, payloadDigest string, slots int64) vectorRowLengths {
	if len(sealed) < sha256.Size {
		return nil
	}
	stored := sealed[sha256.Size:]
	if len(stored)%4 != 0 || int64(len(stored)/4) > slots || !bytes.Equal(sealed[:sha256.Size], rowLengthsDigest(payloadDigest, stored)) {
		return nil
	}
	lengths := make(vectorRowLengths, len(stored)/4)
	for i := range lengths {
		lengths[i] = math.Float32frombits(binary.LittleEndian.Uint32(stored[4*i:]))
	}
	return lengths
}

func rowLengthsDigest(payloadDigest string, stored []byte) []byte {
	digest := sha256.New()
	digest.Write([]byte(payloadDigest))
	digest.Write(stored)
	return digest.Sum(nil)
}

// vectorCommittedTuple describes the saved tuple. While the store still has this
// state, only lengths can be missing in its .meta file.
type vectorCommittedTuple struct {
	generation        vectorCheckpointGeneration
	buildIndexedCount int64
	metadataDigest    string
	payloadDigest     string
	lengthsLearned    uint64
}

func committedTuple(meta VectorFileStoreMeta) vectorCommittedTuple {
	return vectorCommittedTuple{
		generation: meta.Generation, buildIndexedCount: meta.BuildIndexedCount,
		metadataDigest: meta.MetadataDigest, payloadDigest: meta.PayloadDigest, lengthsLearned: meta.lengthsLearned,
	}
}

// saveLengths writes the lengths learned since the last save into .meta. It does
// so only while the store is otherwise as it was saved; any other state is for
// Save, which writes the lengths too. The payload and all that MetadataDigest
// covers stay as they are, so the old and the new file are both right, whichever a
// kill leaves, and neither the payload nor the commit record is touched.
func (v *VectorFileStore) saveLengths() error {
	v.checkpointMu.Lock()
	defer v.checkpointMu.Unlock()
	v.mu.RLock()
	committed := v.committed
	if v.checkpointHealthLocked() != nil || !v.checkpointLoaded || committed.metadataDigest == "" || v.lengthsLearned == committed.lengthsLearned ||
		v.generation != committed.generation || v.buildIndexedCount != committed.buildIndexedCount {
		v.mu.RUnlock()
		return nil
	}
	meta := v.checkpointMetadataLocked()
	path, cipher := v.metaPath, v.metadataCipher
	v.mu.RUnlock()
	meta.MetadataDigest, meta.PayloadDigest = committed.metadataDigest, committed.payloadDigest
	meta.SealedRowLengths = meta.rowLengths.seal(meta.PayloadDigest)
	if err := writeSearchCheckpoint(path, &meta, cipher); err != nil {
		return err
	}
	if err := storage.SyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	v.mu.Lock()
	v.committed.lengthsLearned = meta.lengthsLearned
	v.mu.Unlock()
	return nil
}

// scheduleLengthSave saves learned lengths after the delay of every index save, so
// that the next start has them although nothing was written.
func (s *Service) scheduleLengthSave() {
	if !s.persistEnabled.Load() || !s.populationCanPersist() || !s.lengthSaveScheduled.CompareAndSwap(false, true) {
		return
	}
	s.AfterFunc(s.persistDelay(), func() {
		s.lengthSaveScheduled.Store(false)
		s.persistRunMu.Lock()
		defer s.persistRunMu.Unlock()
		if s.persistEnabled.Load() && s.populationMaySave() {
			s.saveLearnedLengths()
		}
	})
}

// saveLearnedLengths runs with persistRunMu held.
func (s *Service) saveLearnedLengths() {
	s.mu.RLock()
	rows := s.vectorFileStore
	s.mu.RUnlock()
	if rows != nil {
		s.recordLifetimeOutcome("vector length save", rows.saveLengths())
	}
}
