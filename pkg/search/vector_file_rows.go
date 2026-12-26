package search

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/localization"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

const (
	// vecSealedFileMagic starts the vector file of an encrypted store. An
	// earlier version knows only vecFileMagic: it refuses the file and builds
	// the vectors again.
	vecSealedFileMagic = "NVE\n"
	vecHeaderSaltStart = 16
	vecHeaderSaltEnd   = vecHeaderSaltStart + 32
)

// errVectorRow reports a saved vector that could not be read as it was written.
var errVectorRow = errors.New("search: saved vector is damaged")

// vectorRowOpenHook, set by tests only, runs for every sealed row that is opened.
var vectorRowOpenHook func()

// vectorRows owns the form of one row of a .vec file: the coordinates as
// little-endian float32 values or, in an encrypted store, the same bytes sealed
// alone, so that a search opens only the rows it reads and an append writes one.
// Everything that reads or writes a row goes through it.
type vectorRows struct {
	dimensions int
	seal       *storage.SearchRecordCipher // nil in a plaintext store
	overhead   int
}

// vectorRowBytes is the length of one row; false when it overflows.
func vectorRowBytes(dimensions int, cipher *storage.SearchCheckpointCipher) (int64, bool) {
	plain, ok := util.SafeIntProduct(dimensions, 4)
	return int64(plain) + int64(cipher.RecordOverhead()), ok
}

// vectorFileBytes is the length of a .vec file with slots rows.
func vectorFileBytes(slots int64, dimensions int, cipher *storage.SearchCheckpointCipher) int64 {
	stride, _ := vectorRowBytes(dimensions, cipher)
	return vecHeaderSize + slots*stride
}

// newVectorFileHeader returns the header of a new .vec file. A sealed file's
// header holds random bytes, from which its row key is derived.
func newVectorFileHeader(dimensions int, cipher *storage.SearchCheckpointCipher) ([]byte, error) {
	header := make([]byte, vecHeaderSize)
	copy(header, vecFileMagic)
	header[4] = vecFileVersion
	binary.LittleEndian.PutUint32(header[5:9], uint32(dimensions))
	if cipher != nil {
		copy(header, vecSealedFileMagic)
		if _, err := rand.Read(header[vecHeaderSaltStart:vecHeaderSaltEnd]); err != nil {
			return nil, err
		}
	}
	return header, nil
}

// vectorRowsFor admits a .vec file's header and returns the form of its rows.
func vectorRowsFor(header []byte, dimensions int, cipher *storage.SearchCheckpointCipher) (vectorRows, error) {
	rows := vectorRows{dimensions: dimensions, overhead: cipher.RecordOverhead()}
	magic := vecFileMagic
	if cipher != nil {
		magic = vecSealedFileMagic
	}
	if string(header[:4]) != magic {
		return rows, rejectVectorCheckpoint(localizedError(localization.SearchVectorFileMagicInvalid(), nil))
	}
	if header[4] != vecFileVersion {
		return rows, rejectVectorCheckpoint(localizedError(localization.SearchVectorFileVersionUnsupported(header[4]), nil))
	}
	if dim := int(binary.LittleEndian.Uint32(header[5:9])); dim != dimensions {
		return rows, rejectVectorCheckpoint(localizedError(localization.SearchVectorFileDimensionsMismatch(dim, dimensions), nil))
	}
	if cipher != nil {
		var err error
		if rows.seal, err = cipher.Records(header); err != nil {
			return rows, err
		}
	}
	return rows, nil
}

// opensRows says whether reading a vector of the store means opening a sealed
// row. A nil store is that of vectors in memory.
func (v *VectorFileStore) opensRows() bool { return v != nil && v.metadataCipher != nil }

func (r vectorRows) stride() int { return r.dimensions*4 + r.overhead }

func (r vectorRows) offset(ordinal int64) int64 {
	return vecHeaderSize + ordinal*int64(r.stride())
}

// encode returns vec as it is stored at ordinal.
func (r vectorRows) encode(vec []float32, ordinal int64) ([]byte, error) {
	return r.appendRow(make([]byte, 0, r.stride()), vec, ordinal)
}

// appendRow is encode behind the rows in dst.
func (r vectorRows) appendRow(dst []byte, vec []float32, ordinal int64) ([]byte, error) {
	if r.seal != nil {
		return r.seal.Seal(dst, encodeVectorRow(nil, vec), ordinal)
	}
	return encodeVectorRow(dst, vec), nil
}

// decode writes the coordinates of the stored row at ordinal to dst, which has
// the file's dimensions. stored is only read and may be a mapping.
func (r vectorRows) decode(dst []float32, stored []byte, ordinal int64) error {
	if r.seal == nil {
		decodeVectorFileRowInto(dst, stored)
		return nil
	}
	if len(dst) != r.dimensions || len(dst) == 0 {
		return fmt.Errorf("invalid vector dimensions: %d", len(dst))
	}
	if vectorRowOpenHook != nil {
		vectorRowOpenHook()
	}
	// Opened in place in dst, so that no second copy of the vector is made.
	view := unsafe.Slice((*byte)(unsafe.Pointer(&dst[0])), len(dst)*4)
	opened, err := r.seal.Open(view[:0:len(view)], stored, ordinal)
	if err != nil || len(opened) != len(view) {
		return fmt.Errorf("%w: row %d: %w", errVectorRow, ordinal, storage.ErrSearchRecord)
	}
	if !nativeLittleEndian {
		for i := range dst {
			dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(view[i*4:]))
		}
	}
	return nil
}

// lend returns the coordinates of the stored row as they lie in its mapping, or
// nil when they do not lie there as numbers. A graph build over a plaintext file
// calls it for every comparison; it is small enough to be inlined.
func (r *vectorRows) lend(stored []byte) []float32 {
	if r.seal != nil || !nativeLittleEndian {
		return nil
	}
	return unsafe.Slice((*float32)(unsafe.Pointer(&stored[0])), r.dimensions)
}

// open writes the coordinates of a stored row that cannot be lent to scratch, or
// to a new slice when scratch does not have the file's dimensions.
func (r *vectorRows) open(stored []byte, ordinal int64, scratch []float32) ([]float32, error) {
	if len(scratch) != r.dimensions {
		scratch = make([]float32, r.dimensions)
	}
	if err := r.decode(scratch, stored, ordinal); err != nil {
		return nil, err
	}
	return scratch, nil
}

// absent says what a row beyond the end of the file means. A plaintext store
// leaves its vector out of the answer. In an encrypted one the file was cut.
func (r vectorRows) absent(ordinal int64) error {
	if r.seal == nil {
		return nil
	}
	return fmt.Errorf("%w: row %d is cut off", errVectorRow, ordinal)
}

// read returns an owned copy of the row at ordinal.
func (r vectorRows) read(file io.ReaderAt, ordinal int64) ([]float32, error) {
	stride, ok := util.SafeIntProduct(r.dimensions, 4)
	if !ok || stride <= 0 {
		return nil, fmt.Errorf("invalid vector dimensions: %d", r.dimensions)
	}
	stored := make([]byte, stride+r.overhead)
	if _, err := file.ReadAt(stored, r.offset(ordinal)); err != nil {
		if r.seal != nil {
			return nil, fmt.Errorf("%w: row %d: %w", errVectorRow, ordinal, err)
		}
		return nil, err
	}
	vec := make([]float32, r.dimensions)
	return vec, r.decode(vec, stored, ordinal)
}

// append writes vec at the end of file, which is the row at ordinal.
func (r vectorRows) append(file io.Writer, vec []float32, ordinal int64) error {
	if _, ok := util.SafeIntProduct(len(vec), 4); !ok {
		return fmt.Errorf("vector size overflow: %d dimensions", len(vec))
	}
	row, err := r.encode(vec, ordinal)
	if err != nil {
		return err
	}
	_, err = file.Write(row)
	return err
}

// storedBytes is how much of a row must be read for its first dims
// coordinates: a sealed row opens only whole.
func (r vectorRows) storedBytes(dims int) int {
	if r.seal != nil {
		return r.stride()
	}
	return dims * 4
}

// scoringRow is the scratch row for the first dims coordinates of a stored row:
// a sealed row opens only whole.
func (s *vfsScoreScratch) scoringRow(rows vectorRows, dims int) []float32 {
	if rows.seal != nil {
		return s.fullRow(rows)
	}
	if cap(s.row) < dims {
		s.row = make([]float32, dims)
	}
	return s.row[:dims]
}

// fullRow is the scratch row a sealed row is opened into; nil for a plaintext
// file, whose mapped rows are lent.
func (s *vfsScoreScratch) fullRow(rows vectorRows) []float32 {
	if rows.seal == nil {
		return nil
	}
	if cap(s.row) < rows.dimensions {
		s.row = make([]float32, rows.dimensions)
	}
	return s.row[:rows.dimensions]
}

// codeRow is fullRow for the codes of the rows.
func (s *vfsScoreScratch) codeRow(rows vectorRows) rowCode {
	if rows.seal != nil && len(s.code) != rows.dimensions {
		s.code = make(rowCode, rows.dimensions)
	}
	return s.code
}

// vectorRowFailure keeps the first sealed row that could not be read. Its store
// then refuses reads, writes and saves until the vectors are built again: a
// query never answers with fewer hits instead, and a damaged file is never
// certified. Readers share it without the store's lock.
type vectorRowFailure struct {
	first  atomic.Pointer[error]
	report func(error) // logs the first one
}

// note records err when it is a damaged sealed row and returns it unchanged.
func (f *vectorRowFailure) note(err error) error {
	if f != nil && errors.Is(err, errVectorRow) && f.first.CompareAndSwap(nil, &err) && f.report != nil {
		f.report(err)
	}
	return err
}

func (f *vectorRowFailure) err() error {
	if f == nil {
		return nil
	}
	if err := f.first.Load(); err != nil {
		return *err
	}
	return nil
}

func encodeVectorRow(dst []byte, vec []float32) []byte {
	dst = slices.Grow(dst, len(vec)*4)
	for _, value := range vec {
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(value))
	}
	return dst
}

func decodeVectorFileRowInto(dst []float32, stored []byte) {
	for i := range dst {
		dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(stored[i*4:]))
	}
}
