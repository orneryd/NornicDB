package search

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"math/rand"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/simd"
)

// HNSWQuantization selects the coordinate representation used for graph search.
// Original coordinates own construction, except over sealed rows
// (HNSWConfig.linksByCodes), and exact rescoring.
type HNSWQuantization string

const (
	// HNSWQuantizationNone uses original coordinates for traversal.
	HNSWQuantizationNone HNSWQuantization = ""
	// HNSWQuantizationScalar stores signed int8 coordinates and per-vector scales.
	HNSWQuantizationScalar HNSWQuantization = "scalar"
	// HNSWQuantizationProduct stores product codes against shared codebooks.
	HNSWQuantizationProduct HNSWQuantization = "pq"
	// HNSWQuantizationBinary stores one sign bit per coordinate.
	HNSWQuantizationBinary HNSWQuantization = "binary"
)

// HNSWQuantizationConfig controls graph coordinate compression independently of
// the graph quality preset. PQCompression is the float32-to-code byte ratio:
// 16 means four dimensions per one-byte code. For example:
//
//	cfg := HNSWQuantizationConfig{Mode: HNSWQuantizationProduct, PQCompression: 16}
//	err := index.SetQuantization(ctx, cfg)
//
// Scalar and binary use 8 and 1 bits per dimension respectively. Codebooks,
// scalar scales, graph links and retained originals are additional storage.
type HNSWQuantizationConfig struct {
	Mode               HNSWQuantization
	BinaryQueryBits    int // 1 (default), 4 or 8; stored binary coordinates remain one bit.
	PQCompression      int
	TrainingSampleMax  int
	TrainingIterations int
}

type hnswQuantizedVectors struct {
	config     HNSWQuantizationConfig
	dimensions int
	stride     int
	codes      []byte
	scales     []float32
	binary     []uint64
	books      []ivfpqCodebook
	queryPool  sync.Pool
	// maxResidual holds (as float64 bits) the largest reconstruction error
	// |x - decode(x)| of a scalar or PQ row written so far; removals never
	// lower it. Rows are encoded in parallel (setQuantizationLocked), so it
	// is updated atomically. residualKnown is whether every row's error went
	// into it: a graph saved without it restores with none (scoreBound).
	maxResidual   atomic.Uint64
	residualKnown bool
}

func newHNSWQuantizedVectors(ctx context.Context, cfg HNSWQuantizationConfig, dimensions int, training [][]float32) (*hnswQuantizedVectors, error) {
	if dimensions <= 0 {
		return nil, ErrDimensionMismatch
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var err error
	cfg, err = normalizeHNSWQuantizationConfig(cfg)
	if err != nil {
		return nil, err
	}
	q := untrainedHNSWCodes(cfg, dimensions)
	switch cfg.Mode {
	case HNSWQuantizationScalar, HNSWQuantizationBinary:
	case HNSWQuantizationProduct:
		if len(training) == 0 {
			return nil, fmt.Errorf("HNSW PQ requires training vectors")
		}
		chunk := cfg.PQCompression / 4
		q.books = make([]ivfpqCodebook, q.stride)
		for _, v := range training {
			if len(v) != dimensions {
				return nil, ErrDimensionMismatch
			}
		}
		errors := make([]error, q.stride)
		err := parallelOver(ctx, q.stride, func(seg int) {
			start, end := seg*chunk, min((seg+1)*chunk, dimensions)
			subvectors := make([][]float32, len(training))
			for i, v := range training {
				subvectors[i] = v[start:end]
			}
			// Each independent book has its own deterministic stream. Worker
			// scheduling cannot change the trained model.
			rng := rand.New(rand.NewSource(ivfpqTrainSeed + int64(seg)))
			centers, err := ivfpqTrainPQCodebook(ctx, subvectors, min(256, len(training)), cfg.TrainingIterations, rng)
			errors[seg] = err
			q.books[seg] = ivfpqCodebook{SubDim: end - start, Codeword: centers}
		})
		if err != nil {
			return nil, err
		}
		for _, err := range errors {
			if err != nil {
				return nil, err
			}
		}

	default:
		return nil, fmt.Errorf("unsupported HNSW quantization %q", cfg.Mode)
	}
	return q, nil
}

// untrainedHNSWCodes is an empty store of codes. Only product codes need more,
// their trained codebooks (newHNSWQuantizedVectors). cfg is normalized.
func untrainedHNSWCodes(cfg HNSWQuantizationConfig, dimensions int) *hnswQuantizedVectors {
	q := &hnswQuantizedVectors{config: cfg, dimensions: dimensions, residualKnown: true} // every row is written through set
	switch cfg.Mode {
	case HNSWQuantizationScalar:
		q.stride = dimensions
	case HNSWQuantizationBinary:
		q.stride = (dimensions + 63) / 64
	case HNSWQuantizationProduct:
		chunk := cfg.PQCompression / 4
		q.stride = (dimensions + chunk - 1) / chunk
	}
	return q
}

// hnswCode is the compressed form of one vector: its row and what the store
// keeps beside it.
type hnswCode struct {
	bytes    []byte   // scalar and PQ
	bits     []uint64 // binary
	scale    float32  // scalar
	residual float64  // scalar and PQ: the reconstruction error (scoreBound)
}

// set writes codes at the graph's stable internal ID, including tombstone slots.
// The owning graph serializes mutations; original construction vectors stay intact.
func (q *hnswQuantizedVectors) set(id uint32, v []float32) {
	code := q.row(id)
	q.encodeTo(&code, v)
	q.keep(id, code)
}

// setCode is set for a vector that encode compressed before.
func (q *hnswQuantizedVectors) setCode(id uint32, code hnswCode) {
	row := q.row(id)
	copy(row.bytes, code.bytes)
	copy(row.bits, code.bits)
	q.keep(id, code)
}

// encode compresses a vector without touching the stored rows. It reads only
// what is fixed when the store is built, so it needs no lock.
func (q *hnswQuantizedVectors) encode(v []float32) hnswCode {
	var code hnswCode
	if q.config.Mode == HNSWQuantizationBinary {
		code.bits = make([]uint64, q.stride)
	} else {
		code.bytes = make([]byte, q.stride)
	}
	q.encodeTo(&code, v)
	return code
}

// row is the stored row of id, which it makes room for.
func (q *hnswQuantizedVectors) row(id uint32) hnswCode {
	start, end := int(id)*q.stride, (int(id)+1)*q.stride
	if q.config.Mode == HNSWQuantizationBinary {
		if end > len(q.binary) {
			q.binary = append(q.binary, make([]uint64, end-len(q.binary))...)
		}
		return hnswCode{bits: q.binary[start:end]}
	}
	if end > len(q.codes) {
		q.codes = append(q.codes, make([]byte, end-len(q.codes))...)
	}
	if q.config.Mode == HNSWQuantizationScalar && int(id) >= len(q.scales) {
		q.scales = append(q.scales, make([]float32, int(id)+1-len(q.scales))...)
	}
	return hnswCode{bytes: q.codes[start:end]}
}

// keep stores what belongs to a written row.
func (q *hnswQuantizedVectors) keep(id uint32, code hnswCode) {
	if q.config.Mode == HNSWQuantizationScalar {
		q.scales[id] = code.scale
	}
	if q.config.Mode != HNSWQuantizationBinary {
		q.noteResidual(code.residual)
	}
}

// encodeTo compresses v into code's row.
func (q *hnswQuantizedVectors) encodeTo(code *hnswCode, v []float32) {
	switch q.config.Mode {
	case HNSWQuantizationBinary:
		clear(code.bits)
		for i, x := range v {
			if x > 0 {
				code.bits[i/64] |= uint64(1) << uint(i%64)
			}
		}
	case HNSWQuantizationScalar:
		code.scale = encodeHNSWInt8(code.bytes, v)
		code.residual = int8Residual(v, code.bytes, code.scale)
	default:
		offset := 0
		var residual float64
		for seg, book := range q.books {
			sub := v[offset : offset+book.SubDim]
			word := nearestPQCodeword(sub, book.Codeword)
			code.bytes[seg] = byte(word)
			for d, x := range sub {
				e := float64(x - book.Codeword[word][d])
				residual += e * e
			}
			offset += book.SubDim
		}
		code.residual = math.Sqrt(residual)
	}
}

func (q *hnswQuantizedVectors) noteResidual(residual float64) {
	for {
		old := q.maxResidual.Load()
		if residual <= math.Float64frombits(old) || q.maxResidual.CompareAndSwap(old, math.Float64bits(residual)) {
			return
		}
	}
}

func (q *hnswQuantizedVectors) residualBound() float64 {
	return math.Float64frombits(q.maxResidual.Load())
}

// int8Residual is |v - decode(code)| for an int8 row written with scale.
func int8Residual(v []float32, code []byte, scale float32) float64 {
	var sum float64
	for i, x := range v {
		e := float64(x - float32(int8(code[i]))*scale)
		sum += e * e
	}
	return math.Sqrt(sum)
}

// scoreBound is how far an exact cosine of the query with a stored vector
// can lie above the approximate score dot gives it (both unit vectors):
//   - PQ: dot is q·x̂, so q·x - q·x̂ = q·(x - x̂) ≤ |x - x̂| ≤ maxResidual.
//   - scalar: dot is q̂·x̂ with both coded, and q·x - q̂·x̂ = (q - q̂)·x +
//     q̂·(x - x̂) ≤ |q - q̂| + (1 + |q - q̂|)·maxResidual.
//   - binary: a Hamming similarity has no such bound (+Inf).
//
// Float32 rounding of the codes' arithmetic is the caller's slack. A graph
// restored without the rows' errors has no bound either.
func (q *hnswQuantizedQuery) scoreBound() float64 {
	s := q.store
	if !s.residualKnown {
		return math.Inf(1)
	}
	switch s.config.Mode {
	case HNSWQuantizationScalar:
		return int8ScoreSlack(q.residual, s.residualBound())
	case HNSWQuantizationProduct:
		return s.residualBound()
	default:
		return math.Inf(1)
	}
}

// int8ScoreSlack is how far q·x can lie above q̂·x̂, for unit vectors q and x whose
// int8 codes are off by these errors (hnswQuantizedQuery.scoreBound).
func int8ScoreSlack(queryError, rowError float64) float64 {
	return queryError + (1+queryError)*rowError
}

func encodeHNSWInt8(dst []byte, v []float32) float32 {
	var maximum float32
	for _, x := range v {
		if x < 0 {
			x = -x
		}
		if x > maximum {
			maximum = x
		}
	}
	if maximum == 0 {
		clear(dst)
		return 0
	}
	scale := maximum / 127
	for i, x := range v {
		dst[i] = byte(int8(math.Round(float64(x / scale))))
	}
	return scale
}

type hnswQuantizedQuery struct {
	store      *hnswQuantizedVectors
	scalar     []byte
	scale      float32
	binary     []uint64
	lut        []float32
	planes     []uint64
	integerSum int32
	residual   float64 // scalar: |q - decode(q)| (scoreBound)
}

func (q *hnswQuantizedVectors) query(v []float32) *hnswQuantizedQuery {
	out, _ := q.queryPool.Get().(*hnswQuantizedQuery)
	if out == nil {
		out = &hnswQuantizedQuery{store: q}
	}
	out.scale, out.integerSum, out.residual = 0, 0, 0
	switch q.config.Mode {
	case HNSWQuantizationScalar:
		out.scalar = resizeQuantizationBuffer(out.scalar, len(v))
		out.scale = encodeHNSWInt8(out.scalar, v)
		out.residual = int8Residual(v, out.scalar, out.scale)
	case HNSWQuantizationBinary:
		if q.config.BinaryQueryBits > 1 {
			out.encodeBinaryQuery(v)
			break
		}
		out.binary = resizeQuantizationBuffer(out.binary, q.stride)
		clear(out.binary)
		for i, x := range v {
			if x > 0 {
				out.binary[i/64] |= uint64(1) << uint(i%64)
			}
		}
	case HNSWQuantizationProduct:
		out.lut = resizeQuantizationBuffer(out.lut, len(q.books)*256)
		offset := 0
		for seg, book := range q.books {
			for code, center := range book.Codeword {
				var dot float32
				for d, x := range center {
					dot += v[offset+d] * x
				}
				out.lut[seg*256+code] = dot
			}
			offset += book.SubDim
		}
	}
	return out
}

func (q *hnswQuantizedQuery) dot(id uint32) float32 {
	s := q.store
	start := int(id) * s.stride
	switch s.config.Mode {
	case HNSWQuantizationScalar:
		return s.int8Dot(q.scalar, q.scale, id)
	case HNSWQuantizationBinary:
		row := s.binary[start : start+s.stride]
		if len(q.planes) > 0 {
			return q.binaryScalarDot(row)
		}
		different := 0
		for i, a := range q.binary {
			different += bits.OnesCount64(a ^ row[i])
		}
		return 1 - 2*float32(different)/float32(s.dimensions)
	default:
		row := s.codes[start : start+s.stride]
		var sum float32
		for seg, code := range row {
			sum += q.lut[seg*256+int(code)]
		}
		return sum
	}
}

// int8Dot is the similarity of an int8 code with its scale to stored vector id.
func (q *hnswQuantizedVectors) int8Dot(code []byte, scale float32, id uint32) float32 {
	start := int(id) * q.stride
	return float32(simd.DotProductInt8(code, q.codes[start:start+q.stride])) * scale * q.scales[id]
}

func (q *hnswQuantizedVectors) bytes() int {
	size := len(q.codes) + 8*len(q.binary) + 4*len(q.scales)
	for _, book := range q.books {
		for _, center := range book.Codeword {
			size += 4 * len(center)
		}
	}
	return size
}

func resizeQuantizationBuffer[T any](buf []T, size int) []T {
	if cap(buf) < size {
		return make([]T, size)
	}
	return buf[:size]
}

// release returns the query to its store. A nil query has none.
func (q *hnswQuantizedQuery) release() {
	if q != nil {
		q.store.queryPool.Put(q)
	}
}
