package search

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"

	math "github.com/orneryd/nornicdb/pkg/math/libm"
)

// vectorRowLengths has the length each row's vector had before it was
// normalized, by ordinal, four bytes a row. The row and its length give the
// vector back up to rounding. 1 says that the row itself stands for the vector
// (rawVectorNeeded). 0 says that the length is not known: a version that kept no
// lengths has saved the row.
type vectorRowLengths []float32

// vectorFileRowBytes is the memory that a vector file takes for a row beside its
// entry in the map: the header of the key, the length and whether it is in use.
const vectorFileRowBytes = 16 + 4 + 1

// lengthOutOfRange stands for the length of a zero vector and of one too short or
// too long to be normalized in float32. Only the stored node can tell its score.
const lengthOutOfRange = float32(-1)

// rowLength is the length to keep for vec.
func rowLength(vec []float32) float32 {
	if !rawVectorNeeded(vec) {
		if length := vectorLength(vec); !(length > 0) {
			return lengthOutOfRange
		}
		return 1
	}
	if length := vectorLength(vec); normalizesInFloat32(length) {
		return float32(length)
	}
	return lengthOutOfRange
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
