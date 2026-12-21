// Package graphrows is an opt-in embedded Heimdall experiment for the
// MMfreeLM-370M checkpoint. It is not imported by server builds.
package graphrows

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
)

const (
	width      = 1024
	hidden     = 2816
	classes    = 32000
	imageBytes = 219293523
	digest     = "80d35a1718775c1f51b89acfccc435be480e05ff3a88014f3d3c12f9ee0a6b95"
)

type projection struct {
	norm    []float32
	weights []byte
	scale   float32
}
type layer struct {
	lower, input, gate, mlp []float32
	i, f, g, o, up, down    projection
}
type model struct {
	vocab             map[string]int
	merge             map[[2]string]int
	packed, embedding []byte
	norm              []float32
	blocks            [24]layer
	head              projection
}

func load(path string) (*model, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != imageBytes {
		return nil, errors.New("expected regular HGRN370A image")
	}
	buf := make([]byte, imageBytes)
	_, err = io.ReadFull(f, buf)
	if err != nil {
		return nil, err
	}
	// Fixed, trusted layout. Never interpret caller-supplied dimensions or offsets.
	if fmt.Sprintf("%x", sha256.Sum256(buf)) != digest {
		return nil, errors.New("expected pinned HGRN370A image")
	}
	b := bytes.NewBuffer(buf[8:])
	var tok struct {
		Model struct {
			Vocab  map[string]int
			Merges []string
		}
	}
	length := binary.LittleEndian.Uint32(b.Next(4))
	if err = json.Unmarshal(b.Next(int(length)), &tok); err != nil {
		return nil, err
	}
	m := &model{vocab: tok.Model.Vocab, merge: map[[2]string]int{}}
	for rank, pair := range tok.Model.Merges {
		a, z, _ := strings.Cut(pair, " ")
		m.merge[[2]string{a, z}] = rank
	}
	floats := func(n int) []float32 {
		v := make([]float32, n)
		raw := b.Next(n * 4)
		for i := range v {
			v[i] = math.Float32frombits(binary.LittleEndian.Uint32(raw[4*i:]))
		}
		return v
	}
	proj := func(n, out int) projection {
		norm := floats(n)
		scale := floats(1)[0]
		return projection{norm, b.Next(n * out / 4), scale}
	}
	m.packed = b.Bytes()
	m.embedding = b.Next(4 * width * classes)
	for j := range m.blocks {
		l := &m.blocks[j]
		l.lower, l.input = floats(width), floats(width)
		l.i, l.f, l.g = proj(width, width), proj(width, width), proj(width, width)
		l.gate = floats(width)
		l.o = proj(width, width)
		l.mlp = floats(width)
		l.up, l.down = proj(width, 2*hidden), proj(hidden, width)
	}
	m.norm = floats(width)
	m.head = proj(width, classes)
	if b.Len() != 0 || len(m.head.weights) != width*classes/4 {
		return nil, errors.New("unexpected model layout")
	}
	return m, nil
}

// Pinned tokenizer uses a leading space marker, byte fallback and ordered BPE.
func (m *model) encode(prompt string) ([]int, error) {
	if len(prompt) == 0 || len(prompt) > 4096 {
		return nil, errors.New("expected 1 to 4096 prompt bytes")
	}
	pieces := []string{"▁"}
	for _, r := range strings.ReplaceAll(prompt, " ", "▁") {
		if _, ok := m.vocab[string(r)]; ok {
			pieces = append(pieces, string(r))
			continue
		}
		for _, b := range []byte(string(r)) {
			pieces = append(pieces, fmt.Sprintf("<0x%02X>", b))
		}
	}
	for {
		best, at := math.MaxInt, -1
		for j := 1; j < len(pieces); j++ {
			rank, ok := m.merge[[2]string{pieces[j-1], pieces[j]}]
			if ok && rank < best {
				best, at = rank, j
			}
		}
		if at < 0 {
			break
		}
		pieces[at-1] += pieces[at]
		pieces = append(pieces[:at], pieces[at+1:]...)
	}
	ids := []int{1}
	for _, w := range pieces {
		v, ok := m.vocab[w]
		if !ok {
			return nil, errors.New("invalid token")
		}
		ids = append(ids, v)
	}
	return ids, nil
}

func normalize(x, w []float32) {
	var sum float64
	for _, v := range x {
		sum += float64(v) * float64(v)
	}
	inv := float32(1 / math.Sqrt(sum/float64(len(x))+1e-6))
	for i := range x {
		x[i] = x[i] * inv * w[i]
	}
}

// Each byte holds a positive and a negative four-element subset mask.
// The inner product is integer addition/subtraction. Scaling, normalization,
// nonlinearities and recurrent gates still use floating point.
func project(x []float32, p projection, dst []float32, choices []int) {
	var scratch [hidden]float32
	z := scratch[:len(x)]
	copy(z, x)
	normalize(z, p.norm)
	peak := float32(1e-5)
	for _, v := range z {
		peak = max(peak, v, -v)
	}
	scale := peak / 127
	var lut [hidden / 4][16]int16
	n := len(x) / 4
	for j := 0; j < n; j++ {
		for k := 0; k < 4; k++ {
			q := int16(math.RoundToEven(float64(z[4*j+k] / scale)))
			for a := 0; a < 1<<k; a++ {
				lut[j][a+1<<k] = lut[j][a] + q
			}
		}
	}
	for r := range dst {
		i := r
		if choices != nil {
			i = choices[r]
		}
		var sum int32
		for j, v := range p.weights[i*n : (i+1)*n] {
			sum += int32(lut[j][v&15] - lut[j][v>>4])
		}
		dst[r] = float32(sum) * scale * p.scale
	}
}

func sigmoid(x float32) float32 { return 1 / (1 + float32(math.Exp(-float64(x)))) }
func swish(x float32) float32   { return x * sigmoid(x) }

type state [24][width]float32

func (m *model) step(ctx context.Context, s *state, id int) ([]float32, error) {
	var x, z, i, f, g [width]float32
	var up [2 * hidden]float32
	raw := m.embedding[4*id*width : 4*(id+1)*width]
	for j := range x {
		x[j] = math.Float32frombits(binary.LittleEndian.Uint32(raw[4*j:]))
	}
	for j := range m.blocks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		l := &m.blocks[j]
		z = x
		normalize(z[:], l.input)
		project(z[:], l.i, i[:], nil)
		project(z[:], l.f, f[:], nil)
		project(z[:], l.g, g[:], nil)
		normalize(g[:], l.gate)
		for k := range x {
			keep := sigmoid(f[k])
			if j > 0 {
				keep = l.lower[k] + (1-l.lower[k])*keep
			}
			s[j][k] = s[j][k]*keep + swish(i[k])*(1-keep)
			g[k] *= swish(s[j][k])
		}
		project(g[:], l.o, z[:], nil)
		for k := range x {
			x[k] += z[k]
		}
		z = x
		normalize(z[:], l.mlp)
		project(z[:], l.up, up[:], nil)
		for k := range hidden {
			up[k] = swish(up[k]) * up[k+hidden]
		}
		project(up[:hidden], l.down, z[:], nil)
		for k := range x {
			x[k] += z[k]
		}
	}
	normalize(x[:], m.norm)
	return x[:], nil
}
