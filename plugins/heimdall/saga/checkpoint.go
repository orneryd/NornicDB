package saga

import (
	"archive/zip"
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
	"path/filepath"
	"strings"
)

// A fixed backbone identifies the exact layout, scales and tokenizer. New
// dialogue and access heads can be fitted independently against this ID.
const backbone = "08df88e77eb36e49be5f02595bf797e5d1a08ee747c5170087e21eac4515b46a"

var le = binary.LittleEndian

type arrays map[string][]byte

// Only the little-endian, contiguous NumPy v1 arrays emitted by the trainer.
func readArrays(path string, limit int64) (arrays, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return unpackArrays(data, limit)
}

func unpackArrays(raw []byte, limit int64) (arrays, error) {
	z, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		return nil, err
	}
	out := arrays{}
	for _, f := range z.File {
		r, err := f.Open()
		if err != nil {
			return nil, err
		}
		if f.UncompressedSize64 > uint64(limit) {
			r.Close()
			return nil, fmt.Errorf("oversize SAGA array %s", f.Name)
		}
		data := make([]byte, f.UncompressedSize64)
		_, err = io.ReadFull(r, data)
		if err == nil {
			var extra [1]byte
			if _, end := r.Read(extra[:]); end != io.EOF {
				err = errors.New("invalid array length or checksum")
			}
		}
		r.Close()
		limit -= int64(len(data))
		if err != nil || limit < 0 || len(data) < 10 || string(data[:8]) != "\x93NUMPY\x01\x00" {
			return nil, fmt.Errorf("invalid array %s", f.Name)
		}
		start := 10 + int(le.Uint16(data[8:]))
		if start > len(data) || !bytes.Contains(data[10:start], []byte("'fortran_order': False")) {
			return nil, fmt.Errorf("invalid layout %s", f.Name)
		}
		out[strings.TrimSuffix(f.Name, ".npy")] = data[start:]
	}
	return out, nil
}

func floats(b []byte) []float32 {
	out := make([]float32, len(b)/4)
	for i := range out {
		out[i] = math.Float32frombits(le.Uint32(b[4*i:]))
	}
	return out
}

func unicodeStrings(data []byte, width int) []string {
	out := make([]string, len(data)/(width*4))
	for i := range out {
		for j := 0; j < width; j++ {
			r := le.Uint32(data[(i*width+j)*4:])
			if r == 0 {
				break
			}
			out[i] += string(rune(r))
		}
	}
	return out
}

func loadHeads(dir string) (heads, error) {
	var h heads
	a, err := readArrays(filepath.Join(dir, "selector.npz"), 1<<20)
	if err != nil {
		return h, err
	}
	d, err := readArrays(filepath.Join(dir, "dialog.npz"), 64<<20)
	if err != nil {
		return h, err
	}
	u, err := readArrays(filepath.Join(dir, "user.npz"), 1<<20)
	if err != nil {
		return h, err
	}
	h.user = head{unicodeStrings(u["names"], 8), floats(u["center"]), u["weights"]}
	if len(u["version"]) != 8 || le.Uint64(u["version"]) != 1 || strings.Join(h.user.names, ",") != "answer,count,delta,live,metrics,previous,ready,refuse,repeat,version" {
		return h, errors.New("invalid user policy")
	}
	for _, data := range []arrays{a, d, u} {
		if len(data["base"]) != 256 || unicodeStrings(data["base"], 64)[0] != backbone {
			return h, errors.New("incompatible adapter base")
		}
	}
	h.selector = head{unicodeStrings(a["ops"], 8), floats(a["center"]), a["trits"]}
	h.policy = head{unicodeStrings(d["acts"], 8), floats(d["policy_center"]), d["policy"]}
	h.residual = head{nil, floats(d["center"]), d["weights"]}
	n := len(d["ids"]) / 8
	if n == 0 || n > vocabSize || len(d["scale"]) != 4 || len(h.selector.names) != 18 || len(h.policy.names) == 0 {
		return h, errors.New("invalid adapter metadata")
	}
	for _, item := range []struct {
		head head
		rows int
	}{{h.user, 10}, {h.selector, 18}, {h.policy, len(h.policy.names)}, {h.residual, n}} {
		if len(item.head.center) != width || len(item.head.weights) != item.rows*width {
			return h, errors.New("invalid adapter dimensions")
		}
		for _, b := range item.head.weights {
			if b != 0 && b != 1 && b != 255 {
				return h, errors.New("invalid ternary code")
			}
		}
	}
	h.scale = floats(d["scale"])[0]
	for i := 0; i < n; i++ {
		id := le.Uint64(d["ids"][8*i:])
		if id >= vocabSize {
			return h, errors.New("invalid vocabulary row")
		}
		h.ids = append(h.ids, int(id))
	}
	return h, nil
}

func load(ctx context.Context, dir string, backend projector) (*model, error) {
	return loadWithNorms(ctx, dir, backend, "", nil)
}

func loadWithNorms(ctx context.Context, dir string, backend projector, path string, bank *expertBank) (*model, error) {
	root := filepath.Join(dir, "mmfree")
	hash := sha256.New()
	var files = map[string][]byte{}
	for _, name := range []string{"paper.json", "paper.t64", "paper.npz", "tokenizer.json"} {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256(data)
		hash.Write(digest[:])
		files[name] = data
	}
	if fmt.Sprintf("%x", hash.Sum(nil)) != backbone {
		return nil, errors.New("SAGA backbone checksum mismatch")
	}
	tok, err := newTokenizer(files["tokenizer.json"])
	if err != nil {
		return nil, err
	}
	aux, err := unpackArrays(files["paper.npz"], 180<<20)
	if err != nil {
		return nil, err
	}
	heads, err := loadHeads(filepath.Join(dir, "access"))
	if err != nil {
		return nil, err
	}
	m := &model{tok: tok, heads: heads, backend: backend, emb: aux["model.embeddings.weight"], norms: map[string][]float32{}, rows: map[string]int{}}
	m.headerIDs, err = tok.encode(dialogHeader + "User:")
	if err != nil {
		return nil, err
	}
	for k, v := range aux {
		if k != "model.embeddings.weight" {
			m.norms[strings.TrimSuffix(k, ".weight")] = floats(v)
		}
	}
	var codes []byte
	if path != "" {
		a, err := readArrays(path, 5<<20)
		if err != nil {
			return nil, err
		}
		if data, ok := a[reasonProjection+".codes"]; ok {
			if len(data) != width*6912/4 {
				return nil, errRound
			}
			codes = data
			delete(a, reasonProjection+".codes")
		}
		if err = replaceGains(m.norms, a); err != nil {
			return nil, err
		}
	}
	m.bounds = lowerBounds(m.norms["model.lower_bounds"])
	var index map[string][4]float64
	if err := json.Unmarshal(files["paper.json"], &index); err != nil {
		return nil, err
	}
	for key, spec := range index {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(key, ".weight")
		off, r, d := int(spec[0]), int(spec[1]), int(spec[2])
		m.rows[name] = r
		data := files["paper.t64"][off : off+r*d/64*18]
		if name == reasonProjection && bank != nil {
			if err := bank.load(m, data); err != nil {
				return nil, err
			}
		}
		if name == reasonProjection && codes != nil {
			if err := replaceCodes(data, codes); err != nil {
				return nil, err
			}
			codes = nil
		}
		if err := backend.Upload(name, data); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
	}
	if codes != nil {
		return nil, errRound
	}
	if runner, ok := backend.(interface{ prepareToken(*model) error }); ok {
		if err := runner.prepareToken(m); err != nil {
			return nil, err
		}
	}
	return m, nil
}

const reasonProjection = "model.layers.31.mlp.down_proj"

// Overlay codes on the verified, process-local T64 image before upload.
// Keep all original block scales and reject the reserved fourth code.
func replaceCodes(data, codes []byte) error {
	if len(codes) == 0 || len(codes)%16 != 0 || len(data) != len(codes)/16*18 {
		return errRound
	}
	for _, b := range codes {
		if b&(b>>1)&0x55 != 0 {
			return errRound
		}
	}
	for i, j := 0, 2; i < len(codes); i, j = i+16, j+18 {
		copy(data[j:j+16], codes[i:i+16])
	}
	return nil
}

func replaceGains(norms map[string][]float32, a arrays) error {
	keys := []string{"model.layers.31.mlp_norm", "model.layers.31.mlp.gate_proj.norm", "model.layers.31.mlp.down_proj.norm"}
	if len(a) != len(keys) {
		return errRound
	}
	for _, k := range keys {
		if len(norms[k]) == 0 || len(a[k]) != 4*len(norms[k]) {
			return errRound
		}
		for i, v := range floats(a[k]) {
			old := norms[k][i]
			if math.IsNaN(float64(v)) || math.Abs(float64(v-old)) > .25001*math.Abs(float64(old)) {
				return errRound
			}
		}
	}
	for _, k := range keys {
		copy(norms[k], floats(a[k]))
	}
	return nil
}
