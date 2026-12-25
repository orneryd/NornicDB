package saga

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"slices"
)

var expertNames = [4]string{"logic", "arithmetic", "calculus", "decompose"}

const codeBytes = width * 6912 / 4

type expert struct {
	codes []byte
	norms []float32
}
type expertBank struct {
	dir     string
	science bool
	router  []byte
	slots   [5]expert // last slot restores the verified original before releasing admission
}

func readExpert(path string, n int) ([]byte, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	b := make([]byte, n+1)
	got, e := io.ReadFull(f, b)
	if e != io.ErrUnexpectedEOF && e != nil {
		return nil, e
	}
	if got != n {
		return nil, errRound
	}
	return b[:n], nil
}

func (b *expertBank) load(m *model, data []byte) error {
	names := expertNames[:]
	header, features := "router.bin", 4096*4
	if b.science {
		names = []string{"logic", "contrast"}
		header, features = "science.bin", 0
	}
	raw, e := readExpert(filepath.Join(b.dir, header), features+len(names)*32)
	if e != nil {
		return e
	}
	b.router = raw[:features]
	orig, e := m.layerData(31)
	if e != nil {
		return e
	}
	codes := make([]byte, codeBytes)
	for i, j := 0, 2; i < len(codes); i, j = i+16, j+18 {
		copy(codes[i:i+16], data[j:j+16])
	}
	b.slots[4] = expert{codes, orig}
	for i, name := range names {
		v, e := readExpert(filepath.Join(b.dir, name+".bin"), codeBytes+(2*width+6912)*4)
		if e != nil {
			return e
		}
		digest := sha256.Sum256(v)
		pos := len(b.router) + 32*i
		if !bytes.Equal(digest[:], raw[pos:pos+32]) {
			return errRound
		}
		gains := arrays{}
		norms := map[string][]float32{}
		for _, k := range []string{"model.layers.31.mlp_norm", "model.layers.31.mlp.gate_proj.norm", reasonProjection + ".norm"} {
			norms[k] = slices.Clone(m.norms[k])
			n := 4 * len(norms[k])
			gains[k], v = v[:n], v[n:]
		}
		if e = replaceGains(norms, gains); e != nil {
			return e
		}
		for _, c := range v {
			if c&(c>>1)&0x55 != 0 {
				return errRound
			}
		}
		layer := slices.Clone(orig)
		copy(layer[6*width:], norms["model.layers.31.mlp_norm"])
		copy(layer[7*width:], norms["model.layers.31.mlp.gate_proj.norm"])
		copy(layer[9*width:], norms[reasonProjection+".norm"])
		b.slots[i] = expert{v, layer}
	}
	return nil
}

func (b *expertBank) route(ids []int) int {
	var seen [4096]bool
	var scores [4]int
	for _, id := range ids[1:] {
		k := id % 4096
		if seen[k] {
			continue
		}
		seen[k] = true
		for j := range scores {
			scores[j] += int(int8(b.router[4*k+j]))
		}
	}
	return slices.Index(scores[:], slices.Max(scores[:]))
}

// ProblemExpert reports routing for audits without authorizing a tool.
func (g *Generator) ProblemExpert(ctx context.Context, prompt string) (string, error) {
	_, release, e := g.acquire(ctx)
	if e != nil {
		return "", e
	}
	defer release()
	if g.experts == nil || g.experts.science {
		return "", errRound
	}
	ids, e := g.model.tok.encode(prompt)
	if e != nil {
		return "", e
	}
	return expertNames[g.experts.route(ids)], nil
}

func (b *expertBank) apply(m *model, i int) error {
	ex := b.slots[i]
	if c, ok := m.backend.(cpu); ok {
		if e := replaceCodes(c[reasonProjection], ex.codes); e != nil {
			return e
		}
		copy(m.norms["model.layers.31.mlp_norm"], ex.norms[6*width:7*width])
		copy(m.norms["model.layers.31.mlp.gate_proj.norm"], ex.norms[7*width:8*width])
		copy(m.norms[reasonProjection+".norm"], ex.norms[9*width:])
		return nil
	}
	if gpu, ok := m.backend.(interface{ SetSAGAExpert([]byte, []float32) error }); ok {
		return gpu.SetSAGAExpert(ex.codes, ex.norms)
	}
	return errRound
}
