package graphrows

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/heimdall"
)

const provider = "experimental-hgrn370"
const alphabet = "ABCDE"

type accelerator interface {
	run(context.Context, []int, *state) ([]float32, error)
	close()
}

var openAccelerator func(*model) (accelerator, error)

type local struct {
	gpu     accelerator
	path    string
	current atomic.Pointer[model]
}

func init() {
	heimdall.RegisterHeimdallProvider(provider, func(c heimdall.Config) (heimdall.Generator, error) {
		path := filepath.Join(c.ModelsDir, c.Model)
		m, err := load(path)
		if err != nil {
			return nil, err
		}
		g := &local{path: path}
		if openAccelerator != nil {
			g.gpu, err = openAccelerator(m)
			if err != nil {
				return nil, err
			}
		}
		g.current.Store(m)
		return g, nil
	})
}

// Open constructs a private Heimdall manager for the pinned image. There is no
// provider selection from user text or fallback to a server or GGUF loader.
func Open(path string) (*Reader, error) {
	if path == "" {
		return nil, errors.New("missing local image")
	}
	dir, name := filepath.Split(path)
	m, err := heimdall.NewManager(heimdall.Config{Enabled: true, Provider: provider, ModelsDir: dir, Model: name})
	if err != nil {
		return nil, err
	}
	return &Reader{manager: m}, nil
}

// Reader owns a local Heimdall manager. It retains no query results.
type Reader struct{ manager *heimdall.Manager }

// Close waits for admitted generations before releasing the image.
func (r *Reader) Close() error { return r.manager.Close() }

type choiceKey struct{}
type decision struct {
	offsets []float64
	logits  []float64
}

// Select returns the generated zero-based candidate reference and raw token
// logits (X last). An explicit X is -1. Offsets are transient logit biases.
func (r *Reader) Select(ctx context.Context, prompt string, offsets []float64) (int, []float64, error) {
	if len(offsets) < 1 || len(offsets) > len(alphabet) {
		return -1, nil, errors.New("expected one to five candidates")
	}
	for _, b := range offsets {
		if math.IsNaN(b) || math.Abs(b) > 16 {
			return -1, nil, errors.New("invalid logit offset")
		}
	}
	d := &decision{offsets: slices.Clone(offsets)}
	token, err := r.manager.Generate(context.WithValue(ctx, choiceKey{}, d), prompt, heimdall.GenerateParams{MaxTokens: 1})
	if err != nil {
		return -1, nil, err
	}
	if token == "X" {
		return -1, d.logits, nil
	}
	i := strings.Index(alphabet[:len(offsets)], token)
	if len(token) != 1 || i < 0 || len(d.logits) != len(offsets)+1 {
		return -1, nil, errors.New("invalid generated reference")
	}
	return i, d.logits, nil
}

func (g *local) ModelPath() string { return g.path }
func (g *local) Close() error {
	g.current.Store(nil)
	if g.gpu != nil {
		g.gpu.close()
	}
	return nil
}
func (g *local) Generate(ctx context.Context, prompt string, p heimdall.GenerateParams) (string, error) {
	var text strings.Builder
	err := g.GenerateStream(ctx, prompt, p, func(t string) error { text.WriteString(t); return nil })
	if err != nil {
		return "", err
	}
	return text.String(), nil
}

func (g *local) GenerateStream(ctx context.Context, prompt string, p heimdall.GenerateParams, emit func(string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m := g.current.Load()
	if m == nil {
		return errors.New("local model closed")
	}
	if p.MaxTokens != 1 || p.Temperature != 0 || p.TopK != 0 || p.TopP != 0 || len(p.StopTokens) > 0 || emit == nil {
		return errors.New("research provider requires one greedy decision")
	}
	d, ok := ctx.Value(choiceKey{}).(*decision)
	if !ok {
		return errors.New("use graphrows.Select to provide a bounded vocabulary")
	}
	ids, err := m.encode(prompt)
	if err != nil {
		return err
	}
	if len(ids) > 512 {
		return fmt.Errorf("question exceeds 512 tokens")
	}
	letters := alphabet[:len(d.offsets)] + "X"
	var choices []int
	for _, l := range letters {
		choices = append(choices, m.vocab["▁"+string(l)])
	}
	out := make([]float32, len(choices))
	if g.gpu != nil {
		scores, err := g.gpu.run(ctx, ids, nil)
		if err != nil {
			return err
		}
		for j, id := range choices {
			out[j] = scores[id]
		}
	} else {
		var v []float32
		var s state
		for _, id := range ids {
			v, err = m.step(ctx, &s, id)
			if err != nil {
				return err
			}
		}
		project(v, m.head, out, choices)
	}
	best, score := -1, math.Inf(-1)
	for i, f := range out {
		x := float64(f)
		d.logits = append(d.logits, x)
		if i < len(d.offsets) {
			x += d.offsets[i]
		}
		if x > score {
			best, score = i, x
		}
	}
	if best < 0 {
		return errors.New("invalid model scores")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return emit(letters[best : best+1])
}

// UsingGPU reports the active backend to the Heimdall manager.
func (g *local) UsingGPU() bool { return g.gpu != nil && g.current.Load() != nil }

// GPULayers counts the recurrent layers submitted to Metal.
func (g *local) GPULayers() int {
	if m := g.current.Load(); m != nil && g.gpu != nil {
		return len(m.blocks)
	}
	return 0
}
