//go:build darwin && cgo

package saga

import (
	"context"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestMetalHybridAttentionParity(t *testing.T) {
	modelDir, checkpoint := os.Getenv("SAGA_MODEL"), os.Getenv("SAGA_MLX_CHECKPOINT")
	if os.Getenv("SAGA_METAL") != "1" || modelDir == "" || checkpoint == "" {
		t.Skip("set SAGA_METAL=1, SAGA_MODEL and SAGA_MLX_CHECKPOINT for trained Metal parity")
	}
	g, err := Open(t.Context(), Options{
		Directory: modelDir, Metal: true, Loops: 2, LoopCache: "per_loop",
		ELRWeights: filepath.Join(checkpoint, "elr.bin"), HybridWeights: filepath.Join(checkpoint, "hybrid.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	metal := g.model.backend.(*metalProjector)
	cpuExperts := metal.cpuExperts
	reference := *g.model
	reference.hybridAttentionStep = nil
	same := func(a, b []float32) bool {
		return slices.EqualFunc(a, b, func(x, y float32) bool { return math.Float32bits(x) == math.Float32bits(y) })
	}
	var streams [2]sequence
	var hidden [2][]float32
	for i, m := range [2]*model{&reference, g.model} {
		metal.cpuExperts = i == 1 && cpuExperts
		streams[i].m = m
		hidden[i], err = streams[i].prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 32)
		if err != nil {
			t.Fatal(err)
		}
	}
	for step := 0; step <= 32; step++ {
		if !same(hidden[0], hidden[1]) {
			t.Fatalf("hidden state diverged at step %d", step)
		}
		for layer := range layers {
			if !same(streams[0].state[layer][:], streams[1].state[layer][:]) {
				t.Fatalf("recurrent state diverged at step %d layer %d", step, layer)
			}
			for pass := range 2 {
				if !same(streams[0].loopStates[pass][layer][:], streams[1].loopStates[pass][layer][:]) {
					t.Fatalf("loop state diverged at step %d pass %d layer %d", step, pass, layer)
				}
			}
		}
		if step == 32 {
			break
		}
		var scores [2][]float32
		for i := range streams {
			scores[i], err = streams[i].m.logits(hidden[i])
			if err != nil {
				t.Fatal(err)
			}
		}
		if !same(scores[0], scores[1]) {
			t.Fatalf("logits diverged at step %d", step)
		}
		token, _, err := bestScore(scores[0])
		if err != nil {
			t.Fatal(err)
		}
		for i := range streams {
			metal.cpuExperts = i == 1 && cpuExperts
			hidden[i], err = streams[i].step(t.Context(), token)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if cpuExperts && os.Getenv("SAGA_METAL_EXPERT_PROFILE") == "1" {
		profileMetalExperts(t, metal, streams[1], hidden[1])
	}
}

// Alternate both projection paths with the same loaded model and prefix.
func profileMetalExperts(t *testing.T, metal *metalProjector, prefix sequence, initial []float32) {
	t.Helper()
	const tokens = 96
	for run := range 7 {
		for variant := range 2 {
			metal.cpuExperts = (run+variant)%2 == 1
			stream, x := prefix.clone(), initial
			metal.profile(true)
			start := time.Now()
			for range tokens {
				logits, err := stream.m.decodeLogits(x)
				if err != nil {
					t.Fatal(err)
				}
				token, _, err := bestScore(logits)
				if err != nil {
					t.Fatal(err)
				}
				x, err = stream.advance(t.Context(), token, true)
				if err != nil {
					t.Fatal(err)
				}
			}
			elapsed := time.Since(start)
			gpu, wait := metal.profile(false)
			t.Logf("run=%d CPU experts=%t %.2f tokens/s, GPU %.3f ms/token, submit/wait %.3f ms/token",
				run+1, metal.cpuExperts, tokens/elapsed.Seconds(), 1000*gpu/tokens, 1000*wait/tokens)
		}
	}
}

type timedProjector struct {
	projector
	elapsed time.Duration
	count   int
}

func (p *timedProjector) Multiply(name string, x []float32, rows int) ([]float32, error) {
	start := time.Now()
	y, err := p.projector.Multiply(name, x, rows)
	p.elapsed += time.Since(start)
	p.count++
	return y, err
}

func TestMetalBreakdown(t *testing.T) {
	if os.Getenv("SAGA_METAL_PROFILE") != "1" {
		t.Skip("opt-in Metal command timings")
	}
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	m.tokenStep = nil // profile the reference per-projection implementation
	m.outputHead = nil
	metal := m.backend.(*metalProjector)
	s := sequence{m: m}
	x, err := s.prefill(t.Context(), prompt("Please look up readiness using the available tools."), 0)
	if err != nil {
		t.Fatal(err)
	}
	p := &timedProjector{projector: metal}
	m.backend = p
	metal.profile(true)
	start := time.Now()
	for i := range 30 {
		scores, err := m.logits(x)
		if err != nil {
			t.Fatal(err)
		}
		event, err := proposal(scores, i, false)
		if err != nil || event.Token == 2 {
			t.Fatal(i, err)
		}
		x, err = s.step(t.Context(), event.Token)
		if err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start).Seconds()
	gpu, wait := metal.profile(false)
	if p.count != 30*193 {
		t.Fatal(p.count)
	}
	t.Logf("calls=%d ms/token: wall=%.3f GPU=%.3f commit+wait=%.3f projectors=%.3f outside=%.3f", p.count, elapsed*1000/30, gpu*1000/30, wait*1000/30, p.elapsed.Seconds()*1000/30, (elapsed-p.elapsed.Seconds())*1000/30)
}

func TestMetalStages(t *testing.T) {
	if os.Getenv("SAGA_METAL_PROFILE") != "1" {
		t.Skip("opt-in Metal stage timings")
	}
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	s := sequence{m: m}
	x, err := s.prefill(t.Context(), prompt("Please look up readiness using the available tools."), 0)
	if err != nil {
		t.Fatal(err)
	}
	var stages [4]time.Duration
	for i := range 30 {
		start := time.Now()
		scores, err := m.project("lm_head", x)
		if err != nil {
			t.Fatal(err)
		}
		head := time.Now()
		for j, v := range m.heads.residual.scores(x) {
			scores[m.heads.ids[j]] += m.heads.scale * v
		}
		adapt := time.Now()
		event, err := proposal(scores, i, false)
		if err != nil || event.Token == 2 {
			t.Fatal(i, err)
		}
		sample := time.Now()
		x, err = s.step(t.Context(), event.Token)
		if err != nil {
			t.Fatal(err)
		}
		stages[0] += head.Sub(start)
		stages[1] += adapt.Sub(head)
		stages[2] += sample.Sub(adapt)
		stages[3] += time.Since(sample)
	}
	t.Log("vocabulary, adapter, sample, backbone", stages[0]/30, stages[1]/30, stages[2]/30, stages[3]/30)
}

func TestMetalT64(t *testing.T) {
	if os.Getenv("SAGA_METAL") != "1" {
		t.Skip("set SAGA_METAL=1")
	}
	gpu, err := openMetal()
	if err != nil {
		t.Fatal(err)
	}
	defer gpu.Release()
	metal := gpu.(*metalProjector)
	for _, cols := range []int{64, 2560, 6912} {
		const rows = 127
		key := strconv.Itoa(cols)
		w := make([]byte, rows*cols/64*18)
		for i := 0; i < len(w); i += 18 {
			le.PutUint16(w[i:], 0x3400)
			for j := range 16 {
				w[i+2+j] = []byte{0x64, 0x49, 0x92, 0x00, 0xaa}[(i+j)%5]
			}
		}
		const count = 4
		x := make([]float32, cols*count)
		for i := range x {
			x[i] = float32((i*41+i/cols*23)%255 - 127)
		}
		if err := gpu.Upload(key, w); err != nil {
			t.Fatal(err)
		}
		got, err := metal.MultiplyFixedBatch(key, x, cols, rows)
		if err != nil {
			t.Fatal(err)
		}
		for i := range count {
			want, _ := cpu{key: w}.Multiply(key, x[i*cols:(i+1)*cols], rows)
			if !slices.Equal(got[i*rows:(i+1)*rows], want) {
				t.Fatalf("CPU/Metal mismatch: columns %d, token %d", cols, i)
			}
		}
		const secondRows = 65
		second := key + "-paired"
		if err := metal.Upload(second, w[:secondRows*cols/64*18]); err != nil {
			t.Fatal(err)
		}
		pair, err := metal.MultiplyPair([2]string{key, second}, x[:cols], [2]int{rows, secondRows}, true)
		if err != nil || len(pair) != rows+secondRows ||
			!slices.Equal(pair[:rows], got[:rows]) || !slices.Equal(pair[rows:], got[:secondRows]) {
			t.Fatalf("paired Metal projection mismatch: columns %d, error %v", cols, err)
		}
		pair, err = metal.MultiplyPair([2]string{key, second}, x[:2*cols], [2]int{rows, secondRows}, false)
		if err != nil || len(pair) != rows+secondRows ||
			!slices.Equal(pair[:rows], got[:rows]) || !slices.Equal(pair[rows:], got[rows:rows+secondRows]) {
			t.Fatalf("paired Metal inputs mismatch: columns %d, error %v", cols, err)
		}
	}
}

func TestMetalGenerationParity(t *testing.T) {
	if os.Getenv("SAGA_METAL_PARITY") != "1" {
		t.Skip("opt-in reference replay")
	}
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	step, output := m.tokenStep, m.outputHead
	for _, q := range []string{
		"Which endpoint creates a live backup and which machine receives the file?",
		"Use a tool to count Beacon nodes now.",
		"Cypher only. List names of Pilot nodes reached from a Plane by outgoing FLIES.",
		"The process responds but cannot serve yet. Which two probes distinguish those states?",
	} {
		var reference []int
		for _, fast := range []bool{false, true} {
			m.headerState = nil
			m.tokenStep, m.outputHead = nil, nil
			if fast {
				m.tokenStep, m.outputHead = step, output
			}
			var ids []int
			var first, last time.Time
			text, err := g.GenerateWithHook(t.Context(), q, h.GenerateParams{MaxTokens: 96}, func(_ context.Context, e TokenEvent) (Decision, error) {
				if e.Token != 2 {
					last = time.Now()
					if first.IsZero() {
						first = last
					}
					ids = append(ids, e.Token)
				}
				return Decision{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("fast=%t count=%d tok/s=%.2f %q", fast, len(ids), float64(len(ids)-1)/last.Sub(first).Seconds(), text)
			if !fast {
				reference = ids
			} else if !slices.Equal(ids, reference) {
				t.Errorf("token divergence for %q", q)
			}
		}
	}
}

func TestMetalDecode(t *testing.T) {
	if os.Getenv("SAGA_METAL") != "1" || os.Getenv("SAGA_MODEL") == "" {
		t.Skip("set SAGA_METAL=1 and SAGA_MODEL")
	}
	start := time.Now()
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	t.Log("load", time.Since(start))
	for i := range 4 {
		var times []time.Time
		start = time.Now()
		reply, err := g.GenerateWithHook(t.Context(), "Please look up readiness using the available tools.", h.GenerateParams{MaxTokens: 64}, func(_ context.Context, e TokenEvent) (Decision, error) {
			if e.Token != 2 {
				times = append(times, time.Now())
			}
			return Decision{}, nil
		})
		total := time.Since(start)
		if err != nil || len(times) != 30 || reply != "<tool_call>\n{\"name\": \"check_service\", \"arguments\": {\"probe\": \"ready\"}}\n</tool_call>" {
			t.Fatal(reply, err, len(times))
		}
		t.Logf("run %d first=%.4f total=%.4f decode=%.4f", i, times[0].Sub(start).Seconds(), total.Seconds(), 29/times[29].Sub(times[0]).Seconds())
	}
}
