package saga

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"os"
	"slices"
	"testing"
	"time"
)

func TestHeaderReuse(t *testing.T) {
	count := 0
	m := &model{headerIDs: []int{1, 2}, emb: make([]byte, 10*width), norms: map[string][]float32{"model.norm": make([]float32, width)}}
	m.tokenStep = func(x []float32, state *[layers][width]float32) error {
		count++
		state[0][0]++
		return nil
	}
	for i, tc := range []struct {
		ids   []int
		calls int
	}{
		{[]int{1, 2, 3, 4}, 4}, {[]int{1, 2, 4}, 1}, {[]int{1, 3, 4}, 3}, {[]int{1, 2, 3}, 1},
	} {
		count = 0
		seq := sequence{m: m}
		_, err := seq.prefillIDs(t.Context(), tc.ids, 0)
		if err != nil || count != tc.calls || seq.state[0][0] != float32(len(tc.ids)) {
			t.Fatal(i, count, err)
		}
	}
	seq := sequence{m: m}
	if _, err := seq.prefillIDs(t.Context(), []int{1, 2, 3}, contextSize-2); err == nil {
		t.Fatal("cached tokens must count against context")
	}
}

// Continue past EOS to measure a sustained, uncached stream. This is a
// throughput stress test, not a conversation or an answer-quality metric.
func TestSustainedDecode(t *testing.T) {
	if os.Getenv("SAGA_SUSTAINED") != "1" {
		t.Skip("set SAGA_SUSTAINED=1")
	}
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: os.Getenv("SAGA_METAL") == "1", Vulkan: os.Getenv("SAGA_VULKAN") == "1"})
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
	var head, step time.Duration
	h := sha256.New()
	var ids []int
	const n = 256
	start := time.Now()
	for i := range n {
		a := time.Now()
		scores, err := m.logits(x)
		if err != nil {
			t.Fatal(err)
		}
		b := time.Now()
		head += b.Sub(a)
		event, err := proposal(scores, i, false)
		if err != nil {
			t.Fatal(err)
		}
		binary.Write(h, binary.LittleEndian, uint32(event.Token))
		ids = append(ids, event.Token)
		c := time.Now()
		x, err = s.advance(t.Context(), event.Token, true)
		if err != nil {
			t.Fatal(err)
		}
		step += time.Since(c)
	}
	elapsed := time.Since(start)
	t.Log("stream", ids)
	t.Logf("tokens=%d tps=%.2f head=%s backbone=%s other=%s ids=%x", n, n/elapsed.Seconds(), head/n, step/n, (elapsed-head-step)/n, h.Sum(nil))
}

func TestPromptBatch(t *testing.T) {
	if os.Getenv("SAGA_BATCH") != "1" {
		t.Skip("set SAGA_BATCH=1")
	}
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: os.Getenv("SAGA_METAL") == "1", Vulkan: os.Getenv("SAGA_VULKAN") == "1"})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	maxBatch := m.promptBatch
	if maxBatch < 2 {
		t.Skip("no batch implementation")
	}
	ids := make([]int, 99)
	for i := range ids {
		ids[i] = (i*733 + 1) % vocabSize
	}
	ref := sequence{m: m}
	var want [][]float32
	for _, id := range ids {
		x, err := ref.step(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, x)
	}
	for _, n := range []int{1, 2, 4, 8, 16, 32} {
		if n > maxBatch {
			break
		}
		m.promptBatch = n
		seq := sequence{m: m}
		start := time.Now()
		seen := 0
		_, err := seq.consume(t.Context(), ids, false, func(i int, x []float32) {
			if i != seen || !slices.Equal(x, want[i]) {
				t.Fatalf("batch=%d divergence at %d", n, i)
			}
			seen++
		})
		elapsed := time.Since(start)
		if err != nil || seen != len(ids) || seq.state != ref.state {
			t.Fatal("batch state mismatch", n, err)
		}
		t.Logf("batch=%d prompt=%.2f tok/s", n, float64(len(ids))/elapsed.Seconds())
	}
	// Check every possible final chunk, including odd Metal tails, with
	// a nonzero starting state and a subsequent device-only continuation.
	m.promptBatch = maxBatch
	prefix := sequence{m: m}
	if _, err := prefix.step(t.Context(), ids[0]); err != nil {
		t.Fatal(err)
	}
	for tail := 1; tail <= maxBatch; tail++ {
		seq := prefix
		end := 1 + maxBatch + tail
		got, err := seq.consume(t.Context(), ids[1:end], true, nil)
		if err != nil || !slices.Equal(got, want[end-1]) {
			t.Fatal("prompt tail mismatch", tail, err)
		}
		next, err := seq.advance(t.Context(), ids[end], true)
		if err != nil || !slices.Equal(next, want[end]) {
			t.Fatal("continuation mismatch", tail, err)
		}
	}
}

func TestCheckpoint(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" {
		t.Skip("set SAGA_MODEL to test packed weights")
	}
	var p projector = cpu{}
	if os.Getenv("SAGA_METAL") == "1" {
		var err error
		p, err = openMetal()
		if err != nil {
			t.Fatal(err)
		}
	} else if os.Getenv("SAGA_VULKAN") == "1" {
		var err error
		p, err = openGPU(0)
		if err != nil {
			t.Fatal(err)
		}
	}
	defer p.Release()
	m, err := load(t.Context(), dir, p)
	if err != nil {
		t.Fatal(err)
	}
	if m.tokenStep != nil {
		planSeq := sequence{m: m}
		input, err := planSeq.prefill(t.Context(), mask("What state is Velmora in right now?"), 0)
		if err != nil {
			t.Fatal(err)
		}
		if plan := m.heads.selector.choose(input); plan != "now" {
			t.Errorf("live state plan changed to %q", plan)
		}
	}
	ids, err := m.tok.encode("Is 16 greater than 7? Answer:")
	if err != nil || !slices.Equal(ids, []int{1, 1691, 28705, 28740, 28784, 6517, 821, 28705, 28787, 28804, 26307, 28747}) {
		t.Fatal(ids, err)
	}
	for _, text := range []string{"state-e8b61e07", "Résumé 🌊", "  count\nnext"} {
		ids, err := m.tok.encode(text)
		if err != nil || m.tok.decode(ids) != text {
			t.Fatal(text, ids, err)
		}
	}
	seq := sequence{m: m}
	x, err := seq.prefill(t.Context(), "Monday, Tuesday, Wednesday,", 0)
	if err != nil {
		t.Fatal(err)
	}
	logits, err := m.project("lm_head", x)
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Index(logits, slices.Max(logits)); got != 10983 {
		t.Fatalf("expected Thursday, got %d", got)
	}
	if m.outputHead != nil {
		// Fork the synchronized prompt, deliberately overwrite GPU state with
		// an unrelated sequence, then restart and continue entirely on device.
		branch := seq
		var expected [][]float32
		suffix := []int{10983, 28725, 500, 72, 1977}
		for _, id := range suffix {
			v, err := branch.step(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			expected = append(expected, v)
		}
		other := sequence{m: m}
		if _, err := other.step(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
		for i, id := range suffix {
			v, err := seq.advance(t.Context(), id, i > 0)
			if err != nil || !slices.Equal(v, expected[i]) {
				t.Fatal("resident sequence differs", i, err)
			}
		}
		got, err := m.logits(x)
		if err != nil {
			t.Fatal(err)
		}
		m.outputHead = nil
		want, err := m.logits(x)
		if err != nil {
			t.Fatal(err)
		}
		var worst float64
		for i, v := range want {
			worst = max(worst, math.Abs(float64(v-got[i])))
		}
		t.Log("max vocabulary error", worst)
		if math.IsNaN(worst) || worst > 0.001 {
			t.Fatal("fused vocabulary scores diverged")
		}
	}
}
