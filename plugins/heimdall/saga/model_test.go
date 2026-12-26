package saga

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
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

func TestLoopOption(t *testing.T) {
	for _, n := range []int{-1, 5} {
		if _, err := Open(t.Context(), Options{Directory: t.TempDir(), Loops: n}); err == nil {
			t.Fatalf("accepted loops=%d", n)
		}
	}
}

func TestLoopTokenPasses(t *testing.T) {
	m := &model{loops: 2, emb: make([]byte, 2*width*2), norms: map[string][]float32{"model.norm": make([]float32, width)}}
	for i := range m.norms["model.norm"] {
		m.norms["model.norm"][i] = 1
	}
	for i := 0; i < 2*width; i++ {
		le.PutUint16(m.emb[2*i:], 0x3f80) // 1.0 in BF16
	}
	var inputs []float32
	var state *[layers][width]float32
	m.layerStep = func(i int, x []float32, s *[layers][width]float32) error {
		state = s
		if i == loopRecurrentStart {
			inputs = append(inputs, x[0])
		}
		s[i][0]++
		for j := range x {
			x[j]++
		}
		return nil
	}
	s := sequence{m: m}
	if _, err := s.step(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	// Eight input layers bring x0 from 1 to 9. Loop 0 starts at 9; loop 1
	// starts at 9+16 plus the 9 re-injected input-block output = 34.
	if len(inputs) != 2 || inputs[0] != 9 || inputs[1] != 34 {
		t.Fatal(inputs)
	}
	// Last-loop caching commits the final loop's state (one update per
	// shared layer), not an accumulation across both loop passes.
	if state == nil {
		t.Fatal("missing layer state")
	}
	if state[loopRecurrentStart][0] != 1 || state[loopRecurrentStart+1][0] != 1 || state[loopOutputStart][0] != 1 {
		t.Fatal(state[loopRecurrentStart][0], state[loopRecurrentStart+1][0], state[loopOutputStart][0])
	}
	// A resident request still runs both recurrent passes and uses the
	// host state for the Dory block split.
	inputs = nil
	if _, err := s.advance(t.Context(), 0, true); err != nil || len(inputs) != 2 || state[loopRecurrentStart][0] != 2 {
		t.Fatal(len(inputs), state[loopRecurrentStart][0], err)
	}
}

func TestDoryLoopStructure(t *testing.T) {
	m := syntheticLoopModel(2)
	var order []int
	var shared [][]float32
	m.layerStep = func(i int, x []float32, s *[layers][width]float32) error {
		order = append(order, i)
		if i == loopRecurrentStart {
			shared = append(shared, slices.Clone(x))
		}
		s[i][0]++
		return nil
	}
	m.loopCond = new(loopConditioning)
	m.loopCond.cond[1][0][0] = 0.25
	m.loopCond.cond[1][1][0] = 0.5
	s := sequence{m: m}
	if _, err := s.step(t.Context(), 5); err != nil {
		t.Fatal(err)
	}
	// Input block once, shared block twice, output block once, in order.
	if len(order) != loopInputLayers+2*loopRecurrentLayers+loopOutputLayers {
		t.Fatal("layer call count", len(order))
	}
	for i := 0; i < loopInputLayers; i++ {
		if order[i] != i {
			t.Fatal("input block order", order[:loopInputLayers])
		}
	}
	for turn := 0; turn < 2; turn++ {
		off := loopInputLayers + turn*loopRecurrentLayers
		for i := 0; i < loopRecurrentLayers; i++ {
			if order[off+i] != loopRecurrentStart+i {
				t.Fatal("shared block order")
			}
		}
	}
	for i := 0; i < loopOutputLayers; i++ {
		if order[len(order)-loopOutputLayers+i] != loopOutputStart+i {
			t.Fatal("output block order")
		}
	}
	// Token 5 embeds to 1. Loop conditioning is added before each pass;
	// loop 1 also receives the input-block output h_in (1.0). The synthetic
	// layerStep does not modify x, so the shared inputs are 1+0.25=1.25 and
	// 1.25+1.0+0.5=2.75.
	if len(shared) != 2 || math.Abs(float64(shared[0][0]-1.25)) > 1e-6 || math.Abs(float64(shared[1][0]-2.75)) > 1e-6 {
		t.Fatal(shared[0][0], shared[1][0])
	}
}

func TestLoopCacheModes(t *testing.T) {
	build := func(mode loopCacheMode) *sequence {
		m := syntheticLoopModel(2)
		m.loopCache = mode
		m.layerStep = func(i int, x []float32, s *[layers][width]float32) error {
			s[i][0]++
			return nil
		}
		return &sequence{m: m}
	}
	last := build(loopCacheLast)
	for range 2 {
		if _, err := last.step(t.Context(), 5); err != nil {
			t.Fatal(err)
		}
	}
	if last.state[loopRecurrentStart][0] != 2 || last.loopStates != nil {
		t.Fatal("last-loop cache", last.state[loopRecurrentStart][0], last.loopStates != nil)
	}
	per := build(loopCachePerLoop)
	for range 2 {
		if _, err := per.step(t.Context(), 5); err != nil {
			t.Fatal(err)
		}
	}
	if per.loopStates == nil || per.loopStates[0][loopRecurrentStart][0] != 2 || per.loopStates[1][loopRecurrentStart][0] != 2 {
		t.Fatal("per-loop cache", per.loopStates)
	}
	clone := per.clone()
	clone.loopStates[0][loopRecurrentStart][0] = 99
	if per.loopStates[0][loopRecurrentStart][0] != 2 {
		t.Fatal("sequence clone shares per-loop state")
	}
}

func TestLoopConditioningFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loops.bin")
	lc := new(loopConditioning)
	lc.cond[1][1][0] = 1.5
	lc.cond[3][0][width-1] = -2
	if err := saveLoopConditioning(path, lc); err != nil {
		t.Fatal(err)
	}
	got, err := loadLoopConditioning(path)
	if err != nil || got.cond[1][1][0] != 1.5 || got.cond[3][0][width-1] != -2 {
		t.Fatal(got, err)
	}
	if got := loopConditioningSummary(got); got[1][1] != 1.5 {
		t.Fatal(got)
	}
	bad := filepath.Join(t.TempDir(), "bad.bin")
	if err := os.WriteFile(bad, []byte("short"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadLoopConditioning(bad); err == nil {
		t.Fatal("accepted short loop conditioning")
	}
	if _, err := parseLoopCacheMode("bogus"); err == nil {
		t.Fatal("accepted bogus cache mode")
	}
	for _, mode := range []string{"", "last_loop", "per_loop"} {
		if _, err := parseLoopCacheMode(mode); err != nil {
			t.Fatal(mode, err)
		}
	}
}

func TestLoopsCheckpoint(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" {
		t.Skip("set SAGA_MODEL to test recurrent layer loops")
	}
	g, err := Open(t.Context(), Options{Directory: dir, Loops: 2, Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1"})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if g.model.loops != 2 {
		t.Fatal(g.model.loops)
	}
	s := sequence{m: g.model}
	x, err := s.prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	for range 2 {
		scores, err := g.model.logits(x)
		if err != nil {
			t.Fatal(err)
		}
		id, _, err := bestScore(scores)
		if err != nil {
			t.Fatal("nonfinite loop logits", err)
		}
		got = append(got, id)
		x, err = s.step(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Repeated fresh sequences must be deterministic.
	s2 := sequence{m: g.model}
	x2, err := s2.prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 0)
	if err != nil {
		t.Fatal(err)
	}
	scores, err := g.model.logits(x2)
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := bestScore(scores)
	if err != nil || id != got[0] {
		t.Fatal(got[0], id, err)
	}
	t.Log("loops=2 greedy", got)
}

func TestLoopHookCheckpoint(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" {
		t.Skip("set SAGA_MODEL to test loop-hook knowledge injection")
	}
	g, err := Open(t.Context(), Options{Directory: dir, Loops: 2, Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1"})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	base := sequence{m: m}
	xb, err := base.step(t.Context(), 3)
	if err != nil {
		t.Fatal(err)
	}
	var events []LoopEvent
	hooked := sequence{m: m, loopHook: func(_ context.Context, e LoopEvent) (LoopDecision, error) {
		events = append(events, e)
		return LoopDecision{Knowledge: "blue", Weight: 4}, nil
	}}
	xh, err := hooked.step(t.Context(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Token != 3 || events[0].Loop != 0 || events[0].Loops != 2 || events[1].Loop != 1 || events[0].Unknown || !events[0].Untrained {
		t.Fatal(events)
	}
	lb, err := m.logits(xb)
	if err != nil {
		t.Fatal(err)
	}
	lh, err := m.logits(xh)
	if err != nil {
		t.Fatal(err)
	}
	var worst float64
	changed := 0
	for i := range lb {
		d := math.Abs(float64(lb[i] - lh[i]))
		worst = max(worst, d)
		if d > 0 {
			changed++
		}
	}
	t.Logf("loop hook changed %d logits maxdiff=%g", changed, worst)
	if changed == 0 || math.IsNaN(worst) || math.IsInf(worst, 0) {
		t.Fatal("loop hook did not influence logits", changed, worst)
	}
	denied := errors.New("database denied")
	failed := sequence{m: m, loopHook: func(context.Context, LoopEvent) (LoopDecision, error) {
		return LoopDecision{}, denied
	}}
	if _, err := failed.step(t.Context(), 3); !errors.Is(err, denied) {
		t.Fatal(err)
	}
}

func TestLoopsBackendParity(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" || (os.Getenv("SAGA_METAL") != "1" && os.Getenv("SAGA_VULKAN") != "1") {
		t.Skip("set SAGA_MODEL and SAGA_METAL=1 or SAGA_VULKAN=1")
	}
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	cpu, err := Open(t.Context(), Options{Directory: dir, Loops: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer cpu.Close()
	gpu, err := Open(t.Context(), Options{Directory: dir, Loops: 2, Metal: metal, Vulkan: vulkan})
	if err != nil {
		t.Fatal(err)
	}
	defer gpu.Close()
	sc, sg := sequence{m: cpu.model}, sequence{m: gpu.model}
	xc, err := sc.prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 0)
	if err != nil {
		t.Fatal(err)
	}
	xg, err := sg.prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 0)
	if err != nil {
		t.Fatal(err)
	}
	for step := range 2 {
		lc, err := cpu.model.logits(xc)
		if err != nil {
			t.Fatal(err)
		}
		lg, err := gpu.model.logits(xg)
		if err != nil {
			t.Fatal(err)
		}
		ic, _, err := bestScore(lc)
		if err != nil {
			t.Fatal(err)
		}
		ig, _, err := bestScore(lg)
		if err != nil {
			t.Fatal(err)
		}
		var worst float64
		for i := range lc {
			worst = max(worst, math.Abs(float64(lc[i]-lg[i])))
		}
		t.Logf("loop step %d cpu=%d gpu=%d maxlogitdiff=%.6g", step, ic, ig, worst)
		if ic != ig {
			t.Fatal("loop backend token divergence", ic, ig)
		}
		xc, err = sc.step(t.Context(), ic)
		if err != nil {
			t.Fatal(err)
		}
		xg, err = sg.step(t.Context(), ig)
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestLoopConditioningBudgetIndex(t *testing.T) {
	m := syntheticLoopModel(3)
	var inputs []float32
	installLoopStep(m, &inputs)
	m.loopCond = new(loopConditioning)
	m.loopCond.cond[2][0][0] = 0.5
	m.loopCond.cond[2][1][0] = 1
	m.loopCond.cond[2][2][0] = 2
	// Different budgets are independent.
	m.loopCond.cond[1][0][0] = 100
	s := sequence{m: m}
	if _, err := s.step(t.Context(), 5); err != nil {
		t.Fatal(err)
	}
	// Token 5 embeds to 1, the eight input layers add 8, then each shared
	// pass adds its conditioning and passes after the first add h_in (9).
	// The sixteen synthetic shared layers also add 16 per pass.
	if len(inputs) != 3 || inputs[0] != 9.5 || inputs[1] != 35.5 || inputs[2] != 62.5 {
		t.Fatal(inputs)
	}
}

func TestLoopWeightsCheckpoint(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" {
		t.Skip("set SAGA_MODEL to test loop conditioning")
	}
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	// Fail-closed options are rejected before loading the checkpoint.
	if _, err := Open(t.Context(), Options{Directory: dir, LoopCache: "bogus"}); err == nil {
		t.Fatal("accepted invalid loop cache mode")
	}
	bad := filepath.Join(t.TempDir(), "bad-loops.bin")
	if err := os.WriteFile(bad, []byte("bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(t.Context(), Options{Directory: dir, LoopWeights: bad}); err == nil {
		t.Fatal("accepted invalid loop conditioning file")
	}
	zeroPath := filepath.Join(t.TempDir(), "zero-loops.bin")
	if err := saveLoopConditioning(zeroPath, new(loopConditioning)); err != nil {
		t.Fatal(err)
	}
	base, err := Open(t.Context(), Options{Directory: dir, Loops: 2, Vulkan: vulkan, Metal: metal})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	zero, err := Open(t.Context(), Options{Directory: dir, Loops: 2, LoopWeights: zeroPath, Vulkan: vulkan, Metal: metal})
	if err != nil {
		t.Fatal(err)
	}
	defer zero.Close()
	if zero.model.loopCond == nil || zero.model.loopCache != loopCacheLast {
		t.Fatal("loop weights or default cache not applied")
	}
	promptText := prompt("Monday, Tuesday, Wednesday,")
	scoresAt := func(m *model, text string, steps int) [][]float32 {
		t.Helper()
		s := sequence{m: m}
		x, err := s.prefill(t.Context(), text, 0)
		if err != nil {
			t.Fatal(err)
		}
		var out [][]float32
		for step := 0; step < steps; step++ {
			scores, err := m.logits(x)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, scores)
			id, _, err := bestScore(scores)
			if err != nil {
				t.Fatal(err)
			}
			x, err = s.step(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
		}
		return out
	}
	diff := func(a, b []float32) float64 {
		t.Helper()
		if len(a) != len(b) {
			t.Fatal("logit length mismatch", len(a), len(b))
		}
		var worst float64
		for i := range a {
			d := math.Abs(float64(a[i] - b[i]))
			if math.IsNaN(d) || math.IsInf(d, 0) {
				t.Fatal("nonfinite logits")
			}
			worst = max(worst, d)
		}
		return worst
	}
	baseScores := scoresAt(base.model, promptText, 2)
	zeroScores := scoresAt(zero.model, promptText, 2)
	if d := diff(baseScores[0], zeroScores[0]); d > 1e-5 {
		t.Fatal("zero loop conditioning changed base logits", d)
	}
	// A nonzero conditioning vector must influence the shared block and logits.
	zero.model.loopCond = new(loopConditioning)
	for turn := 0; turn < 2; turn++ {
		zero.model.loopCond.cond[1][turn][0] = 0.5
	}
	condScores := scoresAt(zero.model, promptText, 2)
	d0 := diff(baseScores[0], condScores[0])
	if d0 <= 0 || d0 > 100 {
		t.Fatal("loop conditioning delta", d0)
	}
	// Determinism and last-loop vs per-loop cache divergence after two tokens.
	again := scoresAt(zero.model, promptText, 2)
	if d := diff(condScores[1], again[1]); d != 0 {
		t.Fatal("loop conditioning not deterministic", d)
	}
	zero.model.loopCache = loopCachePerLoop
	perScores := scoresAt(zero.model, promptText, 2)
	if d := diff(condScores[1], perScores[1]); d == 0 {
		t.Fatal("per-loop cache matched last-loop cache after two tokens")
	}
	t.Logf("loop conditioning maxlogitdiff=%.6g cache diff=%.6g", d0, diff(condScores[1], perScores[1]))
}

func syntheticLoopModel(loops int) *model {
	const rows = 320
	m := &model{loops: loops, emb: make([]byte, rows*width*2), norms: map[string][]float32{"model.norm": make([]float32, width)}}
	for j := range m.norms["model.norm"] {
		m.norms["model.norm"][j] = 1
	}
	set := func(id int, value float32) {
		bits := uint16(math.Float32bits(value) >> 16)
		for j := 0; j < width; j++ {
			le.PutUint16(m.emb[2*(id*width+j):], bits)
		}
	}
	for id := 0; id < rows; id++ {
		set(id, 1)
	}
	set(20, 2)
	set(21, 4)
	m.tok = &tokenizer{vocab: map[string]int{"<unk>": 0, "<s>": 1, "</s>": 2, "▁": 20, "a": 21, "b": 22, "known": 300}, pieces: make([]string, rows), ranks: map[[2]int]int{}}
	for piece, id := range m.tok.vocab {
		m.tok.pieces[id] = piece
	}
	m.tok.pieces[5] = "<0x02>"
	m.tok.pieces[310] = "A"
	m.tok.pieces[311] = "B"
	return m
}

func installLoopStep(m *model, inputs *[]float32) *[layers][width]float32 {
	m.layerStep = func(i int, x []float32, state *[layers][width]float32) error {
		if i == loopRecurrentStart {
			*inputs = append(*inputs, x[0])
		}
		state[i][0]++
		for j := range x {
			x[j]++
		}
		return nil
	}
	return nil
}

func TestLoopHookTriggerAndInjection(t *testing.T) {
	m := syntheticLoopModel(2)
	var inputs []float32
	installLoopStep(m, &inputs)
	var events []LoopEvent
	hook := func(_ context.Context, e LoopEvent) (LoopDecision, error) {
		events = append(events, e)
		d := LoopDecision{Delta: make([]float32, width)}
		d.Delta[0] = 2
		return d, nil
	}
	s := sequence{m: m, loopHook: hook}
	if _, err := s.step(t.Context(), 5); err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Loop != 0 || events[1].Loop != 1 || events[0].Loops != 2 || events[0].Step != 0 || events[0].Token != 5 || events[0].Piece != "<0x02>" || events[0].Unknown || !events[0].Untrained {
		t.Fatal(events)
	}
	if len(inputs) != 2 || inputs[0] != 11 || inputs[1] != 38 {
		t.Fatal(inputs)
	}
	// Known tokens and BOS/EOS never invoke consultation.
	if _, err := s.step(t.Context(), 300); err != nil || len(events) != 2 {
		t.Fatal(err, len(events))
	}
	// <unk> is unknown, and Step advances with each token position.
	if _, err := s.step(t.Context(), 0); err != nil || len(events) != 4 || events[2].Step != 2 || events[2].Token != 0 || !events[2].Unknown || events[2].Untrained {
		t.Fatal(err, events)
	}
	// Resident streaming still injects before every pass.
	events, inputs = nil, nil
	s2 := sequence{m: m, loopHook: hook}
	if _, err := s2.advance(t.Context(), 5, true); err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || len(inputs) != 2 || inputs[0] != 11 || inputs[1] != 38 {
		t.Fatal(events, inputs)
	}
}

func TestLoopHookHostPredicate(t *testing.T) {
	m := syntheticLoopModel(1)
	m.untrainedToken = func(id int) bool { return id == 300 }
	var inputs []float32
	installLoopStep(m, &inputs)
	var events []LoopEvent
	hook := func(_ context.Context, e LoopEvent) (LoopDecision, error) {
		events = append(events, e)
		return LoopDecision{}, nil
	}
	s := sequence{m: m, loopHook: hook}
	for _, id := range []int{300, 1, 2, 0} {
		if _, err := s.step(t.Context(), id); err != nil {
			t.Fatal(err)
		}
	}
	if len(events) != 2 || events[0].Token != 300 || !events[0].Untrained || events[0].Unknown || events[0].Piece != "known" || events[1].Token != 0 || !events[1].Unknown {
		t.Fatal(events)
	}
}

func TestLoopHookPrefillAndHeaderStep(t *testing.T) {
	m := syntheticLoopModel(1)
	m.promptBatch = 32
	m.headerIDs = []int{1, 2}
	var inputs []float32
	installLoopStep(m, &inputs)
	var events []LoopEvent
	hook := func(_ context.Context, e LoopEvent) (LoopDecision, error) {
		events = append(events, e)
		return LoopDecision{}, nil
	}
	s := sequence{m: m, loopHook: hook}
	// The hook forces serial prompt processing so every token position is seen.
	if _, err := s.prefillIDs(t.Context(), []int{1, 2, 300, 5, 300}, 0); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Step != 3 || events[0].Token != 5 || !events[0].Untrained || len(inputs) != 5 {
		t.Fatal(events, len(inputs))
	}
	// A later sequence reuses the cached header state but keeps true positions.
	m.headerState = &s.state
	events = nil
	s2 := sequence{m: m, loopHook: hook}
	if _, err := s2.prefillIDs(t.Context(), []int{1, 2, 300, 5, 300}, 0); err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Step != 3 {
		t.Fatal(events)
	}
}

func TestLoopHookKnowledge(t *testing.T) {
	for _, tc := range []struct {
		weight float32
		want   float32
	}{
		{.5, 2.5}, {0, 4}, {-1, -2},
	} {
		m := syntheticLoopModel(1)
		var inputs []float32
		installLoopStep(m, &inputs)
		hook := func(_ context.Context, e LoopEvent) (LoopDecision, error) {
			return LoopDecision{Knowledge: "a", Weight: tc.weight}, nil
		}
		s := sequence{m: m, loopHook: hook}
		if _, err := s.step(t.Context(), 5); err != nil {
			t.Fatal(err)
		}
		// Input block adds 8 to the unit embedding; tokens "▁a" mean (2+4)/2 = 3.
		// The table's want includes the old unit embedding, so add 8.
		if len(inputs) != 1 || math.Abs(float64(inputs[0]-(8+tc.want))) > 1e-5 {
			t.Fatal(tc.weight, inputs)
		}
	}
}

func TestLoopHookValidation(t *testing.T) {
	m := syntheticLoopModel(1)
	x := make([]float32, width)
	large := make([]float32, width)
	large[0] = 33
	badNaN := make([]float32, width)
	badNaN[0] = float32(math.NaN())
	badInf := make([]float32, width)
	badInf[0] = float32(math.Inf(1))
	for _, d := range []LoopDecision{
		{Weight: 1},
		{Knowledge: "a", Weight: float32(math.NaN())},
		{Knowledge: "a", Weight: 9},
		{Knowledge: strings.Repeat("a", 513)},
		{Knowledge: strings.Repeat("a", 65)},
		{Delta: make([]float32, width-1)},
		{Delta: badNaN},
		{Delta: badInf},
		{Delta: large},
	} {
		if err := m.applyLoopDecision(x, d); err == nil {
			t.Fatalf("accepted invalid loop decision %.80v", d)
		}
	}
	if err := m.applyLoopDecision(x, LoopDecision{}); err != nil {
		t.Fatal(err)
	}
	// Hook failures fail closed before any recurrent pass. The input block is
	// not a recurrent loop pass, so only shared-block execution is checked.
	boom := errors.New("consultation denied")
	ran := false
	m.layerStep = func(i int, _ []float32, _ *[layers][width]float32) error {
		if i == loopRecurrentStart {
			ran = true
		}
		return nil
	}
	s := sequence{m: m, loopHook: func(context.Context, LoopEvent) (LoopDecision, error) { return LoopDecision{}, boom }}
	if _, err := s.step(t.Context(), 5); !errors.Is(err, boom) || ran {
		t.Fatal(err, ran)
	}
	// Cancellation prevents consultation and computation.
	calls := 0
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s = sequence{m: m, loopHook: func(context.Context, LoopEvent) (LoopDecision, error) { calls++; return LoopDecision{}, nil }}
	if _, err := s.step(ctx, 5); !errors.Is(err, context.Canceled) || calls != 0 || ran {
		t.Fatal(err, calls, ran)
	}
}

func TestLoopHookGenerateChangesToken(t *testing.T) {
	build := func() *model {
		m := syntheticLoopModel(1)
		var inputs []float32
		installLoopStep(m, &inputs)
		m.outputHead = func(x []float32) ([]float32, error) {
			scores := make([]float32, 320)
			if x[0] > 0.5 {
				scores[310] = 10
			} else {
				scores[311] = 10
			}
			return scores, nil
		}
		return m
	}
	base := build()
	text, err := base.decodeWith(t.Context(), []int{5}, h.GenerateParams{MaxTokens: 1}, nil, nil)
	if err != nil || text != "A" {
		t.Fatal(text, err)
	}
	hooked := build()
	seen := 0
	hook := func(_ context.Context, e LoopEvent) (LoopDecision, error) {
		seen++
		if e.Token != 5 || e.Loop != 0 || e.Loops != 1 {
			t.Fatal(e)
		}
		d := LoopDecision{Delta: make([]float32, width)}
		d.Delta[0] = -maxLoopDeltaNorm
		return d, nil
	}
	text, err = hooked.decodeWith(t.Context(), []int{5}, h.GenerateParams{MaxTokens: 1}, nil, hook)
	if err != nil || text != "B" || seen != 1 {
		t.Fatal(text, err, seen)
	}
	// A hook error discards buffered output.
	denied := build()
	_, err = denied.decodeWith(t.Context(), []int{5}, h.GenerateParams{MaxTokens: 1}, nil, func(context.Context, LoopEvent) (LoopDecision, error) {
		return LoopDecision{}, errors.New("database denied")
	})
	if err == nil {
		t.Fatal("decode accepted denied loop consultation")
	}
}
