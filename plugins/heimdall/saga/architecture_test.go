package saga

import (
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

func TestLatentCacheSharingAndBound(t *testing.T) {
	var c latentCache
	for i := range latentWindow + (latentTop+1)*latentStride + 2 {
		for member := range 2 {
			var row [latentWidth]float32
			row[0] = float32(i + 1 + member*100)
			c.push(member, row[:])
		}
	}
	if len(c.history) != latentTop+1 {
		t.Fatalf("compressed entries: got %d", len(c.history))
	}
	q := make([]float32, latentIndex)
	q[0] = 1
	c.selectGlobal(q)
	a, b := c.candidates(0), c.candidates(1)
	if len(a) != latentTop+latentWindow+2 || len(a) != len(b) {
		t.Fatalf("replay lengths: %d, %d", len(a), len(b))
	}
	for i := range latentTop {
		if a[i] != b[i] {
			t.Fatal("reader did not reuse writer's global latents")
		}
	}
	if a[0].kv[0] <= a[latentTop-1].kv[0] || b[len(b)-1].kv[0]-a[len(a)-1].kv[0] != 100 {
		t.Fatal("global selection or private local state changed")
	}
	fork := c.fork()
	for range 2 {
		fork.push(0, make([]float32, latentWidth))
	}
	if len(fork.history) != len(c.history)+1 || len(c.history) != latentTop+1 {
		t.Fatal("fork updated committed history")
	}
	var input [latentWidth]float32
	input[0], input[1], input[2] = -6, 4, -0.5
	packed := packLatent(input)
	if got := packed.unpack(); got != input {
		t.Fatalf("FP4 exact values: %v", got[:3])
	}
	saved := saveLatents(&c)
	start := c.local[0].count - latentWindow
	replay := saved.restore(start)
	for member := range 2 {
		replay.push(member, input[:])
	}
	replay.selectGlobal(q)
	if len(replay.history) != len(saved.history) || replay.nSelect >= c.nSelect {
		t.Fatal("bounded replay wrote history or saw future global entries")
	}
	for member := range 2 {
		if entries := replay.candidates(member); len(entries) != replay.nSelect+1 {
			t.Fatalf("member %d saw local latents before replay start", member)
		}
	}
}

func TestAdaptiveDeltaUsesDoubledAnchor(t *testing.T) {
	e := prepareELR(make([]float32, elrSize))
	anchor, x := make([]float32, width), make([]float32, width)
	anchor[0], x[0] = 2, 2
	pass := &e.passes[1][0]
	gate := e.begin(x, anchor, 0, pass)
	if x[0] != 4 || math.Abs(float64(gate[0])-.5*math.Log(2)) > 1e-6 {
		t.Fatalf("first loop starts from %g with beta %g", x[0], gate[0])
	}
	pass.finish(x, anchor, gate, 0)
	want := 2 + math.Log(2)
	if math.Abs(float64(x[0])-want) > 1e-6 {
		t.Fatalf("first loop updated to %g, want %g", x[0], want)
	}
	second := &e.passes[1][1]
	second.finish(x, anchor, gate, 1)
	if x[0] != anchor[0] {
		t.Fatal("zero-initialized later exit was not identity")
	}
}

func TestArchitectureTraceQuarantine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "traces.jsonl")
	data := `{"split":"train","prompt":"Find a notebook","kind":"query","trace":"Search the catalog.","observation":"There are two notebooks."}
{"split":"train","prompt":"Read the note","kind":"reason","trace":"Compare the source roles.","verdict":"yes"}
{"split":"tune","prompt":"Which one?","kind":"clarify","trace":"Can you tell me the color?"}
{"split":"tune","prompt":"Find a notebook","kind":"tool","trace":"Read the catalog."}
`
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	tok := &tokenizer{}
	if _, _, _, err := readArchitectureTraces(path, tok, 256, false); err == nil {
		t.Fatal("accepted an unsupported verdict field")
	}
	train, tune, dropped, err := readArchitectureTraces(path, tok, 256, true)
	if err != nil || len(train) != 1 || len(tune) != 1 || len(dropped) != 2 ||
		dropped[0] != 2 || dropped[1] != 4 || train[0].knowledge == "" {
		t.Fatalf("quarantine train=%d tune=%d lines=%v err=%v", len(train), len(tune), dropped, err)
	}
}

func TestLoopDraftDiscardsRejectedSuffix(t *testing.T) {
	m := syntheticLoopModel(1)
	m.layerStep = func(layer int, x []float32, state *[layers][width]float32) error {
		if layer == 0 {
			state[0][0] += x[0]
			x[1] += state[0][0]
		}
		return nil
	}
	m.outputHead = func([]float32) ([]float32, error) {
		return []float32{0, 0, 0, 0, 0, 1}, nil
	}
	s := &sequence{m: m}
	x, err := s.step(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	ref := s.clone()
	draft := loopDrafter{seq: s, x: x}
	if err := draft.propose(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	if len(draft.pending) != 3 || draft.seq.pos != 1 {
		t.Fatal("proposal changed the committed prefix")
	}
	for _, token := range []int{5, 21} {
		if err := draft.commit(t.Context(), token); err != nil {
			t.Fatal(err)
		}
		x, err = ref.step(t.Context(), token)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(draft.pending) != 0 || draft.seq.pos != ref.pos ||
		draft.seq.state != ref.state || !slices.Equal(draft.x, x) {
		t.Fatal("rejected draft affected the replacement token")
	}
}

func architectureFixture(t *testing.T) (elr, hybrid string) {
	t.Helper()
	rng := rand.New(rand.NewPCG(1, 2))
	backend := cpu{}
	model, err := initHybrid(t.Context(), backend, rng)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	elr, hybrid = filepath.Join(dir, "elr.bin"), filepath.Join(dir, "hybrid.bin")
	for _, spec := range []struct {
		path  string
		write func(*os.File) error
	}{
		{elr, func(f *os.File) error { return writeELR(f, initELRParams(rng)) }},
		{hybrid, func(f *os.File) error { return writeHybrid(f, model, backend) }},
	} {
		f, err := os.Create(spec.path)
		if err != nil {
			t.Fatal(err)
		}
		if err := spec.write(f); err != nil {
			f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	info, err := os.Stat(hybrid)
	if err != nil || info.Size() != int64(hybridSize) {
		t.Fatalf("hybrid format size: %v, %v", info, err)
	}
	return elr, hybrid
}

func TestArchitectureCheckpoint(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	if dir == "" {
		t.Skip("set SAGA_MODEL to exercise the integrated architecture")
	}
	elr, hybrid := architectureFixture(t)
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	o := Options{Directory: dir, Loops: 2, ELRWeights: elr, HybridWeights: hybrid, LoopDraft: 2, RouteConsultMargin: 1e6}
	// Both checkpoints load the same seeded sidecars via the public options.
	gpu := o
	gpu.Metal, gpu.Vulkan = metal, vulkan
	r := &loopRouter{rows: []map[string]any{{"value": "blue"}}}
	gpu.LoopDatabase, gpu.LoopDatabaseName = r, "alias"
	gpu.LoopQuery = "MATCH (n) WHERE n.text=$text RETURN n.value AS value LIMIT 4"
	p, err := New(t.Context(), gpu)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	m := p.model
	seq := sequence{m: m}
	ids := []int{1, 10983, 28725}
	x, err := seq.prefillIDs(t.Context(), ids, 3)
	if err != nil {
		t.Fatal(err)
	}
	got, err := m.logits(x)
	if err != nil {
		t.Fatal(err)
	}
	if metal || vulkan {
		cpu, err := Open(t.Context(), o)
		if err != nil {
			t.Fatal(err)
		}
		defer cpu.Close()
		ref := sequence{m: cpu.model}
		z, err := ref.prefillIDs(t.Context(), ids, 3)
		if err != nil {
			t.Fatal(err)
		}
		want, err := cpu.model.logits(z)
		if err != nil {
			t.Fatal(err)
		}
		var maxDelta float64
		for i, v := range want {
			maxDelta = max(maxDelta, math.Abs(float64(got[i]-v)))
		}
		id, _, err := bestScore(got)
		refID, _, refErr := bestScore(want)
		t.Logf("CPU/device max logit delta %.6g, greedy %d/%d", maxDelta, refID, id)
		if err != nil || refErr != nil || id != refID || !(maxDelta < .001) {
			t.Fatal("CPU/device mismatch")
		}
	}
	params := h.GenerateParams{MaxTokens: 3}
	withDraft, err := m.decode(t.Context(), ids, params, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.loopDraft = 0
	direct, err := m.decode(t.Context(), ids, params, nil)
	if err != nil || direct != withDraft {
		t.Fatalf("draft = %q, direct = %q, err = %v", withDraft, direct, err)
	}
	// Route consultation on a known token goes through the same read
	// authorization and fail-closed contract as untrained tokens.
	allow := true
	ctx := loopAuthCtx(&allow)
	hook, err := p.loopLookup(ctx, "Which color?")
	if err != nil {
		t.Fatal(err)
	}
	routed := sequence{m: m, loopHook: hook}
	if _, err := routed.step(ctx, 10983); err != nil || r.reads != 4 {
		t.Fatalf("expected four route consultations; reads = %d, err = %v", r.reads, err)
	}
	allow = false
	if text, err := p.Generate(ctx, "Which color?", params); err == nil || text != "" || r.reads != 4 {
		t.Fatalf("denied generation: text = %q, reads = %d, err = %v", text, r.reads, err)
	}
}

func TestArchitectureReplayCheckpoint(t *testing.T) {
	dir := os.Getenv("SAGA_MODEL")
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if dir == "" || (!metal && !vulkan) {
		t.Skip("set SAGA_MODEL and select Metal or Vulkan to test GPU prefix replay")
	}
	elr, hybrid := architectureFixture(t)
	g, err := Open(t.Context(), Options{
		Directory: dir, Loops: 2, LoopCache: "per_loop",
		ELRWeights: elr, HybridWeights: hybrid, Metal: metal, Vulkan: vulkan,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	ids := make([]int, latentWindow+2*latentStride)
	ids[0] = 1
	for i := 1; i < len(ids); i++ {
		ids[i] = 300 + 733*i
	}
	m.headerIDs = ids[:len(ids)-2]
	first, warm := sequence{m: m}, sequence{m: m}
	if _, err := first.prefillIDs(t.Context(), ids, 0); err != nil {
		t.Fatal(err)
	}
	prefix := m.headerReplay
	if prefix == nil || len(prefix.latents[0].history) != 1 || len(prefix.loopLatent[0].history) != 1 {
		t.Fatal("public prefix did not save compressed history")
	}
	x, err := warm.prefillIDs(t.Context(), ids, 0)
	if err != nil {
		t.Fatal(err)
	}
	if warm.pos != len(ids) || len(warm.latents[0].history) != 2 ||
		len(warm.loopLatent[0].history) != 2 || len(warm.loopLatent[1].history) != 2 ||
		len(prefix.latents[0].history) != 1 || len(prefix.loopLatent[0].history) != 1 {
		t.Fatal("replay did not preserve prefix history or resume append at the suffix")
	}
	scores, err := m.logits(x)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := bestScore(scores); err != nil {
		t.Fatal(err)
	}
}

func TestArchitectureThroughput(t *testing.T) {
	if os.Getenv("SAGA_ARCH_PROFILE") != "1" {
		t.Skip("set SAGA_ARCH_PROFILE=1 to measure steady-state decode")
	}
	elr, hybrid := architectureFixture(t)
	base := Options{Directory: os.Getenv("SAGA_MODEL"), Metal: os.Getenv("SAGA_METAL") == "1",
		Vulkan: os.Getenv("SAGA_VULKAN") == "1"}
	sidecars := base
	sidecars.Loops, sidecars.ELRWeights, sidecars.HybridWeights = 2, elr, hybrid
	for _, mode := range []struct {
		name string
		opts Options
	}{
		{"baseline", base},
		{"ELR_and_hybrid", sidecars},
	} {
		t.Run(mode.name, func(t *testing.T) {
			g, err := Open(t.Context(), mode.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Close()
			s := sequence{m: g.model}
			x, err := s.prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 32)
			if err != nil {
				t.Fatal(err)
			}
			const tokens = 32
			start := time.Now()
			for range tokens {
				logits, err := g.model.logits(x)
				if err != nil {
					t.Fatal(err)
				}
				id, _, err := bestScore(logits)
				if err != nil {
					t.Fatal(err)
				}
				x, err = s.advance(t.Context(), id, true)
				if err != nil {
					t.Fatal(err)
				}
			}
			elapsed := time.Since(start)
			t.Logf("%d tokens, %.2f tokens/s, %v/token", tokens, tokens/elapsed.Seconds(), elapsed/tokens)
		})
	}
}
