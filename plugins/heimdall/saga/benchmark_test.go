//go:build linux

package saga

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type snapshot struct {
	RSS, PeakRSS, Heap, VRAM, GTT uint64
}

func sample() snapshot {
	var usage syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	read := func(path string, index int) uint64 {
		b, err := os.ReadFile(path)
		if err != nil {
			return 0
		}
		v, _ := strconv.ParseUint(strings.Fields(string(b))[index], 10, 64)
		return v
	}
	device := os.Getenv("SAGA_DRM")
	return snapshot{read("/proc/self/statm", 1) * uint64(os.Getpagesize()), uint64(usage.Maxrss) * 1024, mem.HeapAlloc, read(device+"/mem_info_vram_used", 0), read(device+"/mem_info_gtt_used", 0)}
}

func TestProfile(t *testing.T) {
	dest := os.Getenv("SAGA_PROFILE")
	if dest == "" {
		t.Skip("set SAGA_PROFILE to write measurements")
	}
	stats := map[string]any{"before": sample(), "threads": runtime.GOMAXPROCS(0), "go": runtime.Version()}
	start := time.Now()
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Vulkan: os.Getenv("SAGA_VULKAN") == "1"})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	stats["load_seconds"] = time.Since(start).Seconds()
	stats["loaded"] = sample()
	runtime.GC()
	stats["resident"] = sample()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	save := func() {
		data, err := json.MarshalIndent(stats, "", "  ")
		check(err)
		check(os.WriteFile(dest, data, 0644))
	}
	m := g.model
	q := "Please look up readiness using the available tools."
	ids, err := m.tok.encode(prompt(q))
	check(err)
	stats["prompt_tokens"] = len(ids)
	var runs []map[string]any
	for i := 0; i < 4; i++ {
		var emitted []time.Time
		start := time.Now()
		text, err := g.GenerateWithHook(t.Context(), q, h.GenerateParams{MaxTokens: 64}, func(_ context.Context, e TokenEvent) (Decision, error) {
			if e.Token != 2 {
				emitted = append(emitted, time.Now())
			}
			return Decision{}, nil
		})
		check(err)
		elapsed := time.Since(start)
		if len(emitted) < 2 {
			t.Fatal("too few tokens", text)
		}
		first := emitted[0].Sub(start)
		decode := emitted[len(emitted)-1].Sub(emitted[0])
		runs = append(runs, map[string]any{"first_s": first.Seconds(), "total_s": elapsed.Seconds(), "decode_tps": float64(len(emitted)-1) / decode.Seconds(), "end_to_end_tps": float64(len(emitted)) / elapsed.Seconds(), "output_tokens": len(emitted), "text": text, "memory": sample()})
	}
	stats["runs"] = runs
	save()
	if os.Getenv("SAGA_LONG") != "1" {
		return
	}
	// An identical prefix can be forked because sequence.state is an array.
	// Continue a single stream, probing independent suffixes without changing it.
	const prefix = "The secret word is blue."
	const suffix = "The secret word is"
	var results []map[string]any
	seq := sequence{m: m}
	var processed []int
	var elapsed time.Duration
	for _, length := range []int{32, 128, 256, 512, 1024, 1536, 2047} {
		filler := " ordinary"
		base, err := m.tok.encode(prefix + " " + suffix)
		check(err)
		text := prefix + strings.Repeat(filler, length-len(base)) + " " + suffix
		all, err := m.tok.encode(text)
		check(err)
		tail, err := m.tok.encode(" " + suffix)
		check(err)
		n := len(all) - len(tail) + 2
		if len(all) != length || n < len(processed) || !slices.Equal(all[:len(processed)], processed) {
			t.Fatalf("bad prefix %d %d %d", len(all), length, n)
		}
		start = time.Now()
		for _, id := range all[len(processed):n] {
			_, err := seq.step(t.Context(), id)
			check(err)
		}
		elapsed += time.Since(start)
		processed = all[:n]
		branch := seq
		var x []float32
		for _, id := range all[n:] {
			x, err = branch.step(t.Context(), id)
			check(err)
		}
		logits, err := m.logits(x)
		check(err)
		plain, err := m.project("lm_head", x)
		check(err)
		best := func(s []float32) string { return m.tok.pieces[slices.Index(s, slices.Max(s))] }
		results = append(results, map[string]any{"tokens": length, "prefix_tokens": n, "prefill_s": elapsed.Seconds(), "prefill_tps": float64(n) / elapsed.Seconds(), "adapted": best(logits), "base": best(plain), "memory": sample()})
		stats["context"] = results
		save()
		t.Log(fmt.Sprint(results[len(results)-1]))
	}
}

// TestLoopProfile compares the default single pass with Dory recurrence and
// conditioning on the native GPU backend. Set SAGA_LOOP_PROFILE to a JSON
// output path. Optional SAGA_LOOP_WEIGHTS loads the fitted SAGALOOP table.
func TestLoopProfile(t *testing.T) {
	dest := os.Getenv("SAGA_LOOP_PROFILE")
	if dest == "" {
		t.Skip("set SAGA_LOOP_PROFILE to write loop measurements")
	}
	g, err := Open(t.Context(), Options{
		Directory: os.Getenv("SAGA_MODEL"),
		Vulkan:    os.Getenv("SAGA_VULKAN") == "1",
		Metal:     os.Getenv("SAGA_METAL") == "1",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	var cond *loopConditioning
	if path := os.Getenv("SAGA_LOOP_WEIGHTS"); path != "" {
		cond, err = loadLoopConditioning(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	type config struct {
		name  string
		loops int
		cache loopCacheMode
		cond  *loopConditioning
	}
	configs := []config{
		{"single_pass", 1, loopCacheLast, nil},
		{"dory2_last_zero", 2, loopCacheLast, nil},
		{"dory2_perloop_zero", 2, loopCachePerLoop, nil},
	}
	if cond != nil {
		configs = append(configs, config{"dory2_last_fitted", 2, loopCacheLast, cond})
	}
	m := g.model
	q := "Please look up readiness using the available tools."
	report := map[string]any{
		"threads": runtime.GOMAXPROCS(0), "go": runtime.Version(),
		"before": sample(), "loaded": sample(), "configs": []map[string]any{},
	}
	results := report["configs"].([]map[string]any)
	for _, cfg := range configs {
		m.loops, m.loopCache, m.loopCond = cfg.loops, cfg.cache, cfg.cond
		runtime.GC()
		item := map[string]any{"name": cfg.name, "loops": cfg.loops, "cache": int(cfg.cache), "cond": cfg.cond != nil, "resident": sample()}
		var runs []map[string]any
		for range 3 {
			var emitted []time.Time
			start := time.Now()
			text, err := g.GenerateWithHook(t.Context(), q, h.GenerateParams{MaxTokens: 64}, func(_ context.Context, e TokenEvent) (Decision, error) {
				if e.Token != 2 {
					emitted = append(emitted, time.Now())
				}
				return Decision{}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			elapsed := time.Since(start)
			if len(emitted) < 2 {
				t.Fatal("too few tokens", text)
			}
			decode := emitted[len(emitted)-1].Sub(emitted[0])
			runs = append(runs, map[string]any{
				"first_s": emitted[0].Sub(start).Seconds(), "total_s": elapsed.Seconds(),
				"decode_tps":     float64(len(emitted)-1) / decode.Seconds(),
				"end_to_end_tps": float64(len(emitted)) / elapsed.Seconds(),
				"output_tokens":  len(emitted), "text": text,
			})
		}
		item["runs"] = runs
		item["memory"] = sample()
		results = append(results, item)
	}
	report["configs"] = results
	b, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dest, b, 0o644); err != nil {
		t.Fatal(err)
	}
}
