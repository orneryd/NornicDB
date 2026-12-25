package saga

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestExpertParaphrase(t *testing.T) {
	root := os.Getenv("SAGA_MODEL")
	path := os.Getenv("SAGA_PARAPHRASE")
	if path == "" {
		t.Skip()
	}
	data, e := os.ReadFile(filepath.Join(root, "mmfree/tokenizer.json"))
	if e != nil {
		t.Fatal(e)
	}
	tok, e := newTokenizer(data)
	if e != nil {
		t.Fatal(e)
	}
	routerPath := os.Getenv("SAGA_ROUTER_TEST")
	if routerPath == "" {
		routerPath = filepath.Join(path, "router.bin")
	}
	router, e := readExpert(routerPath, 16512)
	if e != nil {
		t.Fatal(e)
	}
	b := expertBank{router: router}
	f, e := os.Open(filepath.Join(path, "examples.jsonl"))
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	d := json.NewDecoder(f)
	reword := strings.NewReplacer("Differentiate:", "Find the derivative of", "Evaluate:", "Compute", "Integrate:", "Find an antiderivative of", "Decompose:", "Break this question into steps:", "Premises:", "Given:", "Conclusion:", "Claim:", "True, False or Uncertain?", "Is the claim established, contradicted, or unknown?", "Premise:", "Given:", "Hypothesis:", "Claim:", "Does this follow?", "Is that implied?", "\nAnswer:", "\nResponse:")
	wanted := map[string]int{"logic": 0, "formal": 0, "gsm": 1, "derivatives": 2, "integrals": 2, "limits": 2, "break": 3}
	var n, correct int
	counts := map[string]int{}
	for {
		var r struct{ Task, Prompt, Split string }
		if e := d.Decode(&r); e == io.EOF {
			break
		} else if e != nil {
			t.Fatal(e)
		}
		if r.Split != "validation" {
			continue
		}
		original, err := tok.encode(r.Prompt)
		if err != nil || b.route(original) != wanted[r.Task] {
			t.Fatal("original routing mismatch", r.Task, err)
		}
		ids, e := tok.encode(reword.Replace(r.Prompt))
		if e != nil {
			t.Fatal(e)
		}
		n++
		if b.route(ids) == wanted[r.Task] {
			correct++
			counts[r.Task]++
		}
	}
	if n != 168 {
		t.Fatal(n)
	}
	t.Log(correct, n, counts)
}

func TestExpertRouting(t *testing.T) {
	b := expertBank{router: make([]byte, 4096*4)}
	b.router[4*2] = 255
	b.router[4*2+2] = 6
	b.router[4*3+3] = 7
	if b.route([]int{1, 2, 4098, 2, 3}) != 3 || b.route([]int{1, 2}) != 2 {
		t.Fatal("binary signed features")
	}
	p := filepath.Join(t.TempDir(), "expert")
	if e := os.WriteFile(p, []byte{1, 2}, 0600); e != nil {
		t.Fatal(e)
	}
	for _, n := range []int{1, 2, 3} {
		if _, e := readExpert(p, n); (e == nil) != (n == 2) {
			t.Fatal(n, e)
		}
	}
}

func TestExpertMemory(t *testing.T) {
	if os.Getenv("SAGA_MEMORY") != "1" {
		t.Skip()
	}
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), ProblemExperts: os.Getenv("SAGA_EXPERTS"), Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1"})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	prompt := "Differentiate: 6 x + 1\nAnswer:"
	if g.experts != nil {
		var durations []time.Duration
		for i := 0; i < 24; i++ {
			start := time.Now()
			for _, k := range []int{i % 4, 4} {
				if e := g.experts.apply(g.model, k); e != nil {
					t.Fatal(e)
				}
			}
			durations = append(durations, time.Since(start))
		}
		slices.Sort(durations)
		t.Log("median install and restore", durations[12])
	}
	for i := 0; i < 2; i++ {
		a, e := g.CompleteProblem(t.Context(), prompt, 4)
		if e != nil {
			t.Fatal(e)
		}
		t.Log("answer", a)
	}
	debug.FreeOSMemory()
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	t.Log("heap bytes", s.HeapAlloc)
	paths, _ := filepath.Glob("/proc/self/fdinfo/*")
	for _, p := range append(paths, "/proc/self/status") {
		data, _ := os.ReadFile(p)
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "VmRSS:") || strings.HasPrefix(line, "drm-memory-vram:") {
				t.Log(line)
			}
		}
	}
}
