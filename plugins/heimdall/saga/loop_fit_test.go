package saga

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeLoopExamples(t *testing.T, lines string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "examples.jsonl")
	if err := os.WriteFile(path, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadLoopExamplesValidationAndSelection(t *testing.T) {
	line := `{"task":"gsm","split":"train","prompt":"p","x":[1,2,3],"y":[4]}` + "\n"
	rows, dropped, err := loadLoopExamples(writeLoopExamples(t, line+`{"task":"gsm","split":"tune","prompt":"q","x":[1,2,3,5],"y":[6]}`+"\n"), false)
	if err != nil || dropped != 0 || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	// Shortest examples first, deterministic tie-break, max token filter.
	sel := selectLoopExamples(rows, "train", 10, 3)
	if len(sel) != 1 || sel[0].Prompt != "p" {
		t.Fatal(sel)
	}
	if sel := selectLoopExamples(rows, "tune", 0, 3); len(sel) != 0 {
		t.Fatal(sel)
	}
	bad := []string{
		`not json`,
		`{"task":"x","split":"wrong","prompt":"p","x":[1,2],"y":[3]}`,
		`{"task":"x","split":"train","prompt":"p","x":[0,2],"y":[3]}`,
		`{"task":"x","split":"train","prompt":"p","x":[1,2],"y":[]}`,
		`{"task":"x","split":"train","prompt":"p","x":[1,2],"y":[3,40000]}`,
		"",
	}
	for _, l := range bad {
		if _, _, err := loadLoopExamples(writeLoopExamples(t, l+"\n"), false); err == nil {
			t.Fatalf("accepted invalid examples %q", l)
		}
	}
	dup := line + line
	if _, _, err := loadLoopExamples(writeLoopExamples(t, dup), false); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatal("accepted duplicate prompt", err)
	}
	malformed := `{"task":"logic","split":"train","prompt":"Premise: p\nHypothesis: \nDoes this follow?","x":[1,2,3],"y":[4]}` + "\n"
	if _, _, err := loadLoopExamples(writeLoopExamples(t, malformed), false); err == nil || !strings.Contains(err.Error(), "malformed") {
		t.Fatal("strict loader accepted malformed prompt field", err)
	}
	rows, dropped, err = loadLoopExamples(writeLoopExamples(t, malformed+line), true)
	if err != nil || dropped != 1 || len(rows) != 1 {
		t.Fatal(rows, dropped, err)
	}
	if !MalformedExamplePrompt("logic", "Hypothesis: \nx") || MalformedExamplePrompt("logic", "Hypothesis: yes\nx") {
		t.Fatal("malformed prompt detector")
	}
}

func TestLoopFitConfigValidation(t *testing.T) {
	ok := LoopFitConfig{ExamplesPath: "e", OutputPath: "o", Budget: 2, Steps: 1, Samples: 1, MaxTokens: 16, Epsilon: 0.001, LR: 0.001, MaxUpdate: 0.01, EvalEvery: 1}
	if err := validateLoopFitConfig(ok); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*LoopFitConfig){
		func(c *LoopFitConfig) { c.Budget = 1 },
		func(c *LoopFitConfig) { c.Budget = 5 },
		func(c *LoopFitConfig) { c.Steps = 0 },
		func(c *LoopFitConfig) { c.Samples = 0 },
		func(c *LoopFitConfig) { c.MaxTokens = contextSize + 1 },
		func(c *LoopFitConfig) { c.Epsilon = 0 },
		func(c *LoopFitConfig) { c.Epsilon = 0.2 },
		func(c *LoopFitConfig) { c.Epsilon = math.NaN() },
		func(c *LoopFitConfig) { c.LR = 0 },
		func(c *LoopFitConfig) { c.MaxUpdate = 2 },
		func(c *LoopFitConfig) { c.ExamplesPath = "" },
	} {
		c := ok
		mutate(&c)
		if err := validateLoopFitConfig(c); err == nil {
			t.Fatalf("accepted invalid config %+v", c)
		}
	}
}

func TestLoopAdamAndConditioningHelpers(t *testing.T) {
	theta := make([]float32, 4096)
	a := &loopAdam{}
	grad := make([]float64, len(theta))
	for i := range grad {
		grad[i] = 1
	}
	// Total norm before clipping is 4096*0.1; bound must limit the L2 step.
	got := a.step(theta, grad, 0.1, 0.9, 0.999, 1e-8, 0.25, 1)
	if math.Abs(got-0.25) > 1e-9 {
		t.Fatal(got)
	}
	var norm2 float64
	for _, v := range theta {
		norm2 += float64(v) * float64(v)
		if v >= 0 {
			t.Fatal("gradient did not move parameter negative", v)
		}
	}
	if math.Abs(math.Sqrt(norm2)-0.25) > 1e-5 {
		t.Fatal("clipped update norm", math.Sqrt(norm2))
	}
	if a.step(theta, grad[:10], 0.1, 0.9, 0.999, 1e-8, 0.25, 2) != 0 {
		t.Fatal("accepted mismatched gradient")
	}
	lc := new(loopConditioning)
	lc.cond[1][0][0] = 10
	lc.cond[1][0][1] = -9
	lc.cond[1][0][2] = float32(math.NaN())
	lc.cond[1][0][3] = 0.5
	clampLoopFitConditioning(lc, 2)
	if lc.cond[1][0][0] != 4 || lc.cond[1][0][1] != -4 || lc.cond[1][0][2] != 0 || lc.cond[1][0][3] != 0.5 || lc.cond[0][0][0] != 0 {
		t.Fatal(lc.cond[1][0][:4])
	}
	if !loopCondIsZero(new(loopConditioning)) || loopCondIsZero(lc) {
		t.Fatal("zero detection")
	}
	if !loopCondEqual(nil, nil) || loopCondEqual(nil, lc) || loopCondEqual(lc, new(loopConditioning)) {
		t.Fatal("equality")
	}
	copyLC := *lc
	if !loopCondEqual(lc, &copyLC) {
		t.Fatal("equality copy")
	}
	if sums := loopConditioningSummary(lc); sums[1][0] != math.Sqrt(16+16+0.25) {
		t.Fatal(sums[1][0])
	}
}
