package saga

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strings"
)

// LoopFitConfig configures native-Go, derivative-free fitting of the additive
// Dory2.0 loop conditioning table (SAGALOOP v1). The 2.7B backbone remains
// frozen. Each step uses a simultaneous-perturbation estimate from two
// teacher-forced loss evaluations and takes an Adam-preconditioned, norm
// bounded step on the selected budget's conditioning vectors. This is a small
// research fitter, not full Dory2.0 training: no FiLM, gate, draft or backbone
// parameters are optimized.
type LoopFitConfig struct {
	ExamplesPath string
	OutputPath   string
	Budget       int
	Steps        int
	Samples      int
	EvalSamples  int
	MaxTokens    int
	Epsilon      float64
	LR           float64
	MaxUpdate    float64
	Seed         uint64
	EvalEvery    int
	// SkipMalformed excludes structurally malformed labeled prompt fields
	// (for example an empty "Hypothesis:" line) and reports the count,
	// instead of failing closed on the whole file.
	SkipMalformed bool
}

type LoopFitReport struct {
	Examples         string                      `json:"examples"`
	Output           string                      `json:"output,omitempty"`
	Budget           int                         `json:"budget"`
	Steps            int                         `json:"steps"`
	Samples          int                         `json:"samples"`
	EvalSamples      int                         `json:"eval_samples"`
	MaxTokens        int                         `json:"max_tokens"`
	Epsilon          float64                     `json:"epsilon"`
	LR               float64                     `json:"lr"`
	MaxUpdate        float64                     `json:"max_update"`
	Seed             uint64                      `json:"seed"`
	TrainRows        int                         `json:"train_rows"`
	EvalRows         int                         `json:"eval_rows"`
	InitialTrainLoss float64                     `json:"initial_train_loss"`
	FinalTrainLoss   float64                     `json:"final_train_loss"`
	InitialEvalLoss  float64                     `json:"initial_eval_loss"`
	FinalEvalLoss    float64                     `json:"final_eval_loss"`
	BestEvalLoss     float64                     `json:"best_eval_loss"`
	BestStep         int                         `json:"best_step"`
	SelectedZero     bool                        `json:"selected_zero_conditioning"`
	Changed          bool                        `json:"changed"`
	DroppedMalformed int                         `json:"dropped_malformed"`
	History          []LoopFitCheck              `json:"history,omitempty"`
	Norms            [maxLoops][maxLoops]float64 `json:"norms"`
}

type LoopFitCheck struct {
	Step      int     `json:"step"`
	TrainLoss float64 `json:"train_loss,omitempty"`
	EvalLoss  float64 `json:"eval_loss,omitempty"`
	StepNorm  float64 `json:"step_norm"`
	LossDiff  float64 `json:"loss_diff"`
}

type loopExample struct {
	Task   string `json:"task"`
	Split  string `json:"split"`
	Prompt string `json:"prompt"`
	X      []int  `json:"x"`
	Y      []int  `json:"y"`
	// Optional synthetic observation for architecture training only.
	knowledge string
	action    string
}

// MalformedExamplePrompt reports whether a tokenized prompt contains a
// labeled field with an empty value (for example "Hypothesis: " at end of
// line), the known defect in two raw logic rows and one prepared v2 example.
func MalformedExamplePrompt(task, prompt string) bool {
	for _, raw := range strings.Split(prompt, "\n") {
		line := strings.TrimSpace(raw)
		for _, label := range []string{"Premise:", "Premises:", "Hypothesis:", "Conclusion:"} {
			if strings.HasPrefix(line, label) && strings.TrimSpace(strings.TrimPrefix(line, label)) == "" {
				return true
			}
		}
	}
	return false
}

func loadLoopExamples(path string, skipMalformed bool) ([]loopExample, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	var rows []loopExample
	line := 0
	dropped := 0
	seen := map[string]bool{}
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var e loopExample
		if err := json.Unmarshal([]byte(text), &e); err != nil {
			return nil, dropped, fmt.Errorf("line %d: %w", line, err)
		}
		if e.Task == "" || (e.Split != "train" && e.Split != "tune" && e.Split != "validation") || e.Prompt == "" || len(e.X) < 2 || len(e.Y) == 0 || e.X[0] != 1 || len(e.X)+len(e.Y)-1 > contextSize {
			return nil, dropped, fmt.Errorf("line %d: invalid loop example", line)
		}
		if MalformedExamplePrompt(e.Task, e.Prompt) {
			if !skipMalformed {
				return nil, dropped, fmt.Errorf("line %d: malformed labeled prompt field", line)
			}
			dropped++
			continue
		}
		for _, id := range append(append([]int{}, e.X...), e.Y...) {
			if id < 0 || id >= vocabSize {
				return nil, dropped, fmt.Errorf("line %d: token id %d outside vocabulary", line, id)
			}
		}
		if seen[e.Prompt] {
			return nil, dropped, fmt.Errorf("line %d: duplicate prompt", line)
		}
		seen[e.Prompt] = true
		rows = append(rows, e)
	}
	if err := sc.Err(); err != nil {
		return nil, dropped, err
	}
	if len(rows) == 0 {
		return nil, dropped, errors.New("no loop examples")
	}
	return rows, dropped, nil
}

func validateLoopFitConfig(cfg LoopFitConfig) error {
	if cfg.ExamplesPath == "" || cfg.OutputPath == "" {
		return errors.New("loop fit requires examples and output paths")
	}
	if cfg.Budget < 2 || cfg.Budget > maxLoops {
		return errors.New("loop fit budget must be 2..4 (budget 1 has no extra loop)")
	}
	if cfg.Steps <= 0 || cfg.Samples <= 0 || cfg.EvalSamples < 0 || cfg.MaxTokens <= 0 || cfg.EvalEvery <= 0 {
		return errors.New("loop fit counts must be positive")
	}
	if !(cfg.Epsilon > 0) || math.IsInf(cfg.Epsilon, 0) || math.IsNaN(cfg.Epsilon) || cfg.Epsilon > 0.1 {
		return errors.New("loop fit epsilon must be finite in (0, 0.1]")
	}
	if !(cfg.LR > 0) || math.IsInf(cfg.LR, 0) || math.IsNaN(cfg.LR) || cfg.LR > 1 {
		return errors.New("loop fit lr must be finite in (0, 1]")
	}
	if !(cfg.MaxUpdate > 0) || math.IsInf(cfg.MaxUpdate, 0) || math.IsNaN(cfg.MaxUpdate) || cfg.MaxUpdate > 1 {
		return errors.New("loop fit max update must be finite in (0, 1]")
	}
	if cfg.MaxTokens > contextSize {
		return errors.New("loop fit max tokens exceeds context")
	}
	return nil
}

func loopExampleTokens(e loopExample) int { return len(e.X) + max(0, len(e.Y)-1) }

// selectLoopExamples returns a deterministic shortest-first subset. Short
// completions keep the two loss evaluations per SPSA step bounded.
func selectLoopExamples(rows []loopExample, split string, limit, maxTokens int) []loopExample {
	var out []loopExample
	for _, e := range rows {
		if e.Split == split && loopExampleTokens(e) <= maxTokens {
			out = append(out, e)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if loopExampleTokens(out[i]) != loopExampleTokens(out[j]) {
			return loopExampleTokens(out[i]) < loopExampleTokens(out[j])
		}
		if out[i].Task != out[j].Task {
			return out[i].Task < out[j].Task
		}
		return out[i].Prompt < out[j].Prompt
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (m *model) loopFitLoss(ctx context.Context, ex loopExample) (float64, error) {
	s := sequence{m: m}
	if ex.knowledge != "" {
		s.loopHook = func(context.Context, LoopEvent) (LoopDecision, error) {
			return LoopDecision{Knowledge: ex.knowledge}, nil
		}
	}
	if ex.action != "" {
		sum, err := s.poolIDs(ctx, ex.X)
		if err != nil {
			return 0, err
		}
		i := slices.Index(m.heads.user.names, ex.action)
		if i < 0 {
			return 0, errors.New("tool action is absent from the SAGA policy")
		}
		return targetLoss(m.heads.user.scores(sum), i)
	}
	seq := make([]int, 0, loopExampleTokens(ex))
	seq = append(seq, ex.X...)
	seq = append(seq, ex.Y[:len(ex.Y)-1]...)
	start := len(ex.X) - 1
	var loss float64
	for i, id := range seq {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		x, err := s.step(ctx, id)
		if err != nil {
			return 0, err
		}
		if i < start {
			continue
		}
		want := ex.Y[i-start]
		scores, err := m.logits(x)
		if err != nil {
			return 0, err
		}
		if len(scores) != vocabSize {
			return 0, errors.New("invalid loop fit logits")
		}
		nll, err := targetLoss(scores, want)
		if err != nil {
			return 0, err
		}
		loss += nll
	}
	return loss / float64(len(ex.Y)), nil
}

func targetLoss(scores []float32, want int) (float64, error) {
	top := scores[0]
	for _, v := range scores {
		if !finite(v) {
			return 0, errors.New("nonfinite loop fit logits")
		}
		top = max(top, v)
	}
	var sum float64
	for _, v := range scores {
		sum += math.Exp(float64(v - top))
	}
	return math.Log(sum) - float64(scores[want]-top), nil
}

func (m *model) loopFitBatchLoss(ctx context.Context, examples []loopExample) (float64, error) {
	if len(examples) == 0 {
		return 0, errors.New("empty loop fit batch")
	}
	var total float64
	for _, ex := range examples {
		v, err := m.loopFitLoss(ctx, ex)
		if err != nil {
			return 0, err
		}
		total += v
	}
	return total / float64(len(examples)), nil
}

type loopAdam struct {
	m, v []float64
}

func (a *loopAdam) step(theta []float32, grad []float64, lr, beta1, beta2, eps, maxUpdate float64, t int) float64 {
	n := len(theta)
	if len(grad) != n {
		return 0
	}
	if a.m == nil {
		a.m = make([]float64, n)
		a.v = make([]float64, n)
	}
	b1 := 1 - math.Pow(beta1, float64(t))
	b2 := 1 - math.Pow(beta2, float64(t))
	upd := make([]float64, n)
	var norm2 float64
	for i := range theta {
		a.m[i] = beta1*a.m[i] + (1-beta1)*grad[i]
		a.v[i] = beta2*a.v[i] + (1-beta2)*grad[i]*grad[i]
		d := lr * (a.m[i] / b1) / (math.Sqrt(a.v[i]/b2) + eps)
		upd[i] = d
		norm2 += d * d
	}
	norm := math.Sqrt(norm2)
	factor := 1.0
	if norm > maxUpdate {
		factor = maxUpdate / norm
	}
	for i := range theta {
		theta[i] -= float32(upd[i] * factor)
	}
	return norm * factor
}

func clampLoopFitConditioning(lc *loopConditioning, budget int) {
	for turn := 0; turn < budget; turn++ {
		for j := range width {
			v := float64(lc.cond[budget-1][turn][j])
			if math.IsNaN(v) || math.IsInf(v, 0) {
				lc.cond[budget-1][turn][j] = 0
			} else if v > 4 {
				lc.cond[budget-1][turn][j] = 4
			} else if v < -4 {
				lc.cond[budget-1][turn][j] = -4
			}
		}
	}
}

// FitLoop conditions the shared recurrent block natively in Go. It restores
// the caller's conditioning when done and writes the best evaluated candidate
// (or the zero-initialized table if no candidate improved) to cfg.OutputPath.
func FitLoop(parent context.Context, g *Generator, cfg LoopFitConfig) (*LoopFitReport, error) {
	if g == nil || g.model == nil {
		return nil, errors.New("nil SAGA generator")
	}
	if err := validateLoopFitConfig(cfg); err != nil {
		return nil, err
	}
	rows, dropped, err := loadLoopExamples(cfg.ExamplesPath, cfg.SkipMalformed)
	if err != nil {
		return nil, err
	}
	trainPool := selectLoopExamples(rows, "train", 0, cfg.MaxTokens)
	if len(trainPool) < cfg.Samples {
		return nil, fmt.Errorf("only %d eligible training examples, need %d", len(trainPool), cfg.Samples)
	}
	eval := selectLoopExamples(rows, "tune", cfg.EvalSamples, cfg.MaxTokens)
	if len(eval) == 0 {
		eval = selectLoopExamples(rows, "validation", cfg.EvalSamples, cfg.MaxTokens)
	}
	m := g.model
	origLoops, origCond, origCache := m.loops, m.loopCond, m.loopCache
	defer func() {
		m.loops, m.loopCond, m.loopCache = origLoops, origCond, origCache
	}()
	m.loops = cfg.Budget
	m.loopCache = loopCacheLast
	if m.loopCond == nil {
		m.loopCond = new(loopConditioning)
	} else {
		clone := new(loopConditioning)
		*clone = *m.loopCond
		m.loopCond = clone
	}
	report := &LoopFitReport{
		Examples: cfg.ExamplesPath, Output: cfg.OutputPath, Budget: cfg.Budget,
		Steps: cfg.Steps, Samples: cfg.Samples, EvalSamples: len(eval), MaxTokens: cfg.MaxTokens,
		Epsilon: cfg.Epsilon, LR: cfg.LR, MaxUpdate: cfg.MaxUpdate, Seed: cfg.Seed,
		TrainRows: len(trainPool), EvalRows: len(eval), DroppedMalformed: dropped,
	}
	params := make([]float32, 0, cfg.Budget*width)
	// Build a flat view of the active conditioning entries. The backing
	// arrays are contiguous per (budget,turn), so this view is updated and
	// copied back explicitly below.
	base := make([][]float32, cfg.Budget)
	for turn := 0; turn < cfg.Budget; turn++ {
		base[turn] = m.loopCond.cond[cfg.Budget-1][turn][:]
		params = append(params, base[turn]...)
	}
	writeParams := func(p []float32) {
		for turn := 0; turn < cfg.Budget; turn++ {
			copy(m.loopCond.cond[cfg.Budget-1][turn][:], p[turn*width:(turn+1)*width])
		}
	}
	// Snapshot the starting table for zero-selection comparisons.
	startTable := new(loopConditioning)
	*startTable = *m.loopCond
	evalLoss := func() (float64, error) {
		if len(eval) == 0 {
			return 0, nil
		}
		return m.loopFitBatchLoss(parent, eval)
	}
	initialEval, err := evalLoss()
	if err != nil {
		return nil, err
	}
	report.InitialEvalLoss = initialEval
	report.BestEvalLoss = initialEval
	report.BestStep = 0
	best := new(loopConditioning)
	*best = *m.loopCond
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	adam := &loopAdam{}
	delta := make([]float64, len(params))
	grad := make([]float64, len(params))
	probe := make([]float32, len(params))
	// Pick a fixed training probe for initial/final train loss reporting.
	probeExamples := make([]loopExample, cfg.Samples)
	copy(probeExamples, trainPool[:cfg.Samples])
	initialTrain, err := m.loopFitBatchLoss(parent, probeExamples)
	if err != nil {
		return nil, err
	}
	report.InitialTrainLoss = initialTrain
	report.FinalTrainLoss = initialTrain
	report.FinalEvalLoss = initialEval
	lossAtPerturbed := func(sign float64, batch []loopExample) (float64, error) {
		for i := range params {
			probe[i] = float32(float64(params[i]) + sign*cfg.Epsilon*delta[i])
		}
		writeParams(probe)
		return m.loopFitBatchLoss(parent, batch)
	}
	for step := 1; step <= cfg.Steps; step++ {
		if err := parent.Err(); err != nil {
			return nil, err
		}
		batch := make([]loopExample, cfg.Samples)
		for i := range batch {
			batch[i] = trainPool[rng.IntN(len(trainPool))]
		}
		for i := range delta {
			if rng.IntN(2) == 0 {
				delta[i] = -1
			} else {
				delta[i] = 1
			}
		}
		lp, err := lossAtPerturbed(+1, batch)
		if err != nil {
			writeParams(params)
			return nil, err
		}
		lm, err := lossAtPerturbed(-1, batch)
		if err != nil {
			writeParams(params)
			return nil, err
		}
		if !finite(float32(lp)) || !finite(float32(lm)) {
			writeParams(params)
			return nil, errors.New("nonfinite loop fit loss")
		}
		diff := lp - lm
		for i := range grad {
			grad[i] = diff / (2 * cfg.Epsilon) * delta[i]
		}
		// Cosine decay of the per-step L2 update bound.
		progress := float64(step-1) / float64(max(1, cfg.Steps))
		bound := cfg.MaxUpdate * (0.1 + 0.9*0.5*(1+math.Cos(math.Pi*progress)))
		stepNorm := adam.step(params, grad, cfg.LR, 0.9, 0.999, 1e-8, bound, step)
		writeParams(params)
		clampLoopFitConditioning(m.loopCond, cfg.Budget)
		for turn := 0; turn < cfg.Budget; turn++ {
			copy(params[turn*width:], m.loopCond.cond[cfg.Budget-1][turn][:])
		}
		check := LoopFitCheck{Step: step, StepNorm: stepNorm, LossDiff: diff}
		if step%cfg.EvalEvery == 0 || step == cfg.Steps {
			tl, err := m.loopFitBatchLoss(parent, probeExamples)
			if err != nil {
				return nil, err
			}
			el, err := evalLoss()
			if err != nil {
				return nil, err
			}
			check.TrainLoss, check.EvalLoss = tl, el
			if len(eval) > 0 && el < report.BestEvalLoss {
				report.BestEvalLoss = el
				report.BestStep = step
				*best = *m.loopCond
			}
			report.FinalTrainLoss, report.FinalEvalLoss = tl, el
			report.History = append(report.History, check)
		} else {
			report.History = append(report.History, check)
		}
	}
	// Choose the best evaluated candidate; without an eval set keep final.
	if len(eval) == 0 {
		*best = *m.loopCond
		report.BestStep = cfg.Steps
		report.BestEvalLoss = 0
	}
	report.Changed = !loopCondEqual(best, startTable)
	report.SelectedZero = loopCondIsZero(best)
	if err := saveLoopConditioning(cfg.OutputPath, best); err != nil {
		return nil, err
	}
	report.Norms = loopConditioningSummary(best)
	return report, nil
}

func loopCondIsZero(a *loopConditioning) bool {
	if a == nil {
		return true
	}
	for x := range maxLoops {
		for y := range maxLoops {
			for _, v := range a.cond[x][y] {
				if v != 0 {
					return false
				}
			}
		}
	}
	return true
}

func loopCondEqual(a, b *loopConditioning) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	for x := range maxLoops {
		for y := range maxLoops {
			for j := range width {
				if a.cond[x][y][j] != b.cond[x][y][j] {
					return false
				}
			}
		}
	}
	return true
}
