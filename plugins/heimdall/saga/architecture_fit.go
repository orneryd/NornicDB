package saga

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"
)

// ArchitectureFitConfig configures native reference training of the ELR,
// compressed attention and sparse MoE sidecars against a frozen backbone.
type ArchitectureFitConfig struct {
	Model, Examples, Output, Init string
	Steps, MaxTokens              int
	Seed                          uint64
	SkipMalformed                 bool
}

// ArchitectureFitReport records held-out loss before and after candidate
// selection and the paired inference controls for the selected weights.
type ArchitectureFitReport struct {
	TrainRows     int     `json:"train_rows"`
	TuneRows      int     `json:"tune_rows"`
	DroppedRows   []int   `json:"dropped_lines,omitempty"`
	InitialTune   float64 `json:"initial_tune_loss"`
	SelectedTune  float64 `json:"selected_tune_loss"`
	SingleExpert  float64 `json:"single_expert_tune_loss"`
	SingleLoop    float64 `json:"single_loop_tune_loss"`
	NoHook        float64 `json:"no_hook_tune_loss"`
	ConsultRows   int     `json:"tune_rows_with_observations"`
	SelectedStep  int     `json:"selected_step"`
	AcceptedSteps int     `json:"accepted_steps"`
}

type architectureTrace struct {
	Split  string `json:"split"`
	Prompt string `json:"prompt"`
	Kind   string `json:"kind"`
	Trace  string `json:"trace"`
	Action string `json:"action,omitempty"`
	// Observation is synthetic retrieved text, never a supervised target.
	Observation string `json:"observation,omitempty"`
}

func readArchitectureTraces(path string, tok *tokenizer, cap int, skip bool) (train, tune []loopExample, dropped []int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, nil, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	seen := make(map[string]struct{})
	for line := 1; scanner.Scan(); line++ {
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		row, parseErr := parseArchitectureTrace(raw, tok, cap)
		if parseErr == nil {
			if _, duplicate := seen[row.Prompt]; duplicate {
				parseErr = errors.New("duplicate prompt across training inputs")
			}
		}
		if parseErr != nil {
			if !skip {
				return nil, nil, dropped, fmt.Errorf("line %d: %w", line, parseErr)
			}
			dropped = append(dropped, line)
			continue
		}
		seen[row.Prompt] = struct{}{}
		if row.Split == "train" {
			train = append(train, row)
		} else {
			tune = append(tune, row)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, dropped, err
	}
	if len(train) == 0 || len(tune) == 0 {
		return nil, nil, dropped, errors.New("architecture fitting requires both training and tuning examples")
	}
	return train, tune, dropped, nil
}

func parseArchitectureTrace(raw []byte, tok *tokenizer, cap int) (loopExample, error) {
	var row architectureTrace
	if !utf8.Valid(raw) {
		return loopExample{}, errors.New("invalid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&row); err != nil {
		return loopExample{}, err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return loopExample{}, errors.New("expected one JSON object")
	}
	row.Prompt, row.Trace = strings.TrimSpace(row.Prompt), strings.TrimSpace(row.Trace)
	if (row.Split != "train" && row.Split != "tune") || row.Prompt == "" ||
		MalformedExamplePrompt(row.Kind, row.Prompt) {
		return loopExample{}, errors.New("invalid split, prompt or trace")
	}
	switch row.Kind {
	case "query", "tool", "reason", "clarify":
	default:
		return loopExample{}, errors.New("expected a query, tool, reason or clarify trace")
	}
	ex := loopExample{Task: row.Kind, Split: row.Split, Prompt: row.Prompt}
	if row.Action != "" {
		if (row.Kind != "query" && row.Kind != "tool") || row.Trace != "" ||
			blockedProposal(row.Action, row.Prompt) {
			return loopExample{}, errors.New("expected an allowed tool action without a text target")
		}
		switch {
		case row.Action == "count" && len(labelRequest.FindAllStringSubmatch(row.Prompt, 2)) == 1:
		case validProbe(row.Action):
		default:
			return loopExample{}, errors.New("tool action cannot be bound from the prompt")
		}
		ex.action = row.Action
		x, err := tok.encode(row.Prompt)
		if err != nil {
			return loopExample{}, err
		}
		ex.X = x
	} else if row.Trace == "" {
		return loopExample{}, errors.New("missing trace or action target")
	} else {
		x, err := tok.encode(prompt(row.Prompt))
		if err != nil {
			return loopExample{}, err
		}
		y, err := tok.encode(row.Kind + ": " + row.Trace)
		if err != nil {
			return loopExample{}, err
		}
		ex.X, ex.Y = x, append(y[1:], 2)
	}
	if row.Observation != "" {
		if len(row.Observation) > maxLoopKnowledgeBytes {
			return loopExample{}, errors.New("observation exceeds byte budget")
		}
		ids, err := tok.encode(row.Observation)
		if err != nil || len(ids) < 2 || len(ids)-1 > maxLoopKnowledgeTokens {
			return loopExample{}, errors.New("observation exceeds token budget or cannot be tokenized")
		}
		ex.knowledge = row.Observation
	}
	if loopExampleTokens(ex) > cap {
		return loopExample{}, errors.New("trace exceeds token budget")
	}
	return ex, nil
}

func initELRParams(rng *rand.Rand) []float32 {
	params := make([]float32, elrSize)
	for i := range params[:elrConditionParams] {
		params[i] = float32(.1 * rng.NormFloat64())
	}
	// Nonzero projections with a zero gate start as an identity, while
	// learning a gate can immediately activate the low-rank branch.
	for i := range 2 * elrLayers {
		start := elrEntryEnd + i*elrFiLMParams
		for j := start + elrFiLMHeads; j < start+elrFiLMParams; j++ {
			params[j] = float32(.02 * rng.NormFloat64())
		}
	}
	return params
}

func writeELR(w io.Writer, params []float32) error {
	data := make([]byte, len(elrMagic)+4*len(params))
	copy(data, elrMagic)
	for i, v := range params {
		le.PutUint32(data[len(elrMagic)+4*i:], math.Float32bits(v))
	}
	_, err := w.Write(data)
	return err
}

type architectureCandidate struct {
	elr    []float32
	hybrid *hybridModel
	cpu    cpu
}

// mutate applies a sparse coordinate proposal to continuous ELR/router
// weights and actual packed ternary codes. Undo is used on rejected proposals.
func (c architectureCandidate) mutate(rng *rand.Rand) func() {
	type floatEdit struct {
		value *float32
		old   float32
	}
	type codeEdit struct {
		value *byte
		old   byte
	}
	var continuous []floatEdit
	var discrete []codeEdit
	change := func(v *float32) {
		continuous = append(continuous, floatEdit{v, *v})
		*v += float32(.01 * rng.NormFloat64())
	}
	// Sample separately from the small conditioner and the wide gate so a
	// dense gate does not dominate proposals by parameter count.
	for range 64 {
		change(&c.elr[rng.IntN(elrConditionParams)])
		change(&c.elr[elrConditionParams+rng.IntN(elrGateEnd-elrConditionParams)])
		change(&c.elr[elrGateEnd+rng.IntN(len(c.elr)-elrGateEnd)])
	}
	for i := range c.hybrid.groups {
		g := &c.hybrid.groups[i]
		for range 64 {
			change(&g.router[rng.IntN(len(g.router))])
		}
		matrices := make([]string, 0, 6+2*sparseExperts)
		for _, layer := range g.layers {
			matrices = append(matrices, layer.kv, layer.query, layer.output)
		}
		for _, expert := range g.experts {
			matrices = append(matrices, expert[:]...)
		}
		for _, name := range matrices {
			data := c.cpu[name]
			for range 16 {
				index := 18*rng.IntN(len(data)/18) + 2 + rng.IntN(16)
				shift := 2 * rng.IntN(4)
				value := &data[index]
				discrete = append(discrete, codeEdit{value, *value})
				before := (*value >> shift) & 3
				after := (before + 1 + byte(rng.IntN(2))) % 3
				*value = *value&^(3<<shift) | after<<shift
			}
		}
	}
	return func() {
		for _, edit := range slices.Backward(continuous) {
			*edit.value = edit.old
		}
		for _, edit := range slices.Backward(discrete) {
			*edit.value = edit.old
		}
	}
}

// FitArchitecture fits sidecars and selects by tuning loss. Its CPU optimizer
// is a reference search through the inference graph, including FP4 and routing
// discontinuities. The output directory is published only after both files
// are complete.
func FitArchitecture(ctx context.Context, cfg ArchitectureFitConfig) (*ArchitectureFitReport, error) {
	if cfg.Model == "" || cfg.Examples == "" || cfg.Output == "" || cfg.Steps < 1 ||
		cfg.MaxTokens < 1 || cfg.MaxTokens > contextSize {
		return nil, errors.New("architecture fitting requires model, examples, output, and valid step and token counts")
	}
	if _, err := os.Stat(cfg.Output); !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("architecture output must be a new directory: %s", cfg.Output)
	}
	backend := cpu{}
	defer backend.Release()
	m, err := load(ctx, cfg.Model, backend)
	if err != nil {
		return nil, err
	}
	train, tune, dropped, err := readArchitectureTraces(cfg.Examples, m.tok, cfg.MaxTokens, cfg.SkipMalformed)
	if err != nil {
		return nil, err
	}
	seed := cfg.Seed
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	candidate := architectureCandidate{cpu: backend}
	if cfg.Init == "" {
		candidate.elr = initELRParams(rng)
		candidate.hybrid, err = initHybrid(ctx, backend, rng)
	} else {
		candidate.elr, err = readELRParams(filepath.Join(cfg.Init, "elr.bin"))
		if err == nil {
			candidate.hybrid, err = loadHybrid(ctx, filepath.Join(cfg.Init, "hybrid.bin"), backend, 2)
		}
	}
	if err != nil {
		return nil, err
	}
	m.hybrid, m.elr = candidate.hybrid, prepareELR(candidate.elr)
	m.routeConsultMargin = .25
	tuneLoss := func() (float64, error) {
		m.loops = 2
		return m.loopFitBatchLoss(ctx, tune)
	}
	initial, err := tuneLoss()
	if err != nil {
		return nil, err
	}
	report := &ArchitectureFitReport{TrainRows: len(train), TuneRows: len(tune), DroppedRows: dropped,
		InitialTune: initial, SelectedTune: initial}
	stage, err := os.MkdirTemp(filepath.Dir(cfg.Output), ".saga-fit-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(stage)
	save := func() error {
		raw := new(bytes.Buffer)
		if err := writeELR(raw, candidate.elr); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(stage, "elr.bin"), raw.Bytes(), 0o644); err != nil {
			return err
		}
		raw.Reset()
		if err := writeHybrid(raw, candidate.hybrid, backend); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(stage, "hybrid.bin"), raw.Bytes(), 0o644)
	}
	if err := save(); err != nil {
		return nil, err
	}
	for step := 1; step <= cfg.Steps; step++ {
		// Both candidates in an update see the same example and loop budget.
		ex := train[rng.IntN(len(train))]
		m.loops = 1 + rng.IntN(maxLoops)
		before, err := m.loopFitLoss(ctx, ex)
		if err != nil {
			return nil, err
		}
		undo := candidate.mutate(rng)
		m.elr = prepareELR(candidate.elr)
		after, err := m.loopFitLoss(ctx, ex)
		if err != nil {
			return nil, err
		}
		if after >= before {
			undo()
			m.elr = prepareELR(candidate.elr)
			continue
		}
		report.AcceptedSteps++
		score, err := tuneLoss()
		if err != nil {
			return nil, err
		}
		if score < report.SelectedTune {
			report.SelectedStep, report.SelectedTune = step, score
			if err := save(); err != nil {
				return nil, err
			}
		}
	}
	selected, err := readELRParams(filepath.Join(stage, "elr.bin"))
	if err != nil {
		return nil, err
	}
	m.elr = prepareELR(selected)
	// Reload the saved winner before measuring the inference controls.
	m.hybrid, err = loadHybrid(ctx, filepath.Join(stage, "hybrid.bin"), backend, 1)
	if err != nil {
		return nil, err
	}
	report.SingleExpert, err = tuneLoss()
	if err != nil {
		return nil, err
	}
	m.hybrid.top, m.loops = 2, 1
	report.SingleLoop, err = m.loopFitBatchLoss(ctx, tune)
	if err != nil {
		return nil, err
	}
	for i := range tune {
		if tune[i].knowledge != "" {
			report.ConsultRows++
			tune[i].knowledge = ""
		}
	}
	report.NoHook, err = tuneLoss()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.Rename(stage, cfg.Output); err != nil {
		return nil, err
	}
	return report, nil
}
