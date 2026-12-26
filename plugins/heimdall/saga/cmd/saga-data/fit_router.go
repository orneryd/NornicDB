package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
)

const (
	routerFeatures = 4096
	routerClasses  = 4
)

var routerNames = [routerClasses]string{"logic", "arithmetic", "calculus", "decompose"}

type routerRow struct {
	Task   string `json:"task"`
	Split  string `json:"split"`
	Prompt string `json:"prompt"`
	X      []int  `json:"x"`
	Y      []int  `json:"y"`
}

func routerLabel(task string) (int, error) {
	switch task {
	case "logic", "formal":
		return 0, nil
	case "gsm":
		return 1, nil
	case "derivatives", "integrals", "limits":
		return 2, nil
	case "break":
		return 3, nil
	default:
		return 0, fmt.Errorf("unknown router task %q", task)
	}
}

func loadRouterExamples(path string, skipMalformed bool) ([]routerRow, int, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}
	var rows []routerRow
	if err := json.Unmarshal(append(append([]byte{'['}, bytesJoinLines(raw)...), ']'), &rows); err != nil {
		return nil, 0, fmt.Errorf("parse examples: %w", err)
	}
	clean := rows[:0]
	dropped := 0
	seen := map[string]bool{}
	for i, r := range rows {
		if r.Task == "" || r.Split == "" || r.Prompt == "" || len(r.X) < 2 || len(r.Y) == 0 || r.X[0] != 1 {
			return nil, dropped, fmt.Errorf("invalid example row %d", i+1)
		}
		if saga.MalformedExamplePrompt(r.Task, r.Prompt) {
			if !skipMalformed {
				return nil, dropped, fmt.Errorf("row %d: malformed labeled prompt field", i+1)
			}
			dropped++
			continue
		}
		for _, id := range append(append([]int{}, r.X...), r.Y...) {
			if id < 0 || id >= vocabSize {
				return nil, dropped, fmt.Errorf("row %d token id %d outside vocabulary", i+1, id)
			}
		}
		if seen[r.Prompt] {
			return nil, dropped, fmt.Errorf("duplicate prompt %q", r.Prompt)
		}
		seen[r.Prompt] = true
		if _, err := routerLabel(r.Task); err != nil {
			return nil, dropped, fmt.Errorf("row %d: %w", i+1, err)
		}
		clean = append(clean, r)
	}
	if len(clean) == 0 {
		return nil, dropped, errors.New("no router examples")
	}
	return clean, dropped, nil
}

// bytesJoinLines avoids a JSONL decoder allocation per row while still using
// encoding/json's validation for every row.
func bytesJoinLines(raw []byte) []byte {
	var out []byte
	start := 0
	for i := 0; i <= len(raw); i++ {
		if i != len(raw) && raw[i] != '\n' {
			continue
		}
		line := raw[start:i]
		start = i + 1
		if len(line) == 0 || (len(line) == 1 && line[0] == '\r') {
			continue
		}
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if len(out) > 0 {
			out = append(out, ',')
		}
		out = append(out, line...)
	}
	return out
}

type routerDataset struct {
	rows    []routerRow
	indices [][]int
	labels  []int
}

func newRouterDataset(rows []routerRow, split string) (*routerDataset, error) {
	d := &routerDataset{}
	for _, r := range rows {
		if r.Split != split {
			continue
		}
		label, err := routerLabel(r.Task)
		if err != nil {
			return nil, err
		}
		seen := make([]bool, routerFeatures)
		var idx []int
		for _, id := range r.X[1:] {
			k := id % routerFeatures
			if !seen[k] {
				seen[k] = true
				idx = append(idx, k)
			}
		}
		if len(idx) == 0 {
			return nil, errors.New("empty prompt feature vector")
		}
		d.rows = append(d.rows, r)
		d.indices = append(d.indices, idx)
		d.labels = append(d.labels, label)
	}
	if len(d.rows) == 0 {
		return nil, fmt.Errorf("no rows in split %q", split)
	}
	return d, nil
}

func trainRouter(d *routerDataset, steps int, lr, weightDecay float64) []float64 {
	w := make([]float64, routerFeatures*routerClasses)
	scores := make([]float64, routerClasses)
	probs := make([]float64, routerClasses)
	n := float64(len(d.rows))
	for range steps {
		// Decay the accumulated gradient in place: it is re-used as g/full.
		grad := make([]float64, len(w))
		for s, idx := range d.indices {
			norm := 1 / math.Sqrt(float64(len(idx)))
			clear(scores)
			for _, f := range idx {
				base := f * routerClasses
				for c := range routerClasses {
					scores[c] += w[base+c] * norm
				}
			}
			top := scores[0]
			for _, v := range scores[1:] {
				top = max(top, v)
			}
			var sum float64
			for c, v := range scores {
				probs[c] = math.Exp(v - top)
				sum += probs[c]
			}
			for c := range probs {
				probs[c] /= sum
				if c == d.labels[s] {
					probs[c] -= 1
				}
			}
			scale := norm / n
			for _, f := range idx {
				base := f * routerClasses
				for c := range routerClasses {
					grad[base+c] += probs[c] * scale
				}
			}
		}
		for i := range w {
			grad[i] += weightDecay * w[i]
			w[i] -= lr * grad[i]
		}
	}
	return w
}

func quantizeRouter(w []float64) ([]byte, float64) {
	peak := 0.0
	for _, v := range w {
		peak = max(peak, math.Abs(v))
	}
	q := make([]byte, len(w))
	if peak == 0 {
		return q, 0
	}
	scale := 127 / peak
	for i, v := range w {
		q[i] = byte(int8(math.RoundToEven(v * scale)))
	}
	return q, peak
}

func evaluateRouter(d *routerDataset, q []byte) (correct, total int, logLoss float64) {
	scores := make([]float64, routerClasses)
	for s, idx := range d.indices {
		norm := 1 / math.Sqrt(float64(len(idx)))
		clear(scores)
		for _, f := range idx {
			base := f * routerClasses
			for c := range routerClasses {
				scores[c] += float64(int8(q[base+c])) * norm
			}
		}
		best := 0
		for c := 1; c < routerClasses; c++ {
			if scores[c] > scores[best] {
				best = c
			}
		}
		if best == d.labels[s] {
			correct++
		}
		top := scores[best]
		var sum float64
		for _, v := range scores {
			sum += math.Exp(v - top)
		}
		logLoss += -(scores[d.labels[s]] - top - math.Log(sum))
		total++
	}
	return correct, total, logLoss / float64(total)
}

func readableRouter(q []byte) ([]int, int) {
	counts := make([]int, routerClasses)
	for f := 0; f < routerFeatures; f++ {
		base := f * routerClasses
		best := 0
		for c := 1; c < routerClasses; c++ {
			if int8(q[base+c]) > int8(q[base+best]) {
				best = c
			}
		}
		counts[best]++
	}
	return counts, len(q)
}

func runFitRouter(args []string) error {
	fs := flag.NewFlagSet("fit-router", flag.ContinueOnError)
	root := fs.String("root", ".", "research workspace root")
	examplesPath := fs.String("examples", "", "tokenized JSONL examples (default <root>/reason/v2/examples.jsonl)")
	experts := fs.String("experts", "", "directory with four expert .bin files used to bind router digests (default <root>/reason/moe)")
	out := fs.String("out", "", "write native router.bin here (optional)")
	reportPath := fs.String("report", "", "write JSON fit report here (optional, - for stdout)")
	steps := fs.Int("steps", 300, "full-batch SGD steps")
	lr := fs.Float64("lr", 10, "SGD learning rate")
	weightDecay := fs.Float64("weight-decay", 0.0002, "L2 weight decay")
	compare := fs.String("compare", "", "optional existing router.bin to compare quantized feature weights")
	skipMalformed := fs.Bool("skip-malformed", false, "skip rows with empty labeled prompt fields and report the count")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *steps <= 0 || *lr <= 0 || *weightDecay < 0 {
		return errors.New("steps, lr must be positive and weight-decay nonnegative")
	}
	if *examplesPath == "" {
		*examplesPath = filepath.Join(*root, "reason", "v2", "examples.jsonl")
	}
	if *experts == "" {
		*experts = filepath.Join(*root, "reason", "moe")
	}
	rows, dropped, err := loadRouterExamples(*examplesPath, *skipMalformed)
	if err != nil {
		return err
	}
	train, err := newRouterDataset(rows, "train")
	if err != nil {
		return err
	}
	tune, err := newRouterDataset(rows, "tune")
	if err != nil {
		return err
	}
	validation, err := newRouterDataset(rows, "validation")
	if err != nil {
		return err
	}
	w := trainRouter(train, *steps, *lr, *weightDecay)
	q, peak := quantizeRouter(w)
	report := map[string]any{
		"examples": *examplesPath, "features": routerFeatures, "classes": routerClasses,
		"steps": *steps, "lr": *lr, "weight_decay": *weightDecay, "weight_peak": peak,
		"dropped_malformed": dropped,
	}
	for name, d := range map[string]*routerDataset{"train": train, "tune": tune, "validation": validation} {
		correct, total, loss := evaluateRouter(d, q)
		report[name] = map[string]any{
			"correct": correct, "total": total,
			"accuracy": float64(correct) / float64(total), "mean_nll": loss,
		}
	}
	counts, _ := readableRouter(q)
	report["feature_winners"] = map[string]int{"logic": counts[0], "arithmetic": counts[1], "calculus": counts[2], "decompose": counts[3]}
	if *compare != "" {
		old, err := os.ReadFile(*compare)
		if err != nil {
			return err
		}
		if len(old) < routerFeatures*routerClasses {
			return errors.New("compare router is too short")
		}
		same := 0
		for i := range q {
			if q[i] == old[i] {
				same++
			}
		}
		report["compare"] = map[string]any{"path": *compare, "identical_bytes": same, "total_bytes": len(q), "exact": same == len(q)}
	}
	if *out != "" {
		raw := make([]byte, 0, routerFeatures*routerClasses+len(routerNames)*32)
		raw = append(raw, q...)
		for _, name := range routerNames {
			data, err := os.ReadFile(filepath.Join(*experts, name+".bin"))
			if err != nil {
				return fmt.Errorf("read expert %s for digest: %w", name, err)
			}
			digest := sha256.Sum256(data)
			raw = append(raw, digest[:]...)
		}
		if err := os.WriteFile(*out, raw, 0o644); err != nil {
			return err
		}
		report["router"] = map[string]any{"path": *out, "bytes": len(raw)}
	}
	if *reportPath != "" {
		if *reportPath == "-" {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(report)
		}
		return writeJSON(*reportPath, report)
	}
	// Compact one-line summary for scripts and humans.
	fmt.Printf("router steps=%d train=%d/%d tune=%d/%d validation=%d/%d\n",
		*steps,
		report["train"].(map[string]any)["correct"], report["train"].(map[string]any)["total"],
		report["tune"].(map[string]any)["correct"], report["tune"].(map[string]any)["total"],
		report["validation"].(map[string]any)["correct"], report["validation"].(map[string]any)["total"])
	return nil
}
