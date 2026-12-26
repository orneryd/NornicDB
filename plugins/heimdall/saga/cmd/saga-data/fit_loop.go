package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
)

func runFitLoop(args []string) error {
	fs := flag.NewFlagSet("fit-loop", flag.ContinueOnError)
	root := fs.String("root", ".", "research workspace root")
	model := fs.String("model", os.Getenv("SAGA_MODEL"), "SAGA checkpoint directory (default $SAGA_MODEL)")
	examplesPath := fs.String("examples", "", "tokenized JSONL examples (default <root>/reason/v2/examples.jsonl)")
	initPath := fs.String("init", "", "optional existing SAGALOOP conditioning file")
	out := fs.String("out", "", "output SAGALOOP v1 conditioning file (required)")
	reportPath := fs.String("report", "", "write JSON fit report here (optional, - for stdout)")
	vulkan := fs.Bool("vulkan", os.Getenv("SAGA_VULKAN") == "1", "use Vulkan backend")
	metal := fs.Bool("metal", os.Getenv("SAGA_METAL") == "1", "use Metal backend")
	device := fs.Int("device", 0, "GPU device index")
	budget := fs.Int("budget", 2, "loop budget to fit (2..4)")
	steps := fs.Int("steps", 30, "SPSA optimization steps")
	samples := fs.Int("samples", 2, "training examples evaluated per step")
	evalSamples := fs.Int("eval-samples", 4, "fixed tuning examples used for selection")
	maxTokens := fs.Int("max-tokens", 96, "only use examples with at most this many input tokens")
	eps := fs.Float64("eps", 0.001, "SPSA Rademacher perturbation per coordinate")
	lr := fs.Float64("lr", 0.001, "Adam learning rate inside the norm bound")
	maxUpdate := fs.Float64("max-update", 0.02, "maximum conditioning L2 update per step")
	seed := fs.Uint64("seed", 903, "deterministic RNG seed")
	evalEvery := fs.Int("eval-every", 5, "evaluate validation loss every N steps")
	skipMalformed := fs.Bool("skip-malformed", false, "skip rows with empty labeled prompt fields and report the count")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	if *examplesPath == "" {
		*examplesPath = filepath.Join(*root, "reason", "v2", "examples.jsonl")
	}
	if *model == "" {
		return fmt.Errorf("SAGA checkpoint directory is required (set -model or SAGA_MODEL)")
	}
	if *out == "" {
		return fmt.Errorf("fit-loop requires -out")
	}
	ctx := context.Background()
	g, err := saga.Open(ctx, saga.Options{
		Directory: *model, Loops: *budget, LoopWeights: *initPath,
		Vulkan: *vulkan, Metal: *metal, Device: *device,
	})
	if err != nil {
		return err
	}
	defer g.Close()
	report, err := saga.FitLoop(ctx, g, saga.LoopFitConfig{
		ExamplesPath: *examplesPath, OutputPath: *out, Budget: *budget,
		Steps: *steps, Samples: *samples, EvalSamples: *evalSamples, MaxTokens: *maxTokens,
		Epsilon: *eps, LR: *lr, MaxUpdate: *maxUpdate, Seed: *seed, EvalEvery: *evalEvery,
		SkipMalformed: *skipMalformed,
	})
	if err != nil {
		return err
	}
	if *reportPath != "" {
		if *reportPath == "-" {
			return writeJSON("-", report)
		}
		return writeJSON(*reportPath, report)
	}
	fmt.Printf("fit-loop budget=%d steps=%d train %.6f -> %.6f eval %.6f -> %.6f best %d %.6f selected_zero=%v\n",
		report.Budget, report.Steps, report.InitialTrainLoss, report.FinalTrainLoss,
		report.InitialEvalLoss, report.FinalEvalLoss, report.BestStep, report.BestEvalLoss, report.SelectedZero)
	return nil
}
