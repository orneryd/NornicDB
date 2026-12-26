package main

import (
	"context"
	"flag"
	"os"
	"os/signal"

	"github.com/orneryd/nornicdb/plugins/heimdall/saga"
)

func runFitArchitecture(args []string) error {
	fs := flag.NewFlagSet("fit-architecture", flag.ContinueOnError)
	var cfg saga.ArchitectureFitConfig
	fs.StringVar(&cfg.Model, "model", os.Getenv("SAGA_MODEL"), "verified frozen SAGA checkpoint")
	fs.StringVar(&cfg.Examples, "examples", "", "query/tool/reason/clarify trace JSONL")
	fs.StringVar(&cfg.Output, "out", "", "new output directory for selected sidecars")
	fs.StringVar(&cfg.Init, "init", "", "resume from a directory containing elr.bin and hybrid.bin")
	fs.IntVar(&cfg.Steps, "steps", 8, "number of sparse coordinate proposals")
	fs.IntVar(&cfg.MaxTokens, "max-tokens", 128, "maximum token count per trace")
	fs.Uint64Var(&cfg.Seed, "seed", 903, "deterministic initialization and training seed")
	fs.BoolVar(&cfg.SkipMalformed, "skip-malformed", false, "exclude malformed rows and report their line numbers")
	reportPath := fs.String("report", "-", "JSON fit report path, or - for stdout")
	if err := parseFlags(fs, args); err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	report, err := saga.FitArchitecture(ctx, cfg)
	if err != nil {
		return err
	}
	return writeJSON(*reportPath, report)
}
