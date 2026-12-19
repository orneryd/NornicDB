//go:build !nolocalllm && (windows || yzma || (cgo && (darwin || linux)))

package localllm

import (
	"context"
	"math"
	"os"
	"strings"
	"testing"
)

func TestClassifierPairInference(t *testing.T) {
	path := os.Getenv("TEST_RERANK_GGUF")
	if path == "" {
		t.Skip("set TEST_RERANK_GGUF to the BGE reranker GGUF")
	}
	opts := DefaultRerankerOptions(path)
	opts.ContextSize, opts.BatchSize, opts.GPULayers, opts.Threads = 128, 128, 0, 2
	r, err := LoadRerankerModel(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	score := func(doc string) float32 {
		t.Helper()
		got, err := r.Score(context.Background(), "What is the capital of France?", doc)
		if err != nil || math.IsNaN(float64(got)) || got < 0 || got > 1 {
			t.Fatalf("score %v, error %v", got, err)
		}
		return got
	}
	a, b := score("Paris is the capital of France."), score("This recipe uses sugar, butter and eggs.")
	t.Logf("relevant=%g unrelated=%g", a, b)
	if a <= b {
		t.Fatal("unrelated passage ranked first")
	}
}

func TestPromptAcrossBatches(t *testing.T) {
	path := os.Getenv("TEST_GENERATION_GGUF")
	if path == "" {
		t.Skip("set TEST_GENERATION_GGUF to the Qwen3 GGUF")
	}
	run := func(batch, flash int) string {
		t.Helper()
		opts := DefaultGenerationOptions(path)
		opts.Features.FlashAttn = flash
		opts.ContextSize, opts.BatchSize, opts.GPULayers, opts.Threads = 256, batch, 0, 2
		g, err := LoadGenerationModel(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer g.Close()
		params := GenerateParams{MaxTokens: 6, TopK: 1, TopP: 1}
		prompt := "The secret word is Paris. " + strings.Repeat("Here is another line of text. ", 8) + "The secret word is"
		out, err := g.Generate(context.Background(), prompt, params)
		if err != nil || out == "" {
			t.Fatalf("batch %d output %q, error %v", batch, out, err)
		}
		return out
	}
	// Automatic attention can choose a different kernel for short batches.
	// Check it can consume the whole prompt, then compare greedy output with
	// one fixed attention implementation.
	run(16, -1)
	if whole, split := run(128, 0), run(16, 0); whole != split {
		t.Fatalf("split prompt changed greedy output from %q to %q", whole, split)
	}
}

func TestPooledOutputWidth(t *testing.T) {
	for _, tc := range []struct{ pool, width, labels, want int }{
		{1, 1024, 1, 1024}, {4, 1024, 1, 1}, {4, 1024, 3, 3}, {4, 1024, 0, 0},
	} {
		if n := modelOutputDimensions(tc.pool, tc.width, tc.labels); n != tc.want {
			t.Fatalf("%+v returned %d", tc, n)
		}
	}
}
