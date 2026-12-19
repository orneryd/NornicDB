//go:build !nolocalllm && (windows || yzma || (cgo && (darwin || linux)))

package localllm

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"

	math "github.com/orneryd/nornicdb/pkg/math/libm"
)

const (
	// defaultEmbeddingContextCap is the automatic context cap for embedding models.
	// bge-m3 GGUF supports 8192 tokens; we cap auto-defaults there and still clamp to model metadata.
	defaultEmbeddingContextCap = 8192
)

func resolveEmbeddingContextAndBatch(opts Options, modelCtxTrain int) (ctxSize, batchSize int) {
	if opts.ContextSize > 0 {
		ctxSize = opts.ContextSize
	} else if modelCtxTrain > 0 {
		ctxSize = modelCtxTrain
		if ctxSize > defaultEmbeddingContextCap {
			ctxSize = defaultEmbeddingContextCap
		}
	} else {
		ctxSize = defaultEmbeddingContextCap
	}
	if modelCtxTrain > 0 && ctxSize > modelCtxTrain {
		ctxSize = modelCtxTrain
	}
	if ctxSize < 1 {
		ctxSize = 1
	}

	if opts.BatchSize > 0 {
		batchSize = opts.BatchSize
	} else {
		batchSize = ctxSize
	}
	if batchSize < 1 {
		batchSize = 1
	}
	if batchSize > ctxSize {
		batchSize = ctxSize
	}
	return ctxSize, batchSize
}

// MaxTokens returns the effective context limit after checking the model metadata.
func (m *Model) MaxTokens() int { return m.maxTokens }

func modelOutputDimensions(poolingType, embeddingDims, classifierDims int) int {
	if poolingType == 4 {
		return classifierDims
	}
	return embeddingDims
}

// RerankerModel wraps a GGUF model for reranking (query, document) pairs.
// It encodes the query and document as a model-specific classification pair.
type RerankerModel struct {
	backend RerankerBackend
	model   *Model
}

// LoadRerankerModel loads a GGUF reranker model (e.g. BGE-Reranker-v2-m3).
// Uses the same loader as embedding models; the model file must be a
// reranker/classification GGUF that outputs a single score per (query, doc) pair.
func LoadRerankerModel(opts Options) (*RerankerModel, error) {
	if model, supplied, err := loadRerankerBackend(opts); supplied {
		return model, err
	}
	model, err := LoadModel(opts)
	if err != nil {
		return nil, err
	}
	if model.outputDims != 1 {
		_ = model.Close()
		return nil, fmt.Errorf("reranker requires a single classifier output, got %d dimensions with pooling type %d", model.outputDims, opts.Features.PoolingType)
	}
	return &RerankerModel{model: model}, nil
}

// Score returns a relevance score in [0, 1] for the (query, document) pair.
func (r *RerankerModel) Score(ctx context.Context, query, document string) (float32, error) {
	if r != nil && r.backend != nil {
		return r.backend.Score(ctx, query, document)
	}
	if r == nil || r.model == nil {
		return 0, fmt.Errorf("reranker model not loaded")
	}
	var emb []float32
	var err error
	if r.model.rerankTemplate != "" {
		emb, err = r.model.EmbedRaw(ctx, formatRerankPrompt(r.model.rerankTemplate, query, document))
	} else {
		emb, err = r.model.embedRerankPairRaw(ctx, query, document)
	}
	if err != nil {
		return 0, err
	}
	score, err := rerankerScoreFromOutput(emb)
	if err != nil {
		return 0, err
	}
	if os.Getenv("NORNICDB_RERANK_DEBUG") == "1" {
		log.Printf("[rerank] dims=%d raw_logit=%.4f score=%.4f", len(emb), emb[0], score)
	}
	return score, nil
}

func formatRerankPrompt(template, query, document string) string {
	prompt := strings.ReplaceAll(template, "{query}", query)
	return strings.ReplaceAll(prompt, "{document}", document)
}

func rerankerScoreFromOutput(output []float32) (float32, error) {
	if len(output) != 1 {
		return 0, fmt.Errorf("reranker must return exactly one relevance logit, got %d dimensions", len(output))
	}
	return sigmoid32(output[0]), nil
}

// sigmoid32 maps a logit to (0, 1) in a numerically stable way.
func sigmoid32(x float32) float32 {
	xf := float64(x)
	if xf >= 0 {
		return float32(1 / (1 + math.Exp(-xf)))
	}
	e := math.Exp(xf)
	return float32(e / (1 + e))
}

// Close releases the underlying model.
func (r *RerankerModel) Close() error {
	if r != nil && r.backend != nil {
		return r.backend.Close()
	}

	if r == nil || r.model == nil {
		return nil
	}
	return r.model.Close()
}

func resolveGenerationContextAndBatch(opts GenerationOptions, modelCtxTrain int) (ctxSize, batchSize int) {
	if opts.ContextSize > 0 {
		ctxSize = opts.ContextSize
	} else if modelCtxTrain > 0 {
		ctxSize = modelCtxTrain
	} else {
		ctxSize = 2048
	}
	if modelCtxTrain > 0 && ctxSize > modelCtxTrain {
		ctxSize = modelCtxTrain
	}
	if ctxSize < 1 {
		ctxSize = 1
	}

	if opts.BatchSize > 0 {
		batchSize = opts.BatchSize
	} else {
		batchSize = 512
	}
	if batchSize < 1 {
		batchSize = 1
	}
	if batchSize > ctxSize {
		batchSize = ctxSize
	}
	return ctxSize, batchSize
}

// Generate produces a complete response for the prompt.
func (g *GenerationModel) Generate(ctx context.Context, prompt string, params GenerateParams) (string, error) {
	var result string
	err := g.GenerateStream(ctx, prompt, params, func(token string) error {
		result += token
		return nil
	})
	return result, err
}
