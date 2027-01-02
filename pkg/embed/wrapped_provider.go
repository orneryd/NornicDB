package embed

import (
	"context"
	"fmt"
)

// What a provider can do beyond Embedder is asked here, for the wrappers and for Background.

// embeddingSpace is the identity of a provider's vectors, "" if it has none.
func embeddingSpace(provider Embedder) string {
	if space, ok := provider.(EmbeddingSpaceProvider); ok {
		return space.EmbeddingSpace()
	}
	return ""
}

// takesProperties reports whether a provider gets a document with its properties.
func takesProperties(provider Embedder) bool {
	structured, ok := provider.(DocumentPropertyChunkEmbedder)
	return ok && structured.UsesDocumentProperties()
}

// takesContent reports whether a provider makes a vector of content parts.
func takesContent(provider Embedder) bool {
	content, ok := provider.(ContentEmbedder)
	return ok && content.TakesContent()
}

func contentUnsupported(provider Embedder) error {
	return fmt.Errorf("embedding model %q takes text only", provider.Model())
}

// forwardContent hands content parts to the inner provider of a wrapper. No wrapper keeps
// them or their vector: they can hold an image that must not stay anywhere.
func forwardContent(ctx context.Context, inner Embedder, content any, inputType string) ([]float32, error) {
	if !takesContent(inner) {
		return nil, contentUnsupported(inner)
	}
	return call(ctx, inner, func() ([]float32, error) {
		return inner.(ContentEmbedder).EmbedContent(ctx, content, inputType)
	})
}

// documentWrapper is an embedder that holds another one, as CachedEmbedder and TracedEmbedder
// do. The functions below hand its documents to the inner one if that takes them, and else
// back to the wrapper in the form that it can send itself: through its cache or its span.
type documentWrapper interface {
	Embedder
	TypedEmbedder
	DocumentChunkEmbedder
	DocumentBatchChunkEmbedder
	DocumentPropertyChunkEmbedder
}

func forwardDocument(ctx context.Context, inner Embedder, wrapper documentWrapper, text string, maxTokens, overlap int) (*DocumentChunkResult, error) {
	if chunker, ok := inner.(DocumentChunkEmbedder); ok {
		return call(ctx, inner, func() (*DocumentChunkResult, error) {
			return chunker.EmbedDocumentChunks(ctx, text, maxTokens, overlap)
		})
	}
	chunks, err := wrapper.ChunkText(text, maxTokens, overlap)
	if err != nil {
		return nil, err
	}
	embeddings, err := wrapper.EmbedBatchWithInputType(ctx, chunks, InputTypeDocument)
	if err != nil {
		return nil, err
	}
	return &DocumentChunkResult{Chunks: chunks, Embeddings: embeddings, Model: wrapper.Model()}, nil
}

func forwardDocuments(ctx context.Context, inner Embedder, wrapper documentWrapper, texts []string, maxTokens, overlap int) ([]*DocumentChunkResult, error) {
	if batcher, ok := inner.(DocumentBatchChunkEmbedder); ok {
		return call(ctx, inner, func() ([]*DocumentChunkResult, error) {
			return batcher.EmbedDocumentBatchChunks(ctx, texts, maxTokens, overlap)
		})
	}
	return embedLocallyChunkedDocuments(ctx, texts, maxTokens, overlap, wrapper.ChunkText, func(ctx context.Context, chunks []string) ([][]float32, []providerBatchUsage, error) {
		vectors, err := wrapper.EmbedBatchWithInputType(ctx, chunks, InputTypeDocument)
		return vectors, nil, err
	}, wrapper.Model())
}

func forwardProperties(ctx context.Context, inner Embedder, wrapper documentWrapper, fallbackText string, properties map[string]any, maxTokens, overlap int) (*DocumentChunkResult, error) {
	if structured, ok := inner.(DocumentPropertyChunkEmbedder); ok && takesProperties(inner) {
		return call(ctx, inner, func() (*DocumentChunkResult, error) {
			return structured.EmbedDocumentPropertyChunks(ctx, fallbackText, properties, maxTokens, overlap)
		})
	}
	return wrapper.EmbedDocumentChunks(ctx, fallbackText, maxTokens, overlap)
}

func forwardPropertyBatch(ctx context.Context, inner Embedder, wrapper documentWrapper, fallbackTexts []string, properties []map[string]any, maxTokens, overlap int) ([]*DocumentChunkResult, error) {
	if batcher, ok := inner.(DocumentPropertyBatchChunkEmbedder); ok && takesProperties(inner) {
		return call(ctx, inner, func() ([]*DocumentChunkResult, error) {
			return batcher.EmbedDocumentPropertyBatchChunks(ctx, fallbackTexts, properties, maxTokens, overlap)
		})
	}
	return embedDocumentPropertyBatchFallback(ctx, fallbackTexts, properties, maxTokens, overlap, wrapper, wrapper.EmbedDocumentBatchChunks)
}
