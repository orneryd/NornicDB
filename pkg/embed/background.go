package embed

import (
	"context"
	"errors"
	"fmt"

	"github.com/orneryd/nornicdb/internal/providerbatch"
)

// ErrNotSent reports a request that has not left, because its texts may not leave now. What
// the requests before it have brought is returned with it, as far as a vector or a document
// is complete.
var ErrNotSent = providerbatch.ErrNotSent

// Background is a provider in the hands of automatic embedding. Whoever holds it can't send
// a text without a question: each Send method takes one, and it is asked again right before
// every request that the call makes, also before a repeated one. While its answer is an
// error, no request leaves, and the call fails with ErrNotSent. The provider itself can't be
// got out of it. The questions of a search and the texts WITH EMBEDDING are requests of a
// caller and do not come this way.
type Background struct{ provider Embedder }

// InBackground hands a provider to automatic embedding.
func InBackground(provider Embedder) Background { return Background{provider} }

// Loaded reports whether there is a provider.
func (b Background) Loaded() bool { return b.provider != nil }

// Key is the same for the same provider.
func (b Background) Key() string { return fmt.Sprintf("%T:%p", b.provider, b.provider) }

func (b Background) Model() string   { return b.provider.Model() }
func (b Background) Dimensions() int { return b.provider.Dimensions() }

// EmbeddingSpace is the identity of the provider's vectors, "" if it has none.
func (b Background) EmbeddingSpace() string {
	if provider, ok := b.provider.(EmbeddingSpaceProvider); ok {
		return provider.EmbeddingSpace()
	}
	return ""
}

// TakesProperties reports whether a document is sent with its properties.
func (b Background) TakesProperties() bool {
	provider, ok := b.provider.(DocumentPropertyChunkEmbedder)
	return ok && provider.UsesDocumentProperties()
}

// TakesBatches reports whether one call takes several documents.
func (b Background) TakesBatches() bool {
	_, documents := b.provider.(DocumentBatchChunkEmbedder)
	_, properties := b.provider.(DocumentPropertyBatchChunkEmbedder)
	return b.TakesProperties() && properties || !b.TakesProperties() && documents
}

// TakesDocuments reports whether the provider cuts a document itself. Otherwise Cut does,
// and SendPieces sends the pieces.
func (b Background) TakesDocuments() bool {
	_, ok := b.provider.(DocumentChunkEmbedder)
	return ok
}

func (b Background) Cut(text string, size, overlap int) ([]string, error) {
	return b.provider.ChunkText(text, size, overlap)
}

func (b Background) SendPieces(ctx context.Context, ask func() error, pieces []string) ([][]float32, error) {
	ctx, err := b.asked(ctx, ask)
	if err != nil {
		return nil, err
	}
	if typed, ok := b.provider.(TypedEmbedder); ok {
		return typed.EmbedBatchWithInputType(ctx, pieces, InputTypeDocument)
	}
	return b.provider.EmbedBatch(ctx, pieces)
}

func (b Background) SendDocument(ctx context.Context, ask func() error, text string, size, overlap int) (*DocumentChunkResult, error) {
	ctx, err := b.asked(ctx, ask)
	if err != nil {
		return nil, err
	}
	return b.provider.(DocumentChunkEmbedder).EmbedDocumentChunks(ctx, text, size, overlap)
}

func (b Background) SendDocuments(ctx context.Context, ask func() error, texts []string, size, overlap int) ([]*DocumentChunkResult, error) {
	ctx, err := b.asked(ctx, ask)
	if err != nil {
		return nil, err
	}
	return b.provider.(DocumentBatchChunkEmbedder).EmbedDocumentBatchChunks(ctx, texts, size, overlap)
}

func (b Background) SendProperties(ctx context.Context, ask func() error, text string, properties map[string]any, size, overlap int) (*DocumentChunkResult, error) {
	ctx, err := b.asked(ctx, ask)
	if err != nil {
		return nil, err
	}
	return b.provider.(DocumentPropertyChunkEmbedder).EmbedDocumentPropertyChunks(ctx, text, properties, size, overlap)
}

func (b Background) SendPropertyBatch(ctx context.Context, ask func() error, texts []string, properties []map[string]any, size, overlap int) ([]*DocumentChunkResult, error) {
	ctx, err := b.asked(ctx, ask)
	if err != nil {
		return nil, err
	}
	return b.provider.(DocumentPropertyBatchChunkEmbedder).EmbedDocumentPropertyBatchChunks(ctx, texts, properties, size, overlap)
}

func (b Background) asked(ctx context.Context, ask func() error) (context.Context, error) {
	if ask == nil {
		return ctx, ErrNotSent
	}
	ctx = providerbatch.WithQuestion(ctx, ask)
	return ctx, askFor(ctx, b.provider)
}

// askFor asks the question of ctx before a call of provider, unless provider asks it itself
// before each request. Those of this package do; one that an application brings need not.
// The wrappers ask after they have cut a text, for what they wrap.
func askFor(ctx context.Context, provider Embedder) error {
	switch p := provider.(type) {
	case *CachedEmbedder:
		return askFor(ctx, p.base)
	case *TracedEmbedder:
		return askFor(ctx, p.inner)
	case *OllamaEmbedder, *OpenAIEmbedder, *VoyageEmbedder, *LocalGGUFEmbedder:
		return nil
	}
	return providerbatch.Ask(ctx)
}

// answered is what the requests before one that did not leave have brought. With any other
// error a call has no result.
func answered[T any](results []T, err error) []T {
	if errors.Is(err, ErrNotSent) {
		return results
	}
	return nil
}
