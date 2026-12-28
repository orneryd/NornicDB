package embed

import (
	"context"
	"errors"
	"reflect"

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

// Same reports whether both can be compared and are equal. A function, or a struct that holds
// one, can't be compared: two of them can differ in all but their code. Those are not the same.
func (b Background) Same(other Background) bool {
	one, two := reflect.ValueOf(b.provider), reflect.ValueOf(other.provider)
	return one.IsValid() && two.IsValid() && one.Comparable() && two.Comparable() && b.provider == other.provider
}

func (b Background) Model() string   { return b.provider.Model() }
func (b Background) Dimensions() int { return b.provider.Dimensions() }

// EmbeddingSpace is the identity of the provider's vectors, "" if it has none.
func (b Background) EmbeddingSpace() string {
	return embeddingSpace(b.provider)
}

// TakesProperties reports whether a document is sent with its properties.
func (b Background) TakesProperties() bool {
	return takesProperties(b.provider)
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
	return background(ctx, b, ask, func(ctx context.Context) ([][]float32, error) {
		if typed, ok := b.provider.(TypedEmbedder); ok {
			return typed.EmbedBatchWithInputType(ctx, pieces, InputTypeDocument)
		}
		return b.provider.EmbedBatch(ctx, pieces)
	})
}

func (b Background) SendDocument(ctx context.Context, ask func() error, text string, size, overlap int) (*DocumentChunkResult, error) {
	return background(ctx, b, ask, func(ctx context.Context) (*DocumentChunkResult, error) {
		return b.provider.(DocumentChunkEmbedder).EmbedDocumentChunks(ctx, text, size, overlap)
	})
}

func (b Background) SendDocuments(ctx context.Context, ask func() error, texts []string, size, overlap int) ([]*DocumentChunkResult, error) {
	return background(ctx, b, ask, func(ctx context.Context) ([]*DocumentChunkResult, error) {
		return b.provider.(DocumentBatchChunkEmbedder).EmbedDocumentBatchChunks(ctx, texts, size, overlap)
	})
}

func (b Background) SendProperties(ctx context.Context, ask func() error, text string, properties map[string]any, size, overlap int) (*DocumentChunkResult, error) {
	return background(ctx, b, ask, func(ctx context.Context) (*DocumentChunkResult, error) {
		return b.provider.(DocumentPropertyChunkEmbedder).EmbedDocumentPropertyChunks(ctx, text, properties, size, overlap)
	})
}

func (b Background) SendPropertyBatch(ctx context.Context, ask func() error, texts []string, properties []map[string]any, size, overlap int) ([]*DocumentChunkResult, error) {
	return background(ctx, b, ask, func(ctx context.Context) ([]*DocumentChunkResult, error) {
		return b.provider.(DocumentPropertyBatchChunkEmbedder).EmbedDocumentPropertyBatchChunks(ctx, texts, properties, size, overlap)
	})
}

// background makes a call of the provider of b with the question that each of its requests
// asks.
func background[T any](ctx context.Context, b Background, ask func() error, send func(context.Context) (T, error)) (T, error) {
	if ask == nil {
		ask = func() error { return ErrNotSent }
	}
	ctx = providerbatch.WithQuestion(ctx, ask)
	return call(ctx, b.provider, func() (T, error) { return send(ctx) })
}

// call makes a call of provider, for Background and for the wrappers, which call what they
// wrap in no other way. The providers of this package send each of their requests by
// providerbatch.Send. One that an application brings knows of no question, so each call of
// it is a request by itself.
func call[T any](ctx context.Context, provider Embedder, send func() (T, error)) (T, error) {
	switch provider.(type) {
	case *CachedEmbedder, *TracedEmbedder, *OllamaEmbedder, *OpenAIEmbedder, *VoyageEmbedder, *LocalGGUFEmbedder:
		return send()
	}
	return providerbatch.Send(ctx, send)
}

// answered is what the requests before one that did not leave have brought. With any other
// error a call has no result.
func answered[T any](results []T, err error) []T {
	if errors.Is(err, ErrNotSent) {
		return results
	}
	return nil
}
