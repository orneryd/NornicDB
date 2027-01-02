package embed

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// TracedEmbedder wraps an Embedder with nornicdb.embed.* spans (TRC-18).
type TracedEmbedder struct {
	inner Embedder
}

// NewTracedEmbedder wraps inner with OTel span instrumentation.
func NewTracedEmbedder(inner Embedder) *TracedEmbedder {
	return &TracedEmbedder{inner: inner}
}

func (t *TracedEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	ctx, span := otel.Tracer("nornicdb/embed").Start(ctx, "nornicdb.embed.single",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("embed.model", t.inner.Model()),
			attribute.String("embed.backend", t.inner.Backend()),
			attribute.Int("embed.input_len", len(text)),
		),
	)
	defer span.End()

	result, err := call(ctx, t.inner, func() ([]float32, error) { return t.inner.Embed(ctx, text) })
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		span.RecordError(err)
	}
	return result, err
}

func (t *TracedEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	ctx, span := otel.Tracer("nornicdb/embed").Start(ctx, "nornicdb.embed.batch",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("embed.model", t.inner.Model()),
			attribute.String("embed.backend", t.inner.Backend()),
			attribute.Int("embed.batch_size", len(texts)),
		),
	)
	defer span.End()

	result, err := call(ctx, t.inner, func() ([][]float32, error) { return t.inner.EmbedBatch(ctx, texts) })
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		span.RecordError(err)
	}
	return result, err
}

func (t *TracedEmbedder) EmbedWithInputType(ctx context.Context, text, inputType string) ([]float32, error) {
	if typed, ok := t.inner.(TypedEmbedder); ok {
		return call(ctx, t.inner, func() ([]float32, error) { return typed.EmbedWithInputType(ctx, text, inputType) })
	}
	return t.Embed(ctx, text)
}

func (t *TracedEmbedder) EmbedBatchWithInputType(ctx context.Context, texts []string, inputType string) ([][]float32, error) {
	if typed, ok := t.inner.(TypedEmbedder); ok {
		return call(ctx, t.inner, func() ([][]float32, error) { return typed.EmbedBatchWithInputType(ctx, texts, inputType) })
	}
	return t.EmbedBatch(ctx, texts)
}

func (t *TracedEmbedder) EmbedDocumentChunks(ctx context.Context, text string, maxTokens, overlap int) (*DocumentChunkResult, error) {
	return forwardDocument(ctx, t.inner, t, text, maxTokens, overlap)
}

// UsesDocumentProperties preserves the wrapped provider's structured-document capability.
func (t *TracedEmbedder) UsesDocumentProperties() bool {
	return takesProperties(t.inner)
}

// EmbedDocumentPropertyChunks delegates provider-structured documents.
func (t *TracedEmbedder) EmbedDocumentPropertyChunks(ctx context.Context, fallbackText string, properties map[string]any, maxTokens, overlap int) (*DocumentChunkResult, error) {
	return forwardProperties(ctx, t.inner, t, fallbackText, properties, maxTokens, overlap)
}

// EmbedDocumentPropertyBatchChunks traces and preserves structured provider
// batches through the instrumentation wrapper.
func (t *TracedEmbedder) EmbedDocumentPropertyBatchChunks(ctx context.Context, fallbackTexts []string, properties []map[string]any, maxTokens, overlap int) ([]*DocumentChunkResult, error) {
	ctx, span := otel.Tracer("nornicdb/embed").Start(ctx, "nornicdb.embed.document_property_batch",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("embed.model", t.inner.Model()),
			attribute.String("embed.backend", t.inner.Backend()),
			attribute.Int("embed.batch_size", len(fallbackTexts)),
		),
	)
	defer span.End()

	results, err := forwardPropertyBatch(ctx, t.inner, t, fallbackTexts, properties, maxTokens, overlap)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		span.RecordError(err)
	}
	return results, err
}

// TakesContent preserves the wrapped provider's content-part capability.
func (t *TracedEmbedder) TakesContent() bool { return takesContent(t.inner) }

// EmbedContent traces the embedding of content parts. The span says nothing of them.
func (t *TracedEmbedder) EmbedContent(ctx context.Context, content any, inputType string) ([]float32, error) {
	ctx, span := otel.Tracer("nornicdb/embed").Start(ctx, "nornicdb.embed.content",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("embed.model", t.inner.Model()),
			attribute.String("embed.backend", t.inner.Backend()),
		),
	)
	defer span.End()

	result, err := forwardContent(ctx, t.inner, content, inputType)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		span.RecordError(err)
	}
	return result, err
}

// EmbedDocumentBatchChunks traces a cross-document provider batch while
// retaining provider-managed contextual chunking when the inner embedder has it.
func (t *TracedEmbedder) EmbedDocumentBatchChunks(ctx context.Context, texts []string, maxTokens, overlap int) ([]*DocumentChunkResult, error) {
	return forwardDocuments(ctx, t.inner, t, texts, maxTokens, overlap)
}

func (t *TracedEmbedder) ChunkText(text string, maxTokens, overlap int) ([]string, error) {
	return t.inner.ChunkText(text, maxTokens, overlap)
}

func (t *TracedEmbedder) Dimensions() int {
	return t.inner.Dimensions()
}

func (t *TracedEmbedder) Model() string {
	return t.inner.Model()
}

func (t *TracedEmbedder) Backend() string {
	return t.inner.Backend()
}

// EmbeddingSpace preserves the wrapped provider's model-space identity.
func (t *TracedEmbedder) EmbeddingSpace() string {
	return embeddingSpace(t.inner)
}
