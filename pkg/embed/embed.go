// Package embed provides embedding generation clients for vector search.
//
// This package supports multiple embedding providers:
//   - Ollama: Local open-source models (mxbai-embed-large, nomic-embed-text)
//   - OpenAI: Cloud API (text-embedding-3-small, text-embedding-3-large)
//   - OrcaRouter: OpenAI-compatible hosted embedding models
//   - Voyage AI: Managed text and contextualized embeddings
//   - Local GGUF: Offline embedding models through llama.cpp
//
// Embeddings convert text into high-dimensional vectors that capture semantic meaning.
// Similar texts have similar vectors, enabling semantic search.
//
// Example Usage:
//
//	// Use local Ollama
//	config := embed.DefaultOllamaConfig()
//	embedder := embed.NewOllama(config)
//
//	embedding, err := embedder.Embed(ctx, "graph database")
//	if err != nil {
//		log.Fatal(err)
//	}
//	fmt.Printf("Embedding dimensions: %d\n", len(embedding))
//	// Output: 1024 (for mxbai-embed-large)
//
//	// Or use OpenAI
//	config := embed.DefaultOpenAIConfig("sk-...")
//	embedder := embed.NewOpenAI(config)
//
//	// Batch processing for efficiency
//	texts := []string{"memory", "storage", "database"}
//	embeddings, err := embedder.EmbedBatch(ctx, texts)
//
// ELI12 (Explain Like I'm 12):
//
// Embeddings are like a "smell" or "vibe" for text. Similar things have similar
// smells. "Cat" and "kitten" smell similar. "Cat" and "car" smell different.
//
// The computer represents each text as a list of 1024 numbers (a vector).
// When you search, it finds texts with similar number patterns (similar vibes).
//
// Think of it like this:
//   - "Happy" might be [0.8, 0.2, 0.1, ...] (lots of positive vibes)
//   - "Joyful" might be [0.7, 0.3, 0.1, ...] (similar vibes!)
//   - "Sad" might be [0.1, 0.1, 0.9, ...] (very different vibes)
//
// The search system measures how close these number lists are to find similar meanings!
package embed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/providerbatch"
	"github.com/orneryd/nornicdb/pkg/embeddingsource"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/textchunk"
)

// Embedder generates vector embeddings from text.
//
// Implementations must be safe for concurrent use from multiple goroutines.
//
// Example:
//
//	var embedder embed.Embedder
//	embedder = embed.NewOllama(nil) // Uses defaults
//
//	// Single embedding
//	vec, err := embedder.Embed(ctx, "hello world")
//
//	// Batch for efficiency
//	vecs, err := embedder.EmbedBatch(ctx, []string{"one", "two", "three"})
type Embedder interface {
	// Embed generates embedding for single text
	Embed(ctx context.Context, text string) ([]float32, error)

	// EmbedBatch generates embeddings for multiple texts
	EmbedBatch(ctx context.Context, texts []string) ([][]float32, error)

	// ChunkText splits text into provider-appropriate chunks for embedding.
	ChunkText(text string, maxTokens, overlap int) ([]string, error)

	// Dimensions returns the embedding vector dimension
	Dimensions() int

	// Model returns the model name
	Model() string

	// Backend returns the runtime execution backend as a value in the
	// closed enum {gpu, cpu, cuda, metal, vulkan} per Plan 04-05 D-06 /
	// D-06a. The observability layer (pkg/observability EmbedMetrics) reads
	// this once at constructor time to bind the `mode` label on
	// processed_total / duration_seconds / ffi_panics_total. HTTP-fronted
	// embedders (Ollama, OpenAI) report "cpu" because the local process
	// only marshals JSON and waits — RESEARCH §Q9 A1. Local GGUF reports
	// the build-tag-derived backend (metal / cuda / vulkan / cpu) so a
	// dynamic CUDA→CPU fallback is captured truthfully. CachedEmbedder
	// delegates to the wrapped embedder.
	//
	// Adding a new backend = update {gpu,cpu,cuda,metal,vulkan} closed
	// enum in pkg/observability/catalog_embed.go AND amend ADR §2.3.
	Backend() string
}

const (
	// InputTypeQuery asks providers that support asymmetric retrieval prompts
	// to embed text as a search query.
	InputTypeQuery = "query"
	// InputTypeDocument asks providers that support asymmetric retrieval prompts
	// to embed text as stored document content.
	InputTypeDocument = "document"
)

// TypedEmbedder is an optional extension for providers that distinguish query
// embeddings from document embeddings.
type TypedEmbedder interface {
	EmbedWithInputType(ctx context.Context, text, inputType string) ([]float32, error)
	EmbedBatchWithInputType(ctx context.Context, texts []string, inputType string) ([][]float32, error)
}

// DocumentChunkResult is returned by embedders that can chunk and embed a full
// document in one provider call.
type DocumentChunkResult struct {
	// Source records consumed properties and fallback-text use. Nil on a
	// structured result means the complete map plus text (legacy contract).
	Source         *embeddingsource.Source
	Chunks         []string
	Embeddings     [][]float32
	Model          string
	ChunkerVersion string
	TotalTokens    int
}

// DocumentChunkEmbedder is an optional extension for provider-managed
// document chunking.
type DocumentChunkEmbedder interface {
	EmbedDocumentChunks(ctx context.Context, text string, maxTokens, overlap int) (*DocumentChunkResult, error)
}

// DocumentPropertyChunkEmbedder is an optional provider-neutral capability for
// embedders whose document input can include structured node properties. Core
// workers pass properties through unchanged; each provider owns its schema and
// validation rules.
type DocumentPropertyChunkEmbedder interface {
	UsesDocumentProperties() bool
	EmbedDocumentPropertyChunks(ctx context.Context, fallbackText string, properties map[string]any, maxTokens, overlap int) (*DocumentChunkResult, error)
}

// ContentEmbedder is an optional provider-neutral capability for embedders that
// make one vector of a list of content parts, such as texts and images in their
// order. The provider owns the schema of the parts and checks it, and the limits of a list
// before it copies anything of it. The vector of a
// document equals the one that DocumentPropertyChunkEmbedder makes of the same
// parts in a node.
type ContentEmbedder interface {
	// TakesContent reports whether the configured model takes content parts.
	TakesContent() bool
	EmbedContent(ctx context.Context, content any, inputType string) ([]float32, error)
}

// DocumentPropertyBatchChunkEmbedder embeds several structured documents in
// one bounded provider request. Implementations retain ownership of property
// schemas; the worker only preserves input/result ordering.
type DocumentPropertyBatchChunkEmbedder interface {
	DocumentPropertyChunkEmbedder
	EmbedDocumentPropertyBatchChunks(ctx context.Context, fallbackTexts []string, properties []map[string]any, maxTokens, overlap int) ([]*DocumentChunkResult, error)
}

// EmbeddingSpaceProvider identifies a provider/model vector space. Dimension
// equality alone does not make embeddings comparable.
type EmbeddingSpaceProvider interface {
	EmbeddingSpace() string
}

// DocumentBatchChunkEmbedder embeds several documents in a bounded provider
// request while preserving one chunk result per input document.
//
// A call can need several requests. If one of them fails, the result comes with the error and
// holds each document that was answered as a whole by then; the others are nil. The batch calls
// of the providers in this package keep to that.
type DocumentBatchChunkEmbedder interface {
	EmbedDocumentBatchChunks(ctx context.Context, texts []string, maxTokens, overlap int) ([]*DocumentChunkResult, error)
}

// embedLocallyChunkedDocuments chunks documents deterministically, embeds all
// resulting chunks in one batch, and restores the per-document result mapping.
// Wrappers use this helper so batching behavior stays identical across cached
// and traced embedders.
func embedLocallyChunkedDocuments(
	ctx context.Context,
	texts []string,
	maxTokens, overlap int,
	chunk func(string, int, int) ([]string, error),
	embedBatch func(context.Context, []string) ([][]float32, []providerBatchUsage, error),
	model string,
) ([]*DocumentChunkResult, error) {
	results := make([]*DocumentChunkResult, len(texts))
	counts := make([]int, len(texts))
	allChunks := make([]string, 0, len(texts))
	for i, text := range texts {
		chunks, err := chunk(text, maxTokens, overlap)
		if err != nil {
			return nil, fmt.Errorf("chunk document %d: %w", i, err)
		}
		counts[i] = len(chunks)
		allChunks = append(allChunks, chunks...)
		results[i] = &DocumentChunkResult{Chunks: chunks, Model: model}
	}
	if len(allChunks) == 0 {
		return results, nil
	}
	embeddings, usage, err := embedBatch(ctx, allChunks)
	if err != nil && len(embeddings) != len(allChunks) {
		return nil, err
	}
	if len(embeddings) != len(allChunks) {
		return nil, fmt.Errorf("embedding count mismatch: got %d, expected %d", len(embeddings), len(allChunks))
	}
	offset := 0
	for i, count := range counts {
		results[i].Embeddings = append([][]float32(nil), embeddings[offset:offset+count]...)
		offset += count
	}
	attributeDocumentUsage(results, usage)
	if err != nil {
		for i, result := range results {
			if slices.ContainsFunc(result.Embeddings, func(vector []float32) bool { return vector == nil }) {
				results[i] = nil
			}
		}
	}
	return results, err
}

// Config holds embedding provider configuration.
//
// Fields:
//   - Provider: "ollama", "openai", "local", "orca", or "voyage"
//   - APIURL: Base URL for API (e.g., http://localhost:11434)
//   - APIPath: Endpoint path (e.g., /api/embeddings)
//   - APIKey: Authentication key for remote providers
//   - Model: Model name (e.g., mxbai-embed-large)
//   - Dimensions: Expected vector size for validation
//   - Timeout: HTTP request timeout
//
// Example:
//
//	// Custom Ollama config
//	config := &embed.Config{
//		Provider:   "ollama",
//		APIURL:     "http://192.168.1.100:11434",
//		Model:      "nomic-embed-text",
//		Dimensions: 768,
//		Timeout:    60 * time.Second,
//	}
type Config struct {
	Provider   string        // local, ollama, openai, orca, voyage
	APIURL     string        // e.g., http://localhost:11434
	APIPath    string        // e.g., /api/embeddings or /v1/embeddings
	APIKey     string        // For authenticated remote providers
	Model      string        // e.g., mxbai-embed-large
	Dimensions int           // Expected dimensions (for validation)
	Timeout    time.Duration // Request timeout

	// Mode selects provider-specific embedding behavior. Providers may interpret
	// free-form values; the default is "text".
	Mode string

	// Local GGUF model settings (used when Provider="local")
	ModelsDir      string        // Directory containing .gguf models (default: ./models)
	GPULayers      int           // GPU offload layers: -1=auto, 0=CPU only
	WarmupInterval time.Duration // Model warmup interval (0=disabled)

	// Llama.cpp context features (passthrough, env-configurable per model domain)
	CtxType       int  // Context type: 0=default, 1=MTP
	PoolingType   int  // Pooling: 1=mean, 2=cls, 3=last, 4=rank
	AttentionType int  // Attention: 0=causal, 1=non-causal
	FlashAttn     int  // Flash attn: -1=auto, 0=off, 1=on (embedding default: off)
	LazyMode      int  // Tensor loading: 0=off, 1=auto, 2=on
	LazyModeSet   bool // Distinguishes an explicit off (0) from an omitted setting
}

// DefaultOllamaConfig returns configuration for local Ollama with mxbai-embed-large.
//
// Default settings:
//   - Provider: ollama
//   - API URL: http://localhost:11434
//   - Model: mxbai-embed-large (1024 dimensions)
//   - Timeout: 30 seconds
//
// This assumes Ollama is running locally. To start Ollama:
//
//	$ ollama pull mxbai-embed-large
//	$ ollama serve
//
// Example:
//
//	config := embed.DefaultOllamaConfig()
//	embedder := embed.NewOllama(config)
//
//	embedding, err := embedder.Embed(ctx, "test")
//	if err != nil {
//		log.Fatal(err)
//	}
func DefaultOllamaConfig() *Config {
	return &Config{
		Provider:   "ollama",
		APIURL:     "http://localhost:11434",
		APIPath:    "/api/embeddings",
		Model:      "bge-m3",
		Dimensions: 1024,
		Timeout:    30 * time.Second,
	}
}

// DefaultOpenAIConfig returns configuration for OpenAI's text-embedding-3-small.
//
// Default settings:
//   - Provider: openai
//   - API URL: https://api.openai.com
//   - Model: text-embedding-3-small (1536 dimensions)
//   - Timeout: 30 seconds
//
// Requires an OpenAI API key. Get one at: https://platform.openai.com/api-keys
//
// Example:
//
//	apiKey := os.Getenv("OPENAI_API_KEY")
//	config := embed.DefaultOpenAIConfig(apiKey)
//	embedder := embed.NewOpenAI(config)
//
//	embedding, err := embedder.Embed(ctx, "test")
//	if err != nil {
//		log.Fatal(err)
//	}
//
// Cost:
//   - text-embedding-3-small: $0.02 per 1M tokens (~750k words)
//   - text-embedding-3-large: $0.13 per 1M tokens (3072 dimensions)
func DefaultOpenAIConfig(apiKey string) *Config {
	return &Config{
		Provider:   "openai",
		APIURL:     "https://api.openai.com",
		APIPath:    "/v1/embeddings",
		APIKey:     apiKey,
		Model:      "text-embedding-3-small",
		Dimensions: 1536,
		Timeout:    30 * time.Second,
	}
}

// OllamaEmbedder implements Embedder for local Ollama models.
//
// Ollama runs open-source embedding models locally:
//   - mxbai-embed-large: 1024 dimensions, excellent quality
//   - nomic-embed-text: 768 dimensions, faster
//   - all-minilm: 384 dimensions, very fast but lower quality
//
// Install models:
//
//	$ ollama pull mxbai-embed-large
//	$ ollama pull nomic-embed-text
//
// Thread-safe: Can be used concurrently from multiple goroutines.
//
// Example:
//
//	embedder := embed.NewOllama(nil) // Uses defaults
//
//	vec, err := embedder.Embed(ctx, "hello world")
//	if err != nil {
//		return err
//	}
//
//	fmt.Printf("Model: %s, Dimensions: %d\n",
//		embedder.Model(), embedder.Dimensions())
type OllamaEmbedder struct {
	config *Config
	client *http.Client
}

// NewOllama creates a new Ollama embedder.
//
// If config is nil, DefaultOllamaConfig() is used.
//
// Example:
//
//	// Use defaults (localhost:11434, mxbai-embed-large)
//	embedder := embed.NewOllama(nil)
//
//	// Custom config
//	config := &embed.Config{
//		Provider:   "ollama",
//		APIURL:     "http://192.168.1.100:11434",
//		Model:      "nomic-embed-text",
//		Dimensions: 768,
//	}
//	embedder = embed.NewOllama(config)
//
// Returns an embedder ready to generate embeddings.
//
// Example 1 - Default Configuration (mxbai-embed-large):
//
//	// Uses localhost:11434 by default
//	embedder := embed.NewOllama(nil)
//
//	vec, err := embedder.Embed(ctx, "Hello world")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	fmt.Printf("Generated %d-dimensional embedding\n", len(vec))
//	// Output: Generated 1024-dimensional embedding
//
// Example 2 - Custom Model (nomic-embed-text):
//
//	config := embed.DefaultOllamaConfig()
//	config.Model = "nomic-embed-text"
//	config.Dimensions = 768
//
//	embedder := embed.NewOllama(config)
//
//	// Good for English text
//	vec, _ := embedder.Embed(ctx, "The quick brown fox")
//	fmt.Printf("Nomic embedding: %d dims\n", len(vec)) // 768
//
// Example 3 - Remote Ollama Server:
//
//	config := embed.DefaultOllamaConfig()
//	config.APIURL = "http://ollama-server.internal:11434"
//	config.Timeout = 60 * time.Second
//
//	embedder := embed.NewOllama(config)
//
//	// Connect to remote Ollama instance
//	vec, err := embedder.Embed(ctx, "distributed embeddings")
//	if err != nil {
//		log.Printf("Remote Ollama error: %v", err)
//	}
//
// Example 4 - Batch Processing for Efficiency:
//
//	embedder := embed.NewOllama(nil)
//
//	documents := []string{
//		"Document 1 about AI",
//		"Document 2 about ML",
//		"Document 3 about NLP",
//	}
//
//	// Process in batch
//	embeddings, err := embedder.EmbedBatch(ctx, documents)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Store embeddings in database
//	for i, emb := range embeddings {
//		storeEmbedding(documents[i], emb)
//	}
//
// ELI12:
//
// NewOllama is like hiring a translator who works at a local translation office:
//
//   - Ollama is the office (running on your computer or server)
//   - You give them text: "Hello world"
//   - They give back a list of 1024 numbers (the "meaning" as numbers)
//   - These numbers help computers understand if texts are similar
//
// Why use Ollama?
//   - FREE (no API costs like OpenAI)
//   - PRIVATE (data stays on your server)
//   - FAST (no internet latency)
//   - OFFLINE (works without internet)
//
// How it works:
//  1. Install Ollama: `ollama run mxbai-embed-large`
//  2. Ollama runs on localhost:11434
//  3. Send text, get back 1024 numbers
//  4. Use numbers to find similar text
//
// Models Available:
//   - mxbai-embed-large: 1024 dims, best quality (default)
//   - nomic-embed-text: 768 dims, good balance
//   - all-minilm: 384 dims, fast & small
//
// Use Cases:
//   - Document similarity search
//   - Semantic search engines
//   - Recommendation systems
//   - Duplicate detection
//   - Content clustering
//
// Performance:
//   - ~50-200ms per embedding (depends on model)
//   - Batch processing is more efficient
//   - GPU acceleration if available
//   - Memory: ~500MB-2GB for model
//
// Thread Safety:
//
//	Safe to call from multiple goroutines.
func NewOllama(config *Config) *OllamaEmbedder {
	if config == nil {
		config = DefaultOllamaConfig()
	}

	return &OllamaEmbedder{
		config: config,
		client: &http.Client{
			Timeout: config.Timeout,
		},
	}
}

// ollamaRequest is the request format for Ollama.
type ollamaRequest struct {
	Model  string `json:"model"`
	Prompt string `json:"prompt"`
}

// ollamaResponse is the response format from Ollama.
type ollamaResponse struct {
	Embedding       []float32 `json:"embedding"`
	PromptEvalCount int       `json:"prompt_eval_count"`
}

// Embed generates a vector embedding for a single text string.
//
// The embedding is a float32 slice of length specified by Dimensions().
// Empty or very short text may produce low-quality embeddings.
//
// Example:
//
//	embedder := embed.NewOllama(nil)
//
//	vec, err := embedder.Embed(ctx, "machine learning")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	fmt.Printf("Generated %d-dimensional vector\n", len(vec))
//	// Output: Generated 1024-dimensional vector
//
// Returns the embedding vector, or an error if the API request fails.
func (e *OllamaEmbedder) Embed(ctx context.Context, text string) (_ []float32, err error) {
	defer func() {
		err = observability.RedactClientError(err, e.config.APIURL, e.config.APIKey)
	}()
	path, arrayInput := e.embeddingEndpoint(false)
	if arrayInput {
		vectors, err := e.EmbedBatch(ctx, []string{text})
		if err != nil {
			return nil, err
		}
		return vectors[0], nil
	}
	req := ollamaRequest{
		Model:  e.config.Model,
		Prompt: text,
	}

	endpoint, err := observability.ComposeRequestURL(e.config.APIURL, path, observability.AppendRequestRoute)
	credentials := observability.ClientCredentials(e.config.APIURL, e.config.APIKey)
	if err != nil {
		return nil, fmt.Errorf("failed to compose request URL: %w", observability.RedactError(err, credentials...))
	}
	credentials = observability.ClientCredentials(endpoint, e.config.APIKey)
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", observability.RedactError(err, credentials...))
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", observability.RedactError(err, credentials...))
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := providerbatch.Do(ctx, e.client, httpReq)
	if errors.Is(err, ErrNotSent) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", observability.RedactError(err, credentials...))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return nil, &ProviderError{Provider: "ollama", StatusCode: resp.StatusCode, Body: observability.RedactText(string(bodyBytes), credentials...)}
	}

	var ollamaResp ollamaResponse
	if err := providerbatch.ReadAnswer(resp.Body, &ollamaResp, json.Unmarshal); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", observability.RedactError(err, credentials...))
	}
	recordEmbeddingUsage(ctx, "ollama", e.Model(), 1, ollamaResp.PromptEvalCount)

	return ollamaResp.Embedding, nil
}

// EmbedBatch generates embeddings for multiple texts efficiently.
//
// Uses Ollama's array-input /api/embed endpoint. The legacy single-text
// /api/embeddings configuration selects /api/embed for batch calls. Custom
// legacy endpoints retain their prompt protocol with one request per text.
//
// Example:
//
//	embedder := embed.NewOllama(nil)
//
//	texts := []string{
//		"graph database",
//		"vector search",
//		"semantic similarity",
//	}
//
//	vecs, err := embedder.EmbedBatch(ctx, texts)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	for i, vec := range vecs {
//		fmt.Printf("Text %d: %d dimensions\n", i, len(vec))
//	}
//
// Returns a slice of embeddings (one per input text), or an error if any request fails.
func (e *OllamaEmbedder) EmbedBatch(ctx context.Context, texts []string) (_ [][]float32, err error) {
	defer func() {
		err = observability.RedactClientError(err, e.config.APIURL, e.config.APIKey)
	}()
	if len(texts) == 0 {
		return [][]float32{}, nil
	}
	path, arrayInput := e.embeddingEndpoint(true)
	if !arrayInput {
		vectors := make([][]float32, len(texts))
		for i, text := range texts {
			vector, err := e.Embed(ctx, text)
			if err != nil {
				return vectors, err
			}
			vectors[i] = vector
		}
		if err := CheckEmbeddings(vectors, len(texts), e.Dimensions()); err != nil {
			return nil, err
		}
		return vectors, nil
	}
	endpoint, err := observability.ComposeRequestURL(e.config.APIURL, path, observability.AppendRequestRoute)
	credentials := observability.ClientCredentials(e.config.APIURL, e.config.APIKey)
	if err != nil {
		return nil, fmt.Errorf("failed to compose request URL: %w", observability.RedactError(err, credentials...))
	}
	credentials = observability.ClientCredentials(endpoint, e.config.APIKey)
	body, err := json.Marshal(openaiRequest{Model: e.Model(), Input: texts})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", observability.RedactError(err, credentials...))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", observability.RedactError(err, credentials...))
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := providerbatch.Do(ctx, e.client, req)
	if errors.Is(err, ErrNotSent) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", observability.RedactError(err, credentials...))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return nil, &ProviderError{Provider: "ollama", StatusCode: resp.StatusCode, Body: observability.RedactText(string(raw), credentials...)}
	}
	var wire struct {
		Embeddings      [][]float32 `json:"embeddings"`
		PromptEvalCount int         `json:"prompt_eval_count"`
	}
	if err := providerbatch.ReadAnswer(resp.Body, &wire, json.Unmarshal); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", observability.RedactError(err, credentials...))
	}
	recordEmbeddingUsage(ctx, "ollama", e.Model(), len(texts), wire.PromptEvalCount)
	if err := CheckEmbeddings(wire.Embeddings, len(texts), e.Dimensions()); err != nil {
		return nil, err
	}
	return wire.Embeddings, nil
}

// embeddingEndpoint owns Ollama route/protocol selection. Only the documented
// legacy route has a known array-capable counterpart; aliases keep the prompt
// protocol that Embed has always used. Proxy prefixes and queries survive.
func (e *OllamaEmbedder) embeddingEndpoint(batch bool) (string, bool) {
	route, query, hasQuery := strings.Cut(e.config.APIPath, "?")
	if batch && strings.HasSuffix(route, "/api/embeddings") {
		route = strings.TrimSuffix(route, "/embeddings") + "/embed"
	}
	arrayInput := strings.HasSuffix(route, "/api/embed")
	if hasQuery {
		route += "?" + query
	}
	return route, arrayInput
}

func (e *OllamaEmbedder) ChunkText(text string, maxTokens, overlap int) ([]string, error) {
	// Ollama does not expose its tokenizer through the embedding API. Counting
	// UTF-8 bytes is a conservative upper bound that keeps requests below the
	// configured cap while reusing the canonical chunking implementation.
	return textchunk.ChunkByTokenCount(text, maxTokens, overlap, func(value string) (int, error) {
		return len(value), nil
	})
}

// Dimensions returns the expected embedding dimensions.
func (e *OllamaEmbedder) Dimensions() int {
	return e.config.Dimensions
}

// Model returns the model name.
func (e *OllamaEmbedder) Model() string {
	return e.config.Model
}

// Backend returns "cpu" for Ollama. Ollama runs the model in a separate
// process (or remote host) and the local process only marshals JSON over
// HTTP — from the NornicDB process perspective, the work is offloaded and
// the local execution path is CPU-only HTTP I/O. Per RESEARCH §Q9 A1 /
// CONTEXT D-06.
func (e *OllamaEmbedder) Backend() string {
	return "cpu"
}

// OpenAIEmbedder implements Embedder for OpenAI's embedding API.
//
// Supported models:
//   - text-embedding-3-small: 1536 dimensions, $0.02/1M tokens
//   - text-embedding-3-large: 3072 dimensions, $0.13/1M tokens
//   - text-embedding-ada-002: 1536 dimensions (legacy)
//
// Thread-safe: Can be used concurrently from multiple goroutines.
//
// Example:
//
//	apiKey := os.Getenv("OPENAI_API_KEY")
//	embedder := embed.NewOpenAI(embed.DefaultOpenAIConfig(apiKey))
//
//	vec, err := embedder.Embed(ctx, "hello world")
//	if err != nil {
//		return err
//	}
type OpenAIEmbedder struct {
	config *Config
	client *http.Client
}

// NewOpenAI creates a new OpenAI embedder.
//
// If config is nil, DefaultOpenAIConfig("") is used (will fail without API key).
//
// Example:
//
//	apiKey := os.Getenv("OPENAI_API_KEY")
//	config := embed.DefaultOpenAIConfig(apiKey)
//	embedder := embed.NewOpenAI(config)
//
//	// Or use custom model
//	config.Model = "text-embedding-3-large"
//	config.Dimensions = 3072
//	embedder = embed.NewOpenAI(config)
//
// Returns an embedder ready to generate embeddings.
//
// Example 1 - Basic Setup with API Key:
//
//	apiKey := os.Getenv("OPENAI_API_KEY") // sk-...
//	embedder := embed.NewOpenAI(embed.DefaultOpenAIConfig(apiKey))
//
//	vec, err := embedder.Embed(ctx, "artificial intelligence")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	fmt.Printf("Generated %d-dimensional embedding\n", len(vec))
//	// Output: Generated 1536-dimensional embedding
//
// Example 2 - High-Dimensional Model (text-embedding-3-large):
//
//	config := embed.DefaultOpenAIConfig(apiKey)
//	config.Model = "text-embedding-3-large"
//	config.Dimensions = 3072 // Maximum quality
//
//	embedder := embed.NewOpenAI(config)
//
//	// Higher quality embeddings for critical applications
//	vec, _ := embedder.Embed(ctx, "complex semantic meaning")
//	fmt.Printf("High-quality: %d dims\n", len(vec)) // 3072
//
// Example 3 - Cost-Optimized (text-embedding-3-small):
//
//	config := embed.DefaultOpenAIConfig(apiKey)
//	config.Model = "text-embedding-3-small"
//	config.Dimensions = 1536
//
//	embedder := embed.NewOpenAI(config)
//
//	// 5x cheaper than text-embedding-3-large
//	// $0.02 per 1M tokens vs $0.13 per 1M tokens
//	vec, _ := embedder.Embed(ctx, "cost effective")
//
// Example 4 - Production with Error Handling:
//
//	config := embed.DefaultOpenAIConfig(apiKey)
//	config.Timeout = 30 * time.Second
//
//	embedder := embed.NewOpenAI(config)
//
//	texts := []string{"doc1", "doc2", "doc3"}
//	embeddings, err := embedder.EmbedBatch(ctx, texts)
//	if err != nil {
//		// Handle rate limits, quota errors, etc.
//		if strings.Contains(err.Error(), "rate_limit") {
//			time.Sleep(1 * time.Second)
//			embeddings, err = embedder.EmbedBatch(ctx, texts) // Retry
//		}
//	}
//
// Example 5 - Multilingual with Azure OpenAI:
//
//	config := &embed.Config{
//		Provider:   "openai",
//		APIURL:     "https://your-resource.openai.azure.com",
//		APIPath:    "/openai/deployments/embedding/embeddings?api-version=2023-05-15",
//		APIKey:     azureAPIKey,
//		Model:      "text-embedding-ada-002",
//		Dimensions: 1536,
//	}
//
//	embedder := embed.NewOpenAI(config)
//
//	// Works with multiple languages
//	embeddings, _ := embedder.EmbedBatch(ctx, []string{
//		"Hello world",           // English
//		"Bonjour le monde",     // French
//		"Hola mundo",           // Spanish
//		"こんにちは世界",          // Japanese
//	})
//
// ELI12:
//
// NewOpenAI is like hiring a professional translator from a famous company:
//
//   - OpenAI is like Google Translate (but specifically for AI)
//   - You send text to their servers
//   - They send back numbers that represent the "meaning"
//   - You pay a tiny amount per text ($0.02 per 1 million words!)
//
// Why use OpenAI instead of Ollama?
//   - QUALITY: Often more accurate
//   - CONVENIENCE: No setup required
//   - LANGUAGES: Supports 100+ languages well
//   - UPDATES: Always latest models
//
// BUT:
//   - COST: You pay for each request (though it's cheap)
//   - PRIVACY: Your text goes to OpenAI servers
//   - INTERNET: Needs internet connection
//   - RATE LIMITS: Max requests per minute
//
// Models & Pricing (2024):
//
//	text-embedding-3-small:
//	- 1536 dimensions
//	- $0.02 per 1M tokens (~750k words)
//	- Best for: Cost-sensitive applications
//
//	text-embedding-3-large:
//	- 3072 dimensions (can truncate to 256-3072)
//	- $0.13 per 1M tokens
//	- Best for: Maximum quality
//
//	text-embedding-ada-002 (legacy):
//	- 1536 dimensions
//	- $0.10 per 1M tokens
//	- Still works but use v3 instead
//
// Rate Limits:
//   - Free tier: 3 RPM (requests per minute)
//   - Paid tier 1: 3,000 RPM
//   - Paid tier 2+: 5,000+ RPM
//
// Use Cases:
//   - Same as Ollama: similarity search, recommendations, etc.
//   - Multilingual applications
//   - When you need the absolute best quality
//   - When you don't want to run your own infrastructure
//
// Performance:
//   - ~100-300ms per request (network latency)
//   - Batch up to 2048 texts per request
//   - Use batch processing to reduce costs
//
// Thread Safety:
//
//	Safe to call from multiple goroutines.
func NewOpenAI(config *Config) *OpenAIEmbedder {
	if config == nil {
		config = DefaultOpenAIConfig("")
	}

	return &OpenAIEmbedder{
		config: config,
		client: &http.Client{
			Timeout: config.Timeout,
		},
	}
}

// openaiRequest is the request format for OpenAI.
type openaiRequest struct {
	Model string   `json:"model"`
	Input []string `json:"input"`
}

// openaiResponse is the response format from OpenAI.
type openaiResponse struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
		Index     int       `json:"index"`
	} `json:"data"`
	Usage struct {
		TotalTokens int `json:"total_tokens"`
	} `json:"usage"`
}

// Embed generates a vector embedding for a single text string.
//
// Internally calls EmbedBatch with a single-element slice for API consistency.
//
// Example:
//
//	apiKey := os.Getenv("OPENAI_API_KEY")
//	embedder := embed.NewOpenAI(embed.DefaultOpenAIConfig(apiKey))
//
//	vec, err := embedder.Embed(ctx, "artificial intelligence")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	fmt.Printf("Generated %d-dimensional OpenAI embedding\n", len(vec))
//	// Output: Generated 1536-dimensional OpenAI embedding
//
// Returns the embedding vector, or an error if the API request fails.
func (e *OpenAIEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	embeddings, err := e.EmbedBatch(ctx, []string{text})
	if err != nil {
		return nil, err
	}
	if len(embeddings) == 0 {
		return nil, fmt.Errorf("no embedding returned")
	}
	return embeddings[0], nil
}

// EmbedBatch generates embeddings for multiple texts in a single API call.
//
// OpenAI's API supports true batch processing, making this more efficient
// than calling Embed() multiple times.
//
// Maximum batch size: 2048 texts per request.
//
// Example:
//
//	apiKey := os.Getenv("OPENAI_API_KEY")
//	embedder := embed.NewOpenAI(embed.DefaultOpenAIConfig(apiKey))
//
//	texts := []string{
//		"First document about machine learning",
//		"Second document about neural networks",
//		"Third document about deep learning",
//	}
//
//	vecs, err := embedder.EmbedBatch(ctx, texts)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	for i, vec := range vecs {
//		fmt.Printf("Document %d: %d dimensions\n", i+1, len(vec))
//	}
//
// Returns a slice of embeddings (one per input text), or an error if the API request fails.
func (e *OpenAIEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return [][]float32{}, nil
	}
	var results [][]float32
	err := providerbatch.ForBatches(ctx, "embedding inputs", len(texts), 2048, 300000, func(i int) int { return min(len(texts[i]), 8192) }, func(start, end int) error {
		vectors, err := e.embedBatchRequest(ctx, texts[start:end])
		if err == nil {
			results = mergeProviderBatch(results, vectors, start, len(texts))
		}
		return err
	})
	return results, err
}

func (e *OpenAIEmbedder) embedBatchRequest(ctx context.Context, texts []string) (_ [][]float32, err error) {
	defer func() {
		err = observability.RedactClientError(err, e.config.APIURL, e.config.APIKey)
	}()
	provider := "openai"
	if e.config.Provider == "orca" {
		provider = "orca"
	}
	req := openaiRequest{
		Model: e.config.Model,
		Input: texts,
	}

	endpoint, err := observability.ComposeRequestURL(e.config.APIURL, e.config.APIPath, observability.AppendRequestRoute)
	credentials := observability.ClientCredentials(e.config.APIURL, e.config.APIKey)
	if err != nil {
		return nil, fmt.Errorf("failed to compose request URL: %w", observability.RedactError(err, credentials...))
	}
	credentials = observability.ClientCredentials(endpoint, e.config.APIKey)
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", observability.RedactError(err, credentials...))
	}

	httpReq, err := http.NewRequestWithContext(ctx, "POST", endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", observability.RedactError(err, credentials...))
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+e.config.APIKey)

	resp, err := providerbatch.Do(ctx, e.client, httpReq)
	if errors.Is(err, ErrNotSent) {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", observability.RedactError(err, credentials...))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return nil, &ProviderError{Provider: provider, StatusCode: resp.StatusCode, Body: observability.RedactText(string(bodyBytes), credentials...)}
	}

	var openaiResp openaiResponse
	if err := providerbatch.ReadAnswer(resp.Body, &openaiResp, json.Unmarshal); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", observability.RedactError(err, credentials...))
	}

	recordEmbeddingUsage(ctx, provider, e.Model(), len(texts), openaiResp.Usage.TotalTokens)
	results := make([][]float32, len(texts))
	for _, data := range openaiResp.Data {
		if data.Index < 0 || data.Index >= len(results) || results[data.Index] != nil {
			return nil, &UnusableEmbeddingError{Input: -1, Dimensions: len(openaiResp.Data), Want: len(texts)}
		}
		results[data.Index] = data.Embedding
	}
	if err := CheckEmbeddings(results, len(texts), e.Dimensions()); err != nil {
		return nil, err
	}

	return results, nil
}

func (e *OpenAIEmbedder) ChunkText(text string, maxTokens, overlap int) ([]string, error) {
	// OpenAI-compatible endpoints (OpenAI, OrcaRouter, gateways such as LiteLLM
	// in front of Bedrock) reject inputs over the model's context window
	// (8191 tokens for OpenAI, 8192 for Titan) and do not expose their
	// tokenizer. As for Ollama, UTF-8 bytes are a conservative upper bound on
	// tokens, so chunks of at most maxTokens bytes (NORNICDB_EMBED_CHUNK_SIZE)
	// always fit. Returning the text whole sent long nodes in one request,
	// which the provider rejected, and the node never got a vector.
	return textchunk.ChunkByTokenCount(text, maxTokens, overlap, func(value string) (int, error) {
		return len(value), nil
	})
}

// Dimensions returns the expected embedding dimensions.
func (e *OpenAIEmbedder) Dimensions() int {
	return e.config.Dimensions
}

// Model returns the model name.
func (e *OpenAIEmbedder) Model() string {
	return e.config.Model
}

// Backend returns "cpu" for OpenAI. The local process performs HTTP I/O
// only; model execution happens in OpenAI's cloud, which is opaque to the
// NornicDB process. Per CONTEXT D-06 the `mode` label captures *local*
// execution backend, not remote service backend.
func (e *OpenAIEmbedder) Backend() string {
	return "cpu"
}

// ResolveProviderConfig applies defaults selected by Config.Provider without
// replacing explicit non-default settings. The returned configuration is a
// copy when provider-specific resolution is needed.
//
// Example:
//
//	config := embed.ResolveProviderConfig(&embed.Config{Provider: "orca", APIKey: apiKey})
//	embedder, err := embed.NewEmbedder(context.Background(), config)
func ResolveProviderConfig(config *Config) *Config {
	if config == nil {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(config.Provider)) {
	case "orca":
		return resolveOrcaConfig(config)
	case "voyage":
		return resolveVoyageConfig(config)
	default:
		return config
	}
}

// ProviderConfigExplicit records which generic embedding values were supplied
// explicitly rather than inherited from NornicDB's built-in Ollama defaults.
type ProviderConfigExplicit struct {
	APIURL     bool
	Model      bool
	Dimensions bool
}

// ResolveProviderConfigWithProvenance applies provider defaults without
// replacing explicit values that happen to equal a different provider's
// defaults. This is intended for configuration-loading boundaries; direct
// callers should normally use ResolveProviderConfig.
func ResolveProviderConfigWithProvenance(config *Config, explicit ProviderConfigExplicit) *Config {
	if config == nil {
		return nil
	}
	cfg := *config
	switch strings.ToLower(strings.TrimSpace(cfg.Provider)) {
	case "orca", "voyage":
		if !explicit.APIURL && strings.TrimRight(strings.TrimSpace(cfg.APIURL), "/") == "http://localhost:11434" {
			cfg.APIURL = ""
		}
		if !explicit.Model && strings.TrimSpace(cfg.Model) == "bge-m3" {
			cfg.Model = ""
		}
		if !explicit.Dimensions && cfg.Dimensions == 1024 {
			cfg.Dimensions = 0
		}
	}
	return ResolveProviderConfig(&cfg)
}

// NewEmbedder creates an embedder based on the provider specified in config.
//
// Supported providers:
//   - "local": Local GGUF models via llama.cpp (GPU-accelerated)
//   - "ollama": External Ollama server
//   - "openai": OpenAI cloud API
//   - "orca": OrcaRouter OpenAI-compatible API
//
// This is a convenience function for dynamic provider selection.
//
// Example:
//
//	// Dynamic provider selection
//	provider := os.Getenv("EMBEDDING_PROVIDER") // "local", "ollama", "openai", or "orca"
//
//	var config *embed.Config
//	switch provider {
//	case "local":
//		config = &embed.Config{
//			Provider:   "local",
//			Model:      "bge-m3",
//			Dimensions: 1024,
//		}
//	case "openai":
//		apiKey := os.Getenv("OPENAI_API_KEY")
//		config = embed.DefaultOpenAIConfig(apiKey)
//	default:
//		config = embed.DefaultOllamaConfig()
//	}
//
//	embedder, err := embed.NewEmbedder(context.Background(), config)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Use embedder regardless of provider
//	vec, err := embedder.Embed(ctx, "test")
//
// Returns an Embedder interface, or an error if the provider is unknown or
// configuration is invalid (e.g., OpenAI without API key, local without model).
// On error the returned Embedder is nil; a failed constructor's nil concrete
// pointer must not become a non-nil interface holding a nil pointer.
// Context cancellation prevents starting a native model load after shutdown.
func NewEmbedder(ctx context.Context, config *Config) (Embedder, error) {
	config = ResolveProviderConfig(config)
	if config == nil {
		return nil, fmt.Errorf("embedding config is required")
	}
	switch config.Provider {
	case "local":
		local, err := NewLocalGGUF(ctx, config)
		if err != nil {
			return nil, err
		}
		return local, nil
	case "ollama":
		return NewOllama(config), nil
	case "openai":
		if config.APIKey == "" {
			return nil, fmt.Errorf("OpenAI requires an API key")
		}
		return NewOpenAI(config), nil
	case "orca":
		if config.APIKey == "" {
			return nil, fmt.Errorf("OrcaRouter requires an API key")
		}
		return NewOpenAI(config), nil
	case "voyage":
		voyage, err := NewVoyage(config)
		if err != nil {
			return nil, err
		}
		return voyage, nil
	default:
		return nil, fmt.Errorf("unknown provider: %s (supported: local, ollama, openai, orca, voyage)", config.Provider)
	}
}
