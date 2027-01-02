// Package voyage provides a small HTTP client for Voyage AI embedding and rerank APIs.
package voyage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/providerbatch"
	"github.com/orneryd/nornicdb/internal/rerankwire"
	"github.com/orneryd/nornicdb/pkg/observability"
)

const (
	DefaultBaseURL           = "https://api.voyageai.com"
	DefaultEmbeddingModel    = "voyage-4-large"
	DefaultContextModel      = "voyage-context-4"
	DefaultRerankModel       = "rerank-2.5"
	DefaultOutputDimension   = 1024
	defaultTimeout           = 30 * time.Second
	defaultMaxRetries        = 2
	defaultRetryBackoff      = 100 * time.Millisecond
	pathEmbeddings           = "/v1/embeddings"
	pathContextualEmbeddings = "/v1/contextualizedembeddings"
	pathMultimodalEmbeddings = "/v1/multimodalembeddings"
	pathRerank               = "/v1/rerank"
	inputTypeQuery           = "query"
	inputTypeDocument        = "document"
	defaultOutputDType       = "float"
	defaultRerankReturnDocs  = false
	maxErrorBodyBytes        = 4096
)

// Config configures a Voyage API client.
type Config struct {
	APIKey       string
	BaseURL      string
	HTTPClient   *http.Client
	Timeout      time.Duration
	MaxRetries   int
	RetryBackoff time.Duration
}

// Client calls Voyage AI HTTP APIs.
type Client struct {
	apiKey       string
	baseURL      string
	httpClient   *http.Client
	maxRetries   int
	retryBackoff time.Duration
}

// NewClient returns a Voyage API client.
func NewClient(cfg Config) (*Client, error) {
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, fmt.Errorf("voyage API key is required")
	}
	baseURL := strings.TrimSpace(cfg.BaseURL)
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: timeout}
	}
	maxRetries := cfg.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	} else if maxRetries == 0 {
		maxRetries = defaultMaxRetries
	}
	retryBackoff := cfg.RetryBackoff
	if retryBackoff < 0 {
		retryBackoff = 0
	} else if retryBackoff == 0 {
		retryBackoff = defaultRetryBackoff
	}
	return &Client{
		apiKey:       apiKey,
		baseURL:      baseURL,
		httpClient:   httpClient,
		maxRetries:   maxRetries,
		retryBackoff: retryBackoff,
	}, nil
}

// Usage reports provider token accounting returned by Voyage.
type Usage struct {
	TotalTokens int `json:"total_tokens"`
}

// EmbeddingData is one embedding item in a Voyage response.
type EmbeddingData struct {
	Embedding []float32 `json:"embedding"`
	Index     int       `json:"index"`
	Text      string    `json:"text,omitempty"`
}

// EmbeddingOptions controls text embeddings.
type EmbeddingOptions struct {
	Model           string
	InputType       string
	Truncation      bool
	OutputDimension int
	OutputDType     string
}

// EmbeddingResponse is the normalized Voyage embeddings response.
type EmbeddingResponse struct {
	Data  []EmbeddingData
	Model string
	Usage Usage
}

type embeddingRequest struct {
	Input           []string `json:"input"`
	Model           string   `json:"model"`
	InputType       string   `json:"input_type,omitempty"`
	Truncation      bool     `json:"truncation"`
	OutputDimension int      `json:"output_dimension,omitempty"`
	OutputDType     string   `json:"output_dtype,omitempty"`
}

type embeddingResponseWire struct {
	Object string          `json:"object"`
	Data   []EmbeddingData `json:"data"`
	Model  string          `json:"model"`
	Usage  Usage           `json:"usage"`
}

// EmbedText embeds text inputs with Voyage's text embedding endpoint.
func (c *Client) EmbedText(ctx context.Context, inputs []string, opts EmbeddingOptions) (*EmbeddingResponse, error) {
	if len(inputs) == 0 {
		return &EmbeddingResponse{}, nil
	}
	model := strings.TrimSpace(opts.Model)
	if model == "" {
		model = DefaultEmbeddingModel
	}
	outputDType := strings.TrimSpace(opts.OutputDType)
	if outputDType == "" {
		outputDType = defaultOutputDType
	}
	req := embeddingRequest{
		Input:           inputs,
		Model:           model,
		InputType:       normalizeInputType(opts.InputType),
		Truncation:      opts.Truncation,
		OutputDimension: opts.OutputDimension,
		OutputDType:     outputDType,
	}
	var wire embeddingResponseWire
	if err := c.postJSON(ctx, pathEmbeddings, req, &wire); err != nil {
		return nil, err
	}
	return &EmbeddingResponse{Data: wire.Data, Model: wire.Model, Usage: wire.Usage}, nil
}

// ContextualizedOptions controls contextualized chunk embeddings.
type ContextualizedOptions struct {
	Model              string
	InputType          string
	OutputDimension    int
	OutputDType        string
	EnableAutoChunking bool
	ChunkSize          int
	ChunkOverlap       int
	// ChunkOverlapSet sends ChunkOverlap even when it is explicitly zero.
	// Positive values remain implicitly set for source compatibility.
	ChunkOverlapSet bool
}

// ContextualizedResult is one query/document result from the contextualized endpoint.
type ContextualizedResult struct {
	Data  []EmbeddingData `json:"data"`
	Index int             `json:"index"`
}

// ContextualizedResponse is the normalized Voyage contextualized response.
type ContextualizedResponse struct {
	Data           []ContextualizedResult
	Model          string
	Usage          Usage
	ChunkerVersion string
}

type contextualizedRequest struct {
	Inputs             any    `json:"inputs"`
	Model              string `json:"model"`
	InputType          string `json:"input_type,omitempty"`
	OutputDimension    int    `json:"output_dimension,omitempty"`
	OutputDType        string `json:"output_dtype,omitempty"`
	EnableAutoChunking bool   `json:"enable_auto_chunking,omitempty"`
	ChunkSize          int    `json:"chunk_size,omitempty"`
	ChunkOverlap       *int   `json:"chunk_overlap,omitempty"`
}

type contextualizedResponseWire struct {
	Data           []ContextualizedResult `json:"data"`
	Model          string                 `json:"model"`
	Usage          Usage                  `json:"usage"`
	ChunkerVersion string                 `json:"chunker_version"`
}

// EmbedContextualized embeds document chunks or full documents with Voyage context-aware embeddings.
func (c *Client) EmbedContextualized(ctx context.Context, inputs any, opts ContextualizedOptions) (*ContextualizedResponse, error) {
	model := strings.TrimSpace(opts.Model)
	if model == "" {
		model = DefaultContextModel
	}
	outputDType := strings.TrimSpace(opts.OutputDType)
	if outputDType == "" {
		outputDType = defaultOutputDType
	}
	var chunkOverlap *int
	if opts.ChunkOverlapSet || opts.ChunkOverlap != 0 {
		value := opts.ChunkOverlap
		chunkOverlap = &value
	}
	req := contextualizedRequest{
		Inputs:             inputs,
		Model:              model,
		InputType:          normalizeInputType(opts.InputType),
		OutputDimension:    opts.OutputDimension,
		OutputDType:        outputDType,
		EnableAutoChunking: opts.EnableAutoChunking,
		ChunkSize:          opts.ChunkSize,
		ChunkOverlap:       chunkOverlap,
	}
	var wire contextualizedResponseWire
	if err := c.postJSON(ctx, pathContextualEmbeddings, req, &wire); err != nil {
		return nil, err
	}
	return &ContextualizedResponse{
		Data:           wire.Data,
		Model:          wire.Model,
		Usage:          wire.Usage,
		ChunkerVersion: wire.ChunkerVersion,
	}, nil
}

// MultimodalOptions controls multimodal embeddings.
type MultimodalOptions struct {
	Model           string
	InputType       string
	Truncation      bool
	OutputDimension int
	// OutputDType is retained for source compatibility. Voyage multimodal
	// responses are floating-point vectors unless output_encoding is requested.
	OutputDType string
}

// EmbedMultimodal embeds text/image multimodal inputs. Inputs are intentionally
// represented as JSON-compatible values so callers can supply the Voyage wire shape.
func (c *Client) EmbedMultimodal(ctx context.Context, inputs []any, opts MultimodalOptions) (*EmbeddingResponse, error) {
	typed, limited, err := validateMultimodalInputs(inputs)
	if err != nil {
		return nil, err
	}
	model := strings.TrimSpace(opts.Model)
	if model == "" {
		model = DefaultMultimodalModel
	}
	request := multimodalRequest{
		inputs: typed, inputType: normalizeInputType(opts.InputType), model: model,
		outputDimension: opts.OutputDimension, truncation: opts.Truncation,
	}
	if limited {
		request.maximumSize = MultimodalMaxBytes
	}
	body, err := request.body()
	if err != nil {
		return nil, err
	}
	var wire embeddingResponseWire
	if err := c.postBody(ctx, pathMultimodalEmbeddings, body, &wire, func(text string) string { return withoutImageData(ctx, text, typed) }); err != nil {
		return nil, err
	}
	return &EmbeddingResponse{Data: wire.Data, Model: wire.Model, Usage: wire.Usage}, nil
}

// RerankOptions controls Voyage reranking.
type RerankOptions struct {
	Model           string
	TopK            int
	ReturnDocuments bool
	Truncation      bool
}

// RerankResult is one normalized rerank result.
type RerankResult struct {
	Index          int
	RelevanceScore float64
	Document       string
}

// RerankResponse is the normalized Voyage rerank response.
type RerankResponse struct {
	Data  []RerankResult
	Model string
	Usage Usage
}

type rerankRequest struct {
	Query           string   `json:"query"`
	Documents       []string `json:"documents"`
	Model           string   `json:"model"`
	TopK            int      `json:"top_k,omitempty"`
	ReturnDocuments bool     `json:"return_documents"`
	Truncation      bool     `json:"truncation"`
}

type rerankResponseWire struct {
	Data    []rerankwire.IndexedResult `json:"data"`
	Results []rerankwire.IndexedResult `json:"results"`
	Model   string                     `json:"model"`
	Usage   Usage                      `json:"usage"`
}

// Rerank calls Voyage's reranker endpoint.
func (c *Client) Rerank(ctx context.Context, query string, documents []string, opts RerankOptions) (*RerankResponse, error) {
	return c.rerank(ctx, query, documents, opts, nil)
}

func (c *Client) rerank(ctx context.Context, query string, documents []string, opts RerankOptions, usage *rerankWindowUsage) (*RerankResponse, error) {
	if len(documents) == 0 {
		return &RerankResponse{}, nil
	}
	model := strings.TrimSpace(opts.Model)
	if model == "" {
		model = DefaultRerankModel
	}
	req := rerankRequest{
		Query:           query,
		Documents:       documents,
		Model:           model,
		TopK:            opts.TopK,
		ReturnDocuments: opts.ReturnDocuments,
		Truncation:      opts.Truncation,
	}
	if !opts.ReturnDocuments {
		req.ReturnDocuments = defaultRerankReturnDocs
	}
	var wire rerankResponseWire
	if err := c.postJSON(ctx, pathRerank, req, &wire); err != nil {
		return nil, err
	}
	// The provider completed this request, so its own total is billable whether
	// or not the answer is usable. Record it before the wire owner validates the
	// payload; a request that produced no response reports nothing.
	providerbatch.RecordUsage(ctx, "rerank", "voyage", model, len(documents), wire.Usage.TotalTokens)
	if usage != nil {
		usage.requests++
		usage.totalTokens += wire.Usage.TotalTokens
	}

	accepted, err := rerankwire.AcceptVoyage(wire.Data, wire.Results, len(documents))
	if err != nil {
		return nil, err
	}
	out := make([]RerankResult, 0, len(accepted))
	for _, item := range accepted {
		out = append(out, RerankResult{
			Index:          item.Index,
			RelevanceScore: item.Score,
			Document:       item.Document,
		})
	}
	return &RerankResponse{Data: out, Model: wire.Model, Usage: wire.Usage}, nil
}

func (c *Client) postJSON(ctx context.Context, path string, request any, response any) error {
	body, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("marshal voyage request: %w", err)
	}
	return c.postBody(ctx, path, body, response, nil)
}

// postBody sends a request, again while that can help. clean, if given, is applied to the
// text of a refusal.
func (c *Client) postBody(ctx context.Context, path string, body []byte, response any, clean func(string) string) error {
	var lastErr error
	attempts := c.maxRetries + 1
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 && c.retryBackoff > 0 {
			timer := time.NewTimer(c.retryBackoff * time.Duration(attempt))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		err := c.postOnce(ctx, path, body, response, clean)
		if err == nil {
			return nil
		}
		lastErr = err
		if !isRetryable(err) {
			break
		}
		var refused apiError
		if providerbatch.Asks(ctx) && errors.As(err, &refused) && refused.RetryAfter > c.retryBackoff*time.Duration(attempt+1) {
			break // the queue keeps the wait that the answer asks for
		}
	}
	return lastErr
}

type apiError struct {
	StatusCode int
	Body       string
	RetryAfter time.Duration
}

func (e apiError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("voyage API returned status %d", e.StatusCode)
	}
	return fmt.Sprintf("voyage API returned status %d: %s", e.StatusCode, e.Body)
}

// Retryable reports whether the API response could succeed on a later attempt.
// Request-validation 4xx responses are permanent; rate limits and server
// failures may recover and are safe to retry.
func (e apiError) Retryable() bool {
	return e.StatusCode == http.StatusTooManyRequests || e.StatusCode >= 500
}

// HTTPStatus is for embed.FaultOf.
func (e apiError) HTTPStatus() int { return e.StatusCode }

// RetryDelay returns the server-requested cooldown, when Voyage supplied a
// Retry-After header. Queue-level retry coordination uses this after the
// client's bounded in-request retries are exhausted, or at once if this is longer than their pause.
func (e apiError) RetryDelay() time.Duration { return e.RetryAfter }

func (c *Client) postOnce(ctx context.Context, path string, body []byte, response any, clean func(string) string) (err error) {
	defer func() {
		err = observability.RedactClientError(err, c.baseURL, c.apiKey)
	}()
	credentials := observability.ClientCredentials(c.baseURL, c.apiKey)
	endpoint, err := observability.ComposeRequestURL(c.baseURL, path, observability.AppendRequestRoute)
	if err != nil {
		return fmt.Errorf("compose voyage request URL: %w", observability.RedactError(err, credentials...))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create voyage request: %w", observability.RedactError(err, credentials...))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	resp, err := providerbatch.Do(ctx, c.httpClient, req)
	if errors.Is(err, providerbatch.ErrNotSent) {
		return err
	}
	if err != nil {
		return fmt.Errorf("send voyage request: %w", observability.RedactError(err, credentials...))
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// One extra byte distinguishes a complete bounded body from a clipped
		// JSON credential. Never render an incomplete body as unstructured text.
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes+1))
		display := observability.RedactedPlaceholder() + " (error body incomplete or exceeds 4096 bytes)"
		if readErr == nil && len(raw) <= maxErrorBodyBytes {
			display = observability.RedactText(strings.TrimSpace(string(raw)), observability.ClientCredentials(c.baseURL, c.apiKey)...)
			if len(display) > maxErrorBodyBytes {
				display = display[:maxErrorBodyBytes]
			}
			if clean != nil {
				display = clean(display)
			}
		}
		return apiError{
			StatusCode: resp.StatusCode,
			Body:       display,
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	if err := providerbatch.ReadAnswer(resp.Body, response, rerankwire.Decode); err != nil {
		return fmt.Errorf("decode voyage response: %w", observability.RedactError(err, observability.ClientCredentials(c.baseURL, c.apiKey)...))
	}
	return nil
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	when, err := http.ParseTime(value)
	if err != nil || !when.After(now) {
		return 0
	}
	return when.Sub(now)
}

func isRetryable(err error) bool {
	var apiErr apiError
	if errors.As(err, &apiErr) {
		return apiErr.Retryable()
	}
	return strings.Contains(err.Error(), "send voyage request")
}

func normalizeInputType(inputType string) string {
	switch strings.ToLower(strings.TrimSpace(inputType)) {
	case inputTypeQuery:
		return inputTypeQuery
	case inputTypeDocument:
		return inputTypeDocument
	default:
		return ""
	}
}
