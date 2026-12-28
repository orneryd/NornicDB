package embed

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/pkg/embeddingsource"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/internal/providerbatch"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/textchunk"
	voyageapi "github.com/orneryd/nornicdb/pkg/voyage"
)

const (
	VoyageModeText           = "text"
	VoyageModeContextualized = "contextualized"
	VoyageModeMultimodal     = "multimodal"

	// VoyageContextualizedDefaultChunkTokens is NornicDB's default provider
	// chunk size when Voyage contextualized auto-chunking is enabled.
	VoyageContextualizedDefaultChunkTokens = 512

	// VoyageContextualizedMaxChunkTokens is Voyage's maximum auto-chunk size
	// for voyage-context-4 contextualized chunk embeddings.
	VoyageContextualizedMaxChunkTokens = 32000

	// VoyageContextualizedSafeRequestBytes is a conservative upper bound for
	// client-side contextualized requests. UTF-8 byte length is an upper bound
	// for the number of text tokens, leaving 20% of Voyage's 120K-token request
	// budget for provider-added input text.
	VoyageContextualizedSafeRequestBytes = 96000

	// VoyageContextualizedMaxInputs is a conservative cap on client-side chunks
	// in one contextualized request. A client-side request contains one group.
	VoyageContextualizedMaxInputs = 1000

	// voyageContextualizedPlainRequestTokens is Voyage's limit for all inputs
	// of one contextualized request without auto-chunking.
	voyageContextualizedPlainRequestTokens = 32000
)

// DefaultVoyageConfig returns a default Voyage embedding configuration.
func DefaultVoyageConfig(apiKey string) *Config {
	return &Config{
		Provider:   "voyage",
		APIURL:     voyageapi.DefaultBaseURL,
		APIPath:    "/v1/embeddings",
		APIKey:     apiKey,
		Model:      voyageapi.DefaultEmbeddingModel,
		Dimensions: voyageapi.DefaultOutputDimension,
		Timeout:    30 * time.Second,
		Mode:       VoyageModeText,
	}
}

func resolveVoyageConfig(config *Config) *Config {
	defaults := DefaultVoyageConfig("")
	if config == nil {
		return defaults
	}
	cfg := *config
	cfg.Provider = "voyage"
	if strings.TrimSpace(cfg.APIURL) == "" {
		cfg.APIURL = defaults.APIURL
	}
	if strings.TrimSpace(cfg.APIPath) == "" {
		cfg.APIPath = defaults.APIPath
	}
	if strings.TrimSpace(cfg.Model) == "" {
		switch normalizeVoyageMode(cfg.Mode) {
		case VoyageModeContextualized:
			cfg.Model = voyageapi.DefaultContextModel
		case VoyageModeMultimodal:
			cfg.Model = voyageapi.DefaultMultimodalModel
		default:
			cfg.Model = defaults.Model
		}
	}
	if cfg.Dimensions <= 0 {
		cfg.Dimensions = defaults.Dimensions
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaults.Timeout
	}
	return &cfg
}

// VoyageEmbedder implements Embedder for Voyage AI embeddings.
type VoyageEmbedder struct {
	config       *Config
	client       *voyageapi.Client
	mode         string
	textModel    string
	contextModel string
}

// NewVoyage creates a Voyage embedder.
func NewVoyage(config *Config) (*VoyageEmbedder, error) {
	if config == nil {
		config = DefaultVoyageConfig("")
	}
	cfg := *config
	cfg.Provider = strings.TrimSpace(strings.ToLower(cfg.Provider))
	if cfg.Provider == "" {
		cfg.Provider = "voyage"
	}
	if cfg.APIKey == "" {
		return nil, fmt.Errorf("Voyage requires an API key")
	}
	if strings.TrimSpace(cfg.APIURL) == "" {
		cfg.APIURL = voyageapi.DefaultBaseURL
	}
	mode := normalizeVoyageMode(cfg.Mode)
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		switch mode {
		case VoyageModeContextualized:
			model = voyageapi.DefaultContextModel
		case VoyageModeMultimodal:
			model = voyageapi.DefaultMultimodalModel
		default:
			model = voyageapi.DefaultEmbeddingModel
		}
		cfg.Model = model
	}
	textModel := model
	contextModel := voyageapi.DefaultContextModel
	if mode == VoyageModeContextualized {
		if strings.HasPrefix(model, "voyage-context") {
			contextModel = model
		}
	} else {
		contextModel = voyageapi.DefaultContextModel
	}
	if cfg.Dimensions <= 0 {
		cfg.Dimensions = voyageapi.DefaultOutputDimension
	}
	client, err := voyageapi.NewClient(voyageapi.Config{
		APIKey:  cfg.APIKey,
		BaseURL: cfg.APIURL,
		Timeout: cfg.Timeout,
	})
	if err != nil {
		return nil, err
	}
	return &VoyageEmbedder{
		config:       &cfg,
		client:       client,
		mode:         mode,
		textModel:    textModel,
		contextModel: contextModel,
	}, nil
}

// Embed generates a query embedding for a single text string.
func (e *VoyageEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	return e.EmbedWithInputType(ctx, text, InputTypeQuery)
}

// EmbedBatch generates document embeddings for multiple texts.
func (e *VoyageEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	return e.EmbedBatchWithInputType(ctx, texts, InputTypeDocument)
}

func (e *VoyageEmbedder) EmbedWithInputType(ctx context.Context, text, inputType string) ([]float32, error) {
	vecs, err := e.EmbedBatchWithInputType(ctx, []string{text}, inputType)
	if err != nil || len(vecs) == 0 {
		return nil, err
	}
	return vecs[0], nil
}

func (e *VoyageEmbedder) EmbedBatchWithInputType(ctx context.Context, texts []string, inputType string) ([][]float32, error) {
	vectors, _, err := e.embedBatchWithUsage(ctx, texts, inputType)
	return vectors, err
}

func (e *VoyageEmbedder) embedBatchWithUsage(ctx context.Context, texts []string, inputType string) ([][]float32, []providerBatchUsage, error) {
	if len(texts) == 0 {
		return nil, nil, nil
	}
	if e.mode == VoyageModeMultimodal {
		inputs := make([]any, len(texts))
		for index, text := range texts {
			inputs[index] = voyageapi.MultimodalInput{Content: []voyageapi.MultimodalPart{{Type: "text", Text: text}}}
		}
		return e.embedMultimodalBatch(ctx, inputs, inputType)
	}
	if e.mode == VoyageModeContextualized {
		return e.embedContextualizedTexts(ctx, texts, inputType)
	}
	budget := 120000
	switch e.textModel {
	case "voyage-4-lite", "voyage-3.5-lite":
		budget = 1000000
	case "voyage-4", "voyage-3.5", "voyage-2":
		budget = 320000
	}
	var results [][]float32
	var usage []providerBatchUsage
	err := providerbatch.ForBatches(ctx, "embedding inputs", len(texts), 1000, budget, func(i int) int {
		// The retrieval instruction is prepended by Voyage. Reserve 64 bytes
		// per input as well as the input's conservative token upper bound.
		return min(len(texts[i])+64, 32000)
	}, func(start, end int) error {
		resp, err := e.client.EmbedText(ctx, texts[start:end], voyageapi.EmbeddingOptions{
			Model: e.textModel, InputType: inputType, Truncation: true,
			OutputDimension: e.config.Dimensions, OutputDType: "float",
		})
		if err != nil {
			return err
		}
		recordEmbeddingUsage(ctx, "voyage", e.textModel, end-start, resp.Usage.TotalTokens)
		usage = append(usage, providerBatchUsage{start, end, resp.Usage.TotalTokens})
		vectors := orderedVoyageEmbeddings(resp, end-start)
		if err := CheckEmbeddings(vectors, end-start, e.Dimensions()); err != nil {
			return err
		}
		results = mergeProviderBatch(results, vectors, start, len(texts))
		return nil
	})
	if err != nil {
		return answered(results, err), usage, err
	}
	return results, usage, nil
}

// embedContextualizedTexts embeds texts that must stay whole, such as a search
// question, with the model and endpoint that embed the documents. Voyage
// documents no shared vector space between its context models and its text
// models, so a text model's vectors can't be compared with the documents'.
// Each text is an input of its own. Auto-chunking is for documents only.
func (e *VoyageEmbedder) embedContextualizedTexts(ctx context.Context, texts []string, inputType string) ([][]float32, []providerBatchUsage, error) {
	var results [][]float32
	var usage []providerBatchUsage
	err := providerbatch.ForBatches(ctx, "embedding inputs", len(texts), VoyageContextualizedMaxInputs, voyageContextualizedPlainRequestTokens, func(i int) int {
		// The retrieval instruction is prepended by Voyage, as for text models.
		return min(len(texts[i])+64, voyageContextualizedPlainRequestTokens)
	}, func(start, end int) error {
		inputs := make([][]string, end-start)
		for i := range inputs {
			inputs[i] = texts[start+i : start+i+1]
		}
		resp, err := e.client.EmbedContextualized(ctx, inputs, voyageapi.ContextualizedOptions{
			Model: e.contextModel, InputType: inputType, OutputDimension: e.config.Dimensions, OutputDType: "float",
		})
		if err != nil {
			return err
		}
		recordEmbeddingUsage(ctx, "voyage", e.contextModel, end-start, resp.Usage.TotalTokens)
		usage = append(usage, providerBatchUsage{start, end, resp.Usage.TotalTokens})
		// Each text is one group with one chunk, number 0. Any other answer
		// leaves a text without a vector, and CheckEmbeddings reports that.
		if len(resp.Data) != end-start {
			return &UnusableEmbeddingError{Input: -1, Dimensions: len(resp.Data), Want: end - start}
		}
		vectors := make([][]float32, end-start)
		for _, input := range resp.Data {
			if input.Index >= 0 && input.Index < len(vectors) && len(input.Data) == 1 && input.Data[0].Index == 0 {
				vectors[input.Index] = input.Data[0].Embedding
			}
		}
		if err := CheckEmbeddings(vectors, end-start, e.Dimensions()); err != nil {
			return err
		}
		results = mergeProviderBatch(results, vectors, start, len(texts))
		return nil
	})
	if err != nil {
		return answered(results, err), usage, err
	}
	return results, usage, nil
}

// multimodalInput is a voyageapi.MultimodalInput, checked or not.
type multimodalInput interface {
	Parts() []voyageapi.MultimodalPart
}

// embedMultimodalBatch sends inputs in as few requests as the provider takes.
func (e *VoyageEmbedder) embedMultimodalBatch(ctx context.Context, inputs []any, inputType string) ([][]float32, []providerBatchUsage, error) {
	var results [][]float32
	var usage []providerBatchUsage
	err := providerbatch.ForBatches(ctx, "embedding inputs", len(inputs), voyageapi.MultimodalMaxInputs, 320000, func(i int) int {
		bytes := 64
		for _, part := range inputs[i].(multimodalInput).Parts() {
			// Remote image dimensions aren't known. A valid input containing
			// an image can consume the full 32K context window.
			if part.Type != "text" {
				return 32000
			}
			bytes += len(part.Text)
		}
		return min(bytes, 32000)
	}, func(start, end int) error {
		resp, err := e.client.EmbedMultimodal(ctx, inputs[start:end], voyageapi.MultimodalOptions{
			Model: e.config.Model, InputType: inputType, Truncation: false, OutputDimension: e.config.Dimensions,
		})
		if err != nil {
			return err
		}
		recordEmbeddingUsage(ctx, "voyage", e.Model(), end-start, resp.Usage.TotalTokens)
		usage = append(usage, providerBatchUsage{start, end, resp.Usage.TotalTokens})
		vectors := orderedVoyageEmbeddings(resp, end-start)
		if err := CheckEmbeddings(vectors, end-start, e.Dimensions()); err != nil {
			return err
		}
		results = mergeProviderBatch(results, vectors, start, len(inputs))
		return nil
	})
	if err != nil {
		return answered(results, err), usage, err
	}
	return results, usage, nil
}

func orderedVoyageEmbeddings(resp *voyageapi.EmbeddingResponse, count int) [][]float32 {
	results := make([][]float32, count)
	if resp == nil {
		return results
	}
	for _, item := range resp.Data {
		if item.Index >= 0 && item.Index < len(results) {
			results[item.Index] = item.Embedding
		}
	}
	return results
}

// UsesDocumentProperties reports whether this configured provider consumes a
// structured node property instead of flattened text.
func (e *VoyageEmbedder) UsesDocumentProperties() bool {
	return e.mode == VoyageModeMultimodal
}

// TakesContent reports whether the configured model takes content parts.
func (e *VoyageEmbedder) TakesContent() bool {
	return e.mode == VoyageModeMultimodal
}

// EmbedContent makes one vector of content parts that no node holds. The parts are
// read, checked and sent as those of a managed document.
func (e *VoyageEmbedder) EmbedContent(ctx context.Context, content any, inputType string) ([]float32, error) {
	if !e.TakesContent() {
		return nil, contentUnsupported(e)
	}
	input, err := voyageapi.CheckMultimodalRequest(content)
	if err != nil {
		return nil, err
	}
	vectors, _, err := e.embedMultimodalBatch(ctx, []any{input}, inputType)
	if err != nil {
		return nil, err
	}
	return vectors[0], nil
}

// EmbedDocumentPropertyChunks embeds a managed document. The Voyage package
// owns the property name, structured schema, and input validation.
func (e *VoyageEmbedder) EmbedDocumentPropertyChunks(ctx context.Context, fallbackText string, properties map[string]any, maxTokens, overlap int) (*DocumentChunkResult, error) {
	if e.mode != VoyageModeMultimodal {
		return e.EmbedDocumentChunks(ctx, fallbackText, maxTokens, overlap)
	}
	results, err := e.EmbedDocumentPropertyBatchChunks(ctx, []string{fallbackText}, []map[string]any{properties}, 0, 0)
	if err != nil {
		return nil, err
	}
	return results[0], nil
}

// EmbedDocumentPropertyBatchChunks sends structured multimodal documents in
// bounded requests while preserving one result per input node.
func (e *VoyageEmbedder) EmbedDocumentPropertyBatchChunks(ctx context.Context, fallbackTexts []string, properties []map[string]any, maxTokens, overlap int) ([]*DocumentChunkResult, error) {
	if len(fallbackTexts) != len(properties) {
		return nil, fmt.Errorf("multimodal document count mismatch: %d texts, %d property maps", len(fallbackTexts), len(properties))
	}
	if e.mode != VoyageModeMultimodal {
		return e.EmbedDocumentBatchChunks(ctx, fallbackTexts, maxTokens, overlap)
	}
	inputs := make([]any, len(fallbackTexts))
	textChunks := make([][]string, len(fallbackTexts))
	for index, fallbackText := range fallbackTexts {
		var content any = []voyageapi.MultimodalPart{{Type: "text", Text: fallbackText}}
		if raw, ok := properties[index][voyageapi.MultimodalContentProperty]; ok {
			content = raw
		}
		input, err := voyageapi.CheckMultimodalInput(content)
		if err != nil {
			return nil, fmt.Errorf("multimodal document %d: %w", index, err)
		}
		inputs[index] = input
		for _, part := range input.Content {
			if part.Type == "text" {
				textChunks[index] = append(textChunks[index], part.Text)
			}
		}
		// The provider returns one vector for the whole multimodal document.
		// Its text parts therefore describe one chunk, not independent vectors.
		if len(textChunks[index]) > 1 {
			textChunks[index] = []string{strings.Join(textChunks[index], "\n")}
		}
	}
	if len(inputs) == 0 {
		return []*DocumentChunkResult{}, nil
	}
	embeddings, usage, err := e.embedMultimodalBatch(ctx, inputs, InputTypeDocument)
	if err != nil && len(answered(embeddings, err)) == 0 {
		return nil, err
	}
	results := make([]*DocumentChunkResult, len(inputs))
	for index := range inputs {
		if embeddings[index] == nil {
			continue // its request did not leave
		}
		_, structured := properties[index][voyageapi.MultimodalContentProperty]
		results[index] = &DocumentChunkResult{Chunks: textChunks[index], Embeddings: [][]float32{embeddings[index]}, Model: e.Model(), Source: &embeddingsource.Source{Text: !structured, Properties: []string{voyageapi.MultimodalContentProperty}}}
	}
	if err == nil {
		attributeDocumentUsage(results, usage)
	}
	return results, err
}

func (e *VoyageEmbedder) EmbedDocumentChunks(ctx context.Context, text string, maxTokens, overlap int) (*DocumentChunkResult, error) {
	if e.mode != VoyageModeContextualized {
		results, err := e.EmbedDocumentBatchChunks(ctx, []string{text}, maxTokens, overlap)
		if err != nil {
			return nil, err
		}
		return results[0], nil
	}
	model := e.contextModel
	chunkSize := voyageContextualizedChunkSize(maxTokens)
	if len(text) > VoyageContextualizedSafeRequestBytes {
		return e.embedLongContextualizedDocument(ctx, text, model, chunkSize, overlap)
	}
	chunkOverlap, chunkOverlapSet := voyageChunkOverlap(overlap)
	resp, err := e.client.EmbedContextualized(ctx, []string{text}, voyageapi.ContextualizedOptions{
		Model:              model,
		InputType:          InputTypeDocument,
		OutputDimension:    e.config.Dimensions,
		OutputDType:        "float",
		EnableAutoChunking: true,
		ChunkSize:          chunkSize,
		ChunkOverlap:       chunkOverlap,
		ChunkOverlapSet:    chunkOverlapSet,
	})
	if err != nil {
		return nil, err
	}
	recordEmbeddingUsage(ctx, "voyage", model, 1, resp.Usage.TotalTokens)
	return contextualizedDocumentResult(resp, model), nil
}

// EmbedDocumentBatchChunks batches documents that fit Voyage's request budget
// and falls back to the bounded long-document path for oversized inputs.
func (e *VoyageEmbedder) EmbedDocumentBatchChunks(ctx context.Context, texts []string, maxTokens, overlap int) ([]*DocumentChunkResult, error) {
	results := make([]*DocumentChunkResult, len(texts))
	if len(texts) == 0 {
		return results, nil
	}
	if e.mode != VoyageModeContextualized {
		return embedLocallyChunkedDocuments(ctx, texts, maxTokens, overlap, e.ChunkText, func(ctx context.Context, chunks []string) ([][]float32, []providerBatchUsage, error) {
			return e.embedBatchWithUsage(ctx, chunks, InputTypeDocument)
		}, e.Model())
	}

	shortTexts := make([]string, 0, min(len(texts), VoyageContextualizedMaxInputs))
	shortIndexes := make([]int, 0, cap(shortTexts))
	requestBytes := 0
	flush := func() error {
		if len(shortTexts) == 0 {
			return nil
		}
		batch, err := e.embedContextualizedDocumentBatch(ctx, shortTexts, maxTokens, overlap)
		if err != nil {
			return err
		}
		for i, result := range batch {
			results[shortIndexes[i]] = result
		}
		shortTexts = shortTexts[:0]
		shortIndexes = shortIndexes[:0]
		requestBytes = 0
		return nil
	}
	for i, text := range texts {
		if len(text) > VoyageContextualizedSafeRequestBytes {
			if err := flush(); err != nil {
				return answered(results, err), err
			}
			result, err := e.embedLongContextualizedDocument(ctx, text, e.contextModel, voyageContextualizedChunkSize(maxTokens), overlap)
			if err != nil {
				return answered(results, err), err
			}
			results[i] = result
			continue
		}
		if len(shortTexts) >= VoyageContextualizedMaxInputs || requestBytes+len(text) > VoyageContextualizedSafeRequestBytes {
			if err := flush(); err != nil {
				return answered(results, err), err
			}
		}
		requestBytes += len(text)
		shortTexts = append(shortTexts, text)
		shortIndexes = append(shortIndexes, i)
	}
	if err := flush(); err != nil {
		return answered(results, err), err
	}
	return results, nil
}

func (e *VoyageEmbedder) embedContextualizedDocumentBatch(ctx context.Context, texts []string, maxTokens, overlap int) ([]*DocumentChunkResult, error) {
	chunkOverlap, chunkOverlapSet := voyageChunkOverlap(overlap)
	resp, err := e.client.EmbedContextualized(ctx, texts, voyageapi.ContextualizedOptions{
		Model:              e.contextModel,
		InputType:          InputTypeDocument,
		OutputDimension:    e.config.Dimensions,
		OutputDType:        "float",
		EnableAutoChunking: true,
		ChunkSize:          voyageContextualizedChunkSize(maxTokens),
		ChunkOverlap:       chunkOverlap,
		ChunkOverlapSet:    chunkOverlapSet,
	})
	if err != nil {
		return nil, err
	}
	recordEmbeddingUsage(ctx, "voyage", e.contextModel, len(texts), resp.Usage.TotalTokens)
	results := make([]*DocumentChunkResult, len(texts))
	for _, document := range resp.Data {
		if document.Index < 0 || document.Index >= len(results) {
			continue
		}
		result := &DocumentChunkResult{Model: e.contextModel, ChunkerVersion: resp.ChunkerVersion}
		for _, item := range document.Data {
			result.Chunks = append(result.Chunks, item.Text)
			result.Embeddings = append(result.Embeddings, item.Embedding)
		}
		results[document.Index] = result
	}
	if len(results) == 1 && results[0] != nil {
		results[0].TotalTokens = resp.Usage.TotalTokens
	}
	return results, nil
}

// embedLongContextualizedDocument splits only at the request boundary. Voyage
// still performs token-based, boundary-aware auto-chunking inside every
// segment, so chunk size has identical semantics for short and long documents.
func (e *VoyageEmbedder) embedLongContextualizedDocument(ctx context.Context, text, model string, chunkSize, overlap int) (*DocumentChunkResult, error) {
	result := &DocumentChunkResult{Model: model}
	chunkOverlap, chunkOverlapSet := voyageChunkOverlap(overlap)
	for _, segment := range splitVoyageContextualizedSegments(text, VoyageContextualizedSafeRequestBytes) {
		resp, err := e.client.EmbedContextualized(ctx, []string{segment}, voyageapi.ContextualizedOptions{
			Model:              model,
			InputType:          InputTypeDocument,
			OutputDimension:    e.config.Dimensions,
			OutputDType:        "float",
			EnableAutoChunking: true,
			ChunkSize:          chunkSize,
			ChunkOverlap:       chunkOverlap,
			ChunkOverlapSet:    chunkOverlapSet,
		})
		if err != nil {
			return nil, err
		}
		recordEmbeddingUsage(ctx, "voyage", model, 1, resp.Usage.TotalTokens)
		batch := contextualizedDocumentResult(resp, model)
		result.Chunks = append(result.Chunks, batch.Chunks...)
		result.Embeddings = append(result.Embeddings, batch.Embeddings...)
		result.TotalTokens += batch.TotalTokens
		if batch.ChunkerVersion != "" {
			result.ChunkerVersion = batch.ChunkerVersion
		}
	}
	return result, nil
}

func voyageChunkOverlap(overlap int) (int, bool) {
	if overlap < 0 {
		return 0, false
	}
	return overlap, true
}

func splitVoyageContextualizedSegments(text string, maxBytes int) []string {
	if text == "" {
		return []string{""}
	}
	if maxBytes <= 0 || len(text) <= maxBytes {
		return []string{text}
	}
	segments := make([]string, 0, len(text)/maxBytes+1)
	for start := 0; start < len(text); {
		hardEnd := start + maxBytes
		if hardEnd >= len(text) {
			segments = append(segments, text[start:])
			break
		}
		for hardEnd > start && !utf8.RuneStart(text[hardEnd]) {
			hardEnd--
		}
		end := hardEnd
		lastBoundary := 0
		for offset, r := range text[start:hardEnd] {
			if unicode.IsSpace(r) || strings.ContainsRune(".!?;:。！？", r) {
				lastBoundary = offset + utf8.RuneLen(r)
			}
		}
		if lastBoundary >= maxBytes/2 {
			end = start + lastBoundary
		}
		segments = append(segments, text[start:end])
		start = end
	}
	return segments
}

func contextualizedDocumentResult(resp *voyageapi.ContextualizedResponse, model string) *DocumentChunkResult {
	result := &DocumentChunkResult{Model: model}
	if resp == nil {
		return result
	}
	result.ChunkerVersion = resp.ChunkerVersion
	result.TotalTokens = resp.Usage.TotalTokens
	for _, document := range resp.Data {
		for _, item := range document.Data {
			result.Chunks = append(result.Chunks, item.Text)
			result.Embeddings = append(result.Embeddings, item.Embedding)
		}
	}
	return result
}

func (e *VoyageEmbedder) ChunkText(text string, maxTokens, overlap int) ([]string, error) {
	if e.mode == VoyageModeContextualized && maxTokens > voyageContextualizedPlainRequestTokens {
		// The contextualized endpoint refuses a longer text instead of cutting
		// it. An overlap chosen for larger chunks could fill the smaller ones
		// and make thousands of them, so it gets half a chunk at most.
		maxTokens = voyageContextualizedPlainRequestTokens
		overlap = min(overlap, maxTokens/2)
	}
	return textchunk.ChunkByTokenCount(text, maxTokens, overlap, func(value string) (int, error) {
		return len(value), nil
	})
}

func (e *VoyageEmbedder) Dimensions() int {
	return e.config.Dimensions
}

// Model returns the model that is asked. In contextualized mode that is the
// context model, also when a text model is configured.
func (e *VoyageEmbedder) Model() string {
	if e.mode == VoyageModeContextualized {
		return e.contextModel
	}
	return e.config.Model
}

func (e *VoyageEmbedder) Backend() string {
	return "cpu"
}

// EmbeddingSpace returns a stable identity for compatible vectors. It includes
// the endpoint because custom Voyage-compatible services are distinct spaces,
// and the configured model name because stored vectors carry it.
func (e *VoyageEmbedder) EmbeddingSpace() string {
	return fmt.Sprintf("voyage:%s:%s:%d:%s", e.mode, e.config.Model, e.Dimensions(), observability.RedactURL(strings.TrimRight(e.config.APIURL, "/")))
}

func voyageContextualizedChunkSize(maxTokens int) int {
	if maxTokens <= 0 {
		return VoyageContextualizedDefaultChunkTokens
	}
	if maxTokens > VoyageContextualizedMaxChunkTokens {
		return VoyageContextualizedMaxChunkTokens
	}
	return maxTokens
}

func normalizeVoyageMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case VoyageModeContextualized:
		return VoyageModeContextualized
	case VoyageModeMultimodal:
		return VoyageModeMultimodal
	default:
		return VoyageModeText
	}
}
