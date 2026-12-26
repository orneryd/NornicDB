// Package search provides unified hybrid search with Reciprocal Rank Fusion (RRF).
//
// This package implements the same hybrid search approach used by production systems
// like Azure AI Search, Elasticsearch, and Weaviate: combining vector similarity search
// with BM25 full-text search using Reciprocal Rank Fusion.
//
// Search Capabilities:
//   - Vector similarity search (cosine similarity with HNSW index)
//   - BM25 full-text search (keyword matching with TF-IDF)
//   - RRF hybrid search (fuses vector + BM25 results)
//   - Adaptive weighting based on query characteristics
//   - Automatic fallback when one method fails
//
// Example Usage:
//
//	// Create search service
//	svc := search.NewService(storageEngine, search.DefaultVectorDimensions, nil)
//
//	// Build indexes from existing nodes
//	if err := svc.BuildIndexes(ctx); err != nil {
//		log.Fatal(err)
//	}
//
//	// Perform hybrid search
//	query := "machine learning algorithms"
//	embedding := embedder.Embed(ctx, query) // Get from embed package
//	opts := search.DefaultSearchOptions()
//
//	response, err := svc.Search(ctx, query, embedding, opts)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	for _, result := range response.Results {
//		fmt.Printf("[%.3f] %s\n", result.RRFScore, result.Title)
//	}
//
// How RRF Works:
//
// RRF (Reciprocal Rank Fusion) combines rankings from multiple search methods.
// Instead of merging scores directly (which can be incomparable), RRF uses rank
// positions to create a unified ranking.
//
// Formula: RRF_score = Σ (weight / (k + rank))
//
// Where:
//   - k is a constant (typically 60) to reduce the impact of high ranks
//   - rank is the position in the result list (1-indexed)
//   - weight allows emphasizing one method over another
//
// Example: A document ranked #1 in vector search and #3 in BM25:
//
//	RRF = (1.0 / (60 + 1)) + (1.0 / (60 + 3))
//	    = (1.0 / 61) + (1.0 / 63)
//	    = 0.0164 + 0.0159
//	    = 0.0323
//
// Documents that appear in both result sets get boosted scores.
//
// ELI12 (Explain Like I'm 12):
//
// Imagine two friends ranking pizza places:
//   - Friend A (vector search) ranks by taste similarity to your favorite
//   - Friend B (BM25) ranks by matching your description "spicy pepperoni"
//
// They might disagree! Friend A says place X is #1 (tastes similar), while
// Friend B says it's #5 (doesn't match keywords well).
//
// RRF solves this by:
// 1. If a place appears in BOTH lists, it gets bonus points
// 2. Higher ranks (being at the top) give more points
// 3. The magic number 60 prevents #1 from completely dominating
//
// This way, a place that's #2 in both lists beats a place that's #1 in one
// but missing from the other!
//
// Index persistence and WAL alignment:
//
// NornicDB storage uses a write-ahead log (WAL) for durability; graph state is recovered
// from WAL (and snapshots) on startup. Search indexes (BM25 and vector) are built or
// loaded after storage recovery, so they always reflect the WAL-consistent state. Index
// files use semver format versioning (Qdrant-style): only indexes with the same format
// version are loaded; older or newer versions are rejected so the caller can rebuild.
// Persisted indexes are saved on a debounced schedule after mutations and on shutdown.
//
// Result caching:
//
// Search() results are cached in-process by query + options (limit, types, rerank, MMR, etc.),
// with the same semantics as the Cypher query cache: LRU eviction (default 1000 entries
// and 64 MiB retained), TTL (default 5 minutes), and full invalidation on IndexNode/RemoveNode so results stay
// correct after index changes. All call paths (HTTP search API, Cypher vector procedures,
// MCP, etc.) share this cache, so repeated identical searches return immediately.
package search

import (
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"hash/fnv"
	"log/slog"
	"maps"
	"os"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/envutil"
	"github.com/orneryd/nornicdb/pkg/gpu"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/search/stemmer"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
	"go.opentelemetry.io/otel/attribute"
)

var ErrSearchIndexBuilding = errors.New("search index being built, please try again when they are complete")

// SearchableProperties defines PRIORITY properties for full-text search ranking.
// These properties are indexed first for better BM25 ranking.
// Note: ALL node properties are indexed, but these get priority weighting.
// These match Neo4j's fulltext index configuration.
var SearchableProperties = []string{
	"content",
	"text",
	"title",
	"name",
	"description",
	"path",
	"workerRole",
	"requirements",
}

const (
	// EnvSearchLogTimings enables per-query timing logs for search stages.
	// When true, logs vector/BM25/fusion/total timing to help identify bottlenecks.
	EnvSearchLogTimings = "NORNICDB_SEARCH_LOG_TIMINGS"
	// EnvSearchResultCacheEnabled controls caching of complete Search responses.
	// Disable it when callers require every request to execute the retrieval pipeline.
	EnvSearchResultCacheEnabled = "NORNICDB_SEARCH_RESULT_CACHE_ENABLED"
)

type bm25Index interface {
	Index(id, text string, terms []string, frequency map[string]int, prepared bool)
	Remove(id string)
	Search(query string, limit int) []indexResult
	// SearchAllowed is Search over the documents allowed accepts; a
	// rejected document is never scored (#938).
	SearchAllowed(query string, limit int, allowed func(docID string) bool) []indexResult
	PhraseSearch(query string, limit int) []indexResult
	GetDocument(id string) (string, bool)
	LexicalSeedDocIDs(maxTerms, perTerm int) []string
	LexicalSeedHints(maxTerms, perTerm int) []LexicalSeedHint
	Clear()
	Count() int
	Save(path string) error
	SaveNoCopy(path string) error
	Load(path string) error
	IsDirty() bool
	IndexBatch(entries []FulltextBatchEntry)
}

// bm25Ranker is the read-only scoring surface used by retrieval. Restricted
// searches can rank authorized fields from a shared index without owning a
// second mutable BM25 index.
type bm25Ranker interface {
	Search(query string, limit int) []indexResult
	SearchAllowed(query string, limit int, allowed func(string) bool) []indexResult
	Count() int
}

// disabledBM25Index is a zero-cost no-op bm25Index used when BM25 is disabled
// for a database. Every method is safe to call from the existing BuildIndexes
// and IndexNode code paths; reads return empty, writes are dropped, Count()
// returns 0 so the "skip rebuild if already loaded" path treats us as empty.
// Save/Load are no-ops so persistence checkpointing doesn't blow up.
type disabledBM25Index struct{}

func (disabledBM25Index) Index(string, string, []string, map[string]int, bool) {}
func (disabledBM25Index) Remove(string)                                        {}
func (disabledBM25Index) Search(string, int) []indexResult                     { return nil }
func (disabledBM25Index) SearchAllowed(string, int, func(string) bool) []indexResult {
	return nil
}
func (disabledBM25Index) PhraseSearch(string, int) []indexResult      { return nil }
func (disabledBM25Index) GetDocument(string) (string, bool)           { return "", false }
func (disabledBM25Index) LexicalSeedDocIDs(int, int) []string         { return nil }
func (disabledBM25Index) LexicalSeedHints(int, int) []LexicalSeedHint { return nil }
func (disabledBM25Index) Clear()                                      {}
func (disabledBM25Index) Count() int                                  { return 0 }
func (disabledBM25Index) Save(string) error                           { return nil }
func (disabledBM25Index) SaveNoCopy(string) error                     { return nil }
func (disabledBM25Index) Load(string) error                           { return nil }
func (disabledBM25Index) IsDirty() bool                               { return false }
func (disabledBM25Index) IndexBatch([]FulltextBatchEntry)             {}

var searchablePropertiesSet = func() map[string]struct{} {
	out := make(map[string]struct{}, len(SearchableProperties))
	for _, p := range SearchableProperties {
		out[p] = struct{}{}
	}
	return out
}()

// SearchResult represents a unified search result.
type SearchResult struct {
	ID             string          `json:"id"`
	NodeID         storage.NodeID  `json:"nodeId"`
	GroupKey       string          `json:"group_key,omitempty"`
	Phase          string          `json:"phase,omitempty"`
	Passages       []SearchPassage `json:"passages,omitempty"`
	Matches        []SearchMatch   `json:"matches,omitempty"`
	Type           string          `json:"type"`
	Labels         []string        `json:"labels"`
	Title          string          `json:"title,omitempty"`
	Description    string          `json:"description,omitempty"`
	ContentPreview string          `json:"content_preview,omitempty"`
	Properties     map[string]any  `json:"properties,omitempty"`

	// sourceNode retains the hit's read-time metadata for typed procedure output.
	// Compact continuation state drops it and restores it when hydrating a page.
	sourceNode *storage.Node

	// Scoring. Similarity is the vector similarity when VectorRank is
	// positive (for a chunked search, the best of the chunks that found it by
	// vector), else the keyword score; graph fusion and MCP rely on this.
	Score      float64 `json:"score"`
	Similarity float64 `json:"similarity,omitempty"`

	// RRF metadata (vector_rank/bm25_rank are always emitted so clients see original
	// ranks even when Stage-2 reranking is applied; 0 means not in that result set.
	// A chunked search reports each method's best rank across its chunks.)
	RRFScore   float64 `json:"rrf_score,omitempty"`
	VectorRank int     `json:"vector_rank"`
	BM25Rank   int     `json:"bm25_rank"`

	// Relationship is a relationship search's result: its ID (also in ID),
	// type, endpoints and returned properties; NodeID and Labels are empty.
	// A pointer, so a node result grows by one word (#1065).
	Relationship    *storage.Edge `json:"relationship,omitempty"`
	relationshipHit bool          // compact cursor retains the kind and ID, never the edge body
}

// SearchPassage is one matching child retained within a grouped search result.
type SearchPassage = SearchResult

// SearchFallbackReason is a stable, sanitized explanation of why the selected
// search path differed from the requested hybrid path.
type SearchFallbackReason string

const (
	SearchFallbackNone                      SearchFallbackReason = ""
	SearchFallbackQueryEmbeddingFailed      SearchFallbackReason = "query_embedding_failed"
	SearchFallbackQueryEmbeddingUnavailable SearchFallbackReason = "query_embedding_unavailable"
	SearchFallbackNoEmbedder                SearchFallbackReason = "no_embedder"
	SearchFallbackNoHybridResults           SearchFallbackReason = "no_hybrid_results"
	SearchFallbackHybridSearchFailed        SearchFallbackReason = "hybrid_search_failed"
	// The requested Stage-2 rerank didn't order the results, which keep
	// their fused order: the reranker failed, gave every candidate nearly
	// the same score, or had no candidate content to score.
	SearchFallbackRerankFailed       SearchFallbackReason = "rerank_failed"
	SearchFallbackRerankScoresFlat   SearchFallbackReason = "rerank_scores_flat"
	SearchFallbackRerankNoCandidates SearchFallbackReason = "rerank_no_candidates"
	// A long query had more chunks than are searched
	// (NORNICDB_SEARCH_QUERY_MAX_CHUNKS): the results are for its first
	// QueryChunksSearched chunks.
	SearchFallbackQueryChunksDropped SearchFallbackReason = "query_chunks_dropped"
)

// SearchResponse is the response from a search operation.
type SearchResponse struct {
	// RetrievalExhausted is internal continuation evidence: every participating
	// retrieval branch is exhausted and no candidate prefix was truncated.
	// A short filtered or approximate result alone must never set this flag.
	RetrievalExhausted bool `json:"-"`
	// CandidateBudgetReached is internal continuation evidence: the selected
	// producer hit a configured candidate budget and cannot expose a deeper
	// ranked prefix without changing that budget.
	CandidateBudgetReached bool                 `json:"-"`
	Status                 string               `json:"status"`
	Query                  string               `json:"query"`
	Results                []SearchResult       `json:"results"`
	TotalCandidates        int                  `json:"total_candidates"`
	Returned               int                  `json:"returned"`
	SearchMethod           string               `json:"search_method"`
	FallbackTriggered      bool                 `json:"fallback_triggered"`
	FallbackReason         SearchFallbackReason `json:"fallback_reason,omitempty"`
	Message                string               `json:"message,omitempty"`
	Metrics                *SearchMetrics       `json:"metrics,omitempty"`
	// QueryChunksSearched / QueryChunksTotal: of a query split into several
	// chunks, how many were searched of how many. Zero for a one-chunk query.
	QueryChunksSearched int `json:"query_chunks_searched,omitempty"`
	QueryChunksTotal    int `json:"query_chunks_total,omitempty"`
	rerankExcluded      map[string]struct{}
	rerankApplied       bool
	rerankOrderOwned    bool
	// fusedOrder marks Results as a fusion's order: a hybrid search's inner
	// RRF, or the chunked owner's outer RRF of its chunks. A ranked
	// continuation reranks a fused selection after that fusion; a retrieval
	// fallback (vector- or keyword-only) keeps its own order and is not
	// reranked.
	fusedOrder bool
	// ownsNodes is whether no one else holds the results' nodes: the search read
	// them for this response, and the result cache did not keep it.
	ownsNodes bool
	// ranked is what the search has ranked, until endSearch has made the results of it.
	ranked *ranking
	// origin is who has read the results, and when.
	origin resultOrigin
	// byWords and byVector are how the hits were looked for.
	byWords, byVector bool
}

// resultOrigin is the service that read the results of a response, and the state of the graph
// in which they are hits: its filter has judged them as they are here.
type resultOrigin struct {
	service *Service
	graph   graphState
}

// updateResults transforms this caller-owned response without changing order.
func (r *SearchResponse) updateResults(update func(index int, result SearchResult) SearchResult) {
	if r == nil || update == nil {
		return
	}
	for index := range r.Results {
		r.Results[index] = update(index, r.Results[index])
	}
}

// selectionIsAuthoritative reports whether successful selection produced a
// result that retrieval fallback must not replace. A rerank outcome may
// deliberately select no eligible rows, by provider filtering or by the
// request minimum on any outcome path; that empty outcome is still final.
func (r *SearchResponse) selectionIsAuthoritative() bool {
	return r != nil && (len(r.Results) > 0 || r.rerankApplied || len(r.rerankExcluded) > 0)
}

// reorderResultsByScore is the single post-search score-ordering boundary.
// Every attempted rerank outcome has already established the authoritative
// order, including original-order fallback. Consumers may transform values
// but may not replace that order with a score-derived one.
func (r *SearchResponse) reorderResultsByScore() bool {
	if r == nil || r.rerankOrderOwned {
		return false
	}
	sort.SliceStable(r.Results, func(i, j int) bool {
		return r.Results[i].Score > r.Results[j].Score
	})
	return true
}

// ResultMetadata returns protocol-neutral search selection metadata.
func (r *SearchResponse) ResultMetadata() map[string]any {
	if r == nil {
		return nil
	}
	metadata := map[string]any{
		"search_method":      r.SearchMethod,
		"fallback_triggered": r.FallbackTriggered,
		"fallback_reason":    string(r.FallbackReason),
	}
	// Integers as Cypher's (int64): a continued db.retrieve copies them into
	// its page row.
	if r.QueryChunksTotal > 0 {
		metadata["query_chunks_searched"] = int64(r.QueryChunksSearched)
		metadata["query_chunks_total"] = int64(r.QueryChunksTotal)
	}
	return metadata
}

// ResponseHeaders exposes the sanitized fallback reason to HTTP callers whose
// legacy response body is a bare result array.
func (r *SearchResponse) ResponseHeaders() map[string]string {
	if r == nil || r.FallbackReason == SearchFallbackNone {
		return nil
	}
	return map[string]string{"X-NornicDB-Search-Fallback-Reason": string(r.FallbackReason)}
}

// ResponseTrailers exposes the sanitized fallback reason to gRPC callers.
func (r *SearchResponse) ResponseTrailers() map[string]string {
	if r == nil || r.FallbackReason == SearchFallbackNone {
		return nil
	}
	return map[string]string{"nornicdb-search-fallback-reason": string(r.FallbackReason)}
}

// SearchMetrics contains timing and statistics.
type SearchMetrics struct {
	VectorSearchTimeMs     int `json:"vector_search_time_ms"`
	BM25SearchTimeMs       int `json:"bm25_search_time_ms"`
	FusionTimeMs           int `json:"fusion_time_ms"`
	TotalTimeMs            int `json:"total_time_ms"`
	VectorCandidates       int `json:"vector_candidates"`
	VectorRawCandidates    int `json:"vector_raw_candidates"`
	VectorOverfetchRetries int `json:"vector_overfetch_retries"`
	BM25Candidates         int `json:"bm25_candidates"`
	BM25RawCandidates      int `json:"bm25_raw_candidates"`
	BM25OverfetchRetries   int `json:"bm25_overfetch_retries"`
	FusedCandidates        int `json:"fused_candidates"`
}

// SearchOptions configures the search behavior.
type SearchOptions struct {
	// continuation allows chunk candidate depth to grow beyond one-shot limits.
	continuation bool
	// Limit is the maximum number of results to return
	Limit int

	// MinSimilarity is the minimum similarity threshold for vector search.
	// nil = use service default, otherwise use the provided value.
	MinSimilarity *float64

	// Types filters results by node type (labels)
	Types []string

	// RRF configuration
	RRFK         float64 // RRF constant (default: 60)
	VectorWeight float64 // Weight for vector results (default: 1.0)
	BM25Weight   float64 // Weight for BM25 results (default: 1.0)
	MinRRFScore  float64 // Minimum RRF score threshold (default: 0.01)
	// FallbackEnabled controls vector/full-text fallback after an empty hybrid result.
	// nil preserves the legacy default of enabled.
	FallbackEnabled *bool

	// Adaptive candidate retrieval. CandidateTarget is the unique-node depth
	// requested from each retrieval branch; 0 derives max(Limit*2, 20).
	AdaptiveOverfetch     bool
	CandidateTarget       int
	InitialOverfetchRatio float64
	MaxOverfetchRatio     float64
	OverfetchGrowthFactor float64
	MaxCandidateLimit     int

	// SkipMatches leaves each result's Matches empty, for a caller that
	// doesn't read them (#1060): no hit's chunks are scored, no text scanned.
	SkipMatches bool

	// HitNodes is how much of each hit's node the caller uses. The zero value is
	// the whole node. A smaller read leaves the other fields of a SearchResult
	// empty and changes neither the hits nor their order or scores. It needs
	// SkipMatches, because matches are looked for in the whole node.
	HitNodes HitNodeRead
	// HitProperties are the properties HitNodeProperties reads.
	HitProperties []string
	// HitPage is how many hits the caller uses, the best ones, when that is fewer than
	// Limit; 0: all. Limit still decides how deep the search goes, and with that the
	// order. Hits behind the page are neither read nor returned, unless the scores do
	// not fall from hit to hit. A graph search ignores it.
	HitPage int
	// hitsUnread leaves the hits as they are ranked, with no more than their ID, scores
	// and ranks, for a caller that fuses several lists and then ends the search itself
	// (ranking.found).
	hitsUnread bool

	// candidates is what the filter has decided for the request so far, when its
	// caller searches several times for it (chunks of a query, steps of a cursor).
	candidates *candidateMemory

	// HitImage returns each hit of an exact node vector query with its stored node
	// (VectorQueryHit.Node), as the client may see it: the very image that gave the
	// score and that Where has judged. Other searches do not set it.
	HitImage bool

	// HNSWEf is this search's HNSW beam width (ef), as Qdrant's per-request
	// hnsw_ef: 0 uses the configured preset (NORNICDB_VECTOR_HNSW_EF_SEARCH and
	// the beam factor). Only HNSW-based strategies read it (global HNSW and the
	// per-cluster graphs of IVF-HNSW); IVF-PQ, k-means routing and brute force
	// don't search a graph and ignore it.
	HNSWEf int

	// QuantizationIgnore searches original coordinates. QuantizationRescore
	// defaults to true; false returns approximate scores for quantized HNSW.
	// QuantizationOversampling expands the exact-reranking candidate pool
	// (0 defaults to 1; explicit values must be finite and at least 1).
	QuantizationIgnore       bool
	QuantizationRescore      *bool
	QuantizationOversampling float64

	// Where admits a candidate node, as a Cypher WHERE on it does: a missing
	// property, a negation or a pattern from the node; nil admits every node. It
	// is applied with Types and Filters to the candidates, before the top-K cut.
	// A search with a Where isn't cached: what it admits can depend on more than
	// the options. A request evaluates a candidate once, whatever its branches,
	// widening rounds and query chunks; a later one evaluates it again.
	//
	// ctx is the search that asks: for a continuation page, that page's
	// request, not the one that started the search, so cancelling the page
	// stops the filter. An error admits nothing and ends the search with it:
	// a candidate the filter could not decide is never returned.
	Where func(ctx context.Context, node *storage.Node) (bool, error)
	// WhereHolds reports, for a step of a ranked cursor, whether what Where decided in
	// an earlier step would be decided again now, as far as that depends on more than
	// the graph's nodes and relationships. nil: it may not, and is asked again.
	WhereHolds func(ctx context.Context) bool

	// RelationshipWhere admits a candidate relationship of a relationship or
	// graph search, given its start and end nodes (nil when not visible), as
	// Where does a node; nil admits every relationship. It is applied with
	// the relationship types, before the limit.
	RelationshipWhere func(ctx context.Context, edge *storage.Edge, start, end *storage.Node) (bool, error)

	// MMR (Maximal Marginal Relevance) diversification
	// When enabled, results are re-ranked to balance relevance with diversity
	MMREnabled bool    // Enable MMR diversification (default: false)
	MMRLambda  float64 // Balance: 1.0 = pure relevance, 0.0 = pure diversity (default: 0.7)

	// Cross-encoder reranking (Stage 2)
	// When enabled, top candidates are re-scored using a cross-encoder model
	// for higher accuracy at the cost of latency
	RerankEnabled  bool    // Enable cross-encoder reranking (default: false)
	RerankTopK     int     // How many candidates to rerank (default: 100)
	RerankMinScore float64 // Minimum rerank score to include; search fallbacks without rerank output are unfiltered (default: 0)
	// RerankMaxChars bounds the content sent for each candidate, in characters. Zero uses
	// NORNICDB_SEARCH_RERANK_MAX_DOCUMENT_CHARS or the 2048-character default.
	RerankMaxChars int

	// Filters pre-filters nodes by property values before top-K selection.
	// Keys are property names; values are acceptable values (OR within a key, AND across keys).
	// Scalar and array property values are both supported. A key with an
	// empty list matches no node, as Cypher's IN [] (nodeMatchesFilters);
	// leave a key out to not constrain it.
	Filters map[string][]string

	// IncludeProperties limits each returned result's Properties map to these
	// keys. Empty includes every property unless excluded below.
	IncludeProperties []string
	// ExcludeProperties removes keys from each returned result's Properties
	// map. Exclusion wins when a key appears in both lists.
	ExcludeProperties []string

	// Relationships searches relationships instead of nodes, when the
	// database indexes them (#1065); Types then filters by relationship type.
	Relationships bool

	// Graph ranks nodes and relationships in one pool (searchGraph): Types
	// filters the nodes by label, RelationshipTypes the relationships by type.
	Graph             bool
	RelationshipTypes []string
}

var defaultSearchOptionsTemplate = SearchOptions{
	Limit:                 50,
	MinSimilarity:         nil, // nil = use service default or 0.5 fallback
	RRFK:                  60,
	VectorWeight:          1.0,
	BM25Weight:            1.0,
	MinRRFScore:           0.01,
	AdaptiveOverfetch:     true,
	InitialOverfetchRatio: 1.5,
	MaxOverfetchRatio:     10,
	OverfetchGrowthFactor: 2,
	MaxCandidateLimit:     0,
	MMREnabled:            false,
	MMRLambda:             0.7, // Balanced: 70% relevance, 30% diversity
	RerankEnabled:         false,
	RerankTopK:            100,
	RerankMinScore:        0.0,
}

func defaultSearchOptionsValue() SearchOptions {
	return defaultSearchOptionsTemplate
}

// DefaultSearchOptions returns sensible defaults.
func DefaultSearchOptions() *SearchOptions {
	options := defaultSearchOptionsValue()
	return &options
}

// GetMinSimilarity returns the MinSimilarity value, or the fallback if nil.
func (o *SearchOptions) GetMinSimilarity(fallback float64) float64 {
	if o.MinSimilarity != nil {
		return *o.MinSimilarity
	}
	return fallback
}

// searchResultCacheEntry holds a cached SearchResponse and expiry (same semantics as Cypher query cache).
type searchResultCacheEntry struct {
	response *SearchResponse
	created  time.Time
	expires  time.Time
	bytes    int64
	element  *list.Element
}

// searchResultCache is an LRU cache for search results keyed by query + options.
// Invalidated on IndexNode/RemoveNode so results stay correct after index changes.
type searchResultCache struct {
	mu            sync.RWMutex
	entries       map[string]*searchResultCacheEntry
	lru           list.List // most recently used at the front
	maxSize       int
	maxBytes      int64
	retainedBytes int64
	ttl           time.Duration
}

const defaultSearchResultCacheMaxBytes = int64(64 << 20)

func newSearchResultCache(maxSize int, ttl time.Duration) *searchResultCache {
	if maxSize <= 0 {
		maxSize = 1000
	}
	return &searchResultCache{
		entries:  make(map[string]*searchResultCacheEntry, maxSize),
		maxSize:  maxSize,
		maxBytes: defaultSearchResultCacheMaxBytes,
		ttl:      ttl,
	}
}

// searchCacheKey builds a deterministic key for query, embedding, and options.
func searchCacheKey(query string, embedding []float32, opts *SearchOptions) string {
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}
	embeddingHash := fnv.New64a()
	var floatBytes [4]byte
	for _, value := range embedding {
		binary.LittleEndian.PutUint32(floatBytes[:], math.Float32bits(value))
		_, _ = embeddingHash.Write(floatBytes[:])
	}
	typesCopy := make([]string, len(opts.Types))
	copy(typesCopy, opts.Types)
	sort.Strings(typesCopy)
	includeProperties := append([]string(nil), opts.IncludeProperties...)
	excludeProperties := append([]string(nil), opts.ExcludeProperties...)
	sort.Strings(includeProperties)
	sort.Strings(excludeProperties)

	// Build a stable representation of Filters: sorted keys, sorted values within each key.
	filterKeys := make([]string, 0, len(opts.Filters))
	for k := range opts.Filters {
		filterKeys = append(filterKeys, k)
	}
	sort.Strings(filterKeys)
	filterParts := make([]string, 0, len(filterKeys))
	for _, k := range filterKeys {
		vals := make([]string, len(opts.Filters[k]))
		copy(vals, opts.Filters[k])
		sort.Strings(vals)
		filterParts = append(filterParts, k+"="+strings.Join(vals, ","))
	}

	quantization := effectiveHNSWQuantizationOptions(opts)
	return strings.Join([]string{
		query,
		strconv.Itoa(len(embedding)),
		strconv.FormatUint(embeddingHash.Sum64(), 16),
		strconv.Itoa(opts.Limit),
		strconv.Itoa(opts.HNSWEf),
		strconv.FormatBool(quantization.ignore),
		strconv.FormatBool(quantization.rescore),
		strconv.FormatFloat(quantization.oversampling, 'g', -1, 64),
		strings.Join(typesCopy, "|"),
		strconv.FormatBool(opts.RerankEnabled),
		strconv.Itoa(opts.RerankTopK),
		strconv.Itoa(effectiveRerankMaxChars(opts)),
		strconv.FormatBool(opts.MMREnabled),
		strconv.FormatBool(opts.SkipMatches),
		strconv.FormatFloat(opts.MMRLambda, 'g', -1, 64),
		strconv.FormatFloat(opts.RerankMinScore, 'g', -1, 64),
		strconv.FormatFloat(opts.RRFK, 'g', -1, 64),
		strconv.FormatFloat(opts.VectorWeight, 'g', -1, 64),
		strconv.FormatFloat(opts.BM25Weight, 'g', -1, 64),
		strconv.FormatFloat(opts.MinRRFScore, 'g', -1, 64),
		strconv.FormatFloat(opts.GetMinSimilarity(0), 'g', -1, 64),
		strconv.FormatBool(opts.fallbackEnabled()),
		strconv.FormatBool(opts.AdaptiveOverfetch),
		strconv.Itoa(opts.CandidateTarget),
		strconv.FormatFloat(opts.InitialOverfetchRatio, 'g', -1, 64),
		strconv.FormatFloat(opts.MaxOverfetchRatio, 'g', -1, 64),
		strconv.FormatFloat(opts.OverfetchGrowthFactor, 'g', -1, 64),
		strconv.Itoa(opts.MaxCandidateLimit),
		strings.Join(filterParts, ";"),
		strings.Join(includeProperties, "|"),
		strings.Join(excludeProperties, "|"),
		strconv.Itoa(int(opts.hitNodeRead())),
		strconv.Itoa(opts.HitPage),
		strconv.FormatBool(opts.hitsUnread),
		fmt.Sprintf("%q", opts.HitProperties),
	}, "\x00")
}

func (c *searchResultCache) Get(key string) *SearchResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.entries[key]
	if !ok || ent == nil {
		return nil
	}
	if c.ttl > 0 && time.Now().After(ent.expires) {
		c.removeLocked(key, ent)
		return nil
	}
	c.lru.MoveToFront(ent.element)
	return cloneSearchResponse(ent.response)
}

// Put publishes a complete response for reuse only while the request is live.
// A canceled search can have stopped retrieval early; its response must not
// become a cached successful answer for a later caller.
func (c *searchResultCache) Put(ctx context.Context, key string, response *SearchResponse) {
	if c == nil || ctx.Err() != nil || response == nil {
		return
	}
	expires := time.Time{}
	if c.ttl > 0 {
		expires = time.Now().Add(c.ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxSize <= 0 {
		return
	}
	retainedBytes := estimateSearchResponseBytes(response)
	if c.maxBytes > 0 && retainedBytes > c.maxBytes {
		if previous := c.entries[key]; previous != nil {
			c.removeLocked(key, previous)
		}
		return
	}
	published := cloneSearchResponse(response)
	published.ownsNodes = false
	if previous := c.entries[key]; previous != nil {
		c.removeLocked(key, previous)
	}
	entry := &searchResultCacheEntry{response: published, created: time.Now(), expires: expires, bytes: retainedBytes}
	entry.element = c.lru.PushFront(key)
	c.entries[key] = entry
	response.ownsNodes = false // the cache holds the same nodes now
	c.retainedBytes += retainedBytes
	c.evictLocked()
}

// cloneSearchResponse gives the cache and each reader independent ownership of
// the response and result slice. Published cache entries are never transformed
// in place; adapters such as Kalman may safely update only their private copy.
func cloneSearchResponse(response *SearchResponse) *SearchResponse {
	if response == nil {
		return nil
	}
	clone := *response
	clone.Results = append([]SearchResult(nil), response.Results...)
	if response.rerankExcluded != nil {
		clone.rerankExcluded = make(map[string]struct{}, len(response.rerankExcluded))
		for id := range response.rerankExcluded {
			clone.rerankExcluded[id] = struct{}{}
		}
	}
	return &clone
}

func (c *searchResultCache) Resize(maxSize int) {
	if maxSize < 0 {
		maxSize = 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maxSize = maxSize
	c.evictLocked()
}

func (c *searchResultCache) SetMaxBytes(maxBytes int64) {
	if maxBytes < 0 {
		maxBytes = 0
	}
	c.mu.Lock()
	c.maxBytes = maxBytes
	c.evictLocked()
	c.mu.Unlock()
}

func (c *searchResultCache) evictLocked() {
	for c.lru.Len() > 0 && ((c.maxSize >= 0 && c.lru.Len() > c.maxSize) ||
		(c.maxBytes > 0 && c.retainedBytes > c.maxBytes)) {
		oldest := c.lru.Back()
		key := oldest.Value.(string)
		c.removeLocked(key, c.entries[key])
	}
}

func (c *searchResultCache) removeLocked(key string, entry *searchResultCacheEntry) {
	delete(c.entries, key)
	if entry == nil {
		return
	}
	c.retainedBytes -= entry.bytes
	if c.retainedBytes < 0 {
		c.retainedBytes = 0
	}
	if entry.element != nil {
		c.lru.Remove(entry.element)
	}
}

func (c *searchResultCache) SetTTL(ttl time.Duration) {
	if ttl < 0 {
		ttl = 0
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ttl = ttl
	for element := c.lru.Back(); element != nil; {
		previous := element.Prev()
		key := element.Value.(string)
		entry := c.entries[key]
		if entry == nil {
			c.lru.Remove(element)
			element = previous
			continue
		}
		if ttl == 0 {
			entry.expires = time.Time{}
			element = previous
			continue
		}
		entry.expires = entry.created.Add(ttl)
		if now.After(entry.expires) {
			c.removeLocked(key, entry)
		}
		element = previous
	}
}

// Invalidate drops every cached result. Every indexed node and edge mutation
// calls it, so it must cost nothing when the cache is already empty:
// allocating a map of maxSize capacity per call made it 11% of a
// 100,000-node CREATE (#849). Clearing in place keeps the map's buckets.
func (c *searchResultCache) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) == 0 {
		return
	}
	clear(c.entries)
	c.lru.Init()
	c.retainedBytes = 0
}

func estimateSearchResponseBytes(response *SearchResponse) int64 {
	if response == nil {
		return 0
	}
	bytes := int64(192 + len(response.Status) + len(response.Query) + len(response.SearchMethod) + len(response.Message))
	var resultBytes func(*SearchResult) int64
	resultBytes = func(result *SearchResult) int64 {
		size := int64(256 + len(result.ID) + len(result.NodeID) + len(result.GroupKey) + len(result.Phase) + len(result.Type) + len(result.Title) + len(result.Description) + len(result.ContentPreview))
		size += result.nodeMetadataBytes()
		for _, label := range result.Labels {
			size += int64(16 + len(label))
		}
		for key, value := range result.Properties {
			size += int64(32+len(key)) + util.EstimateValueBytes(value)
		}
		for index := range result.Passages {
			size += resultBytes(&result.Passages[index])
		}
		return size + searchMatchesBytes(result.Matches)
	}
	for index := range response.Results {
		bytes += resultBytes(&response.Results[index])
	}
	return bytes
}

// Service provides unified hybrid search with automatic index management.
//
// The Service maintains:
//   - Vector index (HNSW for fast approximate nearest neighbor search)
//   - Full-text index (BM25 with inverted index)
//   - Connection to storage engine for node data enrichment
//
// Thread-safe: Multiple goroutines can call Search() concurrently.
//
// Example:
//
//	svc := search.NewService(engine, search.DefaultVectorDimensions, nil)
//	defer svc.Close()
//
//	// Index existing data
//	if err := svc.BuildIndexes(ctx); err != nil {
//		log.Fatal(err)
//	}
//
//	// Index new nodes as they're created
//	node := &storage.Node{...}
//	if err := svc.IndexNode(node); err != nil {
//		log.Printf("Failed to index: %v", err)
//	}
type Service struct {
	fulltextDocumentsMu    sync.Mutex
	fulltextDocuments      *fulltextDocumentOwner
	memoryPolicy           *memory.Policy
	engine                 storage.Engine
	vectorIndex            *VectorIndex
	vectorFileStore        *VectorFileStore // guarded by mu; snapshots retain a store whose methods check closure
	bm25MemoryMaxBytes     int64
	vectorMemoryMaxBytes   int64
	metadataMemoryMaxBytes int64
	bm25StorageMode        string
	vectorStorageMode      string
	vectorStorage          VectorStorageStatus // guarded by mu; the active vector backing and its reason
	indexCapacityByNode    map[string]indexCapacityUsage
	indexCapacityByEdge    map[string]indexCapacityUsage
	bm25ResidentBytes      int64
	vectorResidentBytes    int64
	bm25MetadataBytes      int64
	vectorMetadataBytes    int64
	logger                 atomic.Pointer[slog.Logger]
	localizer              *localization.Manager
	// Primary BM25 implementation used by the live search pipeline, behind an
	// atomic reference: MarkReadyDisabled and the index build swap in the
	// disabled stub while searches, index writes and observability read it
	// concurrently. Read it with fulltext(), replace it with setFulltext().
	fulltextRef  atomic.Pointer[bm25IndexRef]
	bm25Analyzer Analyzer
	// embedTextOptions is how the embedding worker builds a node's embedding
	// text, to place the chunks of an embedding that didn't record their
	// places (#1060); nil is the worker's default.
	embedTextOptions *embeddingutil.EmbedTextOptions
	// fulltextProperties is an ordered allowlist. Empty preserves all-property indexing.
	fulltextProperties []string
	// relationshipFulltextProperties is relationship search's allowlist;
	// empty, fulltextProperties applies.
	relationshipFulltextProperties []string
	reranker                       Reranker
	mu                             sync.RWMutex
	// fulltextLabels lists the labels whose nodes are BM25-indexed (any one
	// suffices). Empty indexes every node.
	fulltextLabels []string
	// indexMu serializes index mutation operations (IndexNode/RemoveNode/BuildIndexes batches)
	// without blocking read paths that use s.mu for lightweight config/state reads.
	indexMu sync.RWMutex
	// buildWrites holds live writes handed to the build that owns or awaits
	// buildMu (build_write_queue.go).
	buildWrites buildWriteQueue
	population  populationPersistence

	// Mutation lanes hold same-entity order across index application. The
	// registry mutex is held only while reading or changing reservations.
	// Live application acquires buildMu, then its lane, then indexMu.
	mutationLanes        [64]mutationLane
	nodeMutationMu       sync.Mutex
	exactSearches        changeWatchers
	saveAtStop           atomic.Bool // BeginShutdownSaving
	mutationReservations mutationReservations
	nodeMutations        mutationRegistry[storage.NodeID]
	edgeMutations        mutationRegistry[storage.EdgeID]
	// refreshRetry, when set, receives a refresh whose storage read failed
	// (SetRefreshRetry).
	refreshRetry atomic.Pointer[RefreshRetryOwner]

	// vectorIndexPopulations holds the population state of schema vector
	// indexes (vector_index_population.go).
	vectorIndexPopulations vectorIndexPopulations
	// buildMu orders live node mutations and derived builds against full
	// population/checkpoint restoration and vector-source clearing.
	buildMu sync.RWMutex
	// populations counts the builds and clears that have ended (unlockBuild).
	populations   atomic.Uint64
	ready         atomic.Bool
	buildRequired atomic.Bool
	// buildFailure is the outcome of the service's last completed build: the
	// error that left it not ready, or nil when the build succeeded. BuildIndexes
	// is its only writer (recordBuildOutcome, under buildMu), and it is the state
	// of an index this service holds no population record for
	// (vectorIndexBuildState).
	buildFailure atomic.Pointer[error]
	// fulltextRebuilt records that the current build replaced the saved
	// fulltext checkpoint from source. The checkpoint must then be written even
	// when the rebuilt index holds no rows and is therefore not dirty: a
	// superseded file still describes rows the source no longer holds.
	fulltextRebuilt atomic.Bool
	embeddingSpace  atomic.Value
	// resumeVectorBuild skips re-adding vectors already present in vectorFileStore during BuildIndexes.
	resumeVectorBuild bool

	// cypherMetadata is a small, in-memory view of node embedding availability and labels.
	// It allows Cypher-compatible vector queries to execute without scanning storage.
	nodeLabels       map[string][]string          // nodeID -> labels
	nodeTypes        map[string]string            // nodeID -> lower-case legacy "type" property
	documentKinds    documentKinds                // number of a document's labels and type, for types filters
	hitPresence      hitPresence                  // which documents' nodes storage was seen to hold
	nodeNamedVector  map[string]map[string]string // nodeID -> vectorName -> vectorID
	nodePropVector   map[string]map[string]string // nodeID -> propertyKey -> vectorID
	nodeChunkVectors map[string][]string          // nodeID -> vectorIDs (main + chunks)
	vectorMembers    vectorMemberIndex            // node membership published by index writes
	edgeTypes        map[string]string            // edgeID -> relationship type
	edgePropVector   map[string]map[string][]float32
	// nodeChunkSpans is where each indexed node's chunks lie in its string
	// properties (#1060); a node missing from it is read on demand.
	nodeChunkSpans map[string][]embeddingutil.ChunkSpan

	// HNSW index for approximate nearest neighbor search (optional, lazy-initialized)
	hnswIndex           *HNSWIndex
	hnswMu              sync.RWMutex
	hnswBuild           *hnswBuildJob
	hnswBuildPaused     int
	hnswVectorsChanging atomic.Bool
	hnswGeneration      atomic.Uint64
	hnswMaintOnce       sync.Once
	hnswRebuildInFlight atomic.Bool
	hnswLastRebuildUnix atomic.Int64
	// hnswRebuildOverlay records only mutations that race an active rebuild.
	// Normal writes always update HNSW synchronously at every index size.
	hnswRebuildOverlay *annMutationOverlay
	// hnswCatchUp applies the recorded mutations to the constructed graph
	// before publication, outside indexMu (hnsw_catch_up.go).
	hnswCatchUp hnswCatchUp

	// Optional GPU-accelerated brute-force embedding index.
	// When enabled, this is used as an exact vector-search backend.
	gpuManager        *gpu.Manager
	gpuEmbeddingIndex *gpu.EmbeddingIndex

	// GPU k-means clustering for accelerated search (optional)
	clusterIndex     *gpu.ClusterIndex
	clusterEnabled   bool
	clusterCount     int // asked for, 0 for automatic
	clusterUsesGPU   bool
	kmeansInProgress atomic.Bool

	// Optional IVF-HNSW acceleration: build one HNSW per cluster to use centroids
	// as a routing layer for CPU-only large datasets.
	// Optional per-database policy supplied by the collection owner; guarded by mu.
	hnswQuantizationOverride *HNSWQuantizationConfig

	// clusterStateMu guards the cluster generation (clusterGen) and the
	// cluster index pointer; the generation's owner (cluster_generation.go)
	// is the only writer. IVF-HNSW queries route and take graphs under its
	// read lock. Lifecycle order: buildMu -> persistRunMu, then
	// pipelineMu -> indexMu -> clusterStateMu -> mu
	// -> vectorIndex.mu and vectorFileStore's lock, which are leaves: no path
	// takes a Service lock while holding one.
	clusterStateMu sync.RWMutex
	clusterGen     *clusterGeneration
	// clusterStaging records cluster admissions while a generation is being
	// built (nil otherwise); guarded by indexMu, the admission boundary.
	clusterStaging *[]clusterAdmission

	// Optional compressed ANN index (IVF/PQ), active only when
	// NORNICDB_VECTOR_ANN_QUALITY=compressed and readiness checks pass.
	ivfpqMu      sync.RWMutex
	ivfpqIndex   *IVFPQIndex
	ivfpqOverlay *annMutationOverlay

	// minEmbeddingsForClustering is the minimum number of embeddings needed
	// before k-means clustering provides any benefit. Configurable via
	// SetMinEmbeddingsForClustering(). Default: 1000
	minEmbeddingsForClustering int

	// defaultMinSimilarity is the minimum cosine similarity threshold for vector search.
	// Apple Intelligence embeddings produce scores in 0.2-0.8 range, bge-m3/mxbai produce 0.7-0.99.
	// Configurable via SetDefaultMinSimilarity(). Default: -1 (not set, use SearchOptions default)
	// Set to 0.0 to let RRF handle relevance filtering.
	defaultMinSimilarity float64

	// Vector search pipeline (lazy-initialized)
	vectorPipeline *VectorSearchPipeline
	pipelineMu     sync.RWMutex

	// Index persistence: when both paths are set, BuildIndexes tries to load BM25 and vector
	// indexes from disk; if both load successfully with count > 0, the full iteration is skipped.
	// When hnswIndexPath is set, the HNSW index is also saved/loaded so it does not need rebuilding.
	fulltextIndexPath    string
	vectorIndexPath      string
	vectorMetadataCipher *storage.SearchCheckpointCipher
	relationshipCipher   *storage.SearchCheckpointCipher
	savedFiles           *savedFiles
	hnswIndexPath        string

	// Per-database master switches (default: both true). Set via SetIndexFlags.
	// When bm25Enabled=false, BuildIndexes skips the BM25 load path and IndexNode
	// is a no-op for fulltext mutations. When vectorEnabled=false, BuildIndexes
	// skips the entire vector iteration + ANN build (no node embeddings are
	// loaded into RAM, no HNSW/IVF-HNSW/GPU brute), and IndexNode is a no-op
	// for vector mutations.
	bm25Enabled   atomic.Bool
	vectorEnabled atomic.Bool
	// vectorDimensionsFixed keeps the vector index at the dimension the
	// service was created with (FixVectorDimensions).
	vectorDimensionsFixed atomic.Bool

	// Lazy-warming state. When warmingLazy=true, the boot orchestrator skips
	// the eager build for this database; the FIRST read path (Search,
	// VectorSearchCandidates, db.index.vector.queryNodes, Bolt search,
	// GraphQL search resolver, gRPC) calls EnsureWarm which fires lazyTrigger
	// exactly once through the warm completion; every reader joins that same
	// completion (success or failure).
	//
	// The trigger fires the build in the owner's long-lived context (via
	// the WarmFunc callback the DB wires at construction time), NOT the
	// caller's request context. Caller ctx only governs the wait — a
	// timed-out request returns ctx.Err() but the build continues so the
	// next request finds the service warm.
	warmingLazy atomic.Bool
	warm        lifecycle.OnceCompletion // the one lazy warm build
	warmFunc    atomic.Value             // WarmFunc; called by EnsureWarm to request a build

	// Debounced persist: after IndexNode/RemoveNode we schedule a write to disk after an idle delay.
	persistMu    sync.Mutex
	persistRunMu sync.Mutex
	persistTimer *lifecycle.OwnedTimer
	// building is set from the start of a build until its outcome is published
	// (publishBuildOutcome): what BuildInProgress and the status report.
	// buildInProgress ends earlier, when the final save begins: from then on an
	// installed write keeps the saved files and caches current as a live one.
	building        atomic.Bool
	buildInProgress atomic.Bool
	persistEnabled  atomic.Bool
	// savedLoads is odd while a build holds saved entries that it has not found
	// equal to the stored nodes yet (saved_population.go): they may be outdated,
	// and nothing reads them (beginComparedRead).
	savedLoads       atomic.Uint64
	buildPhase       atomic.Value // string
	buildStartedUnix atomic.Int64
	buildPhaseUnix   atomic.Int64
	buildTotalNodes  atomic.Int64
	buildProcessed   atomic.Int64
	buildUnreadable  atomic.Int64

	// indexRevision advances after every change to what a search can return
	// (indexChanged). Cached search results, here and in the Cypher result
	// cache, are keyed by it (IndexRevision), so a result computed before a
	// change is never served after it (#945).
	indexRevision atomic.Uint64

	// instance identifies this service among every one this process created,
	// so a cache keyed by IndexRevision also tells a replacement service from
	// the one it replaced (Instance).
	instance uint64

	// resultCache caches Search() results by query+options (same semantics as Cypher query cache).
	// All call paths (HTTP search, Cypher, etc.) benefit. Invalidated on IndexNode/RemoveNode.
	resultCache      *searchResultCache
	visibleCorpora   visibleCorpusCache
	vectorVisibility vectorVisibilityCache
	cacheNamespace   string
	continuationMu   sync.Mutex
	// scopedLogSlot is owned by continuationMu. Registry observers and file
	// stores may keep this small slot after a service retires without retaining
	// its indexes; SetLogger updates it for both.
	scopedLogSlot        *atomic.Pointer[slog.Logger]
	continuationRegistry continuationRegistry
	continuationOwned    bool
	completePolicyMu     sync.RWMutex
	completePolicy       atomic.Value
	completePolicyGen    atomic.Uint64
	completeBuilds       atomic.Int64

	// Set at construction; shared registries supply their own page limit.
	continuationMaxPageSize int

	nodeDecayFilter NodeDecayFilterFunc

	strategyTransitionMu         sync.Mutex
	strategyTransitionInProgress bool
	strategyTransitionPending    strategyMode
	strategyTransitionTimer      *lifecycle.OwnedTimer
	strategyTransitionSeq        uint64
	strategyTransitionDeltas     []strategyDeltaMutation
	strategyTransitionStarts     uint64
	runtimeStrategyTransitions   atomic.Bool

	// Plan 04-05-05: observability metric bag + pre-bound observers for
	// the hybrid hot path. AttachMetrics injects + binds; observeSearchStage
	// picks the bound observer when mode=hybrid (fast path), lazy-binds
	// otherwise. nil-tolerated for tests / embedded-library callers.
	// See pkg/search/observability.go for the chokepoint helpers.
	metrics            *observability.SearchMetrics
	boundDurationIndex observability.BoundLatencyObserver
	boundDurationFuse  observability.BoundLatencyObserver

	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc // alias of lifetimeWork.Cancel, not another cancellation source
	lifetimeWork    lifecycle.WorkLifetime

	// relationships holds relationship search's indexes when it is enabled
	// (#1065); nil otherwise.
	relationships atomic.Pointer[relationshipSearch]
}

type strategyMode int

const (
	strategyModeUnknown strategyMode = iota
	strategyModeBruteCPU
	strategyModeBruteGPU
	strategyModeHNSW
	strategyModeIVFPQ
	strategyModeKMeansCPU
	strategyModeKMeansGPU
	strategyModeIVFHNSW
)

// runtimeManaged reports whether runtime strategy transitions may move a
// pipeline of this mode: only between brute force and HNSW. IVF-PQ and k-means
// routing are configured strategies a transition never replaces.
func (m strategyMode) runtimeManaged() bool {
	return m == strategyModeBruteCPU || m == strategyModeBruteGPU || m == strategyModeHNSW
}

type strategyDeltaMutation struct {
	seq uint64
	id  string
	add bool
}

// BuildProgress reports in-progress indexing state for UI/ops visibility.
type BuildProgress struct {
	Ready           bool
	Building        bool
	Phase           string
	ProcessedNodes  int64
	UnreadableNodes int64
	TotalNodes      int64
	RateNodesPerSec float64
	ETASeconds      int64 // -1 when unknown
}

// NewService creates a new search Service with empty indexes.
//
// The service is created with:
//   - 1024-dimensional vector index (default for bge-m3)
//   - Empty full-text index
//   - Reference to storage engine for data enrichment
//
// Call BuildIndexes() after creation to populate indexes from existing data.
//
// Example:
//
//	engine, _ := storage.NewMemoryEngine()
//	svc := search.NewService(engine, search.DefaultVectorDimensions, nil)
//
//	// Build indexes from all nodes
//	if err := svc.BuildIndexes(context.Background()); err != nil {
//		log.Fatal(err)
//	}
//
// Returns a new Service ready for indexing and searching.
//
// Example 1 - Basic Setup:
//
//	engine := storage.NewMemoryEngine()
//	svc := search.NewService(engine, search.DefaultVectorDimensions, nil)
//	defer svc.Close()
//
//	// Build indexes from existing nodes
//	if err := svc.BuildIndexes(ctx); err != nil {
//		log.Fatal(err)
//	}
//
//	// Now ready to search
//	results, _ := svc.Search(ctx, "machine learning", nil, nil)
//
// Example 2 - With Embedder Integration:
//
//	engine := storage.NewBadgerEngine("./data")
//	svc := search.NewService(engine, search.DefaultVectorDimensions, nil)
//
//	// Create embedder
//	embedder := embed.NewOllama(embed.DefaultOllamaConfig())
//
//	// Index documents with embeddings
//	for _, doc := range documents {
//		node := &storage.Node{
//			ID: storage.NodeID(doc.ID),
//			Labels: []string{"Document"},
//			Properties: map[string]any{
//				"title":   doc.Title,
//				"content": doc.Content,
//			},
//			Embedding: embedder.Embed(ctx, doc.Content),
//		}
//		engine.CreateNode(node)
//		svc.IndexNode(node)
//	}
//
// Example 3 - Real-time Indexing:
//
//	svc := search.NewService(engine, search.DefaultVectorDimensions, nil)
//
//	// Index as nodes are created
//	onCreate := func(node *storage.Node) {
//		if err := svc.IndexNode(node); err != nil {
//			log.Printf("Index failed: %v", err)
//		}
//	}
//
//	// Hook into storage engine
//	engine.OnNodeCreate(onCreate)
//
// ELI12:
//
// Think of NewService like building a library with two special catalogs:
//  1. A "similarity catalog" (vector index) - finds books that are LIKE what you want
//  2. A "keyword catalog" (fulltext index) - finds books with specific words
//
// When you search, the library assistant checks BOTH catalogs and shows you
// the books that appear in both lists first. That's hybrid search!
//
// Performance:
//   - Vector index: HNSW algorithm, O(log n) search
//   - Fulltext index: Inverted index, O(k + m) where k = unique terms, m = matches
//   - Memory: ~4KB per 1000-dim embedding + ~500 bytes per document
//
// Thread Safety:
//
//	Safe for concurrent searches from multiple goroutines.

// DefaultVectorDimensions is the embedding size used by NewService (e.g. bge-m3).
// Pass schema/query-derived dimensions to NewService when your model differs.
const DefaultVectorDimensions = 1024

// ServiceOptions configures database-specific search service resources.
type ServiceOptions struct {
	// RequireInitialBuild makes full search wait for a populated service by
	// returning ErrSearchIndexBuilding even before BuildIndexes starts.
	// Leave false for standalone services populated directly with IndexNode.
	RequireInitialBuild bool
	// MemoryPolicy is the existing database admission owner, shared with storage
	// and transports. Nil leaves application admission disabled; retained copies
	// still obey the already-applied Go runtime memory limit.
	MemoryPolicy *memory.Policy
	// SearchCursorMaxPageSize bounds pages when this service owns its registry.
	SearchCursorMaxPageSize int

	DatabaseID               string
	SearchResultCacheEntries int
	SearchResultCacheTTL     time.Duration
	BM25MemoryMaxBytes       int64
	VectorMemoryMaxBytes     int64
	MetadataMemoryMaxBytes   int64
	BM25StorageMode          string
	VectorStorageMode        string
	BM25StemmerID            string
	BM25Stemmer              *stemmer.Registration
}

// DefaultServiceOptions returns the standard service resource policy bound to
// databaseID. Callers can override individual fields before constructing a
// database-scoped Service.
func DefaultServiceOptions(databaseID string) ServiceOptions {
	return ServiceOptions{
		DatabaseID:               databaseID,
		SearchResultCacheEntries: 1000,
		SearchResultCacheTTL:     5 * time.Minute,
		BM25StorageMode:          "memory",
		VectorStorageMode:        "auto",
	}
}

// NewService creates a search service for the specified embedding dimensions
// and resource policy. Nil options use the default service policy.
func NewService(engine storage.Engine, dimensions int, options *ServiceOptions) *Service {
	analyzer := DefaultTextAnalyzer()
	if options != nil && options.BM25Stemmer != nil {
		analyzer = NewStemmedTextAnalyzer(*options.BM25Stemmer)
	}
	fulltextIndex := NewFulltextIndexV2WithAnalyzer(analyzer)
	var resultCache *searchResultCache
	defaults := DefaultServiceOptions("")
	cacheEntries := defaults.SearchResultCacheEntries
	cacheTTL := defaults.SearchResultCacheTTL
	cacheNamespace := defaults.DatabaseID
	bm25StorageMode := defaults.BM25StorageMode
	vectorStorageMode := defaults.VectorStorageMode
	if options != nil {
		cacheEntries = options.SearchResultCacheEntries
		cacheTTL = options.SearchResultCacheTTL
		cacheNamespace = options.DatabaseID
		bm25StorageMode = normalizeBM25StorageMode(options.BM25StorageMode)
		vectorStorageMode = normalizeVectorStorageMode(options.VectorStorageMode)
	}
	if envutil.GetBoolStrict(EnvSearchResultCacheEnabled, true) {
		resultCache = newSearchResultCache(max(cacheEntries, 1), cacheTTL)
		resultCache.Resize(cacheEntries)
	}
	svc := &Service{
		instance:                   serviceInstances.Add(1),
		engine:                     engine,
		vectorIndex:                NewVectorIndex(dimensions),
		bm25StorageMode:            bm25StorageMode,
		vectorStorageMode:          vectorStorageMode,
		indexCapacityByNode:        make(map[string]indexCapacityUsage),
		indexCapacityByEdge:        make(map[string]indexCapacityUsage),
		bm25Analyzer:               analyzer,
		minEmbeddingsForClustering: DefaultMinEmbeddingsForClustering,
		defaultMinSimilarity:       -1, // -1 = not set, use SearchOptions default
		nodeLabels:                 make(map[string][]string, 1024),
		nodeTypes:                  make(map[string]string, 1024),
		nodeNamedVector:            make(map[string]map[string]string, 1024),
		nodePropVector:             make(map[string]map[string]string, 1024),
		nodeChunkVectors:           make(map[string][]string, 1024),
		nodeChunkSpans:             make(map[string][]embeddingutil.ChunkSpan, 1024),
		edgeTypes:                  make(map[string]string, 1024),
		edgePropVector:             make(map[string]map[string][]float32, 1024),
		ivfpqOverlay:               newANNMutationOverlay(),
		hnswRebuildOverlay:         newANNMutationOverlay(),
		resultCache:                resultCache,
		cacheNamespace:             cacheNamespace,
	}
	svc.lifecycleCtx = svc.lifetimeWork.Context()
	svc.lifetimeWork.OnStop(svc.signalStop)
	svc.lifecycleCancel = svc.lifetimeWork.Cancel
	svc.savedFiles = &savedFiles{cipher: storage.NewSearchCheckpointCipher(engine, cacheNamespace, "saved-files"), logf: svc.logPrintf}
	fulltextIndex.savedFiles = svc.savedFiles
	svc.relationshipCipher = storage.NewSearchCheckpointCipher(engine, cacheNamespace, "relationship-vectors")
	svc.vectorMetadataCipher = storage.NewSearchCheckpointCipher(engine, cacheNamespace, "vector-metadata")
	svc.setFulltext(fulltextIndex)
	svc.completePolicy.Store(defaultCompleteContinuationPolicy())
	if options != nil {
		svc.buildRequired.Store(options.RequireInitialBuild)
		svc.memoryPolicy = options.MemoryPolicy
		svc.bm25MemoryMaxBytes = options.BM25MemoryMaxBytes
		svc.vectorMemoryMaxBytes = options.VectorMemoryMaxBytes
		svc.metadataMemoryMaxBytes = options.MetadataMemoryMaxBytes
		svc.continuationMaxPageSize = options.SearchCursorMaxPageSize
	}
	svc.ready.Store(false)
	svc.persistEnabled.Store(false)
	svc.buildPhase.Store("idle")
	svc.buildPhaseUnix.Store(time.Now().Unix())
	// Index master switches default to enabled — disabling is opt-in via
	// SetIndexFlags from the caller (typically getOrCreateSearchService after
	// consulting per-DB config).
	svc.bm25Enabled.Store(true)
	svc.vectorEnabled.Store(true)
	svc.runtimeStrategyTransitions.Store(envutil.GetBoolStrict("NORNICDB_VECTOR_RUNTIME_STRATEGY_TRANSITIONS_ENABLED", false))
	return svc
}

func normalizeBM25StorageMode(mode string) string {
	if strings.EqualFold(strings.TrimSpace(mode), "memory") {
		return "memory"
	}
	return "memory"
}

func normalizeVectorStorageMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "memory", "disk":
		return strings.ToLower(strings.TrimSpace(mode))
	default:
		return "auto"
	}
}

// IndexCapacityPolicy returns this service's restart-bound index resource policy.
func (s *Service) IndexCapacityPolicy() (bm25Max, vectorMax, metadataMax int64, bm25Storage, vectorStorage string) {
	if s == nil {
		return 0, 0, 0, "memory", "auto"
	}
	return s.bm25MemoryMaxBytes, s.vectorMemoryMaxBytes, s.metadataMemoryMaxBytes, s.bm25StorageMode, s.vectorStorageMode
}

// SetSearchResultCachePolicy applies a dynamic result-cache capacity and TTL.
func (s *Service) SetSearchResultCachePolicy(maxEntries int, ttl time.Duration) {
	if s == nil || s.resultCache == nil {
		return
	}
	s.resultCache.Resize(maxEntries)
	s.resultCache.SetTTL(ttl)
}

// SearchResultCachePolicy returns the live result-cache capacity and TTL.
func (s *Service) SearchResultCachePolicy() (maxEntries int, ttl time.Duration) {
	if s == nil || s.resultCache == nil {
		return 0, 0
	}
	s.resultCache.mu.Lock()
	defer s.resultCache.mu.Unlock()
	return s.resultCache.maxSize, s.resultCache.ttl
}

// SetRuntimeStrategyTransitionsEnabled controls whether live writes may schedule
// background vector strategy rebuilds, such as brute-force -> HNSW transitions.
// Explicit BuildIndexes/warmup calls can still build ANN structures when this is false.
func (s *Service) SetRuntimeStrategyTransitionsEnabled(enabled bool) {
	if s == nil {
		return
	}
	s.runtimeStrategyTransitions.Store(enabled)
}

// RuntimeStrategyTransitionsEnabled reports whether live write-triggered ANN
// strategy transitions are enabled.
func (s *Service) RuntimeStrategyTransitionsEnabled() bool {
	if s == nil {
		return false
	}
	return s.runtimeStrategyTransitions.Load()
}

// WarmFunc is the callback that EnsureWarm fires to request a synchronous
// build in the owner's long-lived context. The DB wires this at service
// creation time so the build is rooted in db.buildCtx (cancelled on DB
// close), independent of any caller's request context. Implementations
// MUST be idempotent — EnsureWarm uses its completion owner to fire it at most once
// per service lifetime, but the implementation is also free to be a no-op
// for already-warmed services as a defensive guard.
type WarmFunc func()

// SetLazyWarming marks this service as lazy-warmed and stores the WarmFunc
// callback that EnsureWarm uses to request the actual build. Call from
// the DB's getOrCreateSearchService when the resolved warming setting is
// "lazy" for the database. When called with lazy=false, the warm state is
// cleared (subsequent EnsureWarm calls become no-ops).
func (s *Service) SetLazyWarming(lazy bool, fn WarmFunc) {
	s.warmingLazy.Store(lazy)
	if fn != nil {
		s.warmFunc.Store(fn)
	}
}

// EnsureWarm triggers the lazy build (exactly once) and waits for it to
// finish. Safe to call from every read path — it's a fast no-op once the
// service is warm.
//
// Synchronization contract:
//   - Trigger fires at most once per service lifetime, in the OWNER'S
//     long-lived context (NOT the caller's). A caller whose ctx times out
//     while waiting returns ctx.Err() but the build continues so the next
//     reader finds the service warm.
//   - Concurrent first-readers wait on the same channel; only one fires
//     the trigger.
//   - When warmingLazy=false (eager) or the service is already fully built,
//     EnsureWarm returns immediately.
func (s *Service) EnsureWarm(ctx context.Context) error {
	if err := s.lifecycleCtx.Err(); err != nil {
		return err
	}
	if !s.warmingLazy.Load() || s.ready.Load() {
		return nil
	}
	done := s.warm.Done()
	select {
	case <-done:
		return nil
	default:
	}
	// This caller joins shared host-installed work with an independent lifetime.
	// Its reads cannot be attributed to this request; do not pretend the caller
	// invoked the shared callback or invent the background job's access count.
	if observer := queryprofile.FromContext(ctx); observer != nil {
		if fn, _ := s.warmFunc.Load().(WarmFunc); fn != nil {
			observer.UnobservedRead(ctx, "shared background search warmup", "")
		}
	}
	// Each first reader enrolls one joiner as service work. The first to run
	// executes the trigger; the others join that same completion.
	if !s.RunBackgroundTask(func() { s.warm.Do(s.runWarm) }) {
		return context.Canceled
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runWarm is the lazy warm build: the DB's WarmFunc in the service's own
// accepted work, not the caller's request.
func (s *Service) runWarm() error {
	fn, _ := s.warmFunc.Load().(WarmFunc)
	if fn == nil {
		// No trigger wired: complete so waiters return. IsReady() stays false.
		s.logPrintf("⚠️  Search: lazy trigger requested but WarmFunc is nil — completing warm")
		return nil
	}
	fn()
	return nil
}

// MarkReadyDisabled marks the service ready without doing any build work.
// Used when both BM25 and vector are disabled for this database — readiness
// probes (e.g. searchStatus.Ready) should report "ready" so callers don't
// perpetually see "building"; the search handler still 503s with
// search_disabled_for_database upstream of the readiness check.
//
// Note: vectorIndex is left as the empty VectorIndex from construction so
// the dozens of `s.vectorIndex.GetDimensions()` and similar calls don't
// panic. The flag guards in addVectorLocked, IndexNode, and the search
// path are what actually disable behaviour. Replacing fulltextIndex with
// the no-op stub is safe because the bm25Index interface is small and all
// call sites go through it.
// bm25IndexRef holds the live BM25 index for Service.fulltextRef.
type bm25IndexRef struct {
	index bm25Index
}

// fulltext returns the live BM25 index (nil when none is set).
func (s *Service) fulltext() bm25Index {
	if ref := s.fulltextRef.Load(); ref != nil {
		return ref.index
	}
	return nil
}

// loadFulltext gives service-owned checkpoint warnings the operator logger.
// Standalone index loads keep the public Load contract and its default logger.
func (s *Service) loadFulltext(path string) error {
	index := s.fulltext()
	if v2, ok := index.(*FulltextIndexV2); ok {
		return v2.load(path, s.loggerOrDefault())
	}
	return index.Load(path)
}

// setFulltext replaces the live BM25 index; concurrent readers see either the
// old or the new index, never a torn value.
func (s *Service) setFulltext(index bm25Index) {
	s.fulltextRef.Store(&bm25IndexRef{index: index})
}

func (s *Service) MarkReadyDisabled() {
	s.setFulltext(disabledBM25Index{})
	s.publishReady()
}

// SetIndexFlags configures whether BM25 and vector search are enabled for
// this service. Atomic flag swap only — does not tear down any in-memory
// or on-disk structures. Runtime teardown on a runtime flag flip lives in
// the admin API path (server_dbconfig.go) which calls ResetSearchService
// followed by getOrCreateSearchService, producing a freshly-configured
// service from scratch.
//
// Returns true if either flag changed value, so callers (typically just
// the construction path in getOrCreateSearchService) can observe whether
// the swap was a no-op.
func (s *Service) SetIndexFlags(bm25Enabled, vectorEnabled bool) (changed bool) {
	return s.orderIndexFlags(bm25Enabled, vectorEnabled)
}

// IndexRevision is a number that advances whenever what a search can return
// changes: a node or relationship is indexed or removed, an index is cleared
// or rebuilt, or the embedding space or index flags change. A cache of search
// results reads it before computing a result and keys the result by it, so
// the result is never served once a later change has completed (#945).
func (s *Service) IndexRevision() uint64 {
	if s == nil {
		return 0
	}
	return s.indexRevision.Load()
}

// serviceInstances numbers the services this process creates (Instance).
var serviceInstances atomic.Uint64

// Instance identifies this service among every one created in the process. A
// database whose search is reset gets a new service whose IndexRevision starts
// over, so a cache of search results keys by Instance and IndexRevision
// together.
func (s *Service) Instance() uint64 {
	if s == nil {
		return 0
	}
	return s.instance
}

// indexChanged advances IndexRevision. Call it after the change is applied,
// so a reader that sees the new revision also sees the change.
func (s *Service) indexChanged() {
	if s == nil {
		return
	}
	s.indexRevision.Add(1)
}

// BM25Enabled reports whether BM25 search is enabled for this service.
func (s *Service) BM25Enabled() bool { return s.bm25Enabled.Load() }

// VectorEnabled reports whether vector search is enabled for this service.
func (s *Service) VectorEnabled() bool { return s.vectorEnabled.Load() }

// FulltextDocCount returns the number of documents in the BM25 fulltext
// index. Used by tests and observability to confirm whether writes are
// actually landing in BM25 or being short-circuited by the disabled flag.
func (s *Service) FulltextDocCount() int {
	if s.fulltext() == nil {
		return 0
	}
	return s.fulltext().Count()
}

// IsReady reports whether the search indexes are fully built and ready.
func (s *Service) IsReady() bool {
	return s.ready.Load()
}

// BuildInProgress reports whether BuildIndexes is currently running. It is
// true until the build has published readiness or its failure.
func (s *Service) BuildInProgress() bool {
	return s.building.Load()
}

// GetBuildProgress returns current search build progress for status APIs.
func (s *Service) GetBuildProgress() BuildProgress {
	phase, _ := s.buildPhase.Load().(string)
	if phase == "" {
		phase = "idle"
	}
	processed := s.buildProcessed.Load()
	total := s.buildTotalNodes.Load()
	building := s.BuildInProgress()
	ready := s.IsReady()
	rate := 0.0
	eta := int64(-1)

	startUnix := s.buildStartedUnix.Load()
	if building && startUnix > 0 && processed > 0 {
		elapsed := time.Since(time.Unix(startUnix, 0)).Seconds()
		if elapsed > 0 {
			rate = float64(processed) / elapsed
			if total > processed && rate > 0 {
				eta = int64(float64(total-processed) / rate)
			}
		}
	}

	return BuildProgress{
		Ready:           ready,
		Building:        building,
		Phase:           phase,
		ProcessedNodes:  processed,
		UnreadableNodes: s.buildUnreadable.Load(),
		TotalNodes:      total,
		RateNodesPerSec: rate,
		ETASeconds:      eta,
	}
}

// CurrentStrategy returns the currently active vector search strategy label.
// Returns "unknown" until a vector pipeline has been initialized.
func (s *Service) CurrentStrategy() string {
	return s.currentPipelineStrategy().String()
}

func (s *Service) setBuildPhase(phase string) {
	s.buildPhase.Store(phase)
	s.buildPhaseUnix.Store(time.Now().Unix())
}

func (s *Service) resetANNForBuild() {
	resume := s.pauseHNSWBuild()
	defer resume()
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	s.publishVectorServing(func() {
		s.hnswMu.Lock()
		// Drop the pointer without clearing the old graph; readers that already
		// captured it can finish without contending with a reset we would discard.
		s.hnswIndex = nil
		s.hnswRebuildOverlay.Reset()
		s.hnswMu.Unlock()
		// Retire every derived source under the same publication boundary;
		// no pipeline can be cached between the individual retirements.
		s.clusterStateMu.Lock()
		s.mu.Lock()
		s.retireClusterGeneration(emptyClusterIndex)
		s.mu.Unlock()
		s.clusterStateMu.Unlock()
		s.ivfpqMu.Lock()
		s.ivfpqIndex = nil
		s.ivfpqOverlay.Reset()
		s.ivfpqMu.Unlock()
		s.cacheDerivedVectorPipelineLocked(nil)
	}, false)
}

// SetGPUManager enables GPU acceleration for exact brute-force vector search.
//
// This is independent from k-means clustering. When enabled, the vector pipeline
// may choose GPU brute-force search (exact) for datasets where it outperforms HNSW.
// The GPU copy of the vectors is built when that strategy is first chosen
// (ensureGPUIndexSynced), not here: outside NORNICDB_VECTOR_GPU_BRUTE_MIN_N..MAX_N
// it is never used, and it holds every vector in host and GPU memory.
func (s *Service) SetGPUManager(manager *gpu.Manager) {
	s.publishVectorServing(func() {
		s.mu.Lock()
		defer s.mu.Unlock()

		s.gpuManager = manager
		if s.servingGPUIndex() != nil {
			s.servingGPUIndex().Clear()
			s.gpuEmbeddingIndex = nil
		}
	}, true)
}

// EnableClustering enables GPU k-means clustering for accelerated vector search.
//
// Performance Improvements (Real-World Benchmarks):
//   - 2,000 embeddings: ~14% faster (61ms vs 65ms avg)
//   - 4,500 embeddings: ~26% faster (35ms vs 47ms avg)
//   - 10,000+ embeddings: 10-50x faster (scales with dataset size)
//
// The speedup increases with dataset size as the cluster-based search
// avoids comparing against all vectors.
//
// Parameters:
//   - gpuManager: GPU manager for acceleration (can be nil for CPU-only)
//   - numClusters: Number of k-means clusters (0 for auto based on dataset size)
//
// Call this BEFORE BuildIndexes(), then call TriggerClustering() after indexing.
//
// Example:
//
//	gpuManager, _ := gpu.NewManager(nil)
//	svc.EnableClustering(gpuManager, 100) // 100 clusters
//	svc.BuildIndexes(ctx)
//	svc.TriggerClustering(ctx) // Run k-means
func (s *Service) EnableClustering(gpuManager *gpu.Manager, numClusters int) {
	// The replacement is one admission-boundary section; the new index's
	// population is then reconciled with the canonical store, each vector
	// read from the store as it is admitted, so a vector written or removed
	// in between is neither lost nor resurrected.
	s.indexMu.Lock()
	replaced := s.replaceClusterIndex(gpuManager, numClusters)
	s.indexMu.Unlock()
	if !replaced {
		return
	}
	s.publishClusterServing()
	s.reconcileClusterPopulation(s.EmbeddingCount())
}

// replaceClusterIndex installs a new cluster index for EnableClustering (a
// cluster-state change: clusterStateMu, then mu).
func (s *Service) replaceClusterIndex(gpuManager *gpu.Manager, numClusters int) bool {
	s.clusterStateMu.Lock()
	defer s.clusterStateMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()

	// A closed service installs no cluster index again.
	if s.lifecycleCtx.Err() != nil {
		return false
	}
	// If clustering is already enabled, only rebuild when switching CPU<->GPU.
	if s.clusterEnabled && s.currentClusterIndex() != nil {
		requestGPU := gpuManager != nil && gpuManager.IsEnabled()
		if s.clusterUsesGPU == requestGPU {
			return false
		}
	}

	// Cluster count: env override, else 0 = auto from dataset size at trigger time (sqrt(n/2), clamped).
	envK := envutil.GetInt("NORNICDB_KMEANS_NUM_CLUSTERS", 0)
	if envK > 0 {
		numClusters = envK
	} else if numClusters <= 0 {
		numClusters = 0 // Auto: gpu.optimalK(n) when TriggerClustering runs
	}
	autoK := numClusters <= 0

	// Max iterations is a cap; clustering stops when assignments stop changing (early convergence).
	// Default 5 prioritizes startup/build speed; override via NORNICDB_KMEANS_MAX_ITERATIONS.
	maxIter := envutil.GetInt("NORNICDB_KMEANS_MAX_ITERATIONS", 5)
	if maxIter < 5 {
		maxIter = 5
	}
	if maxIter > 500 {
		maxIter = 500
	}
	kmeansConfig := &gpu.KMeansConfig{
		NumClusters:   numClusters,
		AutoK:         autoK,
		MaxIterations: maxIter,
		Tolerance:     0.001,
		InitMethod:    "kmeans++",
	}

	// Use the same dimensions as the vector index (no hardcoded fallback)
	if s.vectorIndex == nil {
		s.logPrintf("[K-MEANS] ⚠️ Cannot enable clustering: vector index not initialized")
		return false
	}
	dimensions := s.vectorIndex.dimensions
	embConfig := gpu.DefaultEmbeddingIndexConfig(dimensions)

	// The replaced index's generation retires with it.
	s.retireClusterGeneration(func(*gpu.ClusterIndex) *gpu.ClusterIndex {
		return gpu.NewClusterIndex(gpuManager, embConfig, kmeansConfig)
	})
	s.clusterEnabled = true
	s.clusterCount = numClusters
	s.clusterUsesGPU = gpuManager != nil && gpuManager.IsEnabled()

	mode := "CPU"
	if gpuManager != nil {
		mode = "GPU"
	}
	clusterDesc := fmt.Sprintf("%d", numClusters)
	if autoK {
		clusterDesc = "auto"
	}
	s.logPrintf("[K-MEANS] ✅ Clustering ENABLED | mode=%s clusters=%s max_iter=%d init=%s",
		mode, clusterDesc, kmeansConfig.MaxIterations, kmeansConfig.InitMethod)
	return true
}

// DefaultMinEmbeddingsForClustering is the default minimum number of embeddings
// needed before k-means clustering provides any benefit. Below this threshold,
// the default non-clustered vector strategy avoids cluster overhead.
//
// This value can be overridden per-service using SetMinEmbeddingsForClustering().
//
// Performance Scaling (Real-World Benchmarks):
//   - <1000 embeddings: Clustering overhead > speedup benefit
//   - 2,000 embeddings: ~14% faster with clustering
//   - 4,500 embeddings: ~26% faster with clustering
//   - 10,000+ embeddings: 10-50x faster with clustering
//
// Tuning Guidelines:
//   - 1000 (default): Safe for most workloads, proven performance benefit
//   - 500-1000: Use for latency-sensitive apps (14-26% speedup range)
//   - 100-500: Testing or small datasets (verify clustering works)
//   - 2000+: Very large datasets (maximize speedup, delay until more data)
//
// Environment Variable: NORNICDB_KMEANS_MIN_EMBEDDINGS (overrides default)
const DefaultMinEmbeddingsForClustering = 1000

// fulltextBuildBatchSize caps the rows held by one fulltext build batch.
const fulltextBuildBatchSize = 5000

// fulltextIndexChunkSize controls cancellability granularity during BuildIndexes.
// Large IndexBatch calls can run for a long time (especially BM25 v2), so we split
// batch writes into smaller chunks and check ctx between chunks.
const fulltextIndexChunkSize = 250

// buildIndexPersistInterval removed: we no longer checkpoint persist during BuildIndexes
// because the append-only vector store can be rebuilt from .vec on resume.

// clusterBackfillChunk bounds how long one backfill step holds the admission
// boundary.
const clusterBackfillChunk = 5000

// reconcileClusterPopulation brings the cluster index's population in line
// with the canonical vector store (file-backed or in-memory) when their counts
// differ (e.g. clustering enabled after the vectors were built, or a build
// that reloaded the store): vectors the index lacks or holds stale are
// admitted, and entries the store no longer holds are retired. Only IDs are
// listed outside the admission boundary; each vector is read from the store
// when it is admitted (admitClusterVectorsLocked, under indexMu), so a write
// or removal made after the listing is never overwritten or resurrected.
// Callers hold neither indexMu nor s.mu.
func (s *Service) reconcileClusterPopulation(targetCount int) {
	s.mu.RLock()
	clusterIndex := s.currentClusterIndex()
	vfs := s.vectorFileStore
	vi := s.vectorIndex
	s.mu.RUnlock()
	if clusterIndex == nil || clusterIndex.Count() == targetCount {
		return
	}
	var ids []string
	switch {
	case vfs != nil:
		ids = vfs.IDs()
	case vi != nil:
		vi.mu.RLock()
		ids = make([]string, 0, len(vi.vectors))
		for id, vec := range vi.vectors {
			if len(vec) > 0 {
				ids = append(ids, id)
			}
		}
		vi.mu.RUnlock()
	}
	listed := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		listed[id] = struct{}{}
	}
	for _, id := range clusterIndex.NodeIDs() {
		if _, ok := listed[id]; !ok {
			ids = append(ids, id)
		}
	}
	for start := 0; start < len(ids); start += clusterBackfillChunk {
		end := min(start+clusterBackfillChunk, len(ids))
		s.indexMu.Lock()
		s.admitClusterVectorsLocked(ids[start:end])
		s.indexMu.Unlock()
	}
	s.logPrintf("[K-MEANS] 🔍 Reconciled cluster index with the vector store (target=%d → count=%d)", targetCount, clusterIndex.Count())
}

// TriggerClustering runs k-means clustering on all indexed embeddings.
// Stops promptly when ctx is cancelled (e.g. process shutdown).
// Only one run executes at a time per service; if clustering is already in progress,
// returns nil immediately (debounced).
//
// Trigger Policies:
//   - After bulk loads: Automatically called after BuildIndexes() completes
//   - Periodic clustering: Background timer runs clustering at regular intervals
//   - Manual trigger: Call this after bulk data loading to enable k-means routing
//
// Once clustering completes, the vector search pipeline automatically uses
// KMeansCandidateGen for candidate generation, providing significant speedup
// for very large datasets (N > 100K).
//
// Returns nil (not error) if there are too few embeddings - clustering will
// be skipped silently and the default non-clustered vector strategy is used.
// Returns error only if clustering is not enabled or fails unexpectedly.
func (s *Service) TriggerClustering(ctx context.Context) error {
	ctx, finishRead, err := s.beginRead(ctx)
	if err != nil {
		return err
	}
	defer finishRead()
	s.rLockBuildInOrder()
	defer s.buildMu.RUnlock()
	return s.triggerClustering(ctx, nil)
}

// triggerClustering runs with the base operation already owned, either by
// BuildIndexes or the public TriggerClustering wrapper. Both provide a nonnil
// owned context; nil normalization belongs to their entry boundaries. lexicalReady, when
// set, makes the served fulltext available before the generation's lexical
// state is derived (see buildClusterGeneration).
func (s *Service) triggerClustering(ctx context.Context, lexicalReady func() error) error {
	if !s.kmeansInProgress.CompareAndSwap(false, true) {
		s.logPrintf("[K-MEANS] ⏭️  SKIPPED | reason=already_running")
		return nil
	}
	defer s.kmeansInProgress.Store(false)

	s.mu.RLock()
	clusterIndex := s.currentClusterIndex()
	threshold := s.minEmbeddingsForClustering
	s.mu.RUnlock()

	if clusterIndex == nil {
		s.logPrintf("[K-MEANS] ❌ SKIPPED | reason=not_enabled")
		return localizedError(localization.SearchClusteringNotEnabled(), nil)
	}

	if threshold <= 0 {
		threshold = DefaultMinEmbeddingsForClustering
	}
	// Use canonical total from vector store so threshold and logs match reality (e.g. 917K not 733K).
	totalCount := s.EmbeddingCount()
	if totalCount < threshold {
		s.logPrintf("[K-MEANS] ⏭️  SKIPPED | embeddings=%d threshold=%d reason=too_few_embeddings",
			totalCount, threshold)
		return nil
	}

	// Reconcile the cluster index with the store so k-means runs on the
	// canonical population when the cluster index was lagging.
	s.reconcileClusterPopulation(totalCount)
	embeddingCount := clusterIndex.Count()
	if embeddingCount < totalCount {
		s.logPrintf("[K-MEANS] ⚠️  Cluster index has %d embeddings (store has %d); clustering with %d",
			embeddingCount, totalCount, embeddingCount)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	s.applyBM25SeedHints()
	// Record admissions from before the snapshot until installation; a run
	// that installs nothing stops recording on return.
	s.openClusterStaging()
	defer s.closeClusterStaging()
	s.logPrintf("[K-MEANS] 🔄 STARTING | embeddings=%d", totalCount)
	startTime := time.Now()

	clustering, err := clusterIndex.ComputeClustering(ctx)
	if err != nil {
		if ctx.Err() != nil {
			s.logPrintf("[K-MEANS] ⏹️  CANCELLED | embeddings=%d (shutdown)", totalCount)
			return err
		}
		s.logPrintf("[K-MEANS] ❌ FAILED | embeddings=%d error=%v", totalCount, err)
		return localizedError(localization.SearchClusteringFailed(err), err)
	}
	if clustering == nil {
		return nil
	}

	elapsed := time.Since(startTime)
	// Graphs built from persisted files belong to the generation those files
	// describe; a new k-means generation builds its own.
	gen, err := s.buildClusterGeneration(ctx, clusterIndex, clustering, nil, lexicalReady)
	if err != nil {
		return err
	}
	if err := s.publishClusterGeneration(ctx, clusterPublication{generation: gen}); err != nil {
		if errors.Is(err, errClusterGenerationSuperseded) {
			s.logPrintf("[K-MEANS] ⏭️  DISCARDED | embeddings=%d reason=cluster_index_replaced", totalCount)
			return nil
		}
		return err
	}
	stats := clusterIndex.ClusterStats()
	s.logPrintf("[K-MEANS] ✅ COMPLETE | clusters=%d embeddings=%d iterations=%d duration=%v avg_cluster_size=%.1f",
		stats.NumClusters, stats.EmbeddingCount, stats.Iterations, elapsed, stats.AvgClusterSize)

	return nil
}

// buildClusterGeneration builds everything derived from clustering (when
// enabled, IVF-HNSW graphs; then lexical terms) outside the owner's locks;
// publishClusterGeneration then makes it current. Lexical terms are derived
// from the fulltext index the service serves: lexicalReady, when set, makes
// it available first (a persistent build drops BM25 from memory while the
// graphs are built and reloads it here).
func (s *Service) buildClusterGeneration(ctx context.Context, clusterIndex *gpu.ClusterIndex, clustering *gpu.Clustering, persisted *ivfHNSWManifest, lexicalReady func() error) (*clusterGeneration, error) {
	var graphs map[int]*HNSWIndex
	if envutil.GetBoolStrict("NORNICDB_VECTOR_IVF_HNSW_ENABLED", false) {
		built, err := s.buildClusterHNSWIndexes(ctx, clustering, persisted)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			s.logPrintf("[IVF-HNSW] ⚠️  build skipped: %v", err)
		}
		graphs = built
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if lexicalReady != nil {
		if err := lexicalReady(); err != nil {
			return nil, err
		}
	}
	terms := make(map[int]*clusterTerms, clustering.NumClusters())
	for cluster := 0; cluster < clustering.NumClusters(); cluster++ {
		if t := s.deriveClusterTerms(clustering.MemberIDs(cluster)); t != nil {
			terms[cluster] = t
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return newClusterGeneration(clusterIndex, clustering, graphs, terms), nil
}

// ivfHNSWBuildHook, set by tests only, runs when the graphs of a replacement
// cluster generation start building.
var ivfHNSWBuildHook func()

// buildClusterHNSWIndexes builds one graph per cluster of clustering, empty
// clusters included, so every cluster the generation can route to has a graph.
// A restored generation loads the graphs of the persisted generation it was
// derived from (persisted) where they are valid, then brings each to the
// cluster's members and the configured policy. These graphs are private to
// the generation until it is published.
func (s *Service) buildClusterHNSWIndexes(ctx context.Context, clustering *gpu.Clustering, persisted *ivfHNSWManifest) (map[int]*HNSWIndex, error) {
	s.mu.RLock()
	clusterUsesGPU := s.clusterUsesGPU
	s.mu.RUnlock()
	if clusterUsesGPU {
		s.logPrintf("[IVF-HNSW] ⏭️  SKIPPED | reason=gpu_cluster_routing_enabled")
		return nil, nil
	}
	if ivfHNSWBuildHook != nil {
		ivfHNSWBuildHook()
	}

	dims := s.VectorIndexDimensions()
	if dims <= 0 {
		return nil, localizedError(localization.SearchVectorIndexUnavailable(), nil)
	}
	vectorLookup := s.getVectorLookup()

	numClusters := clustering.NumClusters()
	if numClusters <= 0 {
		return nil, localizedError(localization.SearchNoClusters(), nil)
	}

	config := s.hnswConfig()
	rebuilt := make(map[int]*HNSWIndex, numClusters)
	s.logPrintf("[IVF-HNSW] 🔨 Building per-cluster HNSW: %d clusters (min size %d)", numClusters, 1)
	const ivfProgressInterval = 50 // log every N clusters built
	var builtCount int
	for cid := 0; cid < numClusters; cid++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		memberIDs := clustering.MemberIDs(cid)
		// Try loading the persisted generation's graph first, only when
		// persistence is enabled.
		var idx *HNSWIndex
		if persisted != nil && len(memberIDs) > 0 && s.persistEnabled.Load() && vectorLookup != nil {
			loaded, _ := persisted.loadCluster(cid, vectorLookup, config.rowsSealed)
			// A graph saved without coordinate fingerprints cannot tell which
			// members moved since; it is rebuilt rather than trusted.
			if loaded != nil && loaded.GetDimensions() == dims && loaded.fingerprints != nil {
				alignGraph(loaded, memberIDs, vectorLookup)
				if err := loaded.SetQuantization(ctx, config.Quantization); err != nil {
					return nil, err
				}
				idx = loaded
			}
		}
		if idx == nil {
			idx = NewHNSWIndex(dims, config)
			idx.SetVectorLookup(vectorLookup)
			idx.trackFingerprints()
			for _, id := range memberIDs {
				vec, ok := vectorLookup(id)
				if !ok || len(vec) == 0 {
					continue
				}
				_ = idx.Add(id, vec)
			}
			builtCount++
			if builtCount%ivfProgressInterval == 0 {
				s.logPrintf("[IVF-HNSW] 🔨 Progress: %d cluster HNSW indexes built (cluster id %d)", builtCount, cid+1)
			}
		}
		rebuilt[cid] = idx
	}
	s.logPrintf("[IVF-HNSW] 🔨 Built %d cluster HNSW indexes", len(rebuilt))
	return rebuilt, nil
}

// alignGraph makes a loaded (still private) graph hold exactly members: other
// entries (of other clusters) are removed, missing members added with their
// canonical vectors.
func alignGraph(graph *HNSWIndex, members []string, lookup VectorLookup) {
	want := make(map[string]struct{}, len(members))
	for _, id := range members {
		want[id] = struct{}{}
	}
	for _, id := range graph.liveIDs() {
		if _, ok := want[id]; !ok {
			graph.Remove(id)
		}
		delete(want, id)
	}
	missing := make([]string, 0, len(want))
	for id := range want {
		missing = append(missing, id)
	}
	sort.Strings(missing)
	for _, id := range missing {
		if vec, ok := lookup(id); ok && len(vec) > 0 {
			_ = graph.Add(id, vec)
		}
	}
}

// ClusteringInProgress returns true if k-means is currently running for this service.
// Used to debounce timer ticks and avoid starting a second run while one is in progress.
func (s *Service) ClusteringInProgress() bool {
	return s.kmeansInProgress.Load()
}

// IsClusteringEnabled returns true if GPU clustering is enabled.
func (s *Service) IsClusteringEnabled() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clusterEnabled && s.currentClusterIndex() != nil
}

// SetMinEmbeddingsForClustering sets the minimum number of embeddings required
// before k-means clustering is triggered. Below this threshold, the default
// non-clustered vector strategy is used to avoid cluster overhead.
//
// This should be called BEFORE TriggerClustering() to take effect.
//
// Parameters:
//   - threshold: Minimum embeddings (must be > 0, default: 1000)
//
// Tuning Guidelines:
//   - 1000 (default): Safe for most workloads
//   - 500-1000: Latency-sensitive applications with moderate data
//   - 100-500: Testing or small datasets
//   - 2000+: Very large datasets, delay clustering until more data arrives
//
// Example:
//
//	svc := search.NewService(engine, search.DefaultVectorDimensions, nil)
//	svc.SetMinEmbeddingsForClustering(500) // Lower threshold for faster clustering
//	svc.EnableClustering(gpuManager, 100)
//	svc.BuildIndexes(ctx)
//	svc.TriggerClustering(ctx) // Will cluster if >= 500 embeddings
func (s *Service) SetMinEmbeddingsForClustering(threshold int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if threshold > 0 {
		s.minEmbeddingsForClustering = threshold
	}
}

// GetMinEmbeddingsForClustering returns the current minimum embeddings threshold.
func (s *Service) GetMinEmbeddingsForClustering() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.minEmbeddingsForClustering <= 0 {
		return DefaultMinEmbeddingsForClustering
	}
	return s.minEmbeddingsForClustering
}

// SetDefaultMinSimilarity sets the default minimum cosine similarity threshold for vector search.
// Apple Intelligence embeddings produce scores in 0.2-0.8 range, bge-m3/mxbai produce 0.7-0.99.
// Default: 0.0 (let RRF ranking handle relevance filtering)
func (s *Service) SetDefaultMinSimilarity(threshold float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.defaultMinSimilarity = threshold
}

// GetDefaultMinSimilarity returns the configured minimum similarity threshold.
func (s *Service) GetDefaultMinSimilarity() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.defaultMinSimilarity
}

// SetFulltextIndexPath sets the path for persisting the BM25 fulltext index.
// When both fulltext and vector paths are set, BuildIndexes() will try to load both;
// reuse requires matching source/projection certificates and build settings.
func (s *Service) SetFulltextIndexPath(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fulltextIndexPath = path
}

// SetVectorIndexPath sets the path for persisting the vector index.
// When both fulltext and vector paths are set, BuildIndexes() will try to load both;
// reuse requires matching source/projection certificates and build settings.
func (s *Service) SetVectorIndexPath(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.vectorIndexPath = path
}

// SetHNSWIndexPath sets the path for persisting the HNSW index.
// When set with persist search indexes, the HNSW index is saved after build/warmup and
// loaded on startup so the full graph does not need to be rebuilt from vectors.
func (s *Service) SetHNSWIndexPath(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hnswIndexPath = path
}

// SetPersistenceEnabled controls whether index persistence is allowed.
// When false, all persist paths (debounced writes, build checkpoints, and shutdown flush)
// are treated as no-ops even if index paths are configured.
func (s *Service) SetPersistenceEnabled(enabled bool) {
	// The build reads persistence and owns the vector source it closes, so a
	// change during a build takes effect in the build sequence, after the
	// build's own saves.
	s.orderWithBuildEnd(func() { s.setPersistenceEnabledNow(enabled) })
}

func (s *Service) setPersistenceEnabledNow(enabled bool) {
	s.persistEnabled.Store(enabled)
	if enabled {
		return
	}
	// orderWithBuildEnd owns base-build admission: live calls hold a read
	// lock and queued calls run under the build's existing write lock.
	s.persistMu.Lock()
	if s.persistTimer != nil {
		s.persistTimer.Stop()
		s.persistTimer = nil
	}
	s.persistMu.Unlock()
	resume := s.pauseHNSWBuild()
	defer resume()
	s.persistRunMu.Lock()
	s.indexMu.Lock()
	s.mu.Lock()
	s.closeVectorFileStoreLocked()
	s.mu.Unlock()
	s.indexMu.Unlock()
	s.cleanupPopulationArtifacts(true)
	s.persistRunMu.Unlock()
}

// Closed reports whether Close was called (its background workers stopped
// and its file-backed vector store released).
func (s *Service) Closed() bool {
	return s != nil && s.lifecycleCtx.Err() != nil
}

// Close stops search-service background workers and releases file-backed vector resources.
// It is safe to call more than once. Owners that open the database again call
// BeginShutdownSaving first, so that the indexes are saved before they are released.
func (s *Service) Close() error {
	if s == nil {
		return nil
	}
	s.lifetimeWork.BeginStop(s.closeResources)
	return s.lifetimeWork.JoinStopped()
}

// signalStop is the service's stop signal, run when its owner is cancelled:
// it retires construction and stops the producers' timers so accepted work
// can return.
func (s *Service) signalStop() error {
	s.pauseHNSWBuild() // Service shutdown permanently retires construction.
	s.continuationMu.Lock()
	continuation, owned := s.continuationRegistry, s.continuationOwned
	s.continuationRegistry = nil
	s.continuationOwned = false
	s.continuationMu.Unlock()
	if continuation != nil && owned {
		continuation.Close()
	}

	s.persistMu.Lock()
	if s.persistTimer != nil {
		s.persistTimer.Stop()
		s.persistTimer = nil
	}
	s.persistMu.Unlock()

	s.strategyTransitionMu.Lock()
	if s.strategyTransitionTimer != nil {
		s.strategyTransitionTimer.Stop()
		s.strategyTransitionTimer = nil
	}
	s.strategyTransitionPending = strategyModeUnknown
	s.strategyTransitionMu.Unlock()
	return nil
}

// closeResources is the owner's dispose: it runs once, after every accepted
// read, build and timer callback actually returned.
func (s *Service) closeResources() error {
	if s.saveAtStop.Load() {
		s.saveForNextStart()
	}
	s.fulltextDocumentsMu.Lock()
	if s.fulltextDocuments != nil {
		s.fulltextDocuments.cache.Close()
		s.fulltextDocuments.retireDocuments()
	}
	s.fulltextDocumentsMu.Unlock()
	relationshipErr := s.joinRelationshipIndex()

	// Join the exclusive base build without excluding derived operations.
	// indexMu below serializes retirement with their final publications.
	s.buildMu.RLock()
	defer s.buildMu.RUnlock()
	s.persistRunMu.Lock()
	s.indexMu.Lock()
	// The cluster generation and index retire through the owner, leaving no
	// index: a clustering finishing later is superseded, admissions find no
	// index, and the index's native GPU buffers are released once the last
	// query holding it finishes.
	s.clusterStateMu.Lock()
	s.mu.Lock()
	s.closeVectorFileStoreLocked()
	s.retireClusterGeneration(nil)
	s.mu.Unlock()
	s.clusterStateMu.Unlock()
	s.indexMu.Unlock()
	s.cleanupPopulationArtifacts(true)
	s.persistRunMu.Unlock()
	s.publishClusterServing()
	return errors.Join(relationshipErr, s.lifetimeWork.Err())
}

// schedulePersist schedules a write of BM25 and vector indexes to disk after an idle delay.
// Called after IndexNode/RemoveNode when paths are set; resets the timer on each mutation
// so we only write after activity settles. No-ops during BuildIndexes (we save at end there).
// Delay is NORNICDB_SEARCH_INDEX_PERSIST_DELAY_SEC (default 30).
func (s *Service) schedulePersist() {
	if !s.persistEnabled.Load() || !s.populationCanPersist() {
		return
	}
	if s.buildInProgress.Load() {
		return
	}
	s.mu.RLock()
	ftPath := s.fulltextIndexPath
	vPath := s.vectorIndexPath
	s.mu.RUnlock()
	if ftPath == "" || vPath == "" {
		return
	}

	delay := envDurationSec("NORNICDB_SEARCH_INDEX_PERSIST_DELAY_SEC", 30)
	if delay <= 0 {
		delay = 30 * time.Second
	}

	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	if s.persistTimer != nil {
		s.persistTimer.Stop()
		s.persistTimer = nil
	}
	s.persistTimer = s.AfterFunc(delay, func() {
		s.persistMu.Lock()
		s.persistTimer = nil
		s.persistMu.Unlock()
		s.runPersistWithContext(s.lifecycleCtx)
	})
}

// persistBaseIndexes saves the BM25 and vector indexes before HNSW construction.
// The no-copy BM25 checkpoint holds the index read lock during encoding.
// Readers can continue and writers resume before the file is synced.
func (s *Service) persistBaseIndexes() error {
	if !s.persistEnabled.Load() {
		return nil
	}
	s.persistRunMu.Lock()
	defer s.persistRunMu.Unlock()
	if !s.persistEnabled.Load() || !s.populationMaySave() {
		return nil
	}
	s.mu.RLock()
	ftPath, vPath, hnswPath := s.persistencePathsLocked()
	vfs := s.vectorFileStore
	s.mu.RUnlock()
	if ftPath == "" && vPath == "" && hnswPath == "" {
		return nil
	}
	var persistErr error
	if ftPath != "" {
		if err := s.saveFulltext(ftPath, s.fulltextRebuilt.Load(), s.fulltext().SaveNoCopy); err != nil {
			persistErr = fmt.Errorf("save BM25 index: %w", err)
		}
	}
	// The graph over the vectors is built after this.
	persistErr = errors.Join(persistErr, s.persistVectorStoreBackground(vPath, "", vfs))
	s.persistSearchBuildSettings(ftPath, vPath, hnswPath)
	return persistErr
}

func (s *Service) runPersist() {
	s.runPersistWithContext(context.Background())
}

func (s *Service) runPersistWithContext(ctx context.Context) {
	if !s.persistEnabled.Load() {
		return
	}
	if err := ctx.Err(); err != nil {
		return
	}
	// The graph is saved with all its links. Making them can take long, so it
	// comes before persistRunMu, which a clear and a settings change wait for.
	s.linkServingGraph(ctx)
	s.persistRunMu.Lock()
	defer s.persistRunMu.Unlock()
	if !s.persistEnabled.Load() || !s.populationMaySave() {
		return
	}
	if err := ctx.Err(); err != nil {
		return
	}
	s.mu.RLock()
	ftPath, vPath, hnswPath := s.persistencePathsLocked()
	vfs := s.vectorFileStore
	s.mu.RUnlock()
	if ftPath == "" && vPath == "" && hnswPath == "" {
		return
	}
	if s.population.work == nil {
		s.population.saveFailed = false // this save writes again what an earlier one could not
	}
	for _, writer := range s.persistWriters(ftPath, vPath, hnswPath, vfs) {
		if err := ctx.Err(); err != nil {
			return
		}
		writer.run(ctx)
		savedFileStep("saved " + writer.name)
	}
	s.persistSearchBuildSettings(ftPath, vPath, hnswPath)
	savedFileStep("saved settings")
	s.completeSavedRecord()
}

type persistWriter struct {
	name string
	run  func(context.Context)
}

func (s *Service) persistWriters(fulltextPath, vectorPath, hnswPath string, vfs *VectorFileStore) []persistWriter {
	return []persistWriter{
		{
			name: "bm25",
			run: func(context.Context) {
				s.persistBM25Background(fulltextPath)
			},
		},
		{
			name: "vector_store",
			run: func(context.Context) {
				_ = s.persistVectorStoreBackground(vectorPath, hnswPath, vfs) // recorded there
			},
		},
		{
			name: "hnsw",
			run: func(context.Context) {
				// A graph over a vector file is saved with it.
				if vectorPath == "" || vfs == nil {
					s.persistHNSWBackground(hnswPath)
				}
			},
		},
		{
			name: "ivf_hnsw",
			run: func(ctx context.Context) {
				s.persistIVFHNSWBackground(ctx, hnswPath)
			},
		},
		{
			name: "ivfpq",
			run: func(context.Context) {
				s.persistIVFPQBackground(vectorPath, hnswPath)
			},
		},
	}
}

func (s *Service) persistBM25Background(fulltextPath string) {
	// BM25: skip full rewrite during BuildIndexes checkpoints (avoids rewriting a multi-GB file every 50k nodes).
	// Vector store is append-only (.vec); we only rewrite small .meta at checkpoint. BM25 is written once at end of build.
	if fulltextPath == "" || s.buildInProgress.Load() {
		return
	}
	s.recordSaveOutcome("BM25 save", s.saveFulltext(fulltextPath, false, s.fulltext().Save))
}

// saveFulltext saves the text index to path with save, unless its file is known
// to hold it already; rebuilt says that it does not.
func (s *Service) saveFulltext(path string, rebuilt bool, save func(string) error) error {
	if !rebuilt && !s.fulltext().IsDirty() {
		s.logPrintf("📇 Persist: BM25 skip (unchanged)")
		return nil
	}
	s.logPrintf("📇 Persist: saving BM25 to %s...", path)
	err := s.withdrawSourceStamp()
	if err == nil {
		err = save(path)
	}
	if err != nil {
		s.logPrintf("⚠️ Background persist: failed to save BM25 index to %s: %v", path, err)
		return err
	}
	s.logPrintf("📇 Background persist: BM25 index saved to %s", path)
	return nil
}

// persistVectorStoreBackground saves the vectors and, when hnswPath is set, the
// graph over them. It records a failure as an outcome of the service and returns
// it to a build, which fails with it.
func (s *Service) persistVectorStoreBackground(vectorPath, hnswPath string, vfs *VectorFileStore) error {
	if vectorPath == "" {
		return nil
	}
	if vfs == nil {
		s.logPrintf("⚠️ Persist: vector file store unavailable; skipping vector persist")
		return nil
	}
	s.logPrintf("📇 Persist: syncing %s.vec and saving %s.meta...", vectorPath, vectorPath)
	var failed error
	if err := vfs.Sync(); err != nil {
		s.recordSaveOutcome("vector store sync", err)
		failed = fmt.Errorf("sync vector file store: %w", err)
	}
	if err := s.saveVectorStore(vfs, hnswPath); err != nil {
		s.recordSaveOutcome("vector store save", err)
		s.logPrintf("⚠️ Background persist: failed to save vector file store to %s: %v", vectorPath, err)
		return errors.Join(failed, fmt.Errorf("save vector file store: %w", err))
	}
	s.logPrintf("📇 Background persist: vector file store synced; meta saved to %s.meta", vectorPath)
	return failed
}

// saveVectorStore saves the vectors with the associations and, when hnswPath is
// set, the graph of the same turn of indexMu. Writers wait for the capture only,
// not for the disk. Publish the graph through the store's saved-file writer
// after the vectors. A restart between publications rejects the old generation.
func (s *Service) saveVectorStore(vfs *VectorFileStore, hnswPath string) error {
	s.indexMu.RLock()
	s.mu.RLock()
	vfs.SetNodeQueryMetadataWithTypes(s.nodeLabels, s.nodeTypes, s.nodeNamedVector, s.nodePropVector, s.nodeChunkVectors)
	s.mu.RUnlock()
	capture, err := vfs.captureCheckpoint()
	var graph *hnswIndexSnapshot
	if err == nil && hnswPath != "" {
		graph = s.graphSnapshot(capture.meta.Generation)
	}
	s.indexMu.RUnlock()
	if err != nil {
		return err
	}
	publishGraph, discardGraph := func() error { return nil }, func() {}
	if graph != nil {
		publish, discard, stageErr := s.savedFiles.stage(hnswPath, graph)
		if stageErr == nil {
			publishGraph, discardGraph = publish, discard
		} else {
			publishGraph = func() error { return stageErr }
		}
	}
	if err := capture.publish(); err != nil {
		discardGraph()
		return err
	}
	if graph != nil {
		s.recordGraphSave(hnswPath, publishGraph())
	}
	return nil
}

// recordGraphSave reports the outcome of saving the graph to hnswPath.
func (s *Service) recordGraphSave(hnswPath string, err error) {
	if err != nil {
		s.recordSaveOutcome("HNSW save", err)
		s.logPrintf("⚠️ Background persist: failed to save HNSW index to %s: %v", hnswPath, err)
		return
	}
	s.logPrintf("📇 Background persist: HNSW index saved to %s", hnswPath)
}

// graphSnapshot captures the serving graph for vectors in the given state.
func (s *Service) graphSnapshot(vectors vectorCheckpointGeneration) *hnswIndexSnapshot {
	s.hnswMu.RLock()
	graph := s.servingHNSW()
	s.hnswMu.RUnlock()
	if graph == nil || graph.Size() == 0 {
		return nil
	}
	return graph.snapshotWith(vectors)
}

func (s *Service) persistHNSWBackground(hnswPath string) {
	// Only persist HNSW when there are vectors to index. Do not build an empty
	// graph on shutdown just because HNSW is the default strategy.
	if hnswPath == "" {
		return
	}
	vecCount := s.EmbeddingCount()
	if vecCount == 0 {
		s.logPrintf("📇 Background persist: HNSW skip (no vectors)")
		return
	}
	s.hnswMu.RLock()
	idx := s.servingHNSW()
	s.hnswMu.RUnlock()
	if idx == nil {
		s.logPrintf("📇 Background persist: HNSW skip (index not built yet; will be built during warmup or when k-means completes)")
		return
	}
	err := s.savedFiles.saveGraph(hnswPath, idx)
	if errors.Is(err, errHNSWUnlinked) {
		// The writer that makes these links schedules the next save.
		s.logPrintf("📇 Background persist: HNSW skip (vectors written meanwhile still get their links)")
		return
	}
	s.recordGraphSave(hnswPath, err)
}

func (s *Service) persistIVFHNSWBackground(ctx context.Context, hnswPath string) {
	// When IVF-HNSW is the strategy, persist per-cluster HNSW and centroids (same dir as hnsw, in hnsw_ivf/).
	if hnswPath == "" {
		return
	}
	if err := ctx.Err(); err != nil {
		return
	}
	// One published generation, captured as one population under the
	// owner's read lock, saved as one persisted generation (manifest written
	// last) after the lock is released. Vectors admitted after the capture are
	// placed when the generation is restored.
	s.clusterStateMu.RLock()
	save := s.snapshotClusterGenerationLocked()
	s.clusterStateMu.RUnlock()
	if save == nil {
		return
	}
	if err := saveIVFHNSWSnapshots(ctx, hnswPath, save, s.savedFiles); err != nil {
		s.recordSaveOutcome("IVF-HNSW save", err)
		s.logPrintf("⚠️ Background persist: failed to save IVF-HNSW clusters to %s: %v", hnswPath, err)
		return
	}
	s.logPrintf("📇 Background persist: IVF-HNSW clusters saved to %s (%d clusters)", hnswPath, len(save.graphs))
}

// PersistIndexesToDisk writes the current BM25, vector, HNSW, and IVF-HNSW (per-cluster) indexes to disk immediately.
// A service that has begun to stop saves nothing by this call: see BeginShutdownSaving.
// Cancels any pending debounced persist so no write runs after shutdown.
func (s *Service) PersistIndexesToDisk() {
	if !s.persistEnabled.Load() {
		return
	}
	s.mu.RLock()
	ftPath := s.fulltextIndexPath
	vPath := s.vectorIndexPath
	hnswPath := s.hnswIndexPath
	s.mu.RUnlock()
	if ftPath == "" && vPath == "" && hnswPath == "" {
		return
	}

	s.logPrintf("📇 Persisting search indexes (BM25, vector, HNSW/IVF-HNSW)...")
	s.persistMu.Lock()
	if s.persistTimer != nil {
		s.persistTimer.Stop()
		s.persistTimer = nil
	}
	s.persistMu.Unlock()
	s.runPersistWithContext(context.Background())
}

// resolveMinSimilarity returns the MinSimilarity to use for a search.
// Priority: explicit opts value > service default > hardcoded fallback (0.5)
func (s *Service) resolveMinSimilarity(opts *SearchOptions) *float64 {
	fallback := 0.5 // hardcoded fallback
	if opts != nil && opts.MinSimilarity != nil {
		return opts.MinSimilarity
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.defaultMinSimilarity >= 0 {
		return &s.defaultMinSimilarity
	}
	return &fallback
}

// ClusterStats returns k-means clustering statistics.
func (s *Service) ClusterStats() *gpu.ClusterStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.currentClusterIndex() == nil {
		return nil
	}
	stats := s.currentClusterIndex().ClusterStats()
	return &stats
}

// EmbeddingCount returns the total number of nodes with embeddings in the vector index.
func (s *Service) EmbeddingCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.embeddingCountLocked()
}

// embeddingCountLocked returns vector count; caller must hold s.mu (at least RLock).
func (s *Service) embeddingCountLocked() int {
	if s.vectorFileStore != nil {
		if n := s.vectorFileStore.Count(); n > 0 {
			return n
		}
	}
	if s.vectorIndex != nil {
		return s.vectorIndex.Count()
	}
	return 0
}

// VectorIndexDimensions returns the configured dimensions of the vector index.
func (s *Service) VectorIndexDimensions() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.activeVectorDimensions()
}

// activeVectorDimensions is the dimension of the store vectors are written to
// (addVectorLocked): the file-backed store whenever there is one, empty or
// not, since its records have that size; otherwise the in-memory index. It is
// the one reader of that dimension for admission, validation and insertion.
// Caller holds s.mu. Index mutation callers use VectorIndexDimensions.
func (s *Service) activeVectorDimensions() int {
	if s.vectorFileStore != nil {
		return s.vectorFileStore.GetDimensions()
	}
	if s.vectorIndex != nil {
		return s.vectorIndex.GetDimensions()
	}
	return 0
}

// vectorDimensionsAdoptable reports whether the next vector may set the
// dimension (maybeAutoSetVectorDimensions): the dimension isn't fixed, no
// file-backed store exists (its record size can't change), and the in-memory
// index is empty. Caller holds s.mu.
func (s *Service) vectorDimensionsAdoptable() bool {
	if s.vectorDimensionsFixed.Load() || s.vectorFileStore != nil {
		return false
	}
	return s.vectorIndex == nil || s.vectorIndex.Count() == 0
}

// getVectorLookup returns a VectorLookup that resolves ids from vectorFileStore (if active) or vectorIndex.
func (s *Service) getVectorLookup() VectorLookup {
	return func(id string) ([]float32, bool) {
		s.mu.RLock()
		vfs := s.vectorFileStore
		vi := s.vectorIndex
		s.mu.RUnlock()
		if vfs != nil {
			if vec, ok := vfs.GetVector(id); ok {
				return vec, true
			}
		}
		if vi != nil {
			return vi.getVectorRef(id)
		}
		return nil, false
	}
}

// vectorLookupGetter adapts VectorLookup to VectorGetter for CPUExactScorer.
type vectorLookupGetter struct {
	lookup VectorLookup
}

func (v *vectorLookupGetter) GetVector(id string) ([]float32, bool) {
	return v.lookup(id)
}

// getVectorForCypher returns an owned vector for Cypher scoring. In-memory
// entries preserve raw magnitudes; file-backed entries are normalized.
func (s *Service) getVectorForCypher(vecID string) ([]float32, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	vec, ok := s.getVectorForCypherLocked(vecID)
	if ok && s.vectorFileStore == nil {
		vec = append([]float32(nil), vec...)
	}
	return vec, ok
}

// getVectorForCypherLocked borrows immutable in-memory values for immediate
// scoring without recursively taking mu. Caller holds mu for the metadata and
// vector snapshot, must not mutate the returned slice, and must not expose it.
// VectorIndex.Add replaces published slices; file-store reads remain owned.
func (s *Service) getVectorForCypherLocked(vecID string) ([]float32, bool) {
	vfs := s.vectorFileStore
	vi := s.vectorIndex
	if vfs != nil {
		return vfs.GetVector(vecID)
	}
	if vi != nil {
		vi.mu.RLock()
		raw, hasRaw := vi.rawVectors[vecID]
		vi.mu.RUnlock()
		if hasRaw {
			return raw, true
		}
		return vi.getVectorRef(vecID)
	}
	return nil, false
}

// FixVectorDimensions keeps the vector index at the dimension the service was
// created with: the configured embedding dimension, which every managed
// embedding has. The first node indexed then can't change it
// (maybeAutoSetVectorDimensions), so an ordinary numeric list property
// (page_starts = [0, 30]) indexed before any embedding can't make the index
// 2-dimensional and reject every embedding after it; a property list is a
// vector only when its length is that dimension. Without it, the first
// vector-shaped value sets the dimension of an empty index (a database with
// no embedder storing its own vectors).
func (s *Service) FixVectorDimensions() {
	s.orderDimensionChange(func() { s.vectorDimensionsFixed.Store(true) })
}

// AdmitsVectorDimensions reports whether IndexNode indexes a vector of
// dimensions: the active store's dimension (activeVectorDimensions), or any
// dimension while the next vector may still set it
// (vectorDimensionsAdoptable). A service with vector search off accepts every
// dimension, since it indexes no vectors. Writers that store vectors before
// indexing them check it first, so a vector the index can't hold is rejected
// rather than stored and left unindexed.
func (s *Service) AdmitsVectorDimensions(dimensions int) bool {
	if s == nil || dimensions <= 0 || !s.vectorEnabled.Load() {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.activeVectorDimensions() == dimensions || s.vectorDimensionsAdoptable()
}

func (s *Service) firstVectorDimensions(node *storage.Node) int {
	return s.firstObservedVectorDimensions(node, nil)
}

func (s *Service) firstObservedVectorDimensions(node *storage.Node, chunks *storage.ChunkVectorObservation) int {
	if node == nil {
		return 0
	}
	if node.NamedEmbeddings != nil {
		for _, emb := range node.NamedEmbeddings {
			if len(emb) > 0 {
				return len(emb)
			}
		}
	}
	if chunks != nil {
		for i := 0; i < chunks.Len(); i++ {
			if n := chunks.Dimensions(i); n > 0 {
				return n
			}
		}
	}
	if len(node.ChunkEmbeddings) > 0 {
		for _, emb := range node.ChunkEmbeddings {
			if len(emb) > 0 {
				return len(emb)
			}
		}
	}
	return s.firstPropertyVectorDimensions(node.Properties, node.Labels, storage.ConstraintEntityNode)
}

func (s *Service) firstEdgeVectorDimensions(edge *storage.Edge) int {
	if edge == nil {
		return 0
	}
	return s.firstPropertyVectorDimensions(edge.Properties, []string{edge.Type}, storage.ConstraintEntityRelationship)
}

func (s *Service) maybeAutoSetVectorDimensions(dimensions int) {
	if s == nil || dimensions <= 0 || s.vectorDimensionsFixed.Load() {
		return
	}

	s.mu.RLock()
	adopt := s.vectorDimensionsAdoptable() && s.activeVectorDimensions() != dimensions
	s.mu.RUnlock()

	// Only auto-adjust when the index is still empty (first embedding wins).
	if !adopt {
		return
	}

	resume := s.pauseHNSWBuild()
	defer resume()
	// Lock order: pipelineMu -> indexMu -> mu -> hnswMu, matching index mutation paths.
	s.publishVectorServing(func() {}, true)

	// The cluster generation is replaced as one cluster-state change: a
	// publication holding clusterStateMu publishes only for the index it saw.
	s.clusterStateMu.Lock()
	s.mu.Lock()
	if s.vectorDimensionsAdoptable() && s.activeVectorDimensions() != dimensions {
		s.vectorIndex = NewVectorIndex(dimensions)
	}

	// Dimension changes invalidate all vector backends.
	if gi := s.servingGPUIndex(); gi != nil {
		s.publishVectorServing(func() {
			gi.Clear()
			s.gpuEmbeddingIndex = nil
		}, false)
	}
	s.retireClusterGeneration(func(old *gpu.ClusterIndex) *gpu.ClusterIndex {
		if old == nil {
			return nil
		}
		return old.EmptyWithDimensions(dimensions)
	})
	s.mu.Unlock()
	s.clusterStateMu.Unlock()
	// A pipeline built between the reset above and the retirement is dropped.
	s.publishClusterServing()

	// The compressed index and the graph retire last: retiring the pipeline
	// again drops one cached since the cluster publication.
	s.publishVectorServing(func() {
		s.ivfpqMu.Lock()
		s.ivfpqIndex = nil
		s.ivfpqOverlay.Reset()
		s.ivfpqMu.Unlock()

		s.hnswMu.Lock()
		if s.servingHNSW() != nil {
			s.servingHNSW().Clear()
			s.hnswIndex = nil
		}
		s.hnswMu.Unlock()
	}, true)
}

// IndexNode adds a node to all search indexes.
// All embeddings are stored in ChunkEmbeddings (even single chunk = array of 1).
func (s *Service) IndexNode(node *storage.Node) error {
	ctx := s.LifetimeContext()
	// A payload write for rebuilds and offline sinks; live writers use
	// RefreshNode (TestLiveIndexWritersRefreshFromStorage). Beside a refresh of
	// the same node the last of the two to install wins; so it is for RemoveNode,
	// IndexEdge, RemoveEdge and RemovePropertyVectorIndex. Population and
	// checkpoint restoration must not be overtaken by a live mutation; their
	// snapshots may contain older node state. During a build the write is
	// handed to the build (build_write_queue.go).
	if queued, err := s.readLockOrQueue(ctx, deferredIndexWrite{node: node}); queued || err != nil {
		return err
	}
	owed, err := func() (graphWork, error) {
		defer s.buildMu.RUnlock()
		return s.indexNodeOwing(ctx, node, nil, installPayload, nil)
	}()
	// The graph work comes after buildMu, which a build or clear waits for.
	s.doGraphWork(owed)
	return err
}

// nodeInstall is how indexNodeAsLocked treats an entry of the node it cannot
// index: an embedding of other dimensions than the index's, or text or
// vectors beyond an index memory budget.
type nodeInstall int

const (
	// installPayload is a caller's write (IndexNode): such an entry rejects
	// the whole write before anything changes, so the caller, who is told,
	// keeps the previous entries.
	installPayload nodeInstall = iota
	// installBuild is one of the build's own stored nodes: an embedding of
	// other dimensions is skipped and the rest indexed; a budget rejects the
	// node, and the build fails.
	installBuild
	// installStored is a node's stored state, installed by a refresh that
	// follows storage. Each kind (the BM25 text, the vectors with their
	// metadata) is decided on its own: what fits is installed, and a kind a
	// budget refuses is withdrawn whole (admittedUsage). The refusal is
	// returned.
	installStored
	// installStoredText carries settled metadata but may omit chunk vectors.
	installStoredText
)

var errRefreshNeedsVectors = errors.New("refresh needs complete vector input")

// indexNodeOwned is IndexNode for a caller holding buildMu (read or write).
// current, when set, is the temporal decision made at the call. It does the
// graph work at once; its callers are the build's queue drains, for which no
// live write waits (during a build they are queued). Live writers use
// indexNodeOwing and do the work after their locks.
func (s *Service) indexNodeOwned(ctx context.Context, node *storage.Node, current *bool, install nodeInstall) error {
	owed, err := s.indexNodeOwing(ctx, node, current, install, nil)
	s.doGraphWork(owed)
	return err
}

// indexNodeOwing is indexNodeOwned without the graph work: searches find the
// node when it returns, and it returns the work it owes, which its caller
// does (doGraphWork) once it holds no lock another writer may wait for.
func (s *Service) indexNodeOwing(ctx context.Context, node *storage.Node, current *bool, install nodeInstall, chunks *storage.ChunkVectorObservation) (graphWork, error) {
	// Per-DB master switches: when both indexes are off, IndexNode is a full
	// no-op — the database has no search and never will until a flag flip
	// triggers ResetSearchService. When one is off, indexNodeLocked still
	// runs, but the BM25 stub or the vector nil guards drop the corresponding
	// half. This keeps the write path silent and cheap when search is off.
	bm25On := s.bm25Enabled.Load()
	vecOn := s.vectorEnabled.Load()
	if !bm25On && !vecOn {
		return graphWork{}, nil
	}
	shouldIndex := false
	if current != nil {
		shouldIndex = *current
	} else {
		var err error
		shouldIndex, err = s.shouldIndexNode(ctx, node)
		if err != nil {
			var owed graphWork
			if install == installStored || install == installStoredText {
				// The committed replacement cannot keep serving the old image
				// while its eligibility lookup waits for retry.
				owed = s.removeNodeOwing(node.ID)
			}
			return owed, err
		}
	}
	if !s.buildInProgress.Load() {
		defer s.schedulePersist()
		if s.resultCache != nil {
			s.resultCache.Invalidate()
		}
	}
	if shouldIndex {
		s.maybeAutoSetVectorDimensions(s.firstObservedVectorDimensions(node, chunks))
	}

	var live liveGraphWrite
	s.indexMu.Lock()
	var mark uint64
	var err error
	for installed := false; !installed; {
		mark = s.hnswCatchUp.owedMark()
		err = s.indexNodeAsLocked(node, false, shouldIndex, install, chunks, &live)
		// Each of these means that nothing was installed. Recheck the node
		// afterwards: another writer or a rebuild may have changed its indexed
		// image while indexMu was free.
		switch err {
		case errChunksNotCopied:
			s.indexMu.Unlock()
			node.ChunkEmbeddings, chunks = chunks.Copy(), nil
			s.indexMu.Lock()
		case errVectorsNotPrepared:
			s.indexMu.Unlock()
			live.prepared = s.prepareNodeVectors(node)
			s.indexMu.Lock()
			s.admitLiveGraphWrite(&live, true)
		case errLiveGraphBusy:
			s.admitLiveGraphWrite(&live, true) // drains walks
		default:
			installed = true
		}
	}
	owed := s.finishLiveGraphWrite(&live, s.hnswCatchUp.owedMark()-mark)
	if install == installStoredText && s.vectorEnabled.Load() {
		// A concurrent flag flip may have followed the text install. Keep the
		// reservation and let the full refresh install the current vector state.
		return owed, errRefreshNeedsVectors
	}
	if err == nil && !s.buildInProgress.Load() {
		s.scheduleStrategyTransitionCheck()
	}
	return owed, err
}

// ErrVectorDisabled signals that the per-DB vector master switch is off
// and the caller must skip not just the vector store write but every
// downstream vector-side bookkeeping step (node→vector ID maps, GPU,
// HNSW, cluster index, etc.). indexNodeLocked branches on this so a
// vector-disabled service incurs only the flag-check cost per node, not
// the full vector traversal of every property.
var ErrVectorDisabled = errors.New("search: vector search disabled for this database")

// addVectorLocked adds a vector to the active store (vectorFileStore if set, else vectorIndex).
// Caller holds s.indexMu.
//
// Returns ErrVectorDisabled (a sentinel that callers MUST detect) when the
// vector master switch is off — see ErrVectorDisabled docstring.
//
// prepared, when set, is what the caller computed from vec before
// (prepareNodeVectors).
func (s *Service) addVectorLocked(id string, vec []float32, prepared *preparedVector) error {
	// Per-DB master switch: when vector search is disabled, refuse the
	// write AND signal callers to skip all vector-side bookkeeping. The
	// on-storage embedding property is unchanged (durable in Badger); we
	// only refuse to populate the in-memory ANN substrate.
	if !s.vectorEnabled.Load() {
		return ErrVectorDisabled
	}
	var err error
	s.mu.RLock()
	if s.vectorFileStore != nil {
		if s.resumeVectorBuild && s.vectorFileStore.Has(id) {
			s.vectorFileStore.holds(id, vec) // for the length of a row saved without it
			s.mu.RUnlock()
			return nil
		}
		if prepared != nil && prepared.filed != nil && len(vec) == s.vectorFileStore.GetDimensions() {
			err = s.vectorFileStore.addNormalized(id, prepared.filed, prepared.length)
		} else {
			err = s.vectorFileStore.Add(id, vec)
		}
	} else if s.vectorIndex != nil {
		if prepared != nil && prepared.filed == nil && len(vec) == s.vectorIndex.GetDimensions() {
			s.vectorIndex.install(id, prepared.normalized, prepared.raw)
		} else {
			err = s.vectorIndex.Add(id, vec)
		}
	}
	s.mu.RUnlock()
	if err == nil {
		s.appendStrategyDelta(id, true)
		s.trackIVFPQAdd(id, vec)
	}
	return err
}

// hnswUpdateLive applies a best-effort live HNSW vector update. During a
// build it is recorded for the graph under construction, or handed to that
// graph's catch-up (hnsw_catch_up.go).
func (s *Service) hnswUpdateLive(id string, embedding []float32, live *liveGraphWrite) {
	if s.hnswRebuildInFlight.Load() {
		// The canonical vector is an immutable normalized reference; without
		// one, a normalized copy is recorded.
		record, ok := s.getVectorLookup()(id)
		if !ok {
			record = vector.Normalize(embedding)
		}
		if !s.hnswCatchUp.liveUpdate(id, record) {
			s.hnswRebuildOverlay.addNormalized(id, record)
		}
	}
	s.hnswMu.RLock()
	idx := s.servingHNSW()
	s.hnswMu.RUnlock()
	if idx == nil || len(embedding) != idx.dimensions {
		return
	}
	if live == nil || live.graph != idx {
		_ = idx.Update(id, embedding) // Build or replacement graph.
		return
	}
	if internalID, waits := idx.placeUnlinked(id, embedding, live.prepared[id]); waits {
		live.placed = append(live.placed, internalID)
	}
}

// hnswRemoveLive applies a best-effort live HNSW vector remove, recorded or
// handed to a catch-up as hnswUpdateLive does an update.
func (s *Service) hnswRemoveLive(id string) {
	if s.hnswRebuildInFlight.Load() && !s.hnswCatchUp.liveRemove(id) {
		s.hnswRebuildOverlay.Remove(id)
	}
	s.hnswMu.RLock()
	idx := s.servingHNSW()
	s.hnswMu.RUnlock()
	if idx != nil {
		idx.Remove(id)
	}
}

// removeVectorLocked removes a vector ID from the active stores.
// Caller holds s.indexMu.
func (s *Service) removeVectorLocked(id string) {
	s.mu.RLock()
	if s.vectorIndex != nil {
		s.vectorIndex.Remove(id)
	}
	if s.vectorFileStore != nil {
		s.vectorFileStore.Remove(id)
	}
	s.mu.RUnlock()
	s.appendStrategyDelta(id, false)
	s.trackIVFPQRemove(id)
}

// trackIVFPQAdd records a vector the serving compressed index does not hold in
// its codes. A build has none until its warmup made one (resetANNForBuild), and
// records what it installs after that.
func (s *Service) trackIVFPQAdd(id string, value []float32) {
	s.ivfpqMu.RLock()
	active := s.servingIVFPQ() != nil
	if active {
		s.ivfpqOverlay.Add(id, value)
	}
	s.ivfpqMu.RUnlock()
}

func (s *Service) trackIVFPQRemove(id string) {
	s.ivfpqMu.RLock()
	active := s.servingIVFPQ() != nil
	if active {
		s.ivfpqOverlay.Remove(id)
	}
	s.ivfpqMu.RUnlock()
}

// closeVectorFileStoreLocked closes and drops the file-backed vector store.
// Caller holds s.mu for writing, so a reader holding s.mu never sees the store
// change or close under it. The caller also holds buildMu exclusively (the
// base build), or indexMu (retirement/clear), to exclude source mutations.
func (s *Service) closeVectorFileStoreLocked() {
	s.replaceVectorFileStoreLocked(nil)
}

// replaceVectorFileStoreLocked owns both publication and retirement of the
// file and its rooted directory capability. Callers hold mu plus build/index
// admission, as for closeVectorFileStoreLocked.
func (s *Service) replaceVectorFileStoreLocked(store *VectorFileStore) {
	if s.vectorFileStore == store {
		return
	}
	if s.vectorFileStore != nil {
		s.recordLifetimeOutcome("vector store close", s.vectorFileStore.Close())
	}
	s.vectorFileStore = store
}

// lastWriteTime returns the last known write time for the underlying storage, if available.
func (s *Service) lastWriteTime() time.Time {
	s.mu.RLock()
	engine := s.engine
	s.mu.RUnlock()
	if engine == nil {
		return time.Time{}
	}
	if p, ok := engine.(interface{ LastWriteTime() time.Time }); ok {
		return p.LastWriteTime()
	}
	return time.Time{}
}

func (s *Service) shouldIndexNode(ctx context.Context, node *storage.Node) (bool, error) {
	if node == nil {
		return false, nil
	}
	provider, ok := s.engine.(storage.TemporalCurrentNodeEngine)
	if !ok {
		return true, nil
	}
	current, err := provider.IsCurrentTemporalNode(ctx, node, time.Now().UTC())
	var decisions int64
	if err == nil {
		decisions = 1
	}
	queryprofile.Access(ctx, queryprofile.KindTemporalEligibilityRequest, "").Add(decisions, 1)
	return current, err
}

// indexNodeLocked does the work of IndexNode. Caller must hold s.indexMu.
// When skipFulltext is true, the fulltext index block is skipped (used when BuildIndexes batches fulltext).
// When skipFulltext is true, removeNodeLocked is also skipped so we don't remove the doc just added by IndexBatch.
// A node whose searchable text is already in the fulltext index keeps that
// document: re-indexing it would analyze the same text twice for no change.
// checkEmbeddingDimensions rejects a node whose explicit embeddings do not
// have the index's dimensions. It is the one dimension rule for live writes,
// applied by indexNodeLocked and, for a write handed to a build, before the
// write is acknowledged (queueBuildWrite).
func (s *Service) checkEmbeddingDimensions(node *storage.Node) error {
	if !s.vectorEnabled.Load() {
		return nil
	}
	dims := s.VectorIndexDimensions()
	for _, embedding := range node.NamedEmbeddings {
		if len(embedding) > 0 && len(embedding) != dims {
			return ErrDimensionMismatch
		}
	}
	if s.managedEmbeddingEligible(node) {
		for _, embedding := range node.ChunkEmbeddings {
			if len(embedding) > 0 && len(embedding) != dims {
				return ErrDimensionMismatch
			}
		}
	}
	return nil
}

// indexNodeAsLocked installs a node using the temporal decision already made
// by the live owner or at admission to the build. install controls whether a
// refused entry rejects a payload or is omitted from a stored population.
func (s *Service) indexNodeAsLocked(node *storage.Node, skipFulltext bool, shouldIndex bool, install nodeInstall, chunks *storage.ChunkVectorObservation, live *liveGraphWrite) error {
	// Vector work and its capacity accounting must use the same mode. In
	// particular, an embedding-free text refresh cannot become a vector
	// replacement partway through analysis.
	vectorOn := s.vectorEnabled.Load()
	if install == installStoredText {
		if vectorOn {
			return errRefreshNeedsVectors
		}
		install = installStored
	}
	// The comparison image lives only under indexMu. Its coordinates are
	// index-owned and must never reach an installer, callback or build queue.
	vectorImage := node
	skipVectorMutation := false
	if chunks != nil && chunks.Len() != 0 && vectorOn {
		if shouldIndex {
			if candidate := s.observedChunkImageLocked(node, *chunks); candidate != nil && s.nodeVectorStateUnchangedLocked(candidate) {
				vectorImage = candidate
				skipVectorMutation = true
			}
		}
		if !skipVectorMutation {
			return errChunksNotCopied
		}
	}
	if !skipVectorMutation && vectorOn && node.ID != "" && !skipFulltext && shouldIndex {
		skipVectorMutation = s.nodeVectorStateUnchangedLocked(node)
	}
	if live != nil && live.prepared == nil && !skipVectorMutation && vectorOn && shouldIndex {
		return errVectorsNotPrepared
	}
	// An unchanged image never needs the graph, except that admitting a
	// stored replacement under a vector budget can withdraw its entries.
	mayWithdraw := install == installStored && (s.vectorMemoryMaxBytes > 0 || s.metadataMemoryMaxBytes > 0)
	if live != nil && (!skipVectorMutation || mayWithdraw) && !s.admitLiveGraphWrite(live, false) {
		return errLiveGraphBusy
	}
	var indexErr error
	// refused is what installStored could not give the node.
	var refused error
	// Explicit embeddings are vectors, unlike ordinary numeric properties.
	// Validate before removing the previous entries so a failed update cannot
	// silently discard acknowledged vectors (including fixed embedder
	// dimensions). A stored node's embedding of other dimensions is refused
	// on its own: the install skips it and indexes the rest.
	if vectorOn && shouldIndex && install != installBuild {
		if err := s.checkEmbeddingDimensions(vectorImage); err != nil {
			if install == installPayload {
				return err
			}
			refused = err
		}
	}
	defer s.indexChanged()
	// The node's text and vectors change together; the cluster generation
	// accounts for the change against the node as it was before it.
	defer s.endClusterNodeChangeLocked(string(node.ID), s.beginClusterNodeChangeLocked(string(node.ID)))
	nodeIDStr := string(node.ID)
	defer s.rememberChunkSpansLocked(nodeIDStr, node)
	var fulltext nodeFulltext
	if !skipFulltext && s.bm25Enabled.Load() {
		fulltext.index = s.bm25Enabled.Load()
		var unchanged bool
		fulltext.text, _, unchanged = s.nodeTextStateLocked(node)
		// The text of a node that is not to be indexed goes, unchanged or not.
		fulltext.unchanged = unchanged && shouldIndex
		_, recorded := s.indexCapacityByNode[nodeIDStr]
		if fulltext.text.size() != 0 && (!fulltext.unchanged || (fulltext.index && !recorded)) {
			fulltext.prepare(s, node)
		}
	}
	// The full usage is admitted, metadata included, whether or not the
	// node's vectors changed.
	capacityUsage := s.nodeIndexUsageLocked(vectorImage, fulltext, vectorOn)
	textOver, vectorOver, over := s.indexCapacityLocked(s.indexCapacityByNode[nodeIDStr], capacityUsage)
	// withdrawVectors is a vector kind refused: the node's vectors and their
	// metadata are withdrawn, and none is installed.
	withdrawVectors := false
	switch {
	case over == nil:
	case install != installStored:
		return over
	default:
		capacityUsage = admittedUsage(capacityUsage, textOver, vectorOver)
		if textOver != nil {
			fulltext = nodeFulltext{index: fulltext.index}
			refused = errors.Join(refused, textOver)
		}
		if vectorOver != nil {
			withdrawVectors, skipVectorMutation = true, false
			refused = errors.Join(refused, vectorOver)
		}
	}
	// The V2 backend removes old postings and installs the complete new
	// text and provenance under one lock. Leave it the old entry to replace.
	_, atomicTextIndex := s.fulltext().(*FulltextIndexV2)
	replaceText := atomicTextIndex && shouldIndex && !fulltext.unchanged && fulltext.text.size() != 0
	removeText := !fulltext.unchanged && !replaceText
	if nodeIDStr != "" && !skipFulltext {
		// CRITICAL: IndexNode is called for both creates and updates.
		// When a node is re-indexed with fewer chunks or fewer named vectors,
		// we must remove the old vector IDs first, otherwise they become orphaned
		// in the in-memory index and EmbeddingCount() will drift upward over time.
		if skipVectorMutation {
			if s.fulltext() != nil && removeText {
				s.fulltext().Remove(nodeIDStr)
			}
		} else {
			s.removeNodeEntriesLocked(nodeIDStr, removeText)
		}
	}
	if !shouldIndex {
		return nil
	}
	if nodeIDStr != "" && !withdrawVectors {
		if labels, _, _ := nodeFilterValues(node); skipFulltext || skipVectorMutation && !slices.Equal(s.nodeLabels[nodeIDStr], labels) {
			s.noteChangeLocked(nodeIDStr) // otherwise removeNodeEntriesLocked did
		}
		s.keepFilterValuesLocked(nodeIDStr, node)
	}

	// Per-DB master switch: when vector is disabled, skip every vector-side
	// step in this function (NamedEmbeddings, ChunkEmbeddings, property
	// vectors, plus the file-store ensure that runs when persistence is on).
	// addVectorLocked returns ErrVectorDisabled in that case, but we also
	// short-circuit at this top level so we don't even iterate node
	// properties looking for vector-shaped values.
	indexVectorState := vectorOn && !skipVectorMutation && !withdrawVectors
	if indexVectorState {
		defer s.publishNodeMembersLocked(nodeIDStr)
	}

	// Create the file store before the first live vector mutation. Explicit
	// disk mode fails the write instead of acknowledging memory.
	if indexVectorState && s.persistEnabled.Load() && s.vectorIndexPath != "" && s.firstVectorDimensions(node) > 0 {
		if err := s.ensureVectorFileStore(); err != nil {
			if replaceText && !skipFulltext {
				s.fulltext().Remove(nodeIDStr)
			}
			return errors.Join(indexErr, err)
		}
	}

	// Index every vector entry of the node: named vectors, managed chunk
	// embeddings (chunk 0 under the node's main key, so a single-chunk node
	// costs one entry) and vector-shaped property values for Cypher
	// compatibility. Keys come from vector_entry_key.go, so no two nodes share
	// one. Vector search overfetches entries and collapses them to their owner.
	// Embeddings are stored in struct fields (opaque to users), not in properties.
	if indexVectorState {
		expectedDim := s.VectorIndexDimensions()

		var chunkIDs []string
		s.forEachNodeVectorEntry(node, expectedDim, func(item nodeVectorEntry) bool {
			var prepared *preparedVector
			if live != nil {
				prepared = live.prepared[item.key]
			}
			if err := s.addVectorLocked(item.key, item.vector, prepared); err != nil {
				indexErr = errors.Join(indexErr, vectorInstallError(item.key, err))
				if err == ErrDimensionMismatch {
					s.logPrintf("⚠️ IndexNode %s %s: embedding dimension mismatch (got %d, expected %d)",
						node.ID, item.entry.describe(), len(item.vector), expectedDim)
				}
				return true // the node's other entries are still indexed
			}
			switch item.entry.Kind {
			case vectorEntryNamed:
				if s.nodeNamedVector[nodeIDStr] == nil {
					s.nodeNamedVector[nodeIDStr] = make(map[string]string, len(node.NamedEmbeddings))
				}
				s.nodeNamedVector[nodeIDStr][item.entry.Name] = item.key
			case vectorEntryProperty:
				if s.nodePropVector[nodeIDStr] == nil {
					s.nodePropVector[nodeIDStr] = make(map[string]string, 4)
				}
				s.nodePropVector[nodeIDStr][item.entry.Name] = item.key
			default:
				chunkIDs = append(chunkIDs, item.key)
			}
			if s.servingGPUIndex() != nil {
				_ = s.servingGPUIndex().Add(item.key, item.vector) // Best effort
			}
			// Keep the active graph current with the canonical vector store.
			s.hnswUpdateLive(item.key, item.vector, live)
			s.admitClusterVectorLocked(item.key)
			return true
		})
		if len(chunkIDs) > 0 {
			s.nodeChunkVectors[nodeIDStr] = chunkIDs
		}
	}

	// Add to fulltext index (skipped when BuildIndexes batches fulltext via IndexBatch)
	if !skipFulltext && !fulltext.unchanged && fulltext.text.size() != 0 {
		s.installNodeFulltext(node, &fulltext)
	}
	s.commitNodeIndexCapacityLocked(nodeIDStr, capacityUsage)

	return errors.Join(indexErr, refused)
}

type preparedFieldIndexer interface {
	IndexFieldsPrepared(string, string, []FulltextField, []string, map[string]int)
}

func (s *Service) installNodeFulltext(node *storage.Node, fulltext *nodeFulltext) {
	nodeIDStr := string(node.ID)
	index := s.fulltext()
	if owner := fulltext.sortedFor; owner != nil {
		if owner == index {
			owner.installPreparedFields(nodeIDStr, fulltext.text, max(len(fulltext.terms), fulltext.fieldTermCount), fulltext.counts, fulltext.provenance)
			return
		}
		// A replaced backend receives its ordinary ordered prepared inputs.
		fulltext.text = bm25TextView{base: fulltext.text.flat()}
		fulltext.terms = normalizeAnalyzer(s.bm25Analyzer).Analyze(fulltext.text.base)
		fulltext.frequency = termFrequencies(fulltext.terms)
	}
	text := fulltext.text.flat()
	if fieldIndex, ok := index.(preparedFieldIndexer); ok {
		fields := s.searchableFieldTexts(node, s.FulltextProperties())
		if v2, ok := fieldIndex.(*FulltextIndexV2); ok {
			ownsTerms := usesUnstemmedTokenizer(normalizeAnalyzer(s.bm25Analyzer))
			v2.indexFieldsPrepared(nodeIDStr, text, fields, fulltext.terms, fulltext.frequency, ownsTerms, fulltext.previous)
		} else {
			fieldIndex.IndexFieldsPrepared(nodeIDStr, text, fields, fulltext.terms, fulltext.frequency)
		}
	} else {
		index.Index(string(node.ID), text, fulltext.terms, fulltext.frequency, true)
	}
}

// nodeTextStateLocked is the text the full-text index would hold of node. found
// reports whether the index holds a text of the node, and unchanged whether that
// is exactly this one, the fields it comes from included. Caller holds indexMu.
func (s *Service) nodeTextStateLocked(node *storage.Node) (text bm25TextView, found, unchanged bool) {
	id, properties := string(node.ID), s.FulltextProperties()
	parts := s.searchableParts(node, properties)
	index := s.fulltext()
	var held bm25TextView
	owner, isV2 := index.(*FulltextIndexV2)
	switch {
	case index == nil || id == "":
	case isV2:
		owner.mu.RLock()
		held, found = owner.documentViewLocked(id)
		owner.mu.RUnlock()
	default:
		held.base, found = index.GetDocument(id)
	}
	if found && isV2 && s.canPrepareFieldCounts(owner) {
		text = composeBM25Text(held.base, parts)
	} else {
		text.base = strings.Join(parts, " ")
	}
	if !found || !held.equal(text) {
		return text, found, false
	}
	if _, tracksFields := index.(preparedFieldIndexer); tracksFields {
		return text, true, isV2 && owner.canKeepFieldProvenance(id, s.searchableFieldTexts(node, properties))
	}
	return text, true, true
}

// nodeVectorStateUnchangedLocked reports whether re-indexing node would produce
// exactly the vector IDs and normalized vectors already present in the active
// vector store. Caller must hold s.indexMu.
func (s *Service) nodeVectorStateUnchangedLocked(node *storage.Node) bool {
	if node == nil || node.ID == "" {
		return false
	}
	dim := s.VectorIndexDimensions()
	if dim <= 0 {
		return false
	}

	nodeIDStr := string(node.ID)
	expected := make(map[string][]float32, len(node.NamedEmbeddings)+len(node.ChunkEmbeddings)+4)
	expectedNamed := make(map[string]string, len(node.NamedEmbeddings))
	expectedChunks := make([]string, 0, len(node.ChunkEmbeddings)+1)
	expectedProps := make(map[string]string, 4)
	complete := true
	s.forEachNodeVectorEntry(node, dim, func(item nodeVectorEntry) bool {
		if len(item.vector) != dim {
			complete = false // re-indexing would reject it; not an unchanged state
			return false
		}
		expected[item.key] = item.vector
		switch item.entry.Kind {
		case vectorEntryNamed:
			expectedNamed[item.entry.Name] = item.key
		case vectorEntryProperty:
			expectedProps[item.entry.Name] = item.key
		default:
			expectedChunks = append(expectedChunks, item.key)
		}
		return true
	})
	if !complete {
		return false
	}

	if !sameStringMap(expectedNamed, s.nodeNamedVector[nodeIDStr]) {
		return false
	}
	if !sameStringSlice(expectedChunks, s.nodeChunkVectors[nodeIDStr]) {
		return false
	}
	if !sameStringMap(expectedProps, s.nodePropVector[nodeIDStr]) {
		return false
	}
	for id, vec := range expected {
		if !s.storedVectorEqualsLocked(id, vec) {
			return false
		}
	}
	return true
}

func sameStringMap(expected, indexed map[string]string) bool {
	if len(expected) != len(indexed) {
		return false
	}
	for key, want := range expected {
		if indexed[key] != want {
			return false
		}
	}
	return true
}

func sameStringSlice(expected, indexed []string) bool {
	if len(expected) != len(indexed) {
		return false
	}
	for i := range expected {
		if expected[i] != indexed[i] {
			return false
		}
	}
	return true
}

func (s *Service) storedVectorEqualsLocked(id string, vec []float32) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.vectorFileStore != nil {
		return s.vectorFileStore.holds(id, vec)
	}
	if s.vectorIndex == nil {
		return false
	}
	vi := s.vectorIndex
	vi.mu.RLock()
	defer vi.mu.RUnlock()
	if raw, ok := vi.rawVectors[id]; ok {
		return vector.EqualRaw(raw, vec)
	}
	if rawVectorNeeded(vec) {
		return false
	}
	stored, ok := vi.getVectorRefLocked(id)
	return ok && vector.EqualNormalized(stored, vec)
}

// removeNodeLocked removes a node from all search indexes.
// Caller MUST hold s.indexMu.
//
// This is used by both RemoveNode (delete path) and IndexNode (update path) to ensure
// vector IDs never become orphaned when embeddings change shape over time.
func (s *Service) removeNodeLocked(nodeIDStr string) {
	defer s.indexChanged()
	defer s.endClusterNodeChangeLocked(nodeIDStr, s.beginClusterNodeChangeLocked(nodeIDStr))
	s.removeNodeEntriesLocked(nodeIDStr, true)
}

// removeNodeEntriesLocked removes the node's search entries, keeping its
// fulltext document when removeFulltext is false. Caller must hold s.indexMu.
func (s *Service) removeNodeEntriesLocked(nodeIDStr string, removeFulltext bool) {
	defer s.publishNodeMembersLocked(nodeIDStr)
	if nodeIDStr == "" {
		return
	}
	s.noteChangeLocked(nodeIDStr)
	s.releaseNodeIndexCapacityLocked(nodeIDStr)

	// Remove the same main key the entry writer stored.
	mainKey := nodeMainVectorKey(nodeIDStr)
	s.removeVectorLocked(mainKey)
	if s.servingGPUIndex() != nil {
		_ = s.servingGPUIndex().Remove(mainKey)
	}
	if removeFulltext && s.fulltext() != nil {
		s.fulltext().Remove(nodeIDStr)
	}

	// Keep the active graph current with the canonical vector store.
	s.hnswRemoveLive(mainKey)

	// Also remove from cluster index if enabled
	s.retireClusterVectorLocked(mainKey)

	delete(s.nodeLabels, nodeIDStr)
	delete(s.nodeTypes, nodeIDStr)
	s.documentKinds.forget(nodeIDStr)

	// Remove property vectors tracked for Cypher compatibility.
	if props := s.nodePropVector[nodeIDStr]; len(props) > 0 {
		for _, propID := range props {
			s.removeVectorLocked(propID)
			if s.servingGPUIndex() != nil {
				_ = s.servingGPUIndex().Remove(propID)
			}
			s.hnswRemoveLive(propID)
			s.retireClusterVectorLocked(propID)
		}
	}
	delete(s.nodePropVector, nodeIDStr)

	// Remove all named embeddings (their keys are recorded in nodeNamedVector)
	if named := s.nodeNamedVector[nodeIDStr]; len(named) > 0 {
		for _, namedID := range named {
			s.removeVectorLocked(namedID)
			if s.servingGPUIndex() != nil {
				_ = s.servingGPUIndex().Remove(namedID)
			}

			s.hnswRemoveLive(namedID)

			s.retireClusterVectorLocked(namedID)
		}
	}
	delete(s.nodeNamedVector, nodeIDStr)

	// Remove all chunk embeddings (their keys are recorded in nodeChunkVectors)
	if chunkIDs := s.nodeChunkVectors[nodeIDStr]; len(chunkIDs) > 0 {
		for _, chunkID := range chunkIDs {
			s.removeVectorLocked(chunkID)
			if s.servingGPUIndex() != nil {
				_ = s.servingGPUIndex().Remove(chunkID)
			}

			// Keep the active graph current with the canonical vector store.
			s.hnswRemoveLive(chunkID)

			s.retireClusterVectorLocked(chunkID)
		}
	}
	delete(s.nodeChunkVectors, nodeIDStr)
	delete(s.nodeChunkSpans, nodeIDStr)
}

// RemoveNode removes a node from all search indexes. Also removes all chunk
// embeddings (for nodes with multiple chunks).
//
// A payload removal for rebuilds and offline sinks, like IndexNode; live
// writers use RefreshNode (TestLiveIndexWritersRefreshFromStorage).
func (s *Service) RemoveNode(nodeID storage.NodeID) error {
	// Like IndexNode: during a build the removal is handed to the build.
	if queued, err := s.readLockOrQueue(s.LifetimeContext(), deferredIndexWrite{nodeID: string(nodeID)}); queued || err != nil {
		return err
	}
	owed := func() graphWork {
		defer s.buildMu.RUnlock()
		return s.removeNodeOwing(nodeID)
	}()
	s.doGraphWork(owed) // after buildMu, as in IndexNode
	return nil
}

// applyReservedNodeIndex installs a reserved node write. Population and
// checkpoint restoration must not be overtaken by a live mutation; their
// snapshots may contain older node state. During a build the write is handed to
// the build (build_write_queue.go), which installs it only if the reservation
// is still current when its turn comes. Like every applyReserved function it
// returns the graph work the write owes (indexNodeOwing).
func (s *Service) applyReservedNodeIndex(ctx context.Context, node *storage.Node, mutation NodeMutation, read storedRead) (graphWork, error) {
	return s.applyReservedNodeImage(ctx, node, mutation, read, installStored, nil)
}

func (s *Service) applyReservedNodeImage(ctx context.Context, node *storage.Node, mutation NodeMutation, read storedRead, mode nodeInstall, chunks *storage.ChunkVectorObservation) (graphWork, error) {
	applyMutation := mutation.mutation
	if node == nil || applyMutation.id != node.ID {
		return graphWork{}, nil
	}
	if queued, err := s.readLockOrQueue(ctx, reservedWrite(deferredIndexWrite{node: node, incomplete: mode == installStoredText || chunks != nil}, applyMutation)); queued || err != nil {
		if errors.Is(err, errRefreshNeedsVectors) {
			return graphWork{}, err
		}
		var admission *buildNodeAdmissionError
		if !queued && errors.As(err, &admission) && withoutRefusals(err) != nil {
			// A failed eligibility lookup cannot leave the build's older snapshot
			// visible. Order withdrawal after that snapshot, without completing the
			// reservation; transfer retry ownership after withdrawal and lock release.
			// The graph work comes after the lane and buildMu are released;
			// inside a build nothing is owed (live writes are queued).
			var withdrawOwed graphWork
			withdraw := deferredIndexWrite{
				apply: func() {
					_ = applyReservedIndexMutation(applyMutation, storedRead{}, func(bool) error {
						// Do not withdraw a later build's newly captured stored image.
						if s.buildWrites.generation.Load() != admission.generation {
							return err
						}
						withdrawOwed = s.removeNodeOwing(applyMutation.id)
						return err
					})
				},
				afterBuild: func() { s.refusedAdmission(RefreshRetry{Node: mutation}, err) },
			}
			if deferred, _ := s.readLockOrQueue(s.LifetimeContext(), withdraw); !deferred {
				withdraw.apply()
				s.buildMu.RUnlock()
				s.doGraphWork(withdrawOwed)
				withdraw.afterBuild()
			}
		} else if !queued {
			s.refusedAdmission(RefreshRetry{Node: mutation}, err)
		}
		return graphWork{}, err
	}
	var owed graphWork
	err := func() error {
		defer s.buildMu.RUnlock()
		return applyReservedIndexMutation(mutation.mutation, read, func(again bool) (err error) {
			if again {
				owed, _, err = s.installStoredNode(ctx, node.ID)
			} else {
				owed, err = s.indexNodeOwing(ctx, node, nil, mode, chunks)
			}
			return err
		})
	}()
	// The graph work is left to the caller: a writer waiting for this lane (a
	// commit's storage event) must not wait for it.
	if err != nil && !errors.Is(err, errRefreshNeedsVectors) && withoutRefusals(err) != nil {
		s.retryRefresh(RefreshRetry{Node: mutation}, err)
	}
	return owed, err
}

// reservedWrite is write, a reserved refresh's install or removal, as it is
// handed to a running build: installed only while the reservation is
// current, which the build's claim completes (claimReservedIndexMutation). A
// node or relationship it installs is its stored state, installed entry by
// entry (installStored).
func reservedWrite[ID ~string](write deferredIndexWrite, mutation identityMutation[ID]) deferredIndexWrite {
	write.refresh = write.node != nil || write.edge != nil
	write.valid = func() bool { return claimReservedIndexMutation(mutation) }
	switch token := any(mutation).(type) {
	case identityMutation[storage.NodeID]:
		write.stored = RefreshRetry{Node: NodeMutation{mutation: token}}
	case identityMutation[storage.EdgeID]:
		write.stored = RefreshRetry{Edge: EdgeMutation{mutation: token}}
	}
	return write
}

// refusedAdmission routes a reserved refresh a running build did not admit.
// Failed preparation retains the same retry owner as a failed live install;
// only entry refusals are final. Discarding a transient temporal read failure
// would leave the build's earlier snapshot served with no repair pending.
func (s *Service) refusedAdmission(work RefreshRetry, err error) {
	if withoutRefusals(err) != nil {
		s.retryRefresh(work, err)
		return
	}
	work.Discard()
}

// applyReservedNodeRemoval is applyReservedNodeIndex for a removal: during a
// build the removal is handed to the build.
func (s *Service) applyReservedNodeRemoval(ctx context.Context, mutation NodeMutation, read storedRead) (graphWork, error) {
	applyMutation := mutation.mutation
	if queued, err := s.readLockOrQueue(s.LifetimeContext(), reservedWrite(deferredIndexWrite{nodeID: string(applyMutation.id)}, applyMutation)); queued || err != nil {
		if err != nil {
			applyMutation.discard()
		}
		return graphWork{}, err
	}
	var owed graphWork
	err := func() error {
		defer s.buildMu.RUnlock()
		return applyReservedIndexMutation(applyMutation, read, func(again bool) (err error) {
			if again {
				owed, _, err = s.installStoredNode(ctx, applyMutation.id)
			} else {
				owed = s.removeNodeOwing(applyMutation.id)
			}
			return err
		})
	}()
	if withoutRefusals(err) != nil {
		s.retryRefresh(RefreshRetry{Node: mutation}, err)
	}
	return owed, err
}

// removeNodeOwned is RemoveNode for a caller holding buildMu.
func (s *Service) removeNodeOwned(nodeID storage.NodeID) {
	s.doGraphWork(s.removeNodeOwing(nodeID))
}

// removeNodeOwing is removeNodeOwned without the graph work, as
// indexNodeOwing.
func (s *Service) removeNodeOwing(nodeID storage.NodeID) graphWork {
	if !s.buildInProgress.Load() {
		defer s.schedulePersist()
		if s.resultCache != nil {
			s.resultCache.Invalidate()
		}
	}
	var live liveGraphWrite
	s.indexMu.Lock()
	s.admitLiveGraphWrite(&live, true)
	mark := s.hnswCatchUp.owedMark()
	s.removeNodeLocked(string(nodeID))
	owed := s.finishLiveGraphWrite(&live, s.hnswCatchUp.owedMark()-mark)
	if !s.buildInProgress.Load() {
		s.scheduleStrategyTransitionCheck()
	}
	return owed
}

// IndexEdge adds vector-shaped relationship properties to in-memory search metadata.
//
// Relationship vector queries use this metadata to avoid scanning and decoding every
// relationship from storage for each db.index.vector.queryRelationships call.
//
// Live writers use RefreshEdge; this payload form is for rebuilds and offline
// sinks, like IndexNode.
func (s *Service) IndexEdge(edge *storage.Edge) error {
	if s == nil || edge == nil {
		return nil
	}
	// The relationship index has its own loader; during a build its update is
	// ordered in the build sequence too (IndexRelationship), as storage
	// events' RemoveRelationship is.
	s.IndexRelationship(edge)
	// Like node writes: the explicit build's relationship stream applies a
	// snapshot of stored edges, so during a build a live edge write is handed
	// to the build, which applies it after the stream's copy.
	if queued, err := s.readLockOrQueue(s.LifetimeContext(), deferredIndexWrite{edge: edge}); queued || err != nil {
		return err
	}
	defer s.buildMu.RUnlock()
	return s.indexEdgeOwned(edge, false)
}

// applyReservedEdgeIndex applies relationship text and vectors as one reserved
// operation, live or queued behind a build. A settings change cannot split the
// two halves of the same committed refresh.
func (s *Service) applyReservedEdgeIndex(ctx context.Context, edge *storage.Edge, mutation EdgeMutation, read storedRead) error {
	applyMutation := mutation.mutation
	if queued, err := s.readLockOrQueue(s.LifetimeContext(), reservedWrite(deferredIndexWrite{edge: edge}, applyMutation)); queued || err != nil {
		if !queued {
			s.refusedAdmission(RefreshRetry{Edge: mutation}, err)
		}
		return err
	}
	return s.applyReservedEdge(ctx, mutation, read, func() error { return s.installStoredEdgeOwned(edge) })
}

// applyReservedEdgeRemoval is applyReservedEdgeIndex for a removal.
func (s *Service) applyReservedEdgeRemoval(ctx context.Context, mutation EdgeMutation, read storedRead) error {
	applyMutation := mutation.mutation
	if queued, err := s.readLockOrQueue(s.LifetimeContext(), reservedWrite(deferredIndexWrite{edgeID: string(applyMutation.id)}, applyMutation)); queued || err != nil {
		if err != nil {
			applyMutation.discard()
		}
		return err
	}
	return s.applyReservedEdge(ctx, mutation, read, func() error {
		s.removeStoredEdgeOwned(applyMutation.id)
		return nil
	})
}

// applyReservedEdge installs what a refresh of a relationship read, or the
// relationship as it is now. The caller holds buildMu for reading and hands it over:
// it is released before work goes to the owner of retries, as for nodes.
func (s *Service) applyReservedEdge(ctx context.Context, mutation EdgeMutation, read storedRead, install func() error) error {
	var readErr error
	err := func() error {
		defer s.buildMu.RUnlock()
		return applyReservedIndexMutation(mutation.mutation, read, func(again bool) (err error) {
			if !again {
				return install()
			}
			readErr, err = s.installStoredEdge(ctx, mutation.mutation.id)
			return err
		})
	}()
	if readErr != nil {
		s.retryRefresh(RefreshRetry{Edge: mutation}, readErr)
	}
	return err
}

// indexEdgeOwned is IndexEdge for a caller holding buildMu.
func (s *Service) indexEdgeOwned(edge *storage.Edge, stored bool) error {
	if !s.vectorEnabled.Load() {
		return nil
	}
	if !s.buildInProgress.Load() {
		defer s.schedulePersist()
		if s.resultCache != nil {
			s.resultCache.Invalidate()
		}
	}
	s.maybeAutoSetVectorDimensions(s.firstEdgeVectorDimensions(edge))

	s.indexMu.Lock()
	err := s.indexEdgeLocked(edge, stored)
	s.indexMu.Unlock()
	if err == nil && !s.buildInProgress.Load() {
		s.scheduleStrategyTransitionCheck()
	}
	return err
}

// indexEdgeLocked indexes vector-shaped relationship properties.
// Caller must hold s.indexMu. stored marks the relationship's stored state,
// installed by a refresh that follows storage: vectors beyond an index memory
// budget are withdrawn whole with the relationship's type (admittedUsage),
// and the refusal is returned; a caller's write is rejected whole.
func (s *Service) indexEdgeLocked(edge *storage.Edge, stored bool) error {
	defer s.indexChanged()
	if edge == nil || !s.vectorEnabled.Load() {
		return nil
	}
	edgeIDStr := string(edge.ID)
	if edgeIDStr == "" {
		return nil
	}

	if edge.Properties == nil {
		s.removeEdgeLocked(edgeIDStr)
		return nil
	}
	if s.buildInProgress.Load() && s.persistEnabled.Load() && s.vectorIndexPath != "" {
		if err := s.ensureVectorFileStore(); err != nil {
			return err
		}
	}

	dim := s.VectorIndexDimensions()
	if dim <= 0 {
		return nil
	}

	indexed := make(map[string][]float32, 2)
	for key, value := range edge.Properties {
		vec, ok := s.indexedPropertyVector(storage.ConstraintEntityRelationship, []string{edge.Type}, key, value, dim)
		if !ok {
			continue
		}
		copied := make([]float32, len(vec))
		copy(copied, vec)
		indexed[key] = copied
	}
	capacityUsage, err := s.checkEdgeIndexCapacityLocked(edge, indexed)
	var refused error
	if err != nil {
		if !stored {
			return err
		}
		refused = err
		capacityUsage, indexed = admittedUsage(capacityUsage, nil, err), nil
	}

	s.mu.Lock()
	delete(s.edgePropVector, edgeIDStr)
	delete(s.edgeTypes, edgeIDStr)
	if len(indexed) > 0 {
		s.edgePropVector[edgeIDStr] = indexed
		s.edgeTypes[edgeIDStr] = edge.Type
	}
	s.mu.Unlock()
	s.commitEdgeIndexCapacityLocked(edgeIDStr, capacityUsage)
	return refused
}

func (s *Service) removeEdgeLocked(edgeIDStr string) {
	defer s.indexChanged()
	if edgeIDStr == "" {
		return
	}
	s.releaseEdgeIndexCapacityLocked(edgeIDStr)
	s.mu.Lock()
	delete(s.edgePropVector, edgeIDStr)
	delete(s.edgeTypes, edgeIDStr)
	s.mu.Unlock()
}

// RemoveEdge removes a relationship from vector search metadata.
// Like node writes (see IndexEdge), a removal waits for the explicit build, so
// its relationship stream cannot re-add the edge.
func (s *Service) RemoveEdge(edgeID storage.EdgeID) error {
	if s == nil {
		return nil
	}
	// The relationship index update is ordered like IndexEdge's.
	s.RemoveRelationship(edgeID)
	// Like node writes (see IndexEdge): during a build the removal is handed
	// to the build, so its relationship stream cannot re-add the edge.
	if queued, err := s.readLockOrQueue(s.LifetimeContext(), deferredIndexWrite{edgeID: string(edgeID)}); queued || err != nil {
		return err
	}
	defer s.buildMu.RUnlock()
	s.removeEdgeOwned(edgeID)
	return nil
}

// removeEdgeOwned is RemoveEdge for a caller holding buildMu.
func (s *Service) removeEdgeOwned(edgeID storage.EdgeID) {
	if !s.buildInProgress.Load() {
		defer s.schedulePersist()
		if s.resultCache != nil {
			s.resultCache.Invalidate()
		}
	}
	s.indexMu.Lock()
	s.removeEdgeLocked(string(edgeID))
	s.indexMu.Unlock()
	if !s.buildInProgress.Load() {
		s.scheduleStrategyTransitionCheck()
	}
}

// HasRelationshipVectorEntries reports whether relationship vector metadata exists
// for a relationship type/property pair. Empty relationship type matches any type.
func (s *Service) HasRelationshipVectorEntries(relType, propertyKey string) bool {
	if s == nil || propertyKey == "" {
		return false
	}
	// The node and relationship metadata is written under indexMu (index
	// writes): lock order indexMu -> mu.
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for edgeID, props := range s.edgePropVector {
		if relType != "" && s.edgeTypes[edgeID] != relType {
			continue
		}
		if _, ok := props[propertyKey]; ok {
			return true
		}
	}
	return false
}

// CountPropertyVectorEntries reports the number of nodes that currently
// have a tracked vector entry for the given property key. Exposed for
// teardown / observability tests that need to assert DROP INDEX really
// purged the per-property bookkeeping.
func (s *Service) CountPropertyVectorEntries(propertyKey string) int {
	if s == nil || propertyKey == "" || s.savedUncompared() {
		return 0
	}
	// The node metadata is written under indexMu (index writes): lock order
	// indexMu -> mu.
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	count := 0
	for _, props := range s.nodePropVector {
		if _, ok := props[propertyKey]; ok {
			count++
		}
	}
	return count
}

// RemovePropertyVectorIndex tears down all in-memory vector entries that
// were indexed under the given property key (every node's property entry
// for it). Cypher DROP INDEX does not call it: those entries are projections
// of storage that every vector index on the property reads, so dropping one
// index keeps them (NOR-404). Nothing in the product calls it. An exact search
// that reads a node judges it by its stored vectors alone, and so takes the
// property again.
//
// Safe to call when the property was never indexed: it walks the
// nodePropVector map and is a no-op if no nodes recorded an entry for
// propertyKey. Callers are expected to also call DropIndex on the schema
// to remove the named-index entry that points at this property.
func (s *Service) RemovePropertyVectorIndex(propertyKey string) {
	if s == nil || propertyKey == "" {
		return
	}
	// During a build the removal is handed to the build in order with the
	// writes acknowledged before it, so it also removes their vectors.
	s.orderWithBuild(func() { s.removePropertyVectorIndexOwned(propertyKey) })
}

// removePropertyVectorIndexOwned is RemovePropertyVectorIndex's removal.
func (s *Service) removePropertyVectorIndexOwned(propertyKey string) {
	defer s.indexChanged()
	if !s.buildInProgress.Load() {
		defer s.schedulePersist()
		if s.resultCache != nil {
			s.resultCache.Invalidate()
		}
	}
	var live liveGraphWrite
	s.indexMu.Lock()
	s.admitLiveGraphWrite(&live, true)
	mark := s.hnswCatchUp.owedMark()
	defer func() {
		s.doGraphWork(s.finishLiveGraphWrite(&live, s.hnswCatchUp.owedMark()-mark))
	}()
	for nodeID, props := range s.nodePropVector {
		propID, ok := props[propertyKey]
		if !ok {
			continue
		}
		before := s.beginClusterNodeChangeLocked(nodeID)
		s.noteChangeLocked(nodeID)
		s.removeVectorLocked(propID)
		if s.servingGPUIndex() != nil {
			_ = s.servingGPUIndex().Remove(propID)
		}
		s.hnswRemoveLive(propID)
		s.retireClusterVectorLocked(propID)
		delete(props, propertyKey)
		if len(props) == 0 {
			delete(s.nodePropVector, nodeID)
		}
		s.publishNodeMembersLocked(nodeID)
		s.endClusterNodeChangeLocked(nodeID, before)
	}
}

// openBuildSnapshot opens the storage snapshot the build reads its baseline
// through, when the queue defers writes (the engine supports snapshots). The
// returned close is idempotent; the build closes the snapshot once its
// population is complete and certified (completeBuild).
func (s *Service) openBuildSnapshot(ctx context.Context) (storage.ReadSnapshotView, func(), error) {
	if !s.buildWrites.deferring.Load() {
		return nil, func() {}, nil
	}
	snapshot, err := storage.OpenReadSnapshot(ctx, s.engine)
	if err != nil {
		return nil, func() {}, err
	}
	var once lifecycle.OnceCompletion
	return snapshot, func() { once.Run(snapshot.Close) }, nil
}

// buildNodeIterator is the node source of the build: its snapshot, or the
// engine's own iterator when the build has no snapshot.
func (s *Service) buildNodeIterator(snapshot storage.ReadSnapshotView) NodeIterator {
	if snapshot != nil {
		return snapshot
	}
	if iterator, ok := s.engine.(NodeIterator); ok {
		return iterator
	}
	return nil
}

func iterateBuildNodes(ctx context.Context, iterator NodeIterator, fn func(*storage.Node) bool) (int, error) {
	if snapshot, ok := iterator.(storage.SearchNodeSnapshot); ok {
		return snapshot.IterateSearchNodes(ctx, fn)
	}
	return 0, iterator.IterateNodes(fn)
}

// buildRelationshipVectorIndexes installs the stored relationships' vectors,
// streamed from the build's snapshot (the engine itself when the build has
// none). Writes handed over meanwhile wait in the queue: they are applied
// after the baseline (completeBuildPopulation), so none is overtaken by this
// stream's copy. A stored relationship the index cannot serve (a budget
// refusal) stops the stream with that refusal: the population is incomplete,
// so the build fails and readiness is not published (endBuildWrites).
func (s *Service) buildRelationshipVectorIndexes(ctx context.Context, snapshot storage.ReadSnapshotView) error {
	if s == nil || !s.vectorEnabled.Load() {
		return nil
	}
	install := func(edge *storage.Edge) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.adoptBuildVectorDimensions(s.firstEdgeVectorDimensions(edge))
		s.indexMu.Lock()
		err := s.indexEdgeLocked(edge, false)
		s.indexMu.Unlock()
		return err
	}
	if snapshot != nil {
		return snapshot.StreamEdges(ctx, install)
	}
	return storage.StreamEdgesWithFallback(ctx, s.engine, 1000, install)
}

// handleOrphanedEmbedding handles the case where a vector/index hit refers to a node
// that no longer exists in storage (orphaned embedding). If err is storage.ErrNotFound,
// it logs once per node ID (when seenOrphans is provided), refreshes that node's index
// entries via RefreshNode, and returns true so the caller can skip the result. The
// refresh removes them, unless the node was stored again after this read.
// If seenOrphans is non-nil and the node ID was already seen this request, it returns true
// without logging or refreshing again. If err is not ErrNotFound, returns false.
func (s *Service) handleOrphanedEmbedding(ctx context.Context, nodeIDStr string, err error, seenOrphans map[string]bool) bool {
	if !errors.Is(err, storage.ErrNotFound) {
		return false
	}
	if s.indexedScope(ctx) != nil {
		return true // An invisible node must never be treated as an index orphan.
	}
	if seenOrphans != nil && seenOrphans[nodeIDStr] {
		return true // already logged and refreshed this request
	}
	s.logPrintf("[search] orphaned embedding detected, removing from indexes: nodeID=%s", nodeIDStr)
	if removeErr := s.RefreshNode(ctx, storage.NodeID(nodeIDStr)); removeErr != nil {
		s.logPrintf("[search] failed to remove orphaned embedding for nodeID=%s: %v", nodeIDStr, removeErr)
	} else {
		candidatesOf(ctx).gone.Add(1)
	}
	if seenOrphans != nil {
		seenOrphans[nodeIDStr] = true
	}
	return true
}

// NodeIterator is an interface for streaming node iteration.
type NodeIterator interface {
	IterateNodes(fn func(*storage.Node) bool) error
}

// BuildIndexes builds search indexes from all nodes in the engine.
// Call this after storage (and WAL recovery) so indexes reflect durable state.
// When both fulltext and vector index paths are set, tries to load both from disk;
// if both load with count > 0 (and semver format version matches), the full iteration
// is skipped. Otherwise iterates over storage and saves both indexes at the end when paths are set.
func (s *Service) BuildIndexes(ctx context.Context) (resultErr error) {
	var notifications []func()
	// Retry owners may re-enter the service. Run them after all build locks,
	// snapshots and the service read lease have been released.
	defer func() {
		for _, notify := range notifications {
			notify()
		}
	}()
	ctx, finishRead, err := s.beginRead(ctx)
	if err != nil {
		return err
	}
	defer finishRead()
	// The build reads its baseline (nodes, relationships) through one storage
	// snapshot, opened after the queue: a write whose search call ran live
	// before the queue opened committed before the snapshot, which therefore
	// holds it. Live writes from here until buildMu is released are handed to
	// this build, which applies them after the baseline, in order
	// (build_write_queue.go). On an engine without read snapshots writes wait
	// for the build instead.
	s.beginBuildWrites(storage.SupportsReadSnapshot(ctx, s.engine))
	s.buildMu.Lock()
	unlock := sync.OnceFunc(s.unlockBuild)
	defer unlock()
	defer func() {
		if resultErr == nil {
			resultErr = ctx.Err()
		}
		resultErr, notifications = s.endBuildWrites(ctx, resultErr, unlock)
	}()
	s.startBuildWrites()
	s.ready.Store(false)
	s.building.Store(true)
	s.buildStartedUnix.Store(time.Now().Unix())
	s.buildProcessed.Store(0)
	s.buildUnreadable.Store(0)
	s.buildTotalNodes.Store(0)
	s.setBuildPhase("loading_existing_indexes")
	if err := s.beginPopulationPersistence(); err != nil {
		return err
	}
	snapshot, closeSnapshot, snapErr := s.openBuildSnapshot(ctx)
	if snapErr != nil {
		return snapErr
	}
	defer closeSnapshot()
	s.buildRequired.Store(true)
	// When both indexes are disabled there is nothing to build (the search handler
	// reports search_disabled_for_database).
	// endBuildWrites still completes the sequence before publishing readiness.
	bm25On := s.bm25Enabled.Load()
	vecOn := s.vectorEnabled.Load()
	if !bm25On && !vecOn {
		s.logPrintf("📇 Search: both BM25 and vector disabled — skipping index build")
		s.setFulltext(disabledBM25Index{})
		return nil
	}
	s.hnswVectorsChanging.Store(true)
	defer s.hnswVectorsChanging.Store(false)
	s.resetANNForBuild()
	s.resetIncompletePopulation()
	s.indexChanged()
	s.buildInProgress.Store(true)
	defer func() {
		s.buildInProgress.Store(false)
		// Loading persisted indexes doesn't go through indexNodeLocked.
		s.indexChanged()
	}()

	// When BM25 alone is disabled, swap in the no-op stub so the existing
	// BuildIndexes code paths don't materialize anything fulltext-side.
	// When vector alone is disabled, warmupVectorPipeline short-circuits
	// and the iteration loop's vector-side adds become no-ops in IndexNode.
	if !bm25On {
		s.logPrintf("📇 Search: BM25 disabled — skipping fulltext build")
		s.setFulltext(disabledBM25Index{})
	}
	if sec := envutil.GetInt("NORNICDB_SEARCH_BUILD_PROGRESS_LOG_SEC", 15); sec > 0 {
		interval := time.Duration(sec) * time.Second
		ticker := time.NewTicker(interval)
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-ticker.C:
					phase := "unknown"
					if p, ok := s.buildPhase.Load().(string); ok && p != "" {
						phase = p
					}
					processed := s.buildProcessed.Load()
					total := s.buildTotalNodes.Load()
					s.logPrintf("📇 BuildIndexes progress: phase=%s processed=%d/%d", phase, processed, total)
				case <-stop:
					return
				}
			}
		}()
		defer func() { close(stop); ticker.Stop(); <-done }()
	}

	// Clear cache once for the whole build so IndexNode/RemoveNode don't clear per node.
	if s.resultCache != nil {
		s.resultCache.Invalidate()
	}

	s.mu.RLock()
	fulltextPath := s.fulltextIndexPath
	vectorPath := s.vectorIndexPath
	hnswPath := s.hnswIndexPath
	s.mu.RUnlock()
	if !s.persistEnabled.Load() {
		fulltextPath = ""
		vectorPath = ""
		hnswPath = ""
	}
	if s.vectorEnabled.Load() && s.vectorStorageMode == "disk" && vectorPath == "" {
		return fmt.Errorf("search: vector disk storage requires index persistence and a configured vector index path")
	}
	// Service has one constructor/loader/policy decision for saved vectors,
	// shared with first live use. Integrity is not database source equality.
	var sourceStamp string
	if fulltextPath != "" || vectorPath != "" || hnswPath != "" {
		var err error
		sourceStamp, err = s.vectorSourceStamp(ctx, snapshot)
		if err != nil {
			return err
		}
	}
	vectorsAdmitted := false
	if w := s.population.work; w != nil && snapshot != nil {
		// A new population is certifiable only while its source capture stays
		// pinned through final comparison. Independent before/after stamps
		// cannot prove fallback traversal observed one state. sourceStamp
		// still admits an already-certified saved tuple without traversal.
		w.baseline = populationRecord{SourceStamp: sourceStamp, VectorSettings: s.vectorSourcePolicy()}
	}
	var storageNodeCount int64
	if n, err := s.engine.NodeCount(ctx); err == nil {
		storageNodeCount = n
		if n > 0 {
			s.buildTotalNodes.Store(n)
		}
	}

	skipIteration := false
	restartVectorStore := false
	forceFulltextRebuild := false
	forceVectorRebuild := false
	forceHNSWRebuild := false
	forceRoutingRebuild := false
	hnswLoadedFromDisk := false
	hnswWarmupReason := ""

	settingsPath := searchBuildSettingsPath(fulltextPath, vectorPath, hnswPath)
	currentSettings := s.currentSearchBuildSettings()
	s.population.textSettings = currentSettings.BM25
	savedSettings, err := loadSearchBuildSettings(settingsPath, s.savedFiles)
	if err != nil {
		s.logPrintf("⚠️ BuildIndexes: failed to load build settings metadata (%s): %v", settingsPath, err)
		if errors.Is(err, ErrSavedFileRejected) {
			forceFulltextRebuild, forceVectorRebuild = true, true
			forceHNSWRebuild, forceRoutingRebuild = true, true
		}
	}
	if savedSettings != nil {
		forceFulltextRebuild = savedSettings.BM25 != currentSettings.BM25
		if forceFulltextRebuild && bm25SettingsEquivalent(savedSettings.BM25, currentSettings.BM25, bm25V2FormatVersion) {
			forceFulltextRebuild = false
		}
		forceVectorRebuild = savedSettings.Vector != currentSettings.Vector
		forceHNSWRebuild = savedSettings.HNSW != currentSettings.HNSW
		forceRoutingRebuild = savedSettings.Routing != currentSettings.Routing
		if forceFulltextRebuild {
			s.logPrintf("📇 BuildIndexes: BM25 settings changed; forcing BM25 rebuild")
		}
		if forceVectorRebuild {
			s.logPrintf("📇 BuildIndexes: vector settings changed; forcing vector rebuild")
		}
		if forceHNSWRebuild {
			s.logPrintf("📇 BuildIndexes: HNSW settings changed; forcing HNSW rebuild")
		}
		if forceRoutingRebuild {
			s.logPrintf("📇 BuildIndexes: routing/k-means settings changed; forcing routing artifact rebuild")
		}
	}
	if s.population.work.restart {
		// An interrupted or failed source is never admitted by file count or
		// settings compatibility. Reconstruct every source from storage.
		forceFulltextRebuild, forceVectorRebuild = true, true
		forceHNSWRebuild, forceRoutingRebuild = true, true
	}

	// A saved fulltext belongs to the same population as the saved vectors, so
	// it is this database's rows only under the saved population's source
	// certificate. A positive document count is not source authority: a write
	// that never reached the search service changed the source while the saved
	// rows stayed behind. Without that proof the files of a complete population
	// can still be compared with the stored nodes (saved_population.go).
	savedRecord, recordErr := s.savedPopulationSource()
	if recordErr != nil {
		return recordErr
	}
	// Files saved under settings nobody knows are neither taken nor compared. The
	// settings file is replaced by itself, so the record has to name them as well.
	settingsKnown := savedSettings != nil && bm25SettingsEquivalent(savedRecord.TextSettings, currentSettings.BM25, bm25V2FormatVersion)
	if savedRecord.GraphSettings != ivfHNSWGenerationSettings() {
		forceHNSWRebuild, forceRoutingRebuild = true, true
	}
	sourceUnchanged := settingsKnown && savedRecord.admits(sourceStamp)
	comparable, notComparable := s.savedPopulationComparable(savedRecord, settingsKnown,
		forceFulltextRebuild || forceVectorRebuild || s.population.work.restart)
	if !vectorFileHasVectors(vectorPath) {
		// Loading a text and comparing it is not reliably faster than building it,
		// and what saves time, the graph, is not there.
		sourceUnchanged, comparable, notComparable = false, false, "no vectors were saved"
	}
	fulltextAdmitted := false
	if bm25On && fulltextPath != "" && !s.population.work.restart {
		fulltextAdmitted = sourceUnchanged || comparable
		if !fulltextAdmitted {
			// Rows from a source the database no longer equals are discarded,
			// including entries for nodes the source no longer holds.
			forceFulltextRebuild = true
			s.logPrintf("📇 BuildIndexes: saved BM25 has no equal database source certificate; rebuilding fulltext from storage (%s)", notComparable)
		}
	}
	if fulltextAdmitted {
		s.beginSavedLoad()
		_ = s.loadFulltext(fulltextPath)
		// Another text file than the one the record names is compared at best.
		sourceUnchanged = sourceUnchanged && savedRecord.TextDigest == s.savedTextDigest()
		if s.fulltext().Count() == 0 {
			if info, statErr := security.RootedStat(fulltextPath); statErr == nil {
				s.logPrintf("📇 BuildIndexes: BM25 file present but loaded 0 docs (%s, %d bytes); rebuilding from storage",
					fulltextPath, info.Size())
			}
		}
	}
	// A populated file is reusable only after source/projection admission. Every
	// failure to admit a well-formed tuple forces an ordinary rebuild; it never
	// installs rows the database source did not certify. The build installs a
	// fresh store and retires the preceding one through its lifetime owner, so a
	// superseded file or directory capability is never retained.
	if vectorPath != "" && !s.population.work.restart && s.vectorStorageMode != "memory" && s.vectorIndex != nil {
		s.indexMu.Lock()
		var candidate *VectorFileStore
		var rejected bool
		var admissionErr error
		if _, statErr := security.RootedStat(vectorPath + ".vec"); statErr == nil {
			dims := s.vectorIndex.GetDimensions()
			if dims <= 0 {
				dims = DefaultVectorDimensions
			}
			candidate, rejected, admissionErr = s.openVectorStore(ctx, vectorPath, dims, sourceStamp, comparable)
			vectorsAdmitted = candidate != nil && candidate.checkpointLoaded && !rejected
			if vectorsAdmitted && sourceUnchanged {
				sourceUnchanged, admissionErr = s.vectorStoreSourceAdmitted(candidate, sourceStamp)
			}
			if vectorsAdmitted && !sourceUnchanged && candidate.Count() == 0 {
				admissionErr = errors.Join(admissionErr, candidate.Close())
				candidate, rejected, vectorsAdmitted = nil, true, false
			}
		}
		if admissionErr == nil && candidate != nil {
			s.beginSavedLoad()
			labels, types, named, properties, chunks, complete := candidate.NodeQueryMetadataWithTypes()
			s.mu.Lock()
			s.replaceVectorFileStoreLocked(candidate)
			if complete {
				s.nodeLabels, s.nodeTypes = labels, types
				s.documentKinds.reset()
				s.nodeNamedVector, s.nodePropVector, s.nodeChunkVectors = named, properties, chunks
				s.rebuildNodeMembersLocked()
				clear(s.nodeChunkSpans)
			}
			s.mu.Unlock()
		}
		s.indexMu.Unlock()
		if admissionErr != nil {
			return admissionErr
		}
		if rejected {
			// The saved tuple has no certificate equal to this build's pinned
			// source, so neither it nor an in-process store holding those same
			// entries is this database's projection: a positive count says an
			// entry exists, not that it equals the source. The population is
			// rebuilt from the pinned source instead of resumed; only an
			// admitted checkpoint above keeps its loaded entries.
			s.logPrintf("📇 BuildIndexes: saved vector checkpoint has no equal source certificate; rebuilding vectors from the pinned source")
			forceVectorRebuild = true
			forceHNSWRebuild, forceRoutingRebuild = true, true
		}
	}
	compareSaved := comparable && !sourceUnchanged && (vectorsAdmitted || s.fulltext().Count() > 0)
	if (fulltextAdmitted || vectorsAdmitted) && !sourceUnchanged && !compareSaved {
		// There is nothing to compare with: an ordinary build.
		if comparable {
			notComparable = "neither the text nor the vectors could be loaded"
		}
		s.logPrintf("📇 BuildIndexes: the saved search indexes are not used (%s); building them anew", notComparable)
		forceFulltextRebuild, forceVectorRebuild = true, true
		forceHNSWRebuild, forceRoutingRebuild = true, true
	}

	s.fulltextRebuilt.Store(bm25On && forceFulltextRebuild)
	if forceFulltextRebuild && s.fulltext().Count() > 0 {
		s.fulltext().Clear()
	}
	if forceVectorRebuild {
		restartVectorStore = true
		vectorsAdmitted = false
		s.mu.Lock()
		s.closeVectorFileStoreLocked()
		s.mu.Unlock()
		if s.vectorIndex != nil {
			s.vectorIndex.Clear()
		}
	}
	if !compareSaved {
		s.endSavedLoad() // what is loaded is what is stored, the rest is discarded
	}
	if forceRoutingRebuild {
		// The cluster generation was retired with its population at the
		// start of the build (resetANNForBuild); a persisted one built under
		// the old settings is not restored (its manifest records them).
		forceHNSWRebuild = true
		if err := s.savedFiles.removeIVFPQBundle(s.ivfpqPersistenceBasePath(vectorPath, hnswPath)); err != nil {
			s.recordLifetimeOutcome("IVFPQ removal", err)
		}
	}
	// When both paths are set and both indexes have content, skip the full iteration.
	vectorCount := s.EmbeddingCount()
	shouldClearStaleDisk := false
	// A comparison itself removes what an emptied database no longer holds.
	if !compareSaved && storageNodeCount == 0 && (s.fulltext().Count() > 0 || vectorCount > 0) {
		// Only clear disk-backed indexes when we can prove storage changed after
		// those artifacts were written (e.g., DB dropped/recreated with same name).
		// This avoids breaking valid "disk-only bootstrap" test/restore scenarios.
		if p, ok := s.engine.(interface{ LastWriteTime() time.Time }); ok {
			if lastWrite := p.LastWriteTime(); !lastWrite.IsZero() {
				if info, statErr := security.RootedStat(vectorPath + ".vec"); statErr == nil {
					shouldClearStaleDisk = lastWrite.After(info.ModTime())
				}
			}
		}
	}
	if shouldClearStaleDisk {
		s.logPrintf("📇 BuildIndexes: storage is empty and newer than disk indexes; clearing stale search artifacts")
		s.fulltext().Clear()
		vectorCount = 0
		restartVectorStore = true
		forceHNSWRebuild = true
		forceRoutingRebuild = true
		s.mu.Lock()
		s.closeVectorFileStoreLocked()
		s.mu.Unlock()
		if s.vectorIndex != nil {
			s.vectorIndex.Clear()
		}
		s.publishVectorServing(func() {
			s.hnswMu.Lock()
			if s.servingHNSW() != nil {
				s.servingHNSW().Clear()
				s.hnswIndex = nil
			}
			s.hnswMu.Unlock()
		}, true)
	}
	if vectorsAdmitted && !compareSaved && fulltextPath != "" && vectorPath != "" && s.fulltext().Count() > 0 && vectorCount > 0 {
		skipIteration = true
		if w := s.population.work; w != nil {
			w.certificate = w.previous
		}
		s.logPrintf("📇 Search indexes loaded from disk (BM25: %d docs, vector: %d); skipping node-iteration rebuild",
			s.fulltext().Count(), vectorCount)
	}
	// When only BM25 loaded with content but vector is empty, we still iterate to build vectors
	// but skip re-indexing fulltext so we don't throw away the on-disk BM25.
	skipFulltextRebuild := fulltextPath != "" && s.fulltext().Count() > 0 && vectorCount == 0
	if skipFulltextRebuild {
		s.logPrintf("📇 Search indexes loaded from disk (BM25: %d docs); rebuilding vector index only",
			s.fulltext().Count())
	}
	// When BM25 is disabled, also skip the fulltext side of the iteration
	// loop. Otherwise the loop still calls extractSearchableText (which walks
	// every property of every node) and feeds it into the no-op stub —
	// real CPU cost for results that go to /dev/null.
	if !bm25On {
		skipFulltextRebuild = true
	}

	// A last write later than the committed payload means the saved vector set
	// may predate the database. It is a conservative extra restart, never an
	// acceptance: the source certificate above remains the admission decision.
	s.mu.RLock()
	hasFileStore := s.vectorFileStore != nil
	s.mu.RUnlock()
	if !skipIteration && !compareSaved && vectorPath != "" && hasFileStore {
		if lastWrite := s.lastWriteTime(); !lastWrite.IsZero() {
			if info, err := security.RootedStat(vectorPath + ".vec"); err == nil {
				if lastWrite.After(info.ModTime()) {
					restartVectorStore = true
					vectorsAdmitted = false
					s.logPrintf("📇 BuildIndexes: db updated after vector store (db=%s, vec=%s); restarting vector build",
						lastWrite.Format(time.RFC3339), info.ModTime().Format(time.RFC3339))
					s.mu.Lock()
					s.closeVectorFileStoreLocked()
					s.mu.Unlock()
				}
			}
		}
	}

	// Resume vector build when a file-backed store already exists and we're rebuilding.
	resumeVectors := false
	resumeCount := 0
	s.mu.Lock()
	if !skipIteration && !compareSaved && !restartVectorStore && vectorPath != "" && s.vectorFileStore != nil {
		resumeCount = s.vectorFileStore.Count()
		resumeVectors = resumeCount > 0
	}
	s.resumeVectorBuild = resumeVectors
	s.mu.Unlock()
	if resumeVectors {
		s.logPrintf("📇 BuildIndexes: resuming vector store with %d existing vectors", resumeCount)
	}
	defer func() {
		s.mu.Lock()
		s.resumeVectorBuild = false
		s.mu.Unlock()
	}()

	// When the saved vectors stay and HNSW is active, load HNSW from disk so warmup does not rebuild it.
	cpuBruteMaxN := cpuBruteForceMaxN()
	if (skipIteration || compareSaved) && hnswPath != "" && vectorCount > 0 && vectorCount >= cpuBruteMaxN {
		dimensions := s.VectorIndexDimensions()
		var loaded *HNSWIndex
		var err error
		// Graph-only HNSW loads in lookup mode to avoid duplicating vectors in RAM
		// (canonical vectors remain in vector index / file store).
		want := s.hnswConfig()
		s.mu.RLock()
		vectors := s.vectorFileStore
		s.mu.RUnlock()
		loaded, hnswWarmupReason, err = s.loadSavedGraph(hnswPath, vectors, skipIteration)
		if forceHNSWRebuild {
			hnswWarmupReason = "settings changed"
			s.logPrintf("📇 HNSW on-disk index ignored due to settings change; rebuilding")
		} else if err == nil && loaded != nil && dimensions > 0 && loaded.GetDimensions() == dimensions {
			have := loaded.Config()
			if have.M != want.M || have.EfConstruction != want.EfConstruction || have.EfSearch != want.EfSearch {
				hnswWarmupReason = "config changed"
				s.logPrintf("📇 HNSW config changed (old m=%d efc=%d efs=%d, new m=%d efc=%d efs=%d); rebuilding",
					have.M, have.EfConstruction, have.EfSearch, want.M, want.EfConstruction, want.EfSearch)
			} else {
				// Beam factor is query-only tuning and does not affect the persisted
				// graph, so apply it without paying for an index rebuild.
				loaded.setSearchBeamFactor(want.SearchBeamFactor)
				s.takeLexicalHints(loaded)
				// Restore the collection's encoding before publishing the saved
				// graph. Request strategy resolution only reuses ready graphs;
				// it no longer owns construction or policy activation.
				if err := loaded.SetQuantization(ctx, want.Quantization); err != nil {
					return err
				}
				s.publishVectorServing(func() {
					s.hnswMu.Lock()
					s.hnswIndex = loaded
					s.hnswMu.Unlock()
				}, true)
				hnswLoadedFromDisk = true
				s.logPrintf("📇 HNSW index loaded from disk: vectors=%d tombstone_ratio=%.2f", loaded.Size(), loaded.TombstoneRatio())
			}
		} else if err != nil {
			hnswWarmupReason = fmt.Sprintf("load failed: %v", err)
		} else if loaded == nil && hnswWarmupReason != "" {
			s.logPrintf("📇 HNSW on-disk index ignored: %s", hnswWarmupReason)
		} else if loaded == nil {
			if info, statErr := security.RootedStat(hnswPath); statErr == nil {
				if info.Size() == 0 {
					hnswWarmupReason = "index file exists but is empty"
				} else {
					hnswWarmupReason = fmt.Sprintf("index file exists (%d bytes) but could not be decoded", info.Size())
				}
			} else if errors.Is(statErr, os.ErrNotExist) {
				hnswWarmupReason = "index file missing"
			} else {
				hnswWarmupReason = fmt.Sprintf("index file stat failed: %v", statErr)
			}
		} else if dimensions > 0 && loaded.GetDimensions() != dimensions {
			hnswWarmupReason = fmt.Sprintf("dimension mismatch (disk=%d current=%d)", loaded.GetDimensions(), dimensions)
		}
	}
	if (skipIteration || compareSaved) && vectorCount > 0 && vectorCount >= cpuBruteMaxN && !hnswLoadedFromDisk {
		if hnswWarmupReason == "" {
			if hnswPath == "" {
				hnswWarmupReason = "hnsw path not configured"
			} else {
				hnswWarmupReason = "no reusable on-disk HNSW"
			}
		}
		s.logPrintf("📇 BuildIndexes: base indexes loaded; warmup will build HNSW (%s)", hnswWarmupReason)
	}

	if err := s.preparePopulationArtifacts(); err != nil {
		return err
	}
	if w := s.population.work; w.prepared {
		fulltextPath, vectorPath, hnswPath = w.working[0], w.working[1], w.working[2]
	}
	if skipIteration {
		return s.completeBuild(ctx, snapshot, closeSnapshot, fulltextPath, true, 0)
	}

	// Start from 0 only when we cannot resume (missing/corrupt .vec/.meta). Otherwise keep existing .vec/.meta.
	if vectorPath != "" && !resumeVectors && !compareSaved {
		removeVectorFiles(vectorPath)
		s.mu.Lock()
		s.closeVectorFileStoreLocked()
		s.mu.Unlock()
	}

	var saved *savedPopulation
	if compareSaved {
		s.mu.RLock()
		vectors := s.vectorFileStore
		s.mu.RUnlock()
		s.population.work.compared = true
		s.loadCompressedForComparison(vectors)
		saved = s.compareWithSaved(vectors)
		s.logPrintf("📇 BuildIndexes: saved search indexes loaded (BM25: %d docs, vector: %d), but the database may have changed since; comparing them with the stored nodes",
			s.fulltext().Count(), vectorCount)
	} else if vectorPath != "" {
		s.logPrintf("📇 BuildIndexes: building from storage (file-backed vector store)")
	} else {
		s.logPrintf("📇 BuildIndexes: building from storage (vector index in memory)")
	}
	s.setBuildPhase("iterating_nodes")
	iterator := s.buildNodeIterator(snapshot)
	count := 0
	indexBatch := func(batch []*storage.Node) error {
		filtered := make([]*storage.Node, 0, len(batch))
		for _, n := range batch {
			shouldIndex, err := s.shouldIndexNode(ctx, n)
			if err != nil {
				return err
			}
			if shouldIndex {
				filtered = append(filtered, n)
			}
		}
		if saved != nil {
			saved.weighWidth(filtered)
		}
		s.adoptBuildBatchDimensions(filtered)
		if saved != nil {
			if err := saved.install(filtered); err != nil {
				return err
			}
			count += len(batch)
			s.buildProcessed.Store(int64(count))
			return nil
		}
		if iterator != nil && (s.bm25MemoryMaxBytes > 0 || s.vectorMemoryMaxBytes > 0 || s.metadataMemoryMaxBytes > 0) {
			s.indexMu.Lock()
			defer s.indexMu.Unlock()
			if s.vectorStorageMode != "memory" && vectorPath != "" {
				if err := s.ensureVectorFileStore(); err != nil {
					return err
				}
			}
			for _, node := range filtered {
				if err := s.indexNodeAsLocked(node, false, true, installBuild, nil, nil); err != nil {
					return err
				}
			}
			count += len(batch)
			s.buildProcessed.Store(int64(count))
			return nil
		}
		if !skipFulltextRebuild {
			entries := make([]FulltextBatchEntry, 0, len(filtered))
			for _, n := range filtered {
				text := s.extractSearchableText(n)
				entries = append(entries, FulltextBatchEntry{ID: string(n.ID), Text: text, Fields: s.searchableFieldTexts(n, s.FulltextProperties())})
			}
			chunkSize := fulltextIndexChunkSize
			if chunkSize <= 0 {
				chunkSize = len(entries)
			}
			for i := 0; i < len(entries); i += chunkSize {
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}
				end := i + chunkSize
				if end > len(entries) {
					end = len(entries)
				}
				s.fulltext().IndexBatch(entries[i:end])
				// Keep heartbeat progress moving during heavy BM25 batch work.
				s.buildProcessed.Store(int64(count + end))
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		s.indexMu.Lock()
		for _, n := range filtered {
			if err := s.indexNodeAsLocked(n, true, true, installBuild, nil, nil); err != nil {
				s.indexMu.Unlock()
				return err
			}
		}
		s.indexMu.Unlock()
		count += len(batch)
		s.buildProcessed.Store(int64(count))
		return nil
	}
	// A row count alone can retain gigabytes of decoded lists and vectors.
	// Apply the same memory bound to snapshot and fallback populations. A
	// single oversized row is indexed alone and released immediately.
	const maxBuildBatchBytes = 16 << 20
	var batch []*storage.Node
	var batchBytes int64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := indexBatch(batch); err != nil {
			return err
		}
		clear(batch)
		batch = batch[:0]
		batchBytes = 0
		if count%fulltextBuildBatchSize == 0 {
			s.logPrintf("📊 Indexed %d nodes...", count)
		}
		return nil
	}
	collect := func(node *storage.Node) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := storage.EstimateNodeReadCacheBytes(node)
		if len(batch) > 0 && size > maxBuildBatchBytes-batchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, node)
		batchBytes += size
		// Keep the progress heartbeat live while accumulating a batch.
		s.buildProcessed.Store(int64(count + len(batch)))
		if len(batch) >= fulltextBuildBatchSize || batchBytes >= maxBuildBatchBytes {
			return flush()
		}
		return nil
	}
	skipped := 0
	if iterator != nil {
		var flushErr error
		skipped, err = iterateBuildNodes(ctx, iterator, func(node *storage.Node) bool {
			flushErr = collect(node)
			return flushErr == nil
		})
		s.buildUnreadable.Store(int64(skipped))
		if err != nil {
			return err
		}
		if skipped > 0 {
			s.logPrintf("Search build omitted %d unreadable node bodies", skipped)
		}
		if flushErr != nil {
			return flushErr
		}
	} else if err := storage.StreamNodesWithFallback(ctx, s.engine, storage.StreamChunkSize, collect); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if saved != nil {
		if err := saved.finish(); err != nil {
			return err
		}
	}
	s.logPrintf("📊 Indexed %d total nodes", count)
	s.logPrintf("📇 BuildIndexes: base index iteration complete (processed=%d)", count)
	return s.completeBuild(ctx, snapshot, closeSnapshot, fulltextPath, false, skipped)
}

// completeBuild is the end of every build, once the nodes are in the indexes:
// the relationships and the queued writes, the base save, the warmup and the
// final save. asSaved says that the files hold the nodes as they are stored, so
// that they need no base save. unreadable is the number of nodes the build could
// not read.
func (s *Service) completeBuild(ctx context.Context, snapshot storage.ReadSnapshotView, closeSnapshot func(), fulltextPath string, asSaved bool, unreadable int) error {
	// Saved files restore no relationship: all of them come from the snapshot.
	s.setBuildPhase("iterating_relationship_vectors")
	if err := s.buildRelationshipVectorIndexes(ctx, snapshot); err != nil {
		return err
	}
	// Keep the source pinned through certification: suppression tombstones
	// must remain visible until the final source comparison.
	if err := s.completeBuildPopulation(); err != nil {
		return err
	}
	if asSaved {
		closeSnapshot()
	} else if s.population.savesAfterwards = s.savesAfterReady(); s.population.savesAfterwards {
		closeSnapshot()
	} else {
		// Persist BM25 + vector store before HNSW/k-means build so base indexes are durable.
		s.setBuildPhase("persisting_base_indexes")
		if unreadable == 0 {
			if err := s.bindPopulationSource(ctx); err != nil {
				return err
			}
		}
		closeSnapshot()
		if err := s.persistBaseIndexes(); err != nil {
			return err
		}
	}
	if err := s.warmupPopulation(ctx, fulltextPath, asSaved); err != nil {
		return err
	}
	// Writes handed over since the last step, including during the
	// warmup, which reloaded BM25 first, reach the final save.
	if err := s.drainBuildWrites(); err != nil {
		return err
	}
	s.finishBuildWithFinalPersist(ctx)
	return nil
}

// warmupPopulation runs the vector warmup of a build. If it has a graph to build, a
// persisted BM25 is dropped from memory meanwhile (keeping memory bounded) and
// reloaded from disk before anything reads it: before a cluster generation derives
// its lexical state from it, else after warmup. It has none if the nodes came from
// the files as they are (asSaved), a saved graph serves or there is no vector.
func (s *Service) warmupPopulation(ctx context.Context, fulltextPath string, asSaved bool) error {
	s.logPrintf("📇 BuildIndexes: starting vector pipeline warmup (k-means may run)...")
	s.setBuildPhase("warmup_hnsw_or_kmeans")
	s.hnswMu.RLock()
	graphServes := s.servingHNSW() != nil
	s.hnswMu.RUnlock()
	if fulltextPath == "" || asSaved || graphServes || s.EmbeddingCount() == 0 {
		s.warmupVectorPipeline(ctx, nil)
		return nil
	}
	// A compatible, unchanged BM25 may still use the committed checkpoint;
	// replacement saves use the private destination instead.
	if w := s.population.work; w != nil && w.prepared {
		if _, err := security.RootedStat(fulltextPath); os.IsNotExist(err) {
			fulltextPath = w.canonical[0]
		}
	}
	expectedFulltextCount := s.fulltext().Count()
	s.fulltext().Clear()
	s.logPrintf("📇 BuildIndexes: cleared BM25 in-memory state (will reload after warmup)")
	reloaded := false
	var reloadErr error
	reload := func() error {
		if !reloaded {
			reloaded = true
			if reloadErr = s.reloadFulltextAfterWarmup(fulltextPath, expectedFulltextCount); reloadErr == nil {
				s.logPrintf("📇 BuildIndexes: reloaded BM25 from disk")
			}
		}
		return reloadErr
	}
	s.warmupVectorPipeline(ctx, reload)
	return reload()
}

func (s *Service) reloadFulltextAfterWarmup(path string, expectedCount int) error {
	if err := s.loadFulltext(path); err != nil {
		return fmt.Errorf("reload BM25 index after vector warmup: %w", err)
	}
	if actual := s.fulltext().Count(); actual != expectedCount {
		return fmt.Errorf("reload BM25 index after vector warmup: document count mismatch: got %d, want %d", actual, expectedCount)
	}
	return nil
}

func (s *Service) finishBuildWithFinalPersist(ctx context.Context) {
	s.setBuildPhase("persisting_final_indexes")
	s.buildInProgress.Store(false)
	s.indexChanged()
	if !s.population.savesAfterwards {
		s.runPersistWithContext(ctx)
	}
	// endBuildWrites owns readiness: acknowledged writes can still be queued
	// behind an atEnd operation, or handed to another waiting build.
}

// warmupVectorPipeline creates the vector search pipeline (and builds HNSW or IVF-HNSW if needed) so that
// the first user search is fast. When clustering is enabled and there are enough embeddings, runs
// k-means and builds per-cluster HNSW (IVF-HNSW) first so the pipeline uses IVF-HNSW instead of global HNSW.
//
// lexicalReady, when set, makes the served fulltext available before a
// cluster generation's lexical state is derived (a persistent build drops BM25
// from memory during warmup).
func (s *Service) warmupVectorPipeline(ctx context.Context, lexicalReady func() error) {
	s.hnswVectorsChanging.Store(false)
	if !s.vectorEnabled.Load() {
		s.logPrintf("🔍 Vector search disabled — skipping ANN warmup")
		return
	}
	n := s.EmbeddingCount()
	if n == 0 {
		return
	}
	s.logPrintf("🔍 Warming up vector search pipeline (%d vectors)...", n)
	start := time.Now()

	if err := s.warmupClusteredStrategy(ctx, n, lexicalReady); err != nil {
		if ctx.Err() != nil {
			return
		}
		s.logPrintf("⚠️ Clustering during warmup failed (will use global HNSW): %v", err)
	}

	pipeline, err := s.getOrCreateVectorPipeline(ctx)
	if err != nil {
		s.logPrintf("⚠️ Vector pipeline warmup failed (first search may be slow): %v", err)
		return
	}
	// Explicit warmup waits for publication; request callers keep serving exact search.
	switch pipeline.candidateGen.(type) {
	case *BruteForceCandidateGen, *FileStoreBruteForceCandidateGen:
		if s.desiredRuntimeStrategy(n) == strategyModeHNSW {
			if _, err := s.getOrCreateHNSWIndex(ctx, s.VectorIndexDimensions()); err != nil {
				return
			}
			if _, err := s.getOrCreateVectorPipeline(ctx); err != nil {
				return
			}
		}
	}
	s.logPrintf("🔍 Vector search pipeline ready in %v", time.Since(start))
}

func (s *Service) warmupClusteredStrategy(ctx context.Context, vectorCount int, lexicalReady func() error) error {
	// When clustering is enabled and we have enough embeddings, restore or run k-means and build IVF-HNSW.
	// If centroids are persisted (from previous IVF-HNSW save), load them and skip k-means so warmup is fast.
	if !s.IsClusteringEnabled() || vectorCount < s.GetMinEmbeddingsForClustering() {
		return nil
	}
	s.mu.RLock()
	clusterIndex := s.currentClusterIndex()
	hnswPath := s.hnswIndexPath
	s.mu.RUnlock()
	// Reconcile the cluster index with the vector store so restore and
	// k-means see the canonical population (same as TriggerClustering).
	s.reconcileClusterPopulation(vectorCount)
	if s.tryRestoreClusteredWarmupFromDisk(ctx, clusterIndex, hnswPath, lexicalReady) {
		return nil
	}
	if err := s.triggerClustering(ctx, lexicalReady); err != nil {
		return err
	}
	return nil
}

func (s *Service) tryRestoreClusteredWarmupFromDisk(ctx context.Context, clusterIndex *gpu.ClusterIndex, hnswPath string, lexicalReady func() error) bool {
	// Skip k-means only on initial load when we have persisted IVF-HNSW cluster files.
	// Centroids are derived from the live members of the hnsw_ivf/ cluster files + vectors (graph-only).
	// The re-cluster timer still runs later and will re-run k-means when enabled.
	if clusterIndex == nil || hnswPath == "" || s.EmbeddingCount() == 0 {
		return false
	}
	vectorLookup := s.getVectorLookup()
	if vectorLookup == nil {
		return false
	}
	// One manifest is read once: the routing and the graphs restored both come
	// from the generation it names, built under the current settings.
	manifest, manifestErr := readIVFHNSWManifest(ivfHNSWDir(hnswPath), s.savedFiles)
	var centroids [][]float32
	var idToCluster map[string]int
	deriveErr := manifestErr
	switch {
	case manifest == nil:
	case manifest.Settings != s.clusterGenerationSettings():
		deriveErr = fmt.Errorf("generation %d was built with other settings (%q, now %q)", manifest.Seq, manifest.Settings, s.clusterGenerationSettings())
	case manifest.Dimensions == s.VectorIndexDimensions():
		centroids, idToCluster, deriveErr = deriveIVFCentroidsFromManifest(manifest, vectorLookup, s.loggerOrDefault())
	}
	if len(centroids) == 0 || len(idToCluster) == 0 {
		s.logPrintf("[IVF-HNSW] ⚠️ Could not restore from hnsw_ivf (path=%q); running k-means. deriveErr=%v centroids=%d idToCluster=%d",
			hnswPath, deriveErr, len(centroids), len(idToCluster))
		return false
	}
	// Admissions from the snapshot on are replayed at publication, as for a
	// k-means generation.
	s.openClusterStaging()
	defer s.closeClusterStaging()
	// Every vector is placed at the restored centroid nearest its current
	// coordinates: vectors added or moved after the files were saved route
	// where a query for them looks. The saved graphs are then brought to that
	// membership while still private (buildClusterHNSWIndexes).
	clustering, err := clusterIndex.AssignedClustering(ctx, centroids)
	if err != nil {
		return false
	}
	gen, err := s.buildClusterGeneration(ctx, clusterIndex, clustering, manifest, lexicalReady)
	if err != nil {
		return false
	}
	// Retained members whose vectors changed since the save are refreshed by
	// the publication's replay.
	s.stageStaleClusterMembers(gen)
	if err := s.publishClusterGeneration(ctx, clusterPublication{generation: gen}); err != nil {
		return false
	}
	s.logPrintf("🔍 IVF-HNSW restored from disk (%d clusters); skipping k-means", len(centroids))
	return true
}

// Search performs hybrid search with automatic fallback.
//
// Search strategy:
//  1. Try RRF hybrid search (vector + BM25) if embedding provided
//  2. Fall back to vector-only if RRF returns no results
//  3. Fall back to BM25-only if vector search fails or no embedding
//
// This ensures you always get results even if one index is empty or fails.
//
// Parameters:
//   - ctx: Context for cancellation
//   - query: Text query for BM25 search
//   - embedding: Vector embedding for similarity search (can be nil)
//   - opts: Search options (use DefaultSearchOptions() if unsure)
//
// Example:
//
//	svc := search.NewService(engine, search.DefaultVectorDimensions, nil)
//
//	// Hybrid search (best results)
//	query := "graph database memory"
//	embedding, _ := embedder.Embed(ctx, query)
//	opts := search.DefaultSearchOptions()
//	opts.Limit = 10
//
//	resp, err := svc.Search(ctx, query, embedding, opts)
//	if err != nil {
//		return err
//	}
//
//	fmt.Printf("Found %d results using %s\n",
//		resp.Returned, resp.SearchMethod)
//
//	for i, result := range resp.Results {
//		fmt.Printf("%d. [RRF: %.4f] %s\n",
//			i+1, result.RRFScore, result.Title)
//		fmt.Printf("   Vector rank: #%d, BM25 rank: #%d\n",
//			result.VectorRank, result.BM25Rank)
//	}
//
// Returns a SearchResponse with ranked results and metadata about the search method used.
func (s *Service) Search(ctx context.Context, query string, embedding []float32, opts *SearchOptions) (resp *SearchResponse, err error) {
	ctx, scope, err := s.withIndexedSearchScope(ctx)
	if err != nil {
		return nil, err
	}
	ctx, finishRead, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer finishRead()
	if len(embedding) > 0 && (opts == nil || !opts.Relationships) {
		checkRows := s.watchVectorRows()
		defer func() {
			if damaged := checkRows(); err == nil && damaged != nil {
				resp, err = nil, damaged
			}
		}()
	}
	if scope != nil {
		defer func(checkCtx context.Context) {
			if err == nil {
				if invalid := scope.check(checkCtx); invalid != nil {
					resp, err = nil, invalid
				} else if resp != nil {
					// Raw retrieval counters describe the shared corpus.
					resp.Metrics = nil
				}
			}
		}(ctx)
	}
	start := time.Now()
	// Plan 04-05-05: observe requests_total + candidates_rows at the
	// single Search chokepoint so all internal call paths (vector-only,
	// BM25-only, hybrid, fallbacks) record uniformly. Mode is decided by
	// the dispatch below; defaulting to "hybrid" matches the most common
	// path and is overwritten in the early-return branches.
	mode := "hybrid"

	// TRC-19: search span wraps the entire search operation.
	ctx, searchSpan := startSearchSpan(ctx, query, len(embedding) > 0, mode)
	defer func() {
		if resp != nil {
			searchSpan.SetAttributes(
				attribute.Int("search.results", len(resp.Results)),
				attribute.Int("search.candidates", resp.TotalCandidates),
				attribute.String("search.mode", mode),
			)
		}
		recordSearchError(searchSpan, err)
		searchSpan.End()
	}()

	defer func() {
		candidates := -1
		if resp != nil {
			candidates = resp.TotalCandidates
		}
		s.observeSearchRequest(mode, classifySearchResult(resp, err), candidates)
		_ = start
	}()

	// Lazy-warming: when the service is configured warming=lazy and hasn't
	// built yet, fire the build now (the owner's long-lived ctx, not the
	// caller's) and block until it completes. This makes lazy-warm uniform
	// across every read entry point (HTTP, Bolt, GraphQL, gRPC, Cypher
	// procedures) — none of them need to know about the lazy setting.
	if opts != nil && opts.Graph {
		mode = "graph"
		return s.searchGraph(ctx, query, embedding, opts)
	}
	if opts != nil && opts.Relationships {
		mode = "relationships"
		return s.SearchRelationships(ctx, query, embedding, opts)
	}
	if err := s.prepareSearchRead(ctx, len(embedding) > 0); err != nil {
		return nil, err
	}
	endCompared, err := s.beginComparedRead()
	if err != nil {
		return nil, err
	}
	defer func() {
		if refused := endCompared(); refused != nil && err == nil {
			resp, err = nil, refused
		}
	}()
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}

	ctx = s.withCandidates(ctx, opts)

	// Set resolved value back for downstream use
	opts.MinSimilarity = s.resolveMinSimilarity(opts)

	// Cache key for result cache (same query+options => same key; used for Get and Put).
	cacheKey := s.cacheNamespace + "\x00" + strconv.FormatUint(s.IndexRevision(), 10) + "\x00" + searchCacheKey(query, embedding, opts)
	resultCache := s.resultCache
	if scope != nil || opts.Where != nil || storage.NewQueryResultProjection(s.engine).Enabled() {
		resultCache = nil
	}
	if resultCache != nil {
		if cached := resultCache.Get(cacheKey); cached != nil {
			if cached, err = s.stillAnswers(ctx, opts, query, embedding, cached); err != nil {
				return nil, err
			}
			if cached != nil {
				s.maybeLogSearchTiming(query, cached, time.Since(start), true)
				return cached, nil
			}
		}
	}

	if strings.TrimSpace(query) != "" && (len(embedding) != 0 || opts.fallbackEnabled()) {
		if ctx, err = scope.withNodeBM25(ctx); err != nil {
			return nil, err
		}
	}

	// If no embedding provided, fall back to full-text only unless fallback is disabled.
	if len(embedding) == 0 {
		if !opts.fallbackEnabled() {
			response := &SearchResponse{Status: "success", Query: query, SearchMethod: "rrf_hybrid", RetrievalExhausted: true}
			resultCache.Put(ctx, cacheKey, response)
			s.maybeLogSearchTiming(query, response, time.Since(start), false)
			return response, nil
		}
		mode = "bm25" // Plan 04-05-05: closed AllowedSearchModes
		resp, err := s.fullTextSearchOnly(ctx, query, opts)
		resp = withSearchFallback(resp, SearchFallbackNoEmbedder)
		if err == nil {
			resultCache.Put(ctx, cacheKey, resp)
		}
		s.maybeLogSearchTiming(query, resp, time.Since(start), false)
		return resp, err
	}

	// For vector-only calls (no text query), skip hybrid and go straight to
	// vector search. This avoids unnecessary BM25+RRF overhead and matches the
	// intended semantics of "pure embedding" search.
	if strings.TrimSpace(query) == "" {
		mode = "vector" // Plan 04-05-05: closed AllowedSearchModes
		resp, err := s.vectorSearchOnly(ctx, embedding, opts)
		if err == nil {
			resultCache.Put(ctx, cacheKey, resp)
		}
		s.maybeLogSearchTiming(query, resp, time.Since(start), false)
		return resp, err
	}

	// Try RRF hybrid search
	response, err := s.rrfHybridSearch(ctx, query, embedding, opts)
	if err == nil && response.selectionIsAuthoritative() {
		if response.FallbackReason != SearchFallbackRerankFailed {
			resultCache.Put(ctx, cacheKey, response)
		}
		s.maybeLogSearchTiming(query, response, time.Since(start), false)
		return response, nil
	}
	if !opts.fallbackEnabled() {
		if response == nil {
			response = &SearchResponse{Status: "success", Query: query, SearchMethod: "rrf_hybrid"}
		}
		if err == nil {
			resultCache.Put(ctx, cacheKey, response)
		}
		s.maybeLogSearchTiming(query, response, time.Since(start), false)
		return response, err
	}

	if canceled := ctx.Err(); canceled != nil {
		return nil, canceled
	}

	// Fallback to vector-only
	// Failed branches are replaced by the selected fallback. A successful but
	// incomplete branch must still prevent false exhaustion of the whole search.
	// A filter that could not decide a candidate ends the search instead.
	if finalSearchError(err) {
		return nil, err
	}
	hybridFailed := err != nil
	hybridIncomplete := err == nil && response != nil && !response.RetrievalExhausted
	response, err = s.vectorSearchOnly(ctx, embedding, opts)
	if err == nil && len(response.Results) > 0 {
		response.RetrievalExhausted = response.RetrievalExhausted && !hybridIncomplete
		response.FallbackTriggered = true
		response.FallbackReason = SearchFallbackNoHybridResults
		if hybridFailed {
			response.FallbackReason = SearchFallbackHybridSearchFailed
		}
		response.Message = "RRF search returned no results, fell back to vector search"
		resultCache.Put(ctx, cacheKey, response)
		s.maybeLogSearchTiming(query, response, time.Since(start), false)
		return response, nil
	}

	// Final fallback to full-text
	if finalSearchError(err) {
		return nil, err
	}
	vectorFailed := err != nil
	vectorIncomplete := err == nil && response != nil && !response.RetrievalExhausted
	mode = "bm25" // Plan 04-05-05: final fallback to BM25-only
	resp, err = s.fullTextSearchOnly(ctx, query, opts)
	if resp != nil {
		reason := SearchFallbackNoHybridResults
		if hybridFailed || vectorFailed {
			reason = SearchFallbackHybridSearchFailed
		}
		resp = withSearchFallback(resp, reason)
		resp.RetrievalExhausted = resp.RetrievalExhausted && !hybridIncomplete && !vectorIncomplete
	}
	if err == nil {
		resultCache.Put(ctx, cacheKey, resp)
	}
	s.maybeLogSearchTiming(query, resp, time.Since(start), false)
	return resp, err
}

func (o *SearchOptions) fallbackEnabled() bool {
	return o.FallbackEnabled == nil || *o.FallbackEnabled
}

// rrfHybridSearch performs Reciprocal Rank Fusion combining vector and BM25 results.
func (s *Service) rrfHybridSearch(ctx context.Context, query string, embedding []float32, opts *SearchOptions) (*SearchResponse, error) {
	return endSearch(s.inQuestion(ctx, opts), opts, func(ctx context.Context, opts *SearchOptions) (*SearchResponse, error) {
		return s.rankByBoth(ctx, query, embedding, opts)
	})
}

// rankByBoth ranks the hits of rrfHybridSearch.
func (s *Service) rankByBoth(ctx context.Context, query string, embedding []float32, opts *SearchOptions) (*SearchResponse, error) {
	totalStart := time.Now()
	// Avoid holding s.mu while interacting with the vector pipeline (pipelineMu),
	// otherwise we can deadlock with writers that lock pipelineMu and then need s.mu.
	// See: maybeAutoSetVectorDimensions(), ClearVectorIndex(), SetGPUManager().
	s.mu.RLock()
	reranker := s.reranker
	fulltextIndex := s.fulltext()
	s.mu.RUnlock()

	ctx = withQueryText(ctx, query)
	indexStart := time.Now()
	type bm25RetrievalResult struct {
		results  []indexResult
		stats    vectorOverfetchStats
		duration time.Duration
		err      error
	}
	bm25SeenOrphans := make(map[string]bool)
	retrieveBM25 := func() bm25RetrievalResult {
		bm25Start := time.Now()
		results, stats, err := s.adaptiveBM25Search(ctx, fulltextIndex, query, opts, func(results []indexResult) ([]indexResult, error) {
			results = s.filterDecayedCandidates(ctx, results)
			if opts.filtersCandidates() {
				return s.filterByTypeAndProperties(ctx, results, opts, bm25SeenOrphans)
			}
			return results, nil
		})
		return bm25RetrievalResult{
			results:  results,
			stats:    stats,
			duration: time.Since(bm25Start),
			err:      err,
		}
	}

	ctx, pipeline, releaseCluster, pipelineErr := s.vectorPipelineForQuery(ctx)
	defer releaseCluster()
	usesLexicalEntries := false
	if pipeline != nil {
		_, usesLexicalEntries = pipeline.candidateGen.(candidateGeneratorWithLexicalEntries)
	}
	var bm25Result bm25RetrievalResult
	var bm25ResultCh chan bm25RetrievalResult
	if usesLexicalEntries {
		// HNSW consumes the already-ranked BM25 prefix as layer-zero entry
		// points. This is one BM25 retrieval and one vector traversal.
		bm25Result = retrieveBM25()
	} else {
		// Exact and clustered backends cannot use graph entry hints, so retain
		// parallel retrieval for their lower wall-clock latency.
		bm25ResultCh = make(chan bm25RetrievalResult, 1)
		go func() { bm25ResultCh <- retrieveBM25() }()
	}

	// Step 1: Vector search. HNSW starts from BM25 matches; other strategies
	// remain concurrent with BM25 retrieval.
	vectorStart := time.Now()
	var vectorResults []indexResult
	var vectorStats vectorOverfetchStats
	seenOrphans := make(map[string]bool)
	if pipelineErr == nil {
		vectorResults, vectorStats, pipelineErr = s.adaptiveVectorSearch(ctx, pipeline, embedding, opts, lexicalEntryIDsFromResults(bm25Result.results), func(results []indexResult) ([]indexResult, error) {
			results, err := s.filterIndexedVectors(ctx, results)
			if err != nil {
				return nil, err
			}
			results = s.filterDecayedCandidates(ctx, results)
			if opts.filtersCandidates() {
				return s.filterByTypeAndProperties(ctx, results, opts, seenOrphans)
			}
			return results, nil
		}, queryprofile.Access(ctx, profileKindNodeVectorCandidates, ""))
	}
	vectorMs := int(time.Since(vectorStart).Milliseconds())

	// Step 2: Always join BM25 before returning or touching shared post-processing state.
	if bm25ResultCh != nil {
		bm25Result = <-bm25ResultCh
	}
	bm25Results := bm25Result.results
	bm25Ms := int(bm25Result.duration.Milliseconds())
	// A recoverable vector error must not hide an undecided lexical
	// candidate. A vector-only retry may never visit that candidate.
	if pipelineErr != nil && !finalSearchError(bm25Result.err) {
		return nil, pipelineErr
	}
	if bm25Result.err != nil {
		return nil, bm25Result.err
	}
	for id := range bm25SeenOrphans {
		seenOrphans[id] = true
	}

	// Plan 04-05-05: observe combined vector+bm25 wall-clock as the
	// "index" stage per AllowedSearchStages. Per-index micro-detail remains
	// in the SearchMetrics response payload while this duration records the
	// parallel branch wall time.
	s.observeSearchStage(ctx, "hybrid", "index",
		time.Since(indexStart))

	// Step 4: Fuse with RRF
	fusionStart := time.Now()
	fusedResults, rrfDropped := s.fuseRRFCounting(vectorResults, bm25Results, opts)
	if rrfDropped > 0 && opts.HitPage > 0 {
		whole := *opts // the response tells whether all the hits fill Limit
		whole.HitPage = 0
		opts = &whole
	}
	ranked, retrieved := len(fusedResults), vectorStats.exhausted && bm25Result.stats.exhausted
	retrievalExhausted := vectorStats.exhausted && bm25Result.stats.exhausted && len(fusedResults) <= opts.Limit
	candidateBudgetReached := false

	// Step 5: Apply MMR diversification if enabled
	searchMethod := "rrf_hybrid"
	message := "Reciprocal Rank Fusion (Vector + BM25)"
	switch pipeline.candidateGen.(type) {
	case *KMeansCandidateGen:
		searchMethod = "rrf_hybrid_clustered"
		message = "RRF (K-means routed vector + BM25)"
	case *IVFHNSWCandidateGen:
		searchMethod = "rrf_hybrid_ivf_hnsw"
		message = "RRF (IVF-HNSW vector + BM25)"
	case *IVFPQCandidateGen:
		searchMethod = "rrf_hybrid_ivfpq"
		message = "RRF (IVFPQ compressed vector + BM25)"
	}
	if opts.MMREnabled && len(embedding) > 0 {
		var err error
		if fusedResults, err = s.applyMMR(ctx, fusedResults, embedding, opts.Limit, opts.MMRLambda, seenOrphans); err != nil {
			return nil, err
		}
		searchMethod += "+mmr"
		message = fmt.Sprintf("%s + MMR diversification (λ=%.2f)", message, opts.MMRLambda)
	}

	// Step 6: Stage-2 reranking (optional). The method names the rerank only
	// when it ordered the results; otherwise the fallback says why not.
	rerankFallback := SearchFallbackNone
	var rerankExcluded map[string]struct{}
	if opts.RerankEnabled {
		var outcome rerankOutcome
		var err error
		if fusedResults, outcome, err = s.applyStage2Rerank(ctx, query, fusedResults, opts, seenOrphans, reranker); err != nil {
			return nil, err
		}
		rerankFallback = outcome.FallbackReason
		if len(outcome.excludedIDs) > 0 {
			rerankExcluded = make(map[string]struct{}, len(outcome.excludedIDs))
			for _, id := range outcome.excludedIDs {
				rerankExcluded[id] = struct{}{}
			}
		}
		if outcome.Method == rerankMethodApplied {
			if searchMethod == "rrf_hybrid" {
				searchMethod = "rrf_hybrid+rerank"
				message = fmt.Sprintf("RRF + Reranking (%s)", reranker.Name())
			} else {
				searchMethod += "+rerank"
				message += fmt.Sprintf(" + Reranking (%s)", reranker.Name())
			}
		}
	}

	// Step 7: The hits that are read are the first of these (endSearch).
	ranking := s.rankFused(ctx, fusedResults, opts, hitMatchQuery{text: query, embedding: embedding, hybrid: true})
	ranking.more = !retrieved || len(fusedResults) < ranked
	ranking.ended = func(ctx context.Context, response *SearchResponse) {
		response.Metrics.FusionTimeMs = int(time.Since(fusionStart).Milliseconds())
		response.Metrics.TotalTimeMs = int(time.Since(totalStart).Milliseconds())
		// Plan 04-05-05: observe fuse stage (RRF + MMR + rerank + enrich)
		// per AllowedSearchStages.
		s.observeSearchStage(ctx, "hybrid", "fuse", time.Since(fusionStart))
		// A short page that MinRRFScore cut says so, unless the rerank already
		// reports a reason.
		if rerankFallback == SearchFallbackNone && rrfDropped > 0 && len(response.Results) < opts.Limit {
			response.FallbackTriggered, response.FallbackReason = true, SearchFallbackMinRRFScore
		}
	}
	return &SearchResponse{
		ranked:                 ranking,
		Status:                 "success",
		Query:                  query,
		RetrievalExhausted:     retrievalExhausted && !candidateBudgetReached,
		CandidateBudgetReached: candidateBudgetReached,
		TotalCandidates:        len(fusedResults),
		SearchMethod:           searchMethod,
		byWords:                true,
		byVector:               true,
		rerankApplied:          strings.HasSuffix(searchMethod, "+rerank"),
		rerankExcluded:         rerankExcluded,
		rerankOrderOwned:       opts.RerankEnabled,
		fusedOrder:             true,
		FallbackTriggered:      rerankFallback != SearchFallbackNone,
		FallbackReason:         rerankFallback,
		Message:                message,
		Metrics: &SearchMetrics{
			VectorSearchTimeMs:     vectorMs,
			BM25SearchTimeMs:       bm25Ms,
			VectorCandidates:       len(vectorResults),
			VectorRawCandidates:    vectorStats.rawCandidates,
			VectorOverfetchRetries: vectorStats.retries,
			BM25Candidates:         len(bm25Results),
			BM25RawCandidates:      bm25Result.stats.rawCandidates,
			BM25OverfetchRetries:   bm25Result.stats.retries,
			FusedCandidates:        len(fusedResults),
		},
	}, nil
}

// SearchCandidate is a lightweight vector-search result: just the ID and score.
//
// This is intended for high-throughput call paths that don’t require node
// enrichment (e.g. Qdrant-compatible gRPC searches that return IDs+scores).
type SearchCandidate struct {
	ID    string
	Score float64
}

// VectorSearchCandidates performs vector-only search and returns lightweight
// candidates without enrichment. It is optimized for throughput: it skips BM25,
// RRF fusion, and storage fetches.
//
// This method uses the unified vector search pipeline (CandidateGen + ExactScore)
// with automatic strategy selection. HNSW is the default; CPU brute-force is
// only selected automatically when NORNICDB_VECTOR_CPU_BRUTE_MAX_N is set above zero.
func (s *Service) VectorSearchCandidates(ctx context.Context, embedding []float32, opts *SearchOptions) (found []SearchCandidate, err error) {
	ctx, finishRead, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer finishRead()
	checkRows := s.watchVectorRows()
	if err := s.EnsureWarm(ctx); err != nil {
		return nil, err
	}
	endCompared, err := s.beginComparedRead()
	if err != nil {
		return nil, err
	}
	defer func() {
		if refused := endCompared(); refused != nil && err == nil {
			found, err = nil, refused
		}
	}()
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}

	opts.MinSimilarity = s.resolveMinSimilarity(opts)
	if len(embedding) == 0 {
		return nil, localizedError(localization.SearchVectorEmbeddingRequired(), nil)
	}

	// Use unified vector search pipeline
	ctx, pipeline, releaseCluster, err := s.vectorPipelineForQuery(ctx)
	defer releaseCluster()
	if err != nil {
		return nil, localizedError(localization.SearchVectorPipelineFailed(err), err)
	}

	ctx = s.withCandidates(ctx, opts)
	seenOrphans := make(map[string]bool)
	results, _, err := s.adaptiveVectorSearch(ctx, pipeline, embedding, opts, nil, func(results []indexResult) ([]indexResult, error) {
		if opts.filtersCandidates() {
			return s.filterByTypeAndProperties(ctx, results, opts, seenOrphans)
		}
		return results, nil
	}, queryprofile.Access(ctx, profileKindNodeVectorCandidates, ""))
	if err == nil {
		err = checkRows()
	}
	if err != nil {
		return nil, err
	}

	candidates := make([]SearchCandidate, len(results))
	for index := range results {
		candidates[index] = SearchCandidate{ID: results[index].ID, Score: results[index].Score}
	}

	if len(candidates) > opts.Limit && opts.Limit > 0 {
		candidates = candidates[:opts.Limit]
	}

	return candidates, nil
}

type adaptiveOverfetchConfig struct {
	target       int
	initialLimit int
	maxLimit     int
	growthFactor float64
	adaptive     bool
}

type vectorOverfetchStats struct {
	rawCandidates int
	retries       int
	exhausted     bool
}

func resolveAdaptiveOverfetch(opts *SearchOptions) adaptiveOverfetchConfig {
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}
	maxCandidateLimit := opts.MaxCandidateLimit
	if maxCandidateLimit <= 0 {
		maxCandidateLimit = int(^uint(0) >> 1)
	}
	target := opts.CandidateTarget
	if target <= 0 {
		if opts.Limit <= 0 {
			target = 20
		} else if opts.Limit >= maxCandidateLimit/2 {
			target = maxCandidateLimit
		} else {
			target = opts.Limit * 2
		}
		if target < 20 {
			target = 20
		}
	}
	if target > maxCandidateLimit {
		target = maxCandidateLimit
	}
	initialRatio := opts.InitialOverfetchRatio
	if initialRatio < 1 {
		initialRatio = 1
	}
	maxRatio := opts.MaxOverfetchRatio
	if maxRatio < initialRatio {
		maxRatio = initialRatio
	}
	growthFactor := opts.OverfetchGrowthFactor
	if growthFactor <= 1 {
		growthFactor = 2
	}
	initialLimit := scaledCandidateLimit(target, initialRatio, maxCandidateLimit)
	maxLimit := scaledCandidateLimit(target, maxRatio, maxCandidateLimit)
	if maxLimit < initialLimit {
		maxLimit = initialLimit
	}
	return adaptiveOverfetchConfig{
		target:       target,
		initialLimit: initialLimit,
		maxLimit:     maxLimit,
		growthFactor: growthFactor,
		adaptive:     opts.AdaptiveOverfetch,
	}
}

func scaledCandidateLimit(value int, factor float64, ceiling int) int {
	if value >= ceiling || float64(value) >= float64(ceiling)/factor {
		return ceiling
	}
	return int(math.Ceil(float64(value) * factor))
}

func resolveVectorAdaptiveOverfetch(opts *SearchOptions, pipeline *VectorSearchPipeline) adaptiveOverfetchConfig {
	if pipeline == nil {
		return resolveAdaptiveOverfetch(opts)
	}
	generator, compressed := pipeline.candidateGen.(*IVFPQCandidateGen)
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}
	effective := *opts
	if compressed && generator.index != nil && effective.MaxCandidateLimit > 0 &&
		generator.index.profile.RerankTopK > effective.MaxCandidateLimit {
		effective.MaxCandidateLimit = generator.index.profile.RerankTopK
	}
	config := resolveAdaptiveOverfetch(&effective)
	if compressed && generator.index != nil {
		rescoreFloor := generator.index.profile.RerankTopK
		if rescoreFloor > config.maxLimit {
			config.maxLimit = rescoreFloor
		}
		if rescoreFloor > config.initialLimit {
			config.initialLimit = rescoreFloor
		}
	}
	// A request's own HNSW ef (SearchOptions.HNSWEf) sets the graph search depth
	// itself, so the generator's preferred depth doesn't widen it.
	_, hnsw := pipeline.candidateGen.(*HNSWCandidateGen)
	if planner, ok := pipeline.candidateGen.(approximateCandidateDepthPlanner); ok && !(hnsw && opts.HNSWEf > 0) {
		preferred := planner.preferredCandidateDepth(config.target, config.maxLimit)
		if preferred > config.initialLimit {
			config.initialLimit = min(preferred, config.maxLimit)
		}
	}
	return config
}

func (s *Service) adaptiveVectorSearch(
	ctx context.Context,
	pipeline *VectorSearchPipeline,
	embedding []float32,
	opts *SearchOptions,
	lexicalEntryIDs []string,
	postProcess func([]indexResult) ([]indexResult, error),
	observation *queryprofile.ReadCounter,
) ([]indexResult, vectorOverfetchStats, error) {
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}
	if s.indexedScope(ctx) != nil {
		observation = nil // Shared candidate population is outside the authorized result.
	}
	config := resolveVectorAdaptiveOverfetch(opts, pipeline)
	requestLimit := config.initialLimit
	ctx = withHNSWEf(ctx, opts.HNSWEf)
	var quantizationErr error
	ctx, quantizationErr = withQuantizationOptions(ctx, opts)
	if quantizationErr != nil {
		return nil, vectorOverfetchStats{}, quantizationErr
	}
	// The pipeline's exact stage scores every vector of each node it is
	// given, from this Service's membership.
	ctx = withVectorMemberIndex(ctx, &s.vectorMembers)
	var stats vectorOverfetchStats
	for {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		scored, evidence, err := pipeline.searchWithEvidence(ctx, embedding, requestLimit, opts.GetMinSimilarity(0.5), lexicalEntryIDs)
		recordIndexCandidates(observation, len(scored), err)
		if err != nil {
			return nil, stats, err
		}
		stats.rawCandidates = len(scored)
		stats.exhausted = evidence.exhausted
		// The exact stage already selected one best entry per node. Decode
		// its owner once here and retain the entry key as match evidence.
		results := make([]indexResult, 0, len(scored))
		for _, result := range scored {
			nodeID, ok := vectorEntryOwner(result.ID)
			if !ok {
				continue
			}
			results = append(results, indexResult{ID: nodeID, MatchID: result.ID, Score: result.Score})
		}
		if postProcess != nil {
			if results, err = postProcess(results); err != nil {
				return nil, stats, err
			}
		}
		if len(results) >= config.target {
			stats.exhausted = stats.exhausted && len(results) == config.target
			return results[:config.target], stats, nil
		}
		if !config.adaptive || evidence.exhausted {
			return results, stats, nil
		}
		// A pass bound by its routing (the probed clusters returned whole)
		// repeats itself with a wider limit: go straight to the request as
		// wide as the population, the one that routes every cluster.
		if evidence.routedComplete && requestLimit < config.maxLimit {
			if reporter, ok := pipeline.candidateGen.(candidatePopulationReporter); ok {
				if population := reporter.candidatePopulation(ctx); population > requestLimit {
					requestLimit = min(population, config.maxLimit)
					stats.retries++
					continue
				}
			}
		}
		// A request as wide as the generator's whole population repeats
		// the same search when widened: what it can't reach stays out of
		// reach, so the budget ends there (#974).
		if requestLimit >= config.maxLimit || requestCoversCandidatePopulation(ctx, pipeline, requestLimit) {
			if postProcess == nil || explicitCandidateCap(opts) {
				return results, stats, nil
			}
			return s.completeVectorSearch(ctx, pipeline, embedding, opts, config.target, postProcess, stats, observation)
		}
		requestLimit = nextCandidateLimit(requestLimit, config.growthFactor, config.maxLimit)
		stats.retries++
	}
}

// nextCandidateLimit widens an overfetch request by factor, at least by one
// and at most to ceiling. It saturates at ceiling rather than overflowing,
// since an unbounded budget's ceiling is the largest int (#974).
func nextCandidateLimit(current int, factor float64, ceiling int) int {
	if current >= ceiling {
		return ceiling
	}
	grown := math.Ceil(float64(current) * factor)
	if grown >= float64(ceiling) {
		return ceiling
	}
	return max(int(grown), current+1)
}

// requestCoversCandidatePopulation reports whether a request of limit
// candidates already asks the pipeline's generator for every vector it holds
// (candidatePopulationReporter), so that a wider one can't return more.
func requestCoversCandidatePopulation(ctx context.Context, pipeline *VectorSearchPipeline, limit int) bool {
	reporter, ok := pipeline.candidateGen.(candidatePopulationReporter)
	return ok && limit >= reporter.candidatePopulation(ctx)
}

// completeVectorSearch fills a vector page the approximate search's budget
// left short while it had not covered every vector (#938): the pipeline's
// exact stage scores the vectors of the nodes the request can return, only
// those of the requested Types when there are Types (indexedTypeAdmitter),
// keeps each node's best vector above the minimum similarity, and filters the ranking
// with postProcess in batches of target until target results pass or it
// ends. The approximate search may still have routed through other vectors;
// this pass scores none of them.
func (s *Service) completeVectorSearch(
	ctx context.Context,
	pipeline *VectorSearchPipeline,
	embedding []float32,
	opts *SearchOptions,
	target int,
	postProcess func([]indexResult) ([]indexResult, error),
	stats vectorOverfetchStats,
	observation *queryprofile.ReadCounter,
) ([]indexResult, vectorOverfetchStats, error) {
	work := newSearchBatch(ctx)
	var candidates []Candidate
	var vectors *VectorIndex
	var fileStore *VectorFileStore
	// The same batch boundary used by scoring also covers pool construction.
	// The scope releases service readers before propagating cancellation.
	err := func() error {
		s.indexMu.RLock()
		defer s.indexMu.RUnlock()
		s.mu.RLock()
		defer s.mu.RUnlock()
		admit := func(string) bool { return true }
		if len(opts.Types) > 0 {
			admit = s.indexedTypeAdmitter(opts.Types)
		}
		for nodeID := range s.nodeLabels {
			if work.boundary() {
				if err := work.check(); err != nil {
					return err
				}
			}
			if !admit(nodeID) {
				continue
			}
			for _, vectorID := range s.nodeChunkVectors[nodeID] {
				if work.boundary() {
					if err := work.check(); err != nil {
						return err
					}
				}
				candidates = append(candidates, Candidate{ID: vectorID})
			}
			for _, vectorID := range s.nodeNamedVector[nodeID] {
				if work.boundary() {
					if err := work.check(); err != nil {
						return err
					}
				}
				candidates = append(candidates, Candidate{ID: vectorID})
			}
			for _, vectorID := range s.nodePropVector[nodeID] {
				if work.boundary() {
					if err := work.check(); err != nil {
						return err
					}
				}
				candidates = append(candidates, Candidate{ID: vectorID})
			}
		}
		vectors, fileStore = s.vectorIndex, s.vectorFileStore
		return work.check()
	}()
	if err != nil {
		return nil, stats, err
	}

	stats.retries++
	stats.exhausted = true
	if (vectors == nil && fileStore == nil) || len(candidates) == 0 {
		return nil, stats, nil
	}
	// The pipeline's exact stage scores them: the same scorer and node rule
	// as every pass before this one. A pipeline whose scorer passes candidate
	// scores through has none to pass here, so it scores exactly.
	if _, passThrough := pipeline.exactScorer.(*IdentityExactScorer); passThrough {
		pipeline = NewVectorSearchPipeline(pipeline.candidateGen, s.resolveVectorExactScorer(vectors, fileStore))
	}
	scored, err := pipeline.scoreAllNodes(ctx, embedding, candidates, opts.GetMinSimilarity(0.5))
	recordIndexCandidates(observation, len(scored), err)
	if err != nil {
		return nil, stats, err
	}
	stats.rawCandidates = len(scored)
	ranked := make([]indexResult, 0, len(scored))
	for _, result := range scored {
		if work.boundary() {
			if err := work.check(); err != nil {
				return nil, stats, err
			}
		}
		nodeID, ok := vectorEntryOwner(result.ID)
		if !ok {
			continue
		}
		ranked = append(ranked, indexResult{ID: nodeID, MatchID: result.ID, Score: result.Score})
	}
	results := make([]indexResult, 0, target)
	for start := 0; start < len(ranked) && len(results) < target; start += target {
		if err := work.check(); err != nil {
			return nil, stats, err
		}
		end := min(start+target, len(ranked))
		admitted, err := postProcess(append([]indexResult(nil), ranked[start:end]...))
		if err != nil {
			return nil, stats, err
		}
		results = append(results, admitted...)
	}
	if len(results) > target {
		results = results[:target]
	}
	if err := work.check(); err != nil {
		return nil, stats, err
	}
	return results, stats, nil
}

// adaptiveBM25Search returns up to the overfetch target of BM25 results that
// postProcess (the Types / Filters / decay filter) keeps, best first.
//
// With Types, documents of other types are never scored (indexedTypeAdmitter
// through SearchAllowed), so the ranked list holds only the right types. The
// list is widened adaptively; if the widening budget runs out before the
// target is filled while more ranked documents remain, the rest of the list
// is filtered batch by batch until the target is filled or the list ends, so
// a selective filter still fills the page whatever ranks above its matches
// (#938).
func (s *Service) adaptiveBM25Search(
	ctx context.Context,
	index bm25Ranker,
	query string,
	opts *SearchOptions,
	postProcess func([]indexResult) ([]indexResult, error),
) ([]indexResult, vectorOverfetchStats, error) {
	if index == nil {
		return nil, vectorOverfetchStats{exhausted: true}, nil
	}
	observation := queryprofile.Access(ctx, profileKindNodeFulltextCandidates, "")
	scope := s.indexedScope(ctx)
	scopedScoring := scope != nil && scope.keywordRestricted(false)
	if scopedScoring {
		view, ok := ctx.Value(visibleNodeBM25Key{}).(bm25Ranker)
		if !ok {
			return nil, vectorOverfetchStats{exhausted: true}, nil
		}
		index = view
	}
	search := index.Search
	words, slots := index.(*FulltextIndexV2)
	if slots {
		search = func(query string, limit int) []indexResult { return words.searchSlots(query, limit, nil) }
	}
	if scope == nil && opts != nil && len(opts.Types) > 0 {
		search = func(query string, limit int) []indexResult {
			if slots {
				return s.searchTypes(words, query, limit, opts.Types)
			}
			// Lock order indexMu -> index lock, as index writes take them.
			s.indexMu.RLock()
			defer s.indexMu.RUnlock()
			return index.SearchAllowed(query, limit, s.indexedTypeAdmitter(opts.Types))
		}
	}
	var documents map[string]string
	if scope != nil && !scopedScoring {
		observation = nil
		reader, ok := index.(interface {
			searchDocuments(string, int, func(uint32) bool, map[string]string) []indexResult
		})
		if !ok {
			return nil, vectorOverfetchStats{exhausted: true}, nil
		}
		documents = make(map[string]string)
		search = func(query string, limit int) []indexResult {
			clear(documents)
			s.indexMu.RLock()
			defer s.indexMu.RUnlock()
			return reader.searchDocuments(query, limit, nil, documents)
		}
	}
	filter := func(results []indexResult) ([]indexResult, error) {
		if scope != nil && !scopedScoring {
			results = slices.DeleteFunc(results, func(hit indexResult) bool {
				_, found := documents[hit.ID]
				return !found
			})
			ids := make([]storage.NodeID, len(results))
			for index, hit := range results {
				ids[index] = storage.NodeID(hit.ID)
			}
			nodes, err := s.readNodes(ctx, ids, HitNodeWhole, nil)
			if err != nil {
				return nil, err
			}
			admitted := results[:0]
			for index, hit := range results {
				if err := hitCancellation(ctx, index); err != nil {
					return nil, err
				}
				if nodes[index] != nil && documents[hit.ID] == s.extractSearchableText(nodes[index]) {
					admitted = append(admitted, hit)
				}
			}
			results = admitted
		}
		if postProcess == nil {
			return results, nil
		}
		return postProcess(results)
	}
	config := resolveAdaptiveOverfetch(opts)
	requestLimit := config.initialLimit
	var stats vectorOverfetchStats
	for {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		rawResults := search(query, requestLimit)
		recordIndexCandidates(observation, len(rawResults), nil)
		stats.rawCandidates = len(rawResults)
		// BM25 enumerates an exact ranked prefix before metadata filtering.
		stats.exhausted = len(rawResults) < requestLimit
		results, err := filter(rawResults)
		if err != nil {
			return nil, stats, err
		}
		if len(results) >= config.target {
			stats.exhausted = stats.exhausted && len(results) == config.target
			return results[:config.target], stats, nil
		}
		if len(rawResults) < requestLimit {
			return results, stats, nil
		}
		if !config.adaptive || requestLimit >= config.maxLimit {
			if !config.adaptive || postProcess == nil || explicitCandidateCap(opts) {
				return results, stats, nil
			}
			return s.completeBM25Search(ctx, search, query, index.Count(), config.target, requestLimit, filter, stats, observation)
		}
		requestLimit = nextCandidateLimit(requestLimit, config.growthFactor, config.maxLimit)
		stats.retries++
	}
}

// explicitCandidateCap reports whether the caller capped the candidates a
// search may examine (SearchOptions.MaxCandidateLimit > 0). The completion
// passes (completeBM25Search, completeVectorSearch) go past the default
// overfetch budget to fill a filtered page, but never past a cap the caller
// set: that page may stay short (#938).
func explicitCandidateCap(opts *SearchOptions) bool {
	return opts != nil && opts.MaxCandidateLimit > 0
}

// completeBM25Search fills a BM25 page the widening budget left short: it
// ranks every matching document (at most documents) once and filters the list in batches of
// batch documents until target results pass or the list ends. It filters the
// whole ranked list from the beginning so the result is based on one search.
func (s *Service) completeBM25Search(
	ctx context.Context,
	search func(query string, limit int) []indexResult,
	query string,
	documents, target, batch int,
	filter func([]indexResult) ([]indexResult, error),
	stats vectorOverfetchStats,
	observation *queryprofile.ReadCounter,
) ([]indexResult, vectorOverfetchStats, error) {
	all := search(query, max(documents, 1))
	recordIndexCandidates(observation, len(all), nil)
	stats.rawCandidates = len(all)
	stats.retries++
	results := make([]indexResult, 0, target)
	for start := 0; start < len(all) && len(results) < target; start += batch {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		end := min(start+batch, len(all))
		admitted, err := filter(append([]indexResult(nil), all[start:end]...))
		if err != nil {
			return nil, stats, err
		}
		results = append(results, admitted...)
	}
	stats.exhausted = len(results) < target
	if len(results) > target {
		results = results[:target]
	}
	return results, stats, nil
}

func lexicalEntryIDsFromResults(results []indexResult) []string {
	if len(results) == 0 {
		return nil
	}
	ids := make([]string, len(results))
	for i := range results {
		ids[i] = nodeMainVectorKey(results[i].ID) // BM25 node IDs as HNSW entry keys
	}
	return ids
}

// collapseCandidatesByNodeID keeps each owning node's best-scoring entry.
// Candidates whose key has no owner are dropped.
func collapseCandidatesByNodeID(cands []SearchCandidate) []SearchCandidate {
	if len(cands) == 0 {
		return nil
	}
	best := make(map[string]float64, len(cands))
	for _, c := range cands {
		nodeID, ok := vectorEntryOwner(c.ID)
		if !ok {
			continue
		}
		if prev, ok := best[nodeID]; !ok || c.Score > prev {
			best[nodeID] = c.Score
		}
	}
	out := make([]SearchCandidate, 0, len(best))
	for id, score := range best {
		out = append(out, SearchCandidate{ID: id, Score: score})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Score > out[j].Score })
	return out
}

// collapseIndexResultsByNodeID is where vector search turns vector-entry keys
// into owning node IDs, the only place results are decoded. Each owner keeps
// its best-scoring entry; ID becomes the owner and MatchID keeps the entry's
// key. Everything downstream reads owners and never decodes again. Results
// whose key has no owner are dropped.
func collapseIndexResultsByNodeID(results []indexResult) []indexResult {
	if len(results) == 0 {
		return nil
	}
	const duplicateScanLimit = 1024
	canonical := true
	for _, r := range results {
		if r.ID == "" || r.ID[0] == vectorEntryKeyMarker {
			canonical = false
			break
		}
	}
	if canonical && len(results) <= duplicateScanLimit {
		for i := 1; i < len(results); i++ {
			for j := 0; j < i; j++ {
				if results[i].ID == results[j].ID {
					return collapseIndexResultsByNodeIDSlow(results)
				}
			}
		}
		return results
	}
	return collapseIndexResultsByNodeIDSlow(results)
}

func collapseIndexResultsByNodeIDSlow(results []indexResult) []indexResult {
	best := make(map[string]indexResult, len(results))
	for _, r := range results {
		rawID := r.ID
		nodeID, ok := vectorEntryOwner(rawID)
		if !ok {
			continue
		}
		if prev, ok := best[nodeID]; !ok || r.Score > prev.Score {
			if r.MatchID == "" && nodeID != rawID {
				r.MatchID = rawID
			}
			r.ID = nodeID
			best[nodeID] = r
		}
	}
	out := make([]indexResult, 0, len(best))
	for _, result := range best {
		out = append(out, result)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Score > out[j].Score })
	return out
}

// getOrCreateVectorPipeline returns the vector search pipeline, creating it if needed.
//
// The pipeline uses auto strategy selection:
//   - GPU brute-force (exact) when enabled and within configured thresholds
//   - Cluster routing when clustered (GPU ScoreSubset when GPU enabled but full brute is out-of-range;
//     otherwise CPU IVF-HNSW when available, else CPU k-means routing)
//   - CPU brute-force only when NORNICDB_VECTOR_CPU_BRUTE_MAX_N is set above zero
//   - Global HNSW by default when clustering is not active
func (s *Service) getOrCreateVectorPipeline(ctx context.Context) (*VectorSearchPipeline, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Read the pointer once under the lock: resetANNForBuild may clear it as
	// soon as the lock is released (#593).
	s.pipelineMu.RLock()
	pipeline := s.servingPipeline()
	s.pipelineMu.RUnlock()
	if pipeline != nil {
		return pipeline, nil
	}

	// Initial GPU upload must own mutation admission through publication. Do
	// this before pipelineMu to keep uploads outside pipeline construction.
	if err := s.prepareGPUIndexForCurrentStrategy(); err != nil {
		s.logPrintf("⚠️ GPU brute-force unavailable, choosing another strategy: %v", err)
	}
	// Snapshot build seeds before the expensive pipeline construction.
	seeds := s.pipelineBuildSeeds()

	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()

	// Double-check after acquiring write lock
	if s.servingPipeline() != nil {
		return s.servingPipeline(), nil
	}

	snapshot := s.captureVectorSnapshot()
	s.mu.RLock()
	vectorCount := s.embeddingCountLocked()
	dimensions := s.activeVectorDimensions()
	vfs := s.vectorFileStore
	vi := s.vectorIndex
	s.mu.RUnlock()

	strategy, err := s.resolveVectorStrategy(ctx, seeds, vectorCount, dimensions, vfs)
	if err != nil {
		return nil, err
	}
	if strategy.needsGPUUpload {
		// Compressed construction may fall back to GPU brute force. Upload
		// only after that choice, releasing pipelineMu before indexMu.
		s.pipelineMu.Unlock()
		uploadErr := s.ensureGPUIndexSynced(vi, vfs)
		s.pipelineMu.Lock()
		if s.servingPipeline() != nil {
			return s.servingPipeline(), nil
		}
		if uploadErr != nil {
			s.logPrintf("⚠️ GPU brute-force unavailable, choosing another strategy: %v", uploadErr)
		}
		strategy, err = s.resolveStandardVectorStrategyWithGPU(ctx, seeds, vectorCount, dimensions, vfs, uploadErr == nil)
		if err != nil {
			return nil, err
		}
		if ANNQualityFromEnv() == ANNQualityCompressed {
			strategy.name = "compressed-fallback -> " + strategy.name
		}
	}

	s.logPrintf("🔍 Vector search strategy: %s (N=%d vectors)", strategy.name, vectorCount)

	exactScorer := s.resolveVectorExactScorer(vi, vfs)

	pipeline = NewVectorSearchPipeline(strategy.candidateGen, exactScorer)
	if !strategy.pendingHNSW && s.vectorSnapshotCurrent(snapshot) {
		s.cacheDerivedVectorPipelineLocked(pipeline)
	}
	return pipeline, nil
}

func (s *Service) currentPipelineStrategy() strategyMode {
	s.pipelineMu.RLock()
	p := s.servingPipeline()
	s.pipelineMu.RUnlock()
	if p == nil {
		return strategyModeUnknown
	}
	switch p.candidateGen.(type) {
	case *GPUBruteForceCandidateGen:
		return strategyModeBruteGPU
	case *BruteForceCandidateGen, *FileStoreBruteForceCandidateGen:
		return strategyModeBruteCPU
	case *HNSWCandidateGen:
		return strategyModeHNSW
	case *IVFPQCandidateGen:
		return strategyModeIVFPQ
	case *KMeansCandidateGen:
		return strategyModeKMeansCPU
	case *GPUKMeansCandidateGen:
		return strategyModeKMeansGPU
	case *IVFHNSWCandidateGen:
		return strategyModeIVFHNSW
	default:
		return strategyModeUnknown
	}
}

func (s *Service) desiredRuntimeStrategy(vectorCount int) strategyMode {
	gpuEnabled := s.gpuManager != nil && s.gpuManager.IsEnabled()
	gpuMinN := envutil.GetInt("NORNICDB_VECTOR_GPU_BRUTE_MIN_N", 5000)
	gpuMaxN := envutil.GetInt("NORNICDB_VECTOR_GPU_BRUTE_MAX_N", 15000)
	if gpuEnabled && vectorCount >= gpuMinN && vectorCount <= gpuMaxN {
		return strategyModeBruteGPU
	}
	if cpuBruteMaxN := cpuBruteForceMaxN(); cpuBruteMaxN > 0 && vectorCount < cpuBruteMaxN {
		return strategyModeBruteCPU
	}
	return strategyModeHNSW
}

func (s *Service) snapshotStrategyInputs() (int, *VectorIndex, *VectorFileStore) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.embeddingCountLocked(), s.vectorIndex, s.vectorFileStore
}

func (s *Service) scheduleStrategyTransitionCheck() {
	if !s.runtimeStrategyTransitions.Load() {
		return
	}
	if s.buildInProgress.Load() {
		return
	}
	vectorCount, _, _ := s.snapshotStrategyInputs()
	current := s.currentPipelineStrategy()
	if !current.runtimeManaged() {
		// Live writes can invalidate a derived pipeline before its first
		// strategy settles. Rebuild it once writes go quiet; otherwise no
		// subsequent write can schedule the transition from an unknown mode.
		if vectorCount > 0 {
			s.scheduleDebouncedStrategyTransition(s.desiredRuntimeStrategy(vectorCount))
		}
		return
	}
	desired := s.desiredRuntimeStrategy(vectorCount)
	if desired == current {
		return
	}
	if (current == strategyModeBruteCPU || current == strategyModeBruteGPU) &&
		(desired == strategyModeBruteCPU || desired == strategyModeBruteGPU) {
		if s.switchBruteStrategy(desired) {
			s.logPrintf("🔍 Runtime strategy switch: %s -> %s (N=%d)", current.String(), desired.String(), vectorCount)
		}
		return
	}
	s.scheduleDebouncedStrategyTransition(desired)
}

func (s *Service) scheduleDebouncedStrategyTransition(target strategyMode) {
	const debounceDelay = 2 * time.Second
	s.strategyTransitionMu.Lock()
	defer s.strategyTransitionMu.Unlock()
	s.strategyTransitionPending = target
	if s.strategyTransitionInProgress {
		return
	}
	if s.strategyTransitionTimer != nil {
		_ = s.strategyTransitionTimer.Stop()
	}
	s.strategyTransitionTimer = s.AfterFunc(debounceDelay, func() {
		s.launchScheduledStrategyTransition()
	})
}

func (s *Service) launchScheduledStrategyTransition() {
	s.strategyTransitionMu.Lock()
	if s.strategyTransitionInProgress {
		s.strategyTransitionMu.Unlock()
		return
	}
	target := s.strategyTransitionPending
	s.strategyTransitionPending = strategyModeUnknown
	s.strategyTransitionInProgress = true
	s.strategyTransitionStarts++
	clear(s.strategyTransitionDeltas)
	s.strategyTransitionDeltas = s.strategyTransitionDeltas[:0]
	s.strategyTransitionMu.Unlock()

	if !s.RunBackgroundTask(func() { s.runStrategyTransition(target) }) {
		s.strategyTransitionMu.Lock()
		s.strategyTransitionInProgress = false
		s.strategyTransitionMu.Unlock()
	}
}

func (s *Service) runStrategyTransition(target strategyMode) {
	defer func() {
		s.strategyTransitionMu.Lock()
		s.strategyTransitionInProgress = false
		next := s.strategyTransitionPending
		s.strategyTransitionMu.Unlock()
		if next != strategyModeUnknown {
			s.scheduleDebouncedStrategyTransition(next)
		}
	}()
	if s.lifecycleCtx.Err() != nil {
		return
	}
	snapshot := s.captureVectorSnapshot()
	vectorCount, vi, vfs := s.snapshotStrategyInputs()
	current := s.currentPipelineStrategy()
	if current == target || (current != strategyModeUnknown && !current.runtimeManaged()) {
		return
	}

	var (
		targetHNSW *HNSWIndex
		err        error
	)
	if target == strategyModeHNSW {
		dim := s.VectorIndexDimensions()
		targetHNSW, err = s.getOrCreateHNSWIndex(s.lifecycleCtx, dim)
		if err != nil {
			s.logPrintf("⚠️ Runtime strategy transition build failed: %v", err)
			return
		}
	}

	s.pipelineMu.Lock()
	s.indexMu.Lock()
	if !s.vectorSnapshotCurrent(snapshot) {
		s.indexMu.Unlock()
		s.pipelineMu.Unlock()
		return
	}
	// The shared builder can return an already-published graph. Replay is a
	// live mutation: validate captured sources and exclude source retirement
	// and newer writes before touching either HNSW or GPU state. A graph that
	// already serves holds every logged change (its construction applied the
	// recorded ones before publication, live writes reached it after), so
	// replaying the log into it would only re-insert them while writers wait.
	replayHNSW := targetHNSW
	s.hnswMu.RLock()
	// Maintenance may have replaced the shared build while this transition
	// waited for indexMu. The serving graph for this generation owns all
	// intervening writes. Keep it instead of reviving the retired build.
	if serving := s.servingHNSW(); replayHNSW != nil && serving != nil {
		targetHNSW = serving
		replayHNSW = nil
	}
	s.hnswMu.RUnlock()
	lastSeq := s.replayTransitionDeltas(replayHNSW, target, vi, vfs, 0)
	s.applyTransitionSwapLocked(target, targetHNSW, vi, vfs)
	// Every production delta append owns indexMu, so no later mutation can
	// enter this interval; one replay covers the complete pre-swap log.
	s.clearTransitionDeltaLogLocked(lastSeq)
	s.indexMu.Unlock()
	s.pipelineMu.Unlock()
	s.logPrintf("🔍 Runtime strategy switch complete: %s -> %s (N=%d)", current.String(), target.String(), vectorCount)
}

func (s *Service) applyTransitionSwapLocked(target strategyMode, targetHNSW *HNSWIndex, vi *VectorIndex, vfs *VectorFileStore) {
	s.publishVectorServing(func() { s.swapTransitionServingLocked(target, targetHNSW, vi, vfs) }, false)
}

// swapTransitionServingLocked installs the target strategy's graph and
// pipeline; applyTransitionSwapLocked publishes it. Caller holds pipelineMu
// before indexMu through replay and publication.
func (s *Service) swapTransitionServingLocked(target strategyMode, targetHNSW *HNSWIndex, vi *VectorIndex, vfs *VectorFileStore) {
	var hnswForPipeline *HNSWIndex
	if target == strategyModeHNSW {
		s.hnswMu.Lock()
		old := s.servingHNSW()
		s.hnswIndex = targetHNSW
		s.hnswMu.Unlock()
		hnswForPipeline = targetHNSW
		if old != nil && old != targetHNSW {
			old.Clear()
		}
	} else {
		s.hnswMu.Lock()
		old := s.servingHNSW()
		s.invalidateHNSWLocked()
		s.hnswMu.Unlock()
		if old != nil {
			old.Clear()
		}
	}
	// The active construction job owns its replay overlay through publication.
	if target == strategyModeBruteGPU {
		_ = s.ensureGPUIndexSyncedLocked(vi, vfs)
	}

	var p *VectorSearchPipeline
	switch target {
	case strategyModeBruteGPU:
		p = NewVectorSearchPipeline(NewGPUBruteForceCandidateGen(s.servingGPUIndex()), s.resolveVectorExactScorer(vi, vfs))
	case strategyModeBruteCPU:
		if vfs != nil {
			p = NewVectorSearchPipeline(NewFileStoreBruteForceCandidateGen(vfs), NewCPUExactScorer(vfs))
		} else {
			p = NewVectorSearchPipeline(NewBruteForceCandidateGen(vi), NewCPUExactScorer(vi))
		}
	case strategyModeHNSW:
		if hnswForPipeline != nil {
			if vfs != nil {
				p = NewVectorSearchPipeline(NewHNSWCandidateGen(hnswForPipeline), NewCPUExactScorer(vfs))
			} else {
				p = NewVectorSearchPipeline(NewHNSWCandidateGen(hnswForPipeline), NewCPUExactScorer(vi))
			}
		}
	}
	s.vectorPipeline = p
}

func (s *Service) buildPipelineForMode(mode strategyMode, vi *VectorIndex, vfs *VectorFileStore) *VectorSearchPipeline {
	switch mode {
	case strategyModeBruteGPU:
		return NewVectorSearchPipeline(NewGPUBruteForceCandidateGen(s.servingGPUIndex()), s.resolveVectorExactScorer(vi, vfs))
	case strategyModeBruteCPU:
		if vfs != nil {
			return NewVectorSearchPipeline(NewFileStoreBruteForceCandidateGen(vfs), NewCPUExactScorer(vfs))
		}
		return NewVectorSearchPipeline(NewBruteForceCandidateGen(vi), NewCPUExactScorer(vi))
	case strategyModeHNSW:
		s.hnswMu.RLock()
		idx := s.servingHNSW()
		s.hnswMu.RUnlock()
		if idx != nil {
			if vfs != nil {
				return NewVectorSearchPipeline(NewHNSWCandidateGen(idx), NewCPUExactScorer(vfs))
			}
			return NewVectorSearchPipeline(NewHNSWCandidateGen(idx), NewCPUExactScorer(vi))
		}
	}
	return nil
}

func (s *Service) switchBruteStrategy(target strategyMode) bool {
	snapshot := s.captureVectorSnapshot()
	vectorCount, vi, vfs := s.snapshotStrategyInputs()
	current := s.currentPipelineStrategy()
	if current == target || (current != strategyModeBruteCPU && current != strategyModeBruteGPU) {
		return false
	}
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	if !s.vectorSnapshotCurrent(snapshot) {
		return false
	}
	if target == strategyModeBruteGPU {
		if err := s.ensureGPUIndexSyncedLocked(vi, vfs); err != nil {
			s.logPrintf("⚠️ Runtime CPU->GPU brute switch skipped: %v", err)
			return false
		}
	}
	s.publishVectorServing(func() {
		s.hnswMu.Lock()
		if s.servingHNSW() != nil {
			s.servingHNSW().Clear()
			s.hnswIndex = nil
		}
		s.invalidateHNSWLocked()
		s.hnswMu.Unlock()
		p := s.buildPipelineForMode(target, vi, vfs)
		s.vectorPipeline = p
	}, false)
	s.logPrintf("🔍 Runtime brute strategy switch: %s -> %s (N=%d)", current.String(), target.String(), vectorCount)
	return true
}

func hnswPairSliceIterator(pairs []hnswBuildPair) hnswBuildIterator {
	return func(batchSize int, fn func([]hnswBuildPair) error) error {
		if batchSize <= 0 {
			batchSize = 10000
		}
		for start := 0; start < len(pairs); start += batchSize {
			end := start + batchSize
			if end > len(pairs) {
				end = len(pairs)
			}
			if err := fn(pairs[start:end]); err != nil {
				return err
			}
		}
		return nil
	}
}

func (s *Service) prepareGPUIndexForCurrentStrategy() error {
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	count, vi, vfs := s.snapshotStrategyInputs()
	if ANNQualityFromEnv() == ANNQualityCompressed {
		profile := ResolveCompressedANNProfile(count, s.VectorIndexDimensions(), vfs != nil && vfs.Count() > 0)
		if profile.Active {
			return nil
		} // Compressed retrieval owns its model, not a flat GPU copy.
	}
	if s.desiredRuntimeStrategy(count) != strategyModeBruteGPU {
		return nil
	}
	return s.ensureGPUIndexSyncedLocked(vi, vfs)
}

func (s *Service) ensureGPUIndexSynced(vi *VectorIndex, vfs *VectorFileStore) error {
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	// Re-read the canonical owner after admission: a reset may have replaced
	// the inputs while the caller waited for an ongoing mutation.
	_, vi, vfs = s.snapshotStrategyInputs()
	return s.ensureGPUIndexSyncedLocked(vi, vfs)
}

// Caller owns indexMu; no acknowledged mutation can fall between snapshot
// and GPU publication. Existing transition callers already own this boundary.
func (s *Service) ensureGPUIndexSyncedLocked(vi *VectorIndex, vfs *VectorFileStore) error {
	if s.gpuManager == nil || !s.gpuManager.IsEnabled() {
		return localizedError(localization.SearchGPUNotEnabled(), nil)
	}
	if s.servingGPUIndex() != nil {
		return nil
	}
	dim := s.VectorIndexDimensions()
	if dim <= 0 {
		return localizedError(localization.SearchVectorDimensionsInvalid(), nil)
	}
	cfg := gpu.DefaultEmbeddingIndexConfig(dim)
	cfg.GPUEnabled = true
	cfg.AutoSync = true
	cfg.BatchThreshold = 1000
	gi := gpu.NewEmbeddingIndex(s.gpuManager, cfg)

	if vfs != nil && vfs.Count() > 0 {
		if err := vfs.IterateChunked(10000, func(ids []string, vecs [][]float32) error {
			return gi.AddBatch(ids, vecs)
		}); err != nil {
			return err
		}
	} else if vi != nil {
		vi.mu.RLock()
		ids := make([]string, 0, len(vi.vectors))
		vecs := make([][]float32, 0, len(vi.vectors))
		for id, vec := range vi.vectors {
			if len(vec) == 0 {
				continue
			}
			ids = append(ids, id)
			vecs = append(vecs, vec)
		}
		vi.mu.RUnlock()
		if err := gi.AddBatch(ids, vecs); err != nil {
			return err
		}
	}
	if err := gi.SyncToGPU(); err != nil {
		return err
	}
	s.publishVectorServing(func() {
		s.mu.Lock()
		s.gpuEmbeddingIndex = gi
		s.mu.Unlock()
	}, false)
	return nil
}

func (s *Service) replayTransitionDeltas(targetHNSW *HNSWIndex, mode strategyMode, vi *VectorIndex, vfs *VectorFileStore, after uint64) uint64 {
	s.strategyTransitionMu.Lock()
	deltas := make([]strategyDeltaMutation, 0, len(s.strategyTransitionDeltas))
	for _, d := range s.strategyTransitionDeltas {
		if d.seq > after {
			deltas = append(deltas, d)
		}
	}
	s.strategyTransitionMu.Unlock()
	last := after
	for _, d := range deltas {
		if mode == strategyModeHNSW && targetHNSW != nil {
			if d.add {
				if vec, ok := getTransitionDeltaVector(d.id, vi, vfs); ok {
					_ = targetHNSW.Update(d.id, vec)
				}
			} else {
				targetHNSW.Remove(d.id)
			}
		} else if mode == strategyModeBruteGPU {
			s.mu.RLock()
			gi := s.servingGPUIndex()
			s.mu.RUnlock()
			if gi != nil {
				if d.add {
					if vec, ok := getTransitionDeltaVector(d.id, vi, vfs); ok {
						_ = gi.Add(d.id, vec)
					}
				} else {
					_ = gi.Remove(d.id)
				}
			}
		}
		last = d.seq
	}
	return last
}

func getTransitionDeltaVector(id string, vi *VectorIndex, vfs *VectorFileStore) ([]float32, bool) {
	if vfs != nil {
		if vec, ok := vfs.GetVector(id); ok && len(vec) > 0 {
			return vec, true
		}
	}
	if vi != nil {
		if vec, ok := vi.GetVector(id); ok && len(vec) > 0 {
			return vec, true
		}
	}
	return nil, false
}

func (s *Service) clearTransitionDeltaLogLocked(applied uint64) {
	s.strategyTransitionMu.Lock()
	if applied == 0 || len(s.strategyTransitionDeltas) == 0 {
		clear(s.strategyTransitionDeltas)
		s.strategyTransitionDeltas = s.strategyTransitionDeltas[:0]
		s.strategyTransitionMu.Unlock()
		return
	}
	dst := s.strategyTransitionDeltas[:0]
	for _, d := range s.strategyTransitionDeltas {
		if d.seq > applied {
			dst = append(dst, d)
		}
	}
	clear(s.strategyTransitionDeltas[len(dst):])
	s.strategyTransitionDeltas = dst
	s.strategyTransitionMu.Unlock()
}

func (s *Service) appendStrategyDelta(id string, add bool) {
	s.strategyTransitionMu.Lock()
	defer s.strategyTransitionMu.Unlock()
	if !s.strategyTransitionInProgress {
		return
	}
	s.strategyTransitionSeq++
	delta := strategyDeltaMutation{
		seq: s.strategyTransitionSeq,
		id:  id,
		add: add,
	}
	s.strategyTransitionDeltas = append(s.strategyTransitionDeltas, delta)
}

func (m strategyMode) String() string {
	switch m {
	case strategyModeBruteCPU:
		return "CPU brute-force"
	case strategyModeBruteGPU:
		return "GPU brute-force"
	case strategyModeHNSW:
		return "HNSW"
	case strategyModeIVFPQ:
		return "IVFPQ compressed"
	case strategyModeKMeansCPU:
		return "CPU k-means (cluster routing)"
	case strategyModeKMeansGPU:
		return "GPU k-means (cluster routing)"
	case strategyModeIVFHNSW:
		return "IVF-HNSW (per-cluster HNSW)"
	default:
		return "unknown"
	}
}

type vectorStrategyDescriptor struct {
	name         string
	candidateGen CandidateGenerator
	// needsGPUUpload is resolved outside pipelineMu, under mutation admission.
	needsGPUUpload bool
	pendingHNSW    bool
}

func (s *Service) resolveVectorStrategy(ctx context.Context, seeds vectorBuildSeeds, vectorCount, dimensions int, vfs *VectorFileStore) (*vectorStrategyDescriptor, error) {
	if ANNQualityFromEnv() == ANNQualityCompressed {
		return s.resolveCompressedVectorStrategy(ctx, seeds, vectorCount, dimensions, vfs)
	}
	return s.resolveStandardVectorStrategy(ctx, seeds, vectorCount, dimensions, vfs)
}

func (s *Service) resolveCompressedVectorStrategy(ctx context.Context, seeds vectorBuildSeeds, vectorCount, dimensions int, vfs *VectorFileStore) (*vectorStrategyDescriptor, error) {
	profile := ResolveCompressedANNProfile(vectorCount, dimensions, vfs != nil && vfs.Count() > 0)
	if !profile.Active {
		for _, diag := range profile.Diagnostics {
			s.logPrintf("[IVFPQ] ⏭️ compressed mode inactive | code=%s reason=%s", diag.Code, diag.Message)
		}
		strategy, err := s.resolveStandardVectorStrategy(ctx, seeds, vectorCount, dimensions, vfs)
		if err != nil {
			return nil, err
		}
		strategy.name = "compressed-disabled -> " + strategy.name
		return strategy, nil
	}

	idx, err := s.getOrBuildIVFPQIndex(ctx, ivfpqProfileFromCompressed(profile), vfs, seeds.compressedIDs)
	if err != nil {
		s.logPrintf("[IVFPQ] ⚠️ compressed build/load failed, falling back to standard path: %v", err)
		strategy, fallbackErr := s.resolveStandardVectorStrategy(ctx, seeds, vectorCount, dimensions, vfs)
		if fallbackErr != nil {
			return nil, fallbackErr
		}
		strategy.name = "compressed-fallback -> " + strategy.name
		return strategy, nil
	}
	return &vectorStrategyDescriptor{
		name:         fmt.Sprintf("IVFPQ compressed (lists=%d segments=%d bits=%d nprobe=%d)", profile.IVFLists, profile.PQSegments, profile.PQBits, profile.NProbe),
		candidateGen: NewIVFPQCandidateGenWithOverlay(idx, profile.NProbe, s.ivfpqOverlay),
	}, nil
}

func ivfpqProfileFromCompressed(profile CompressedANNProfile) IVFPQProfile {
	return IVFPQProfile{
		Dimensions:          profile.Dimensions,
		IVFLists:            profile.IVFLists,
		PQSegments:          profile.PQSegments,
		PQBits:              profile.PQBits,
		NProbe:              profile.NProbe,
		RerankTopK:          profile.RerankTopK,
		TrainingSampleMax:   profile.TrainingSampleMax,
		KMeansMaxIterations: profile.KMeansMaxIterations,
		OverflowMax:         profile.OverflowMax,
	}
}

func (s *Service) resolveStandardVectorStrategy(ctx context.Context, seeds vectorBuildSeeds, vectorCount, dimensions int, vfs *VectorFileStore) (*vectorStrategyDescriptor, error) {
	return s.resolveStandardVectorStrategyWithGPU(ctx, seeds, vectorCount, dimensions, vfs, true)
}

func (s *Service) resolveStandardVectorStrategyWithGPU(ctx context.Context, seeds vectorBuildSeeds, vectorCount, dimensions int, vfs *VectorFileStore, allowGPU bool) (*vectorStrategyDescriptor, error) {
	s.mu.RLock()
	vi := s.vectorIndex
	s.mu.RUnlock()
	// Auto strategy: choose candidate generator based on dataset size and clustering
	gpuEnabled := s.gpuManager != nil && s.gpuManager.IsEnabled()
	gpuMaxN := envutil.GetInt("NORNICDB_VECTOR_GPU_BRUTE_MAX_N", 15000)

	// Prefer GPU brute-force (exact) when enabled and within configured thresholds.
	// This path is exact and typically highest-throughput within its tuned N range.
	// The first pipeline read prepares its GPU copy before taking pipelineMu.
	if allowGPU && s.desiredRuntimeStrategy(vectorCount) == strategyModeBruteGPU {
		s.mu.RLock()
		gi := s.servingGPUIndex()
		s.mu.RUnlock()
		if gi == nil {
			return &vectorStrategyDescriptor{name: "GPU brute-force", needsGPUUpload: true}, nil
		}
		if gi != nil {
			return &vectorStrategyDescriptor{
				name:         "GPU brute-force",
				candidateGen: NewGPUBruteForceCandidateGen(gi),
			}, nil
		}
	}
	if cpuBruteMaxN := cpuBruteForceMaxN(); cpuBruteMaxN > 0 && vectorCount < cpuBruteMaxN {
		// Small dataset: use brute-force on CPU (exact) when vectors are in memory;
		// when using file-backed store, do direct file-store scan (no HNSW build).
		if vfs != nil {
			return &vectorStrategyDescriptor{
				name:         "CPU brute-force (file store scan)",
				candidateGen: NewFileStoreBruteForceCandidateGen(vfs),
			}, nil
		}
		return &vectorStrategyDescriptor{
			name:         "CPU brute-force",
			candidateGen: NewBruteForceCandidateGen(vi),
		}, nil
	}
	s.clusterStateMu.RLock()
	clustered := s.clusterGenerationPublishedLocked()
	s.clusterStateMu.RUnlock()
	if clustered {
		return s.resolveClusteredVectorStrategy(vectorCount, gpuEnabled, gpuMaxN)
	}
	// Large dataset: use HNSW (lazy-initialize if needed)
	hnswIndex, _, err := s.startHNSWBuild(dimensions)
	if err != nil {
		return nil, localizedError(localization.SearchHNSWIndexCreationFailed(err), err)
	}
	if hnswIndex == nil {
		var generator CandidateGenerator = NewBruteForceCandidateGen(vi)
		if vfs != nil {
			generator = NewFileStoreBruteForceCandidateGen(vfs)
		}
		return &vectorStrategyDescriptor{name: "CPU exact (HNSW building)", candidateGen: generator, pendingHNSW: true}, nil
	}
	return &vectorStrategyDescriptor{
		name:         hnswIndex.quantizedStrategyName(),
		candidateGen: NewHNSWCandidateGen(hnswIndex),
	}, nil
}

func (s *Service) resolveClusteredVectorStrategy(vectorCount int, gpuEnabled bool, gpuMaxN int) (*vectorStrategyDescriptor, error) {
	// If clustering is enabled and clusters are built, use centroid routing on CPU
	// (GPU subset scoring when GPU is enabled but full brute is out-of-range, else IVF-HNSW when available,
	// else CPU k-means candidate generation).
	// The generators hold no cluster generation: each query serves from the
	// one it took at its start (clusterQueryView): its routing, probe count
	// (NORNICDB_KMEANS_NPROBE, by default the IVF rule over its clusters),
	// graphs and population.
	serving := s.clusterStateMu.RLocker()
	// When GPU is enabled but full brute-force is not selected (e.g. N too large),
	// still use k-means centroids to route and score only the cluster subset.
	// ScoreSubset uses GPU when possible and falls back to CPU gracefully.
	if gpuEnabled && vectorCount > gpuMaxN {
		return &vectorStrategyDescriptor{
			name: "GPU k-means (cluster routing)",
			candidateGen: NewGPUKMeansCandidateGen(nil, 0).
				SetClusterSelector(s.selectHybridClustersLocked).
				SetServing(serving, s.clusterQueryView),
		}, nil
	}

	if envutil.GetBoolStrict("NORNICDB_VECTOR_IVF_HNSW_ENABLED", false) && !gpuEnabled {
		s.clusterStateMu.RLock()
		hasClusterHNSW := s.clusterGenerationHasGraphsLocked()
		s.clusterStateMu.RUnlock()
		if hasClusterHNSW {
			// The generator routes and takes graphs from the query's generation;
			// the selector runs in its routing section and does not lock.
			gen := NewIVFHNSWCandidateGen(nil, nil, 0).
				SetClusterSelector(s.selectHybridClustersLocked).
				SetServing(serving, s.clusterQueryView)
			return &vectorStrategyDescriptor{
				name:         "IVF-HNSW (per-cluster HNSW)",
				candidateGen: gen,
			}, nil
		}
	}

	gen := NewKMeansCandidateGen(nil, s.vectorIndex, 0).
		SetClusterSelector(s.selectHybridClustersLocked).
		SetServing(serving, s.clusterQueryView)
	return &vectorStrategyDescriptor{
		name:         "CPU k-means (cluster routing)",
		candidateGen: gen,
	}, nil
}

// resolveVectorExactScorer is every pipeline's final scorer, GPU strategies
// included: CPU scoring of the stored vectors. The exact stage alone decides
// final scores, so no backend's own arithmetic (GPU kernels, SIMD dot
// products) can change a threshold decision.
func (s *Service) resolveVectorExactScorer(vi *VectorIndex, vfs *VectorFileStore) ExactScorer {
	var getter VectorGetter = vi
	if vfs != nil {
		getter = vfs
	}
	return NewCPUExactScorer(getter)
}

func envFloat(key string, fallback float64) float64 {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fallback
	}
	return v
}

// bm25SettingsEquivalent reports whether a text index saved under saved is what a
// build under current makes. Every setting has to be the same, one that a later
// version adds too, but for the digest of the stemmer plugin's binary: it changes
// whenever the plugin is rebuilt with a new server toolchain or dependency graph, and
// tokenization is determined by the stable algorithm ID, API and source release.
func bm25SettingsEquivalent(saved, current, currentFormat string) bool {
	if saved == current {
		return true
	}
	parse := func(raw string) map[string]string {
		out := make(map[string]string, 8)
		for _, part := range strings.Split(raw, ";") {
			if k, v, ok := strings.Cut(part, "="); ok {
				out[strings.TrimSpace(k)] = strings.TrimSpace(v)
			}
		}
		delete(out, "stemmer_sha256")
		return out
	}
	savedKV, currentKV := parse(saved), parse(current)
	for _, key := range []string{"schema", "tokenizer", "stemmer", "stemmer_api", "stemmer_version"} {
		if savedKV[key] == "" {
			return false
		}
	}
	return savedKV["format"] == currentFormat && maps.Equal(savedKV, currentKV)
}

func envDurationMs(key string, fallbackMs int) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return time.Duration(fallbackMs) * time.Millisecond
	}
	ms, err := strconv.Atoi(raw)
	if err != nil || ms <= 0 {
		return time.Duration(fallbackMs) * time.Millisecond
	}
	return time.Duration(ms) * time.Millisecond
}

func envDurationSec(key string, fallbackSec int) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return time.Duration(fallbackSec) * time.Second
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec <= 0 {
		return time.Duration(fallbackSec) * time.Second
	}
	return time.Duration(sec) * time.Second
}

func (s *Service) supportsBatchNodesWithoutEmbeddings() bool {
	reader, ok := s.engine.(storage.BatchNodeWithoutEmbeddingsReader)
	if !ok {
		return false
	}
	if capability, ok := reader.(storage.BatchNodeWithoutEmbeddingsCapability); ok {
		return capability.BatchGetNodesWithoutEmbeddingsSupported()
	}
	return true
}

// fuseRRF implements the Reciprocal Rank Fusion (RRF) algorithm.
//
// RRF combines multiple ranked lists without requiring score normalization.
// Each ranking method votes for documents using their rank positions.
//
// Formula: RRF_score(doc) = Σ (weight_i / (k + rank_i))
//
// Where:
//   - k = constant (default 60) to smooth rank differences
//   - rank_i = position in list i (1-indexed: 1st place = rank 1)
//   - weight_i = importance weight for list i (default 1.0)
//
// Why k=60?
//   - From research by Cormack et al. (2009)
//   - Balances between giving too much weight to top results vs treating all ranks equally
//   - k=60 means rank #1 gets score 1/61=0.016, rank #2 gets 1/62=0.016
//   - Difference is small, but rank #1 is still slightly better
//
// Example calculation:
//
//	Document appears in:
//	  - Vector results at rank #2
//	  - BM25 results at rank #5
//
//	RRF_score = (1.0 / (60 + 2)) + (1.0 / (60 + 5))
//	          = (1.0 / 62) + (1.0 / 65)
//	          = 0.01613 + 0.01538
//	          = 0.03151
//
//	Document only in vector at rank #1:
//	RRF_score = (1.0 / (60 + 1)) + 0
//	          = 0.01639
//
//	First document wins! Being in both lists beats being #1 in just one.
//
// ELI12:
//
// Think of it like American Idol with two judges:
//   - Judge A ranks singers by vocal technique
//   - Judge B ranks by stage presence
//
// A singer ranked #2 by both judges should beat one ranked #1 by only one judge.
// RRF does this math automatically!
//
// Reference: Cormack, Clarke & Buettcher (2009)
// "Reciprocal Rank Fusion outperforms the best known automatic evaluation
// measures in combining results from multiple text retrieval systems."
func (s *Service) fuseRRF(vectorResults, bm25Results []indexResult, opts *SearchOptions) []rrfResult {
	results, _ := s.fuseRRFCounting(vectorResults, bm25Results, opts)
	return results
}

// SearchFallbackMinRRFScore: fused results scoring below MinRRFScore were
// dropped and fewer than the limit remain. A result found by one ranking only
// scores weight / (RRFK + rank), so with the defaults that ranking's results
// past rank 40 score under 0.01 (#1092); MinRRFScore 0 keeps them.
const SearchFallbackMinRRFScore SearchFallbackReason = "min_rrf_score"

// fuseRRFCounting is fuseRRF, also returning how many fused results
// MinRRFScore dropped.
func (s *Service) fuseRRFCounting(vectorResults, bm25Results []indexResult, opts *SearchOptions) ([]rrfResult, int) {
	k := opts.RRFK
	if k == 0 {
		k = 60 // Default
	}
	vectorWeight := opts.VectorWeight
	if vectorWeight == 0 {
		vectorWeight = 1.0 // Default weight
	}
	bm25Weight := opts.BM25Weight
	if bm25Weight == 0 {
		bm25Weight = 1.0 // Default weight
	}

	type accumulator struct {
		result          rrfResult
		vectorComponent float64
		bm25Component   float64
		hasVectorScore  bool
		hasBM25Score    bool
	}
	total := len(vectorResults) + len(bm25Results)
	positions := make(map[string]int, total)
	accumulated := make([]accumulator, 0, total)
	add := func(candidate indexResult, rank int, weight float64, vector bool) {
		position, exists := positions[candidate.ID]
		if !exists {
			position = len(accumulated)
			positions[candidate.ID] = position
			accumulated = append(accumulated, accumulator{result: rrfResult{ID: candidate.ID}})
		}
		entry := &accumulated[position]
		component := weight / (k + float64(rank))
		if vector {
			entry.result.RRFScore -= entry.vectorComponent
			entry.vectorComponent = component
			entry.result.RRFScore += component
			entry.result.VectorRank = rank
			entry.result.MatchID = candidate.MatchID
			if !entry.hasVectorScore {
				entry.result.OriginalScore = candidate.Score
				entry.hasVectorScore = true
			}
			return
		}
		entry.result.RRFScore -= entry.bm25Component
		entry.bm25Component = component
		entry.result.RRFScore += component
		entry.result.BM25Rank = rank
		if !entry.hasVectorScore && !entry.hasBM25Score {
			entry.result.OriginalScore = candidate.Score
		}
		entry.hasBM25Score = true
	}

	for index, candidate := range vectorResults {
		add(candidate, index+1, vectorWeight, true)
	}
	for index, candidate := range bm25Results {
		add(candidate, index+1, bm25Weight, false)
	}

	results := make([]rrfResult, 0, len(accumulated))
	dropped := 0
	for index := range accumulated {
		if accumulated[index].result.RRFScore < opts.MinRRFScore {
			dropped++
			continue
		}
		results = append(results, accumulated[index].result)
	}

	// Sort by RRF score descending
	sort.Slice(results, func(i, j int) bool {
		return results[i].RRFScore > results[j].RRFScore
	})

	return results, dropped
}

// applyMMR applies Maximal Marginal Relevance diversification to search results.
//
// MMR re-ranks results to balance relevance with diversity, preventing redundant
// results that are too similar to each other.
//
// Formula: MMR(d) = λ * Sim(d, query) - (1-λ) * max(Sim(d, d_i))
//
// Where:
//   - λ (lambda) controls relevance vs diversity balance (0.0 to 1.0)
//   - λ = 1.0: Pure relevance (no diversity)
//   - λ = 0.0: Pure diversity (ignore relevance)
//   - λ = 0.7: Balanced (default, 70% relevance, 30% diversity)
//   - Sim(d, query) = similarity to the query (RRF score)
//   - max(Sim(d, d_i)) = max similarity to already selected results
//
// Algorithm:
//  1. Select the most relevant document first
//  2. For each remaining position:
//     - Calculate MMR score for all remaining docs
//     - Select doc with highest MMR (balancing relevance + diversity)
//  3. Repeat until limit reached
//
// ELI12:
//
// Imagine picking a playlist from your library. You don't want 5 songs that
// all sound the same! MMR is like saying:
//   - "I want songs I like (relevance)"
//   - "But also songs that are different from what I already picked (diversity)"
//
// Lambda controls how much you care about variety vs. your favorites.
//
// Reference: Carbonell & Goldstein (1998)
// "The Use of MMR, Diversity-Based Reranking for Reordering Documents
// and Producing Summaries"
func (s *Service) applyMMR(ctx context.Context, results []rrfResult, queryEmbedding []float32, limit int, lambda float64, seenOrphans map[string]bool) ([]rrfResult, error) {
	if len(results) <= 1 || lambda >= 1.0 {
		// No diversification needed
		return results, nil
	}

	// Get embeddings for all candidate documents
	type docWithEmbed struct {
		result    rrfResult
		embedding []float32
	}

	candidates := make([]docWithEmbed, 0, len(results))
	for _, r := range results {
		// Get embedding from storage
		node, err := ReadHit(ctx, storage.NodeID(r.ID), s.searchReadEngine(ctx).GetNode)
		if err != nil {
			return nil, err
		}
		if node == nil {
			_ = s.handleOrphanedEmbedding(ctx, r.ID, storage.ErrNotFound, seenOrphans)
			continue
		}
		if len(node.ChunkEmbeddings) == 0 || len(node.ChunkEmbeddings[0]) == 0 {
			// No embedding - use original score only
			candidates = append(candidates, docWithEmbed{
				result:    r,
				embedding: nil,
			})
		} else {
			// Use first chunk embedding (always stored in ChunkEmbeddings, even single chunk = array of 1)
			candidates = append(candidates, docWithEmbed{
				result:    r,
				embedding: node.ChunkEmbeddings[0],
			})
		}
	}

	// MMR selection
	selected := make([]rrfResult, 0, util.SafePreallocCap(len(candidates)))
	remaining := candidates

	for len(selected) < limit && len(remaining) > 0 {
		bestIdx := -1
		bestMMR := math.Inf(-1)

		for i, cand := range remaining {
			// Relevance component: similarity to query (using RRF score as proxy)
			relevance := cand.result.RRFScore

			// Diversity component: max similarity to already selected docs
			maxSimToSelected := 0.0
			if cand.embedding != nil && len(selected) > 0 {
				for _, sel := range selected {
					// Find embedding for selected doc
					for _, c := range candidates {
						if c.result.ID == sel.ID && c.embedding != nil {
							sim := vector.CosineSimilarity(cand.embedding, c.embedding)
							if sim > maxSimToSelected {
								maxSimToSelected = sim
							}
							break
						}
					}
				}
			}

			// MMR formula
			mmrScore := lambda*relevance - (1-lambda)*maxSimToSelected

			if mmrScore > bestMMR {
				bestMMR = mmrScore
				bestIdx = i
			}
		}

		if bestIdx >= 0 {
			selected = append(selected, remaining[bestIdx].result)
			// Remove selected from remaining
			remaining = append(remaining[:bestIdx], remaining[bestIdx+1:]...)
		} else {
			break
		}
	}

	return selected, nil
}

// applyStage2Rerank applies Stage-2 reranking to RRF results.
//
// This is Stage 2 of a two-stage retrieval system:
//   - Stage 1 (fast): Bi-encoder retrieval (vector + BM25 with RRF)
//   - Stage 2 (accurate): Optional reranking of top candidates (LLM or cross-encoder)
//
// Reranking is slower than Stage 1, so a single search reranks its bounded
// TopK prefix and is capped there. A ranked continuation does not rerank here:
// its own producer reranks the fused order it retrieved after the chunked
// owner's fusion, where TopK bounds one provider window instead of the ranked
// population.
//
// The returned outcome is the only authority for result order, whether rerank
// applied, and any fallback. This consumer only maps the canonical result back
// to the RRF representation; it does not filter, truncate or complete it.
func (s *Service) applyStage2Rerank(ctx context.Context, query string, results []rrfResult, opts *SearchOptions, seenOrphans map[string]bool, reranker Reranker) ([]rrfResult, rerankOutcome, error) {
	// Top-K bounds both provider work and this one-shot outcome's population.
	topK := effectiveRerankTopK(opts)
	if topK > len(results) {
		topK = len(results)
	}
	candidates, newCandidates, _, err := s.stage2RerankCandidates(ctx, query, results, 0, topK, opts, seenOrphans)
	if err != nil {
		return nil, rerankOutcome{}, err
	}
	if newCandidates > 0 && reranker != nil && reranker.Enabled() {
		// Log before reranking
		s.logPrintf("🔄 Reranking %d new candidates (query_len=%d reranker=%s)...", newCandidates, len(query), reranker.Name())
	}
	start := time.Now()
	outcome := s.runRerank(ctx, reranker, query, candidates, rerankRunOptions{
		providerLimit: topK,
		resultLimit:   opts.Limit,
		minScore:      opts.RerankMinScore,
		memo:          rerankMemoFromContext(ctx),
	})
	if outcome.Method == rerankMethodApplied {
		s.logPrintf("✅ Reranking complete: %d results in %v (%s)", len(outcome.Results), time.Since(start), reranker.Name())
	}
	return stage2RerankResults(results, outcome), outcome, nil
}

func effectiveRerankTopK(opts *SearchOptions) int {
	if opts == nil || opts.RerankTopK <= 0 {
		return 100
	}
	return opts.RerankTopK
}

// SetReranker configures the Stage-2 reranker and invalidates cached search
// results when the provider changes. CrossEncoder implements Reranker:
//
//	svc.SetReranker(search.NewCrossEncoder(&search.CrossEncoderConfig{
//	    Enabled: true, APIURL: "http://localhost:8081/rerank",
//	    Model: "cross-encoder/ms-marco-MiniLM-L-6-v2",
//	}))
//
// Uses a quick read-lock check to avoid write-lock contention when the value hasn't changed.
// This prevents deadlock when multiple goroutines call getOrCreateSearchService concurrently.
func (s *Service) SetReranker(r Reranker) {
	s.mu.RLock()
	current := s.reranker
	s.mu.RUnlock()
	// Skip write lock if value is already set to the same pointer (common case: nil -> nil or same instance).
	if current == nil || reflect.TypeOf(current).Comparable() {
		if current == r {
			return
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reranker = r
	// Cache keys in the service and Cypher both include IndexRevision.
	// Publish this after the provider so old in-flight reads retain old keys.
	s.indexChanged()
}

// RerankerName returns the configured Stage-2 reranker name, or an empty string.
func (s *Service) RerankerName() string {
	if s == nil {
		return ""
	}
	// This is service-owned metadata, not a request read: it belongs to the
	// service's own lifetime, which also supplies the admission decision.
	_, release, err := s.beginRead(s.LifetimeContext())
	if err != nil {
		return ""
	}
	defer release()
	s.mu.RLock()
	reranker := s.reranker
	s.mu.RUnlock()
	if reranker == nil {
		return ""
	}
	return reranker.Name()
}

// CrossEncoderAvailable returns true if a cross-encoder reranker is configured and available.
func (s *Service) CrossEncoderAvailable(ctx context.Context) bool {
	ctx, release, err := s.beginRead(ctx)
	if err != nil {
		return false
	}
	defer release()
	s.mu.RLock()
	reranker := s.reranker
	s.mu.RUnlock()
	if _, ok := reranker.(*CrossEncoder); !ok {
		return false
	}
	return reranker.IsAvailable(ctx)
}

// RerankerAvailable returns true if Stage-2 reranking is configured and available.
func (s *Service) RerankerAvailable(ctx context.Context) bool {
	ctx, release, err := s.beginRead(ctx)
	if err != nil {
		return false
	}
	defer release()
	s.mu.RLock()
	reranker := s.reranker
	s.mu.RUnlock()
	return reranker != nil && reranker.IsAvailable(ctx)
}

// RerankCandidates applies the configured Stage-2 reranker to caller-provided candidates.
// This is a seam-friendly API for adapters that need rerank semantics without running retrieval.
func (s *Service) RerankCandidates(ctx context.Context, query string, candidates []RerankCandidate, opts *SearchOptions) ([]RerankResult, error) {
	if s == nil {
		return nil, localizedError(localization.SearchServiceUnavailable(), nil)
	}
	ctx, finishRead, err := s.beginRead(ctx)
	if err != nil {
		return nil, err
	}
	defer finishRead()
	if opts == nil {
		defaults := defaultSearchOptionsValue()
		opts = &defaults
	}
	s.mu.RLock()
	reranker := s.reranker
	s.mu.RUnlock()

	outcome := s.runRerank(ctx, reranker, query, candidates, rerankRunOptions{
		providerLimit:            effectiveRerankTopK(opts),
		minScore:                 opts.RerankMinScore,
		minimumGovernsCandidates: true,
	})
	if outcome.failure != nil {
		return nil, outcome.failure
	}
	return append([]RerankResult(nil), outcome.Results...), nil
}

// vectorSearchOnly performs vector-only search.
func (s *Service) vectorSearchOnly(ctx context.Context, embedding []float32, opts *SearchOptions) (*SearchResponse, error) {
	return endSearch(s.inQuestion(ctx, opts), opts, func(ctx context.Context, opts *SearchOptions) (*SearchResponse, error) {
		return s.rankByVector(ctx, embedding, opts)
	})
}

// rankByVector ranks the hits of vectorSearchOnly.
// We do not hold s.mu across getOrCreateVectorPipeline() because it takes s.mu.RLock() internally;
// Go's RWMutex is not reentrant, so holding s.mu here would risk deadlock if a writer were waiting.
func (s *Service) rankByVector(ctx context.Context, embedding []float32, opts *SearchOptions) (*SearchResponse, error) {
	totalStart := time.Now()
	searchStart := time.Now()
	ctx, pipeline, releaseCluster, pipelineErr := s.vectorPipelineForQuery(ctx)
	defer releaseCluster()
	if pipelineErr != nil {
		return nil, pipelineErr
	}
	seenOrphans := make(map[string]bool)
	results, vectorStats, searchErr := s.adaptiveVectorSearch(ctx, pipeline, embedding, opts, nil, func(results []indexResult) ([]indexResult, error) {
		results, err := s.filterIndexedVectors(ctx, results)
		if err != nil {
			return nil, err
		}
		if opts.filtersCandidates() {
			return s.filterByTypeAndProperties(ctx, results, opts, seenOrphans)
		}
		return results, nil
	}, queryprofile.Access(ctx, profileKindNodeVectorCandidates, ""))
	if searchErr != nil {
		return nil, searchErr
	}
	searchMethod := "vector"
	message := "Vector similarity search (cosine)"

	switch pipeline.candidateGen.(type) {
	case *KMeansCandidateGen:
		searchMethod = "vector_clustered"
		message = "K-means routed vector search"
	case *IVFHNSWCandidateGen:
		searchMethod = "vector_ivf_hnsw"
		message = "IVF-HNSW (centroid routing + per-cluster HNSW)"
	case *IVFPQCandidateGen:
		searchMethod = "vector_ivfpq"
		message = "IVFPQ compressed ANN"
	case *GPUBruteForceCandidateGen:
		searchMethod = "vector_gpu_brute"
		message = "GPU brute-force vector search (exact)"
	case *HNSWCandidateGen:
		searchMethod = "vector_hnsw"
		message = "HNSW approximate nearest neighbor search"
	case *BruteForceCandidateGen:
		searchMethod = "vector_brute"
		message = "CPU brute-force vector search (exact)"
	}

	s.mu.RLock()
	clusterEnabled := s.clusterEnabled && s.currentClusterIndex() != nil
	s.mu.RUnlock()
	if clusterEnabled {
		s.logPrintf("[K-MEANS] 🔍 SEARCH | mode=%s candidates=%d duration=%v",
			searchMethod, len(results), time.Since(searchStart))
	}

	ranking := s.rankVectors(ctx, results, opts, hitMatchQuery{embedding: embedding})
	ranking.more = !vectorStats.exhausted
	ranking.ended = func(_ context.Context, response *SearchResponse) {
		// Vector-only: set vector_rank from position (1-based), bm25_rank = 0
		for i := range response.Results {
			response.Results[i].VectorRank = i + 1
			response.Results[i].BM25Rank = 0
		}
		response.Metrics.VectorSearchTimeMs = int(time.Since(searchStart).Milliseconds())
		response.Metrics.TotalTimeMs = int(time.Since(totalStart).Milliseconds())
	}
	return &SearchResponse{
		ranked:             ranking,
		Status:             "success",
		RetrievalExhausted: vectorStats.exhausted && len(results) <= opts.Limit,
		TotalCandidates:    len(results),
		SearchMethod:       searchMethod,
		byVector:           true,
		Message:            message,
		Metrics: &SearchMetrics{
			VectorCandidates:       len(results),
			VectorRawCandidates:    vectorStats.rawCandidates,
			VectorOverfetchRetries: vectorStats.retries,
		},
	}, nil
}

// fullTextSearchOnly performs full-text BM25 search only.
func (s *Service) fullTextSearchOnly(ctx context.Context, query string, opts *SearchOptions) (*SearchResponse, error) {
	return endSearch(s.inQuestion(ctx, opts), opts, func(ctx context.Context, opts *SearchOptions) (*SearchResponse, error) {
		return s.rankByWords(ctx, query, opts)
	})
}

// rankByWords ranks the hits of fullTextSearchOnly.
func (s *Service) rankByWords(ctx context.Context, query string, opts *SearchOptions) (*SearchResponse, error) {
	totalStart := time.Now()
	s.mu.RLock()
	ft := s.fulltext()
	s.mu.RUnlock()
	if ft == nil {
		return &SearchResponse{
			RetrievalExhausted: true,
			Status:             "success",
			Query:              query,
			Results:            nil,
			TotalCandidates:    0,
			Returned:           0,
			SearchMethod:       "fulltext",
			FallbackTriggered:  true,
			Message:            "Full-text index not available",
			Metrics: &SearchMetrics{
				TotalTimeMs: int(time.Since(totalStart).Milliseconds()),
			},
		}, nil
	}
	bm25Start := time.Now()
	seenOrphans := make(map[string]bool)
	results, bm25Stats, err := s.adaptiveBM25Search(ctx, ft, query, opts, func(results []indexResult) ([]indexResult, error) {
		if opts.filtersCandidates() {
			return s.filterByTypeAndProperties(ctx, results, opts, seenOrphans)
		}
		return results, nil
	})
	if err != nil {
		return nil, err
	}
	bm25Ms := int(time.Since(bm25Start).Milliseconds())

	ranking := s.rankDocuments(ctx, results, opts, hitMatchQuery{text: query})
	ranking.more = !bm25Stats.exhausted
	ranking.ended = func(_ context.Context, response *SearchResponse) {
		// Full-text only: set bm25_rank from position (1-based), vector_rank = 0
		for i := range response.Results {
			response.Results[i].VectorRank = 0
			response.Results[i].BM25Rank = i + 1
		}
		response.Metrics.TotalTimeMs = int(time.Since(totalStart).Milliseconds())
	}
	return &SearchResponse{
		ranked:             ranking,
		Status:             "success",
		Query:              query,
		RetrievalExhausted: bm25Stats.exhausted && len(results) <= opts.Limit,
		TotalCandidates:    len(results),
		SearchMethod:       "fulltext",
		byWords:            true,
		FallbackTriggered:  true,
		Message:            "Full-text BM25 search (vector search unavailable or returned no results)",
		Metrics: &SearchMetrics{
			BM25SearchTimeMs:     bm25Ms,
			BM25Candidates:       len(results),
			BM25RawCandidates:    bm25Stats.rawCandidates,
			BM25OverfetchRetries: bm25Stats.retries,
		},
	}, nil
}

func (s *Service) maybeLogSearchTiming(query string, resp *SearchResponse, elapsed time.Duration, cacheHit bool) {
	if !envutil.GetBoolStrict(EnvSearchLogTimings, false) || resp == nil {
		return
	}
	totalMs := int(elapsed.Milliseconds())
	vectorMs := 0
	bm25Ms := 0
	fusionMs := 0
	vectorCandidates := 0
	bm25Candidates := 0
	fusedCandidates := 0
	if resp.Metrics != nil {
		if resp.Metrics.TotalTimeMs > 0 {
			totalMs = resp.Metrics.TotalTimeMs
		}
		vectorMs = resp.Metrics.VectorSearchTimeMs
		bm25Ms = resp.Metrics.BM25SearchTimeMs
		fusionMs = resp.Metrics.FusionTimeMs
		vectorCandidates = resp.Metrics.VectorCandidates
		bm25Candidates = resp.Metrics.BM25Candidates
		fusedCandidates = resp.Metrics.FusedCandidates
	}
	queryLen := len(strings.TrimSpace(query))
	s.logPrintf("⏱️ Search timing: method=%s cache_hit=%t fallback=%t total_ms=%d vector_ms=%d bm25_ms=%d fusion_ms=%d candidates[v=%d,b=%d,f=%d] returned=%d query_len=%d",
		resp.SearchMethod,
		cacheHit,
		resp.FallbackTriggered,
		totalMs,
		vectorMs,
		bm25Ms,
		fusionMs,
		vectorCandidates,
		bm25Candidates,
		fusedCandidates,
		resp.Returned,
		queryLen)
}

// extractSearchableText extracts text from ALL node properties for full-text indexing.
// This includes:
//   - Node labels (for searching by type)
//   - All string properties
//   - String representations of other property types
//   - Priority properties (content, title, etc.) are included first for better ranking
func (s *Service) extractSearchableText(node *storage.Node) string {
	// Note: We now receive a stable copy of the node from IterateNodes,
	// so we can safely access its properties without additional locking.
	// The storage engine (AsyncEngine) makes copies during iteration to
	// prevent concurrent modification issues.
	return s.searchableText(node, s.FulltextProperties())
}

// relationshipSearchableText is a relationship's keyword text: its type and
// properties as a node's labels and properties are read, with relationship
// search's property allowlist.
func (s *Service) relationshipSearchableText(edge *storage.Edge) string {
	return s.searchableText(&storage.Node{Labels: []string{edge.Type}, Properties: edge.Properties}, s.RelationshipFulltextProperties())
}

func (s *Service) relationshipSearchableFieldTexts(edge *storage.Edge) []FulltextField {
	return s.searchableFieldTexts(&storage.Node{Labels: []string{edge.Type}, Properties: edge.Properties}, s.RelationshipFulltextProperties())
}

// searchableText is node's keyword text with the property allowlist
// properties (empty: labels and every property).
func (s *Service) searchableText(node *storage.Node, properties []string) string {
	return strings.Join(s.searchableParts(node, properties), " ")
}

// searchableParts emits the ordered pieces used by every representation of
// the indexed document. Empty labels retain their separator positions.
func (s *Service) searchableParts(node *storage.Node, properties []string) []string {
	if !s.fulltextLabelAllowed(node) {
		return nil
	}
	var parts []string
	if len(properties) == 0 {
		// Labels first (important for type-based search).
		parts = append(parts, node.Labels...)
	}
	visitSearchableFields(node, properties, func(key string, value any, named bool) bool {
		if text := propertyToString(value); text != "" {
			if named {
				// Include property name to enable searches like "genre:action".
				parts = append(parts, key)
			}
			parts = append(parts, text)
		}
		return true
	})
	return parts
}

// searchableFieldTexts preserves the field boundaries in searchableText for
// authorization-aware scoring. The reserved prefixes keep label positions and
// property names distinct, including when a property itself has a label-like
// name. Concatenating Text in order must equal searchableText's output.
func (s *Service) searchableFieldTexts(node *storage.Node, properties []string) []FulltextField {
	if !s.fulltextLabelAllowed(node) {
		return nil
	}
	var fields []FulltextField
	if len(properties) == 0 {
		for index, label := range node.Labels {
			fields = append(fields, FulltextField{Name: "\x00label:" + strconv.Itoa(index), Text: label})
		}
	}
	visitSearchableFields(node, properties, func(key string, value any, named bool) bool {
		if text := propertyToString(value); text != "" {
			if named {
				text = key + " " + text
			}
			fields = append(fields, FulltextField{Name: "\x01property:" + key, Text: text})
		}
		return true
	})
	return fields
}

// visitSearchableFields calls visit with each property the BM25 index reads
// for node, in the order it reads them, until visit returns false: the
// configured fulltext properties when there are any; otherwise the priority
// SearchableProperties, then every other property in key order (so a node's
// text is the same every time), whose key is indexed too (named).
func visitSearchableFields(node *storage.Node, fulltextProperties []string, visit func(key string, value any, named bool) bool) {
	if len(fulltextProperties) > 0 {
		for _, property := range fulltextProperties {
			if value, ok := node.Properties[property]; ok && !visit(property, value, false) {
				return
			}
		}
		return
	}
	for _, property := range SearchableProperties {
		if value, ok := node.Properties[property]; ok && !visit(property, value, false) {
			return
		}
	}
	keys := make([]string, 0, len(node.Properties))
	for key := range node.Properties {
		if _, ok := searchablePropertiesSet[key]; !ok {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		if !visit(key, node.Properties[key], true) {
			return
		}
	}
}

// SetFulltextProperties limits BM25 indexing to the ordered property values.
// An empty list preserves the default behavior of indexing labels and all properties.
// Configure this before building indexes.
func (s *Service) SetFulltextProperties(properties []string) {
	normalized := normalizeFulltextProperties(properties)
	s.orderWithBuild(func() {
		s.mu.Lock()
		s.fulltextProperties = normalized
		s.mu.Unlock()
	})
}

// SetRelationshipFulltextProperties limits relationship search's keyword
// index to the ordered property values; an empty list leaves it on the node
// list (SetFulltextProperties). Configure this before the relationship index
// is built.
func (s *Service) SetRelationshipFulltextProperties(properties []string) {
	normalized := normalizeFulltextProperties(properties)
	s.orderWithBuild(func() {
		s.mu.Lock()
		s.relationshipFulltextProperties = normalized
		s.mu.Unlock()
	})
}

// RelationshipFulltextProperties is relationship search's keyword property
// allowlist: its own when set, otherwise the node list.
func (s *Service) RelationshipFulltextProperties() []string {
	s.mu.RLock()
	properties := s.relationshipFulltextProperties
	if len(properties) == 0 {
		properties = s.fulltextProperties
	}
	properties = append([]string(nil), properties...)
	s.mu.RUnlock()
	return properties
}

// normalizeFulltextProperties trims the names and drops empty and repeated
// ones, keeping the order.
func normalizeFulltextProperties(properties []string) []string {
	seen := make(map[string]struct{}, len(properties))
	normalized := make([]string, 0, len(properties))
	for _, property := range properties {
		property = strings.TrimSpace(property)
		if property == "" {
			continue
		}
		if _, exists := seen[property]; exists {
			continue
		}
		seen[property] = struct{}{}
		normalized = append(normalized, property)
	}
	return normalized
}

// SetFulltextLabels limits BM25 indexing to nodes carrying at least one of
// the labels (NORNICDB_SEARCH_BM25_LABELS); any other node is indexed with no
// text, so it is never a keyword hit, as a node with none of the listed
// properties already is. An empty list indexes every node. Configure this
// before building indexes; a change invalidates persisted BM25 data.
func (s *Service) SetFulltextLabels(labels []string) {
	seen := make(map[string]struct{}, len(labels))
	normalized := make([]string, 0, len(labels))
	for _, label := range labels {
		label = strings.TrimSpace(label)
		if label == "" {
			continue
		}
		if _, exists := seen[label]; exists {
			continue
		}
		seen[label] = struct{}{}
		normalized = append(normalized, label)
	}
	s.orderWithBuild(func() {
		s.mu.Lock()
		s.fulltextLabels = normalized
		s.mu.Unlock()
	})
}

// FulltextLabels returns the configured BM25 label allowlist.
func (s *Service) FulltextLabels() []string {
	s.mu.RLock()
	labels := append([]string(nil), s.fulltextLabels...)
	s.mu.RUnlock()
	return labels
}

// fulltextLabelAllowed reports whether node is BM25-indexed under the label
// allowlist: always when it is empty, otherwise when node carries one of the
// labels.
func (s *Service) fulltextLabelAllowed(node *storage.Node) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.fulltextLabels) == 0 {
		return true
	}
	for _, label := range node.Labels {
		for _, allowed := range s.fulltextLabels {
			if label == allowed {
				return true
			}
		}
	}
	return false
}

// FulltextProperties returns the configured ordered BM25 property allowlist.
func (s *Service) FulltextProperties() []string {
	s.mu.RLock()
	properties := append([]string(nil), s.fulltextProperties...)
	s.mu.RUnlock()
	return properties
}

// propertyToString converts any property value to a searchable string.
func propertyToString(val interface{}) string {
	switch v := val.(type) {
	case string:
		return v
	case []string:
		return strings.Join(v, " ")
	case []float32, []float64:
		// Avoid indexing dense numeric vectors as BM25 text.
		return ""
	case int, int64, int32, float64, float32:
		return fmt.Sprintf("%v", v)
	case bool:
		if v {
			return "true"
		}
		return "false"
	case []interface{}:
		if looksLikeDenseNumericSlice(v) {
			// Avoid indexing dense numeric arrays encoded as []interface{} (common in imports).
			// Treat these as vector-like payloads, not searchable BM25 text.
			return ""
		}
		var strs []string
		for _, item := range v {
			if s := propertyToString(item); s != "" {
				strs = append(strs, s)
			}
		}
		return strings.Join(strs, " ")
	default:
		// Skip complex objects/maps/arrays; indexing their fmt output is noisy and expensive.
		return ""
	}
}

func looksLikeDenseNumericSlice(v []interface{}) bool {
	if len(v) < 32 {
		return false
	}
	numeric := 0
	for _, item := range v {
		switch item.(type) {
		case int, int8, int16, int32, int64,
			uint, uint8, uint16, uint32, uint64,
			float32, float64:
			numeric++
		}
	}
	return float64(numeric)/float64(len(v)) >= 0.9
}

// nodeMatchesFilters reports whether node satisfies all filters (AND across keys, OR within values).
// Each filter value is matched against the property as a string; for array properties every
// element is checked individually. Filter keys with an empty value list are ignored so that
// a client sending {"filters":{"key":[]}} does not silently discard all results.
// nodeMatchesFilters reports whether node passes SearchOptions.Filters: for
// every key, the property holds one of the listed values.
//
// A key with an empty list matches nothing (#938), as Cypher's n.k IN []
// does. 3e320049 had made it mean "no constraint", so that a client sending
// {"key": []} by mistake would not silently get zero results; that is
// reversed deliberately, because returning everything is far more dangerous
// than returning nothing: search results drive writes and deletes, and a
// caller that builds the list from, say, the collections a user may read, and
// finds none, would read, change or delete everything instead of nothing. A
// key that isn't given at all still constrains nothing.
func nodeMatchesFilters(node *storage.Node, filters map[string][]string) bool {
	for propName, wantVals := range filters {
		if len(wantVals) == 0 {
			return false
		}
		propVal, exists := node.Properties[propName]
		if !exists {
			return false
		}
		if !propValueMatchesAny(propVal, wantVals) {
			return false
		}
	}
	return true
}

// filtersCandidates reports whether opts narrows the candidates: by type,
// property filters or Where.
func (opts *SearchOptions) filtersCandidates() bool {
	return len(opts.Types) > 0 || len(opts.Filters) > 0 || opts.Where != nil
}

// admitsCandidate is the whole test of a candidate as it was read: its type, unless types is
// empty (wantedTypesLower), and admitsNode.
func (opts *SearchOptions) admitsCandidate(ctx context.Context, node *storage.Node, types map[string]struct{}) (bool, error) {
	if len(types) > 0 && !nodeMatchesType(node, types) {
		return false, nil
	}
	return opts.admitsNode(ctx, node)
}

// filteredProperties are the properties that Filters compare, and with types the one that
// tells a type beside the labels.
func (opts *SearchOptions) filteredProperties(types bool) []string {
	properties := make([]string, 0, len(opts.Filters)+1)
	for property := range opts.Filters {
		properties = append(properties, property)
	}
	if types && len(opts.Types) > 0 {
		properties = append(properties, "type")
	}
	return properties
}

// admitsNode is the property test every search path applies to a candidate
// before the top-K cut: the property filters, then Where under ctx. A Where
// that fails admits nothing, and its error is the search's (ErrFilterEvaluation).
func (opts *SearchOptions) admitsNode(ctx context.Context, node *storage.Node) (bool, error) {
	if !nodeMatchesFilters(node, opts.Filters) {
		return false, nil
	}
	if opts.Where == nil {
		return true, nil
	}
	return opts.where(ctx, node)
}

// propValueMatchesAny returns true if any of wantVals matches propVal.
// For slice properties (any concrete slice type) every element is tested via
// fmt.Sprint; for scalar properties the fmt.Sprint representation is compared
// directly. Using reflect for the slice fallback means we handle whatever
// concrete type gob/msgpack produces ([]any, []string, []interface{}, etc.).
func propValueMatchesAny(propVal any, wantVals []string) bool {
	rv := reflect.ValueOf(propVal)
	if rv.Kind() == reflect.Slice {
		for i := 0; i < rv.Len(); i++ {
			elem := fmt.Sprint(rv.Index(i).Interface())
			for _, w := range wantVals {
				if elem == w {
					return true
				}
			}
		}
		return false
	}
	s := fmt.Sprint(propVal)
	for _, w := range wantVals {
		if s == w {
			return true
		}
	}
	return false
}

// filterByTypeAndProperties resolves type predicates from compact index metadata
// before fetching properties. Type-only filters perform no storage reads; combined
// filters batch-read only candidates that passed the type predicate.
func (s *Service) filterByTypeAndProperties(
	ctx context.Context,
	results []indexResult,
	opts *SearchOptions,
	seenOrphans map[string]bool,
) ([]indexResult, error) {
	if !opts.filtersCandidates() {
		return results, nil
	}
	types := opts.Types
	// properties is whether the nodes' properties are tested too.
	properties := len(opts.Filters) > 0 || opts.Where != nil

	typesResolved := false
	if len(types) > 0 && s.indexedScope(ctx) == nil && !candidatesOf(ctx).readsLabels {
		if indexedResults, complete := s.filterByIndexedType(results, types); complete {
			results = indexedResults
			typesResolved = true
			if len(results) == 0 || !properties {
				return results, nil
			}
		}
	}
	var typeSet map[string]struct{}
	if !typesResolved {
		typeSet = wantedTypesLower(types)
	}

	ids := make([]storage.NodeID, len(results))
	for index, r := range results {
		ids[index] = storage.NodeID(r.ID)
	}
	// Each candidate is read and judged once for all rounds of the search.
	decisions, err := candidatesOf(ctx).decide(ctx, ids, func(ids []storage.NodeID, settle func(int, candidateDecision)) error {
		nodes, err := s.candidateNodes(ctx, ids, opts, typesResolved)
		if err != nil {
			return err
		}
		for index, node := range nodes {
			if err := hitCancellation(ctx, index); err != nil {
				return err
			}
			nodes[index] = nil // one the filter rejects is garbage from here on
			decision := candidateDecision{exists: node != nil}
			if node != nil {
				if decision.admitted, err = opts.admitsCandidate(ctx, node, typeSet); err != nil {
					return err
				}
				if decision.admitted && opts.Where != nil {
					decision.node = node
				}
			}
			settle(index, decision)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var filtered []indexResult
	for index, r := range results {
		if !decisions[index].exists {
			s.handleOrphanedEmbedding(ctx, r.ID, fmt.Errorf("node not found: %s", r.ID), seenOrphans)
		} else if decisions[index].admitted {
			filtered = append(filtered, r)
		}
	}
	return filtered, nil
}

// candidateNodes reads what filterByTypeAndProperties tests of each candidate:
// the filtered properties, with the labels and type when the index metadata did
// not decide them. Where can read anything, so it needs the whole node.
func (s *Service) candidateNodes(ctx context.Context, ids []storage.NodeID, opts *SearchOptions, typesResolved bool) ([]*storage.Node, error) {
	if opts.Where != nil {
		return s.readNodes(ctx, ids, HitNodeWhole, nil)
	}
	return s.readNodes(ctx, ids, HitNodeProperties, opts.filteredProperties(!typesResolved))
}

func boundedResultLimit(total, limit int) int {
	if total <= 0 || limit <= 0 {
		return 0
	}
	if limit < total {
		return limit
	}
	return total
}

// GetAdaptiveRRFConfig returns the production RRF configuration for a query.
//
// Equal lexical and vector weights are the recall-oriented default. The former
// word-count heuristic over-emphasized vectors for long queries, which reduced
// recall in controlled hybrid retrieval evaluation. The query argument remains
// part of the API for future policies that are validated across benchmarks.
func GetAdaptiveRRFConfig(query string) *SearchOptions {
	_ = query
	return DefaultSearchOptions()
}

// Helper types
type indexResult struct {
	ID      string
	MatchID string
	Score   float64
	// typed is whether the index metadata already decided the types filter for
	// this result (searchTypes).
	typed bool
	// slot is the document's slot in the word index that ranked it, when the
	// caller asked for it (searchSlots).
	slot uint32
}

type rrfResult struct {
	ID            string
	MatchID       string
	RRFScore      float64
	VectorRank    int
	BM25Rank      int
	OriginalScore float64
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	// Handle edge cases where maxLen is too small for ellipsis
	if maxLen <= 3 {
		if maxLen <= 0 {
			return ""
		}
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}
