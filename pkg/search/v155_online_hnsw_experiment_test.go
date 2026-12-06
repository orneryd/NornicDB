package search

import (
	"fmt"
	"math"
	"slices"
	"sort"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Online HNSW baseline experiment harness.
//
// This file is a measurement, not product behavior: it adds no production path
// and changes none. It measures the public Service.Search vector-only path over
// a CPU-built global HNSW graph (the default strategy above the CPU
// brute-force threshold) and reports what that approximate search actually
// returns against an independent float64 oracle.
//
// The graph is approximate by construction, so a returned vector_hnsw page is
// never evidence that the corpus holds nothing better. recall@10 is measured
// against the oracle for every case; a bounded candidate budget's shorter pages
// and lower recall are recorded findings, not correctness failures. Only the
// properties every page must hold regardless of budget - at most Limit rows,
// finite descending scores, unique IDs, and rows the requested type admits -
// are asserted.
//
// Configuration for every case (setOnlineHNSWExperimentEnv and
// newOnlineHNSWExperiment): CPU brute-force threshold 0, so no corpus size
// silently falls back to an exact scan; GPU graph build off; result cache off;
// no clustering, no index persistence, no live strategy transitions; BM25 off.
// Tombstones, concurrent reads/writes and update churn are a separate workload
// and are deliberately not exercised here.

const (
	// onlineHNSWExperimentDims is the shared corpus and query dimension.
	onlineHNSWExperimentDims = 128
	// onlineHNSWExperimentLimit is the page size every case requests.
	onlineHNSWExperimentLimit = 10
	// onlineHNSWExperimentQueries is how many independent seeded queries the
	// matrix runs; one case rotates through all of them.
	onlineHNSWExperimentQueries = 16
	// onlineHNSWExperimentQuerySeedBase offsets the query seeds past the corpus
	// seeds (1..count), so no query vector is a corpus vector.
	onlineHNSWExperimentQuerySeedBase = 1 << 20
	// onlineHNSWExperimentCappedCandidates is the explicit candidate budget the
	// bounded arm of every beam width uses, as a caller-supplied
	// MaxCandidateLimit does.
	onlineHNSWExperimentCappedCandidates = 200
	// onlineHNSWExperimentRareLabel is the type the filtered arms request. It is
	// set on 10% of the corpus, of which the 1% arm is a subset.
	onlineHNSWExperimentRareLabel   = "Rare"
	onlineHNSWExperimentRarestLabel = "Rarest"
	// onlineHNSWExperimentVectorMethod is the SearchMethod a global HNSW
	// pipeline reports; any other value means the case is not measuring HNSW.
	onlineHNSWExperimentVectorMethod = "vector_hnsw"
)

// setOnlineHNSWExperimentEnv pins the process configuration the harness
// measures under. It is called from the fixture constructor so the reference
// test and the benchmark cannot drift apart.
//
// The result cache is off because a cached response would time a cache lookup
// instead of a search. The CPU brute-force threshold is 0 because a positive one
// would serve these corpora from an exact scan and report it as a fast HNSW
// case. GPU build and the GPU backend are off so the graph, not a device, is
// under test. The ANN quality preset is pinned to its documented default so an
// operator's NORNICDB_VECTOR_ANN_QUALITY cannot silently change the graph shape,
// or route these cases to compressed IVFPQ instead of HNSW.
func setOnlineHNSWExperimentEnv(tb testing.TB) {
	tb.Helper()
	tb.Setenv(EnvSearchResultCacheEnabled, "false")
	tb.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "0")
	tb.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	tb.Setenv("NORNICDB_GPU_BACKEND", "cpu")
	tb.Setenv("NORNICDB_VECTOR_ANN_QUALITY", "fast")
}

// onlineHNSWExperimentIsRare reports whether a corpus vector index carries the
// minority type: every tenth vector. The 1% arm is a subset of that, so one
// corpus serves all three filter arms.
func onlineHNSWExperimentIsRare(corpusIndex int) bool {
	return corpusIndex%10 == 0
}

// onlineHNSWFilter is one filter arm of the matrix: the Types a search requests
// and the corpus membership that filter admits.
type onlineHNSWFilter struct {
	name string
	// types is the request's SearchOptions.Types; nil admits every node and asks
	// for no type filter at all.
	types []string
	// eligible reports whether corpus vector index is admitted.
	eligible func(corpusIndex int) bool
}

// onlineHNSWExperimentFilters is the declared filter matrix: the whole corpus,
// a 10% type and a 1% type.
func onlineHNSWExperimentFilters() []onlineHNSWFilter {
	return []onlineHNSWFilter{
		{name: "all", eligible: func(int) bool { return true }},
		{
			name:     "type10pct",
			types:    []string{onlineHNSWExperimentRareLabel},
			eligible: onlineHNSWExperimentIsRare,
		},
		{
			name:     "type1pct",
			types:    []string{onlineHNSWExperimentRarestLabel},
			eligible: func(i int) bool { return i%100 == 0 },
		},
	}
}

// onlineHNSWPointID is the corpus node ID for a corpus vector index; it is the
// fixture's own naming, so a result ID maps back to a corpus index by position.
func onlineHNSWPointID(index int) string {
	return fmt.Sprintf("online-hnsw:point-%06d", index)
}

// onlineHNSWRank is one corpus vector's independent float64 cosine similarity
// to a query, identified by corpus index.
type onlineHNSWRank struct {
	corpus int
	score  float64
}

// onlineHNSWExperiment is one corpus' fixture: the canonical vector service over
// a seeded corpus, the fixed seeded query set, and the independent float64
// cosine ranking of every corpus vector for each query. The oracle never calls
// production scoring, selection or the search service.
type onlineHNSWExperiment struct {
	service *Service
	queries [][]float32
	// ranks[q] holds every corpus vector's float64 cosine to queries[q], highest
	// first, ties broken by corpus index so the order is total and repeatable.
	ranks [][]onlineHNSWRank
}

// newOnlineHNSWExperiment builds the fixture at count corpus vectors: the
// canonical service/engine fixture, its indexed nodes, and a completed,
// published build before any caller measures a request. The Service, its scope,
// its indexing loop and its close are the canonical fixture's.
func newOnlineHNSWExperiment(tb testing.TB, count int) *onlineHNSWExperiment {
	tb.Helper()
	setOnlineHNSWExperimentEnv(tb)
	svc, engine := newVectorService(tb, onlineHNSWExperimentDims, "")
	// BM25 is off: this workload is vector-only, so BuildIndexes skips the
	// fulltext iteration instead of building rows nothing reads.
	svc.SetIndexFlags(false, true)
	svc.SetSearchResultCachePolicy(0, 0)
	// Live writes never schedule a background vector strategy rebuild; the one
	// explicit build below is the only construction this fixture performs.
	svc.SetRuntimeStrategyTransitionsEnabled(false)

	vectors := make([][]float32, count)
	nodes := make([]*storage.Node, count)
	for i := range vectors {
		// The canonical seeded corpus vector owner. Seeds 1..count never repeat,
		// so no two corpus vectors are the same point.
		vectors[i] = benchmarkStorageVector(onlineHNSWExperimentDims, int64(i+1))
		node := pointNode(onlineHNSWPointID(i), vectors[i], nil)
		if onlineHNSWExperimentIsRare(i) {
			node.Labels = append(node.Labels, onlineHNSWExperimentRareLabel)
		}
		if i%100 == 0 {
			node.Labels = append(node.Labels, onlineHNSWExperimentRarestLabel)
		}
		nodes[i] = node
	}
	indexVectorNodes(tb, svc, engine, nodes...)

	require.NoError(tb, svc.BuildIndexes(tb.Context()))
	require.True(tb, svc.IsReady(), "the build must publish readiness before any case is timed")
	require.Equal(tb, strategyModeHNSW, svc.currentPipelineStrategy(),
		"the served pipeline must be the global HNSW strategy, not a brute-force fallback")
	require.NotNil(tb, svc.hnswIndex)
	config := svc.hnswIndex.Config()
	require.False(tb, config.UseGPUBuild, "the graph must be CPU-built")
	tb.Logf("online HNSW baseline: corpus=%d dims=%d M=%d efConstruction=%d efSearch=%d beamFactor=%d",
		count, onlineHNSWExperimentDims, config.M, config.EfConstruction, config.EfSearch, config.SearchBeamFactor)

	// Queries are seeded independently of the corpus, by the same canonical
	// vector owner that generates the corpus.
	queries := make([][]float32, onlineHNSWExperimentQueries)
	for q := range queries {
		queries[q] = benchmarkStorageVector(onlineHNSWExperimentDims, int64(onlineHNSWExperimentQuerySeedBase+q))
	}

	// The oracle is computed once per corpus, untimed, entirely in float64 from
	// the float32 coordinates. It deliberately shares no code with production
	// scoring, candidate generation or selection.
	ranks := make([][]onlineHNSWRank, len(queries))
	for q := range queries {
		rank := make([]onlineHNSWRank, count)
		for i := range vectors {
			rank[i] = onlineHNSWRank{corpus: i, score: onlineHNSWCosine(queries[q], vectors[i])}
		}
		sort.Slice(rank, func(a, b int) bool {
			if rank[a].score != rank[b].score {
				return rank[a].score > rank[b].score
			}
			return rank[a].corpus < rank[b].corpus
		})
		ranks[q] = rank
	}

	return &onlineHNSWExperiment{service: svc, queries: queries, ranks: ranks}
}

// onlineHNSWCosine is the independent float64 cosine similarity. It accumulates
// from the float32 coordinates in float64 and never calls production scoring,
// clamping or selection code.
func onlineHNSWCosine(a, b []float32) float64 {
	var dot, aa, bb float64
	for i := range a {
		x, y := float64(a[i]), float64(b[i])
		dot += x * y
		aa += x * x
		bb += y * y
	}
	return dot / math.Sqrt(aa*bb)
}

// expectedTopK is the oracle's eligible top-Limit ranking for every query: what
// an unlimited-depth search over this filter admits, ordered by float64 cosine.
func (e *onlineHNSWExperiment) expectedTopK(filter onlineHNSWFilter) [][]onlineHNSWRank {
	expected := make([][]onlineHNSWRank, len(e.queries))
	for q, rank := range e.ranks {
		top := make([]onlineHNSWRank, 0, onlineHNSWExperimentLimit)
		for _, entry := range rank {
			if !filter.eligible(entry.corpus) {
				continue
			}
			top = append(top, entry)
			if len(top) == onlineHNSWExperimentLimit {
				break
			}
		}
		expected[q] = top
	}
	return expected
}

// onlineHNSWExperimentOptions is the request every case issues. The page is open
// (MinSimilarity -1, as this package's other open-page benchmarks issue): the
// default 0.5 floor would prune an unrelated random corpus and measure the
// threshold rather than the approximate search. Adaptive production overfetch
// stays at its defaults; candidateLimit 0 leaves MaxCandidateLimit unset, so
// that arm keeps the production completion path.
func onlineHNSWExperimentOptions(filter onlineHNSWFilter, ef, candidateLimit int) *SearchOptions {
	opts := DefaultSearchOptions()
	opts.Limit = onlineHNSWExperimentLimit
	opts.Types = filter.types
	opts.HNSWEf = ef
	opts.MaxCandidateLimit = candidateLimit
	minimum := -1.0
	opts.MinSimilarity = &minimum
	return opts
}

// onlineHNSWPageProblem reports the first property the page violates, or "" for
// a page that satisfies all of them. It uses plain comparisons rather than
// testify reflection so the measured request cost is not dominated by
// assertions, and it allocates only when a page is invalid.
//
// A short page is not a problem: with an explicit candidate cap the bounded
// search may legitimately return fewer than Limit rows, and that shortfall is
// one of the findings the harness reports.
func onlineHNSWPageProblem(response *SearchResponse, filter onlineHNSWFilter) string {
	if response == nil {
		return "nil response"
	}
	if response.Metrics == nil {
		return "metrics missing from unrestricted experiment"
	}
	if response.SearchMethod != onlineHNSWExperimentVectorMethod {
		return "search method " + response.SearchMethod
	}
	if len(response.Results) > onlineHNSWExperimentLimit {
		return fmt.Sprintf("%d rows for a %d-row request", len(response.Results), onlineHNSWExperimentLimit)
	}
	for i, result := range response.Results {
		if math.IsNaN(result.Score) || math.IsInf(result.Score, 0) {
			return fmt.Sprintf("row %d has non-finite score %v", i, result.Score)
		}
		if i > 0 && response.Results[i-1].Score < result.Score {
			return fmt.Sprintf("row %d is out of descending score order", i)
		}
		for j := 0; j < i; j++ {
			if response.Results[j].ID == result.ID {
				return fmt.Sprintf("row %d repeats %q", i, result.ID)
			}
		}
		for _, label := range filter.types {
			if !slices.Contains(result.Labels, label) {
				return fmt.Sprintf("row %d %q is not admitted by the requested type", i, result.ID)
			}
		}
	}
	return ""
}

// onlineHNSWRecall is the fraction of the oracle's eligible top-Limit IDs the
// page returned, in [0,1]. It does not allocate: a page is at most ten rows.
func onlineHNSWRecall(results []SearchResult, expected []onlineHNSWRank) float64 {
	if len(expected) == 0 {
		return 0
	}
	found := 0
	for _, want := range expected {
		id := onlineHNSWPointID(want.corpus)
		for _, result := range results {
			if result.ID == id {
				found++
				break
			}
		}
	}
	return float64(found) / float64(len(expected))
}

// runOnlineHNSWExperimentCase measures one matrix cell. Each iteration issues
// exactly one public Search, so the reported ns/op is the per-request latency.
//
// Recall is measured in the untimed warm-up pass, which also validates the page
// contract and leaves the service warm; b.N measures only request cost. The
// metrics reported with it (results/op, candidates/op, retries/op) are
// accumulated from the timed requests themselves.
func runOnlineHNSWExperimentCase(b *testing.B, experiment *onlineHNSWExperiment, filter onlineHNSWFilter, expected [][]onlineHNSWRank, ef, candidateLimit int) {
	b.Helper()
	// One options value is built here and reused: constructing it per iteration
	// would measure option setup instead of the search. Search resolves
	// MinSimilarity into the value the options already hold, so reuse is stable.
	opts := onlineHNSWExperimentOptions(filter, ef, candidateLimit)
	var recall float64
	for q := range experiment.queries {
		response, err := experiment.service.Search(b.Context(), "", experiment.queries[q], opts)
		if err != nil {
			b.Fatalf("warm-up query %d: %v", q, err)
		}
		if problem := onlineHNSWPageProblem(response, filter); problem != "" {
			b.Fatalf("warm-up query %d: %s", q, problem)
		}
		recall += onlineHNSWRecall(response.Results, expected[q]) / float64(len(experiment.queries))
	}

	var returned, candidates, rawCandidates, retries int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		response, err := experiment.service.Search(b.Context(), "", experiment.queries[i%len(experiment.queries)], opts)
		if err != nil {
			b.Fatalf("%v", err)
		}
		if problem := onlineHNSWPageProblem(response, filter); problem != "" {
			b.Fatalf("%s", problem)
		}
		returned += int64(len(response.Results))
		if response.Metrics != nil {
			candidates += int64(response.Metrics.VectorCandidates)
			rawCandidates += int64(response.Metrics.VectorRawCandidates)
			retries += int64(response.Metrics.VectorOverfetchRetries)
		}
	}
	b.StopTimer()

	// Per-request figures: one Search per iteration, so dividing by b.N yields
	// results returned, candidates scored and overfetch retries per request.
	requests := float64(b.N)
	b.ReportMetric(float64(returned)/requests, "results/op")
	b.ReportMetric(recall, "recall@10")
	b.ReportMetric(float64(candidates)/requests, "candidates/op")
	b.ReportMetric(float64(rawCandidates)/requests, "raw-candidates/op")
	b.ReportMetric(float64(retries)/requests, "retries/op")
	b.ReportMetric(requests/b.Elapsed().Seconds(), "searches/s")
}

// BenchmarkOnlineHNSWServiceSearch measures the public Service.Search path over a
// CPU-built global HNSW graph across corpus 5000 and 10000, filter all/10%/1%,
// HNSW ef 50/100/200, and uncapped production completion versus an explicit
// MaxCandidateLimit of 200.
//
// Every cell reports the recall@10 its returned page actually achieved against
// the independent float64 oracle, so the bounded arm's lower recall and shorter
// pages appear as measurements instead of being hidden by a passing check. An
// ANN page is never claimed to be the exhaustive answer.
//
// The corpus, its queries and the filter membership are fixed per corpus, so a
// cell's numbers are comparable across runs; latencies naturally vary with the
// machine and with whatever else is running. Do not add concurrency here: this
// is a serial matrix so each cell is attributable to one request shape.
func BenchmarkOnlineHNSWServiceSearch(b *testing.B) {
	for _, corpus := range []int{5000, 10000} {
		b.Run(fmt.Sprintf("nodes=%d", corpus), func(b *testing.B) {
			// Built once per corpus, outside every timed loop.
			experiment := newOnlineHNSWExperiment(b, corpus)
			for _, filter := range onlineHNSWExperimentFilters() {
				b.Run("filter="+filter.name, func(b *testing.B) {
					// This filter's oracle rankings, computed once and untimed.
					expected := experiment.expectedTopK(filter)
					for _, ef := range []int{50, 100, 200} {
						b.Run(fmt.Sprintf("ef=%d", ef), func(b *testing.B) {
							b.Run("candidates=uncapped", func(b *testing.B) {
								runOnlineHNSWExperimentCase(b, experiment, filter, expected, ef, 0)
							})
							b.Run(fmt.Sprintf("candidates=%d", onlineHNSWExperimentCappedCandidates), func(b *testing.B) {
								runOnlineHNSWExperimentCase(b, experiment, filter, expected, ef, onlineHNSWExperimentCappedCandidates)
							})
						})
					}
				})
			}
		})
	}
}

// TestOnlineHNSWExperimentOracleMatchesPublicPath verifies the harness' own two
// halves against each other: with a beam as wide as the corpus the graph visits
// and scores every vector, so the page the public path returns must be the
// oracle's eligible top-Limit ranking, for an unfiltered request and for a
// filtered one that has to complete the page from the minority type.
//
// Score order is checked by the page contract (descending, finite). The ID order
// is deliberately not required to match the oracle's: production scores in
// float32 and the oracle in float64, so a near tie may legitimately order either
// way. Membership and each returned row's score are compared instead.
func TestOnlineHNSWExperimentOracleMatchesPublicPath(t *testing.T) {
	const corpus = 1000
	experiment := newOnlineHNSWExperiment(t, corpus)
	// A beam at the corpus size makes the traversal cover the whole population,
	// so the candidate set is the entire eligible corpus and the only
	// approximation left is float32 scoring.
	beam := corpus
	filters := onlineHNSWExperimentFilters()

	for _, filter := range filters {
		t.Run("filter="+filter.name, func(t *testing.T) {
			expected := experiment.expectedTopK(filter)
			opts := onlineHNSWExperimentOptions(filter, beam, 0)
			for q := range experiment.queries {
				response, err := experiment.service.Search(t.Context(), "", experiment.queries[q], opts)
				require.NoError(t, err)
				require.Empty(t, onlineHNSWPageProblem(response, filter))
				require.Len(t, response.Results, len(expected[q]))

				want := make(map[string]float64, len(expected[q]))
				for _, entry := range expected[q] {
					want[onlineHNSWPointID(entry.corpus)] = entry.score
				}
				for _, result := range response.Results {
					oracle, ok := want[result.ID]
					require.True(t, ok, "query %d returned %q outside the oracle's eligible top %d", q, result.ID, onlineHNSWExperimentLimit)
					require.InDelta(t, oracle, result.Score, 1e-5, "query %d row %q score", q, result.ID)
					delete(want, result.ID)
				}
				require.Empty(t, want, "query %d did not return the whole eligible top %d", q, onlineHNSWExperimentLimit)
			}
		})
	}
}
