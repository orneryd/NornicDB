package search

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/envutil"
	"github.com/orneryd/nornicdb/pkg/security"
)

const (
	searchBuildSettingsFormatVersion = 1
	bm25SettingsSchemaVersion        = "4"
	vectorSettingsSchemaVersion      = "3"
	hnswSettingsSchemaVersion        = "2"
	routingSettingsSchemaVersion     = "2"
	strategySettingsSchemaVersion    = "1"
)

// Everything a build reads that shapes what is saved is in the settings of that part:
// the text (composeBM25BuildSettings), the vectors (composeVectorBuildSettings and
// vectorSourcePolicy), the graph, and the indexes trained over the vectors. A start
// that finds other settings builds the part anew. TestEverySettingIsClassified lists
// all settings of the package and says for each where it is, or why it need not be.

// graphBuildVariables and trainingBuildVariables are the environment variables that
// only the build of a graph, or the training of clusters and codes, reads. Their
// values are compared as they are set.
var graphBuildVariables = []string{
	"NORNICDB_HNSW_BUILD_GPU_BATCH_SIZE",
	"NORNICDB_HNSW_BUILD_GPU_BEAM_QUERY_GROUP",
	"NORNICDB_HNSW_BUILD_GPU_BEAM_UNION_MAX",
	"NORNICDB_HNSW_BUILD_GPU_BEAM_WIDTH",
	"NORNICDB_HNSW_BUILD_GPU_CANDIDATE_K",
	"NORNICDB_HNSW_BUILD_GPU_DISTANCE_PRECISION",
	"NORNICDB_BM25_IDF_MIN_DOC_FREQ",
}

var trainingBuildVariables = []string{
	"NORNICDB_KMEANS_NUM_CLUSTERS",
	"NORNICDB_KMEANS_SEED_DOCS_PER_TERM",
	"NORNICDB_KMEANS_SEED_MAX_TERMS",
	"NORNICDB_VECTOR_HYBRID_ROUTING_LEX_TOP_TERMS",
	"NORNICDB_VECTOR_IVFPQ_OVERFLOW_MAX",
	"NORNICDB_VECTOR_IVFPQ_TRAINING_SAMPLE_MAX",
	"NORNICDB_VECTOR_IVF_HNSW_ENABLED",
	"NORNICDB_VECTOR_IVF_LISTS",
	"NORNICDB_VECTOR_PQ_BITS",
	"NORNICDB_VECTOR_PQ_SEGMENTS",
}

func variableSettings(names []string) string {
	var settings strings.Builder
	for _, name := range names {
		if value := strings.TrimSpace(os.Getenv(name)); value != "" {
			fmt.Fprintf(&settings, ";%s=%s", strings.ToLower(strings.TrimPrefix(name, "NORNICDB_")), url.QueryEscape(value))
		}
	}
	return settings.String()
}

// listSetting writes names so that they can be read in one way only: a name may hold
// any character.
func listSetting(names []string) string {
	escaped := make([]string, len(names))
	for i, name := range names {
		escaped[i] = url.QueryEscape(name)
	}
	return strings.Join(escaped, ",")
}

// searchBuildSettingsSnapshot tracks the index-build settings that influence
// persisted index compatibility beyond file format versions.
type searchBuildSettingsSnapshot struct {
	FormatVersion int    `msgpack:"format_version"`
	SavedAtUnix   int64  `msgpack:"saved_at_unix"`
	BM25          string `msgpack:"bm25"`
	Vector        string `msgpack:"vector"`
	HNSW          string `msgpack:"hnsw"`
	Routing       string `msgpack:"routing,omitempty"`
	Strategy      string `msgpack:"strategy,omitempty"`
}

func searchBuildSettingsPath(fulltextPath, vectorPath, hnswPath string) string {
	basePath := ""
	switch {
	case fulltextPath != "":
		basePath = fulltextPath
	case vectorPath != "":
		basePath = vectorPath
	case hnswPath != "":
		basePath = hnswPath
	default:
		return ""
	}
	return filepath.Join(filepath.Dir(basePath), "build_settings")
}

// loadSearchBuildSettings returns nil when no usable settings were saved, which
// is no reason to build again. In an encrypted store a file that was saved and
// is gone or not taken is one (ErrSavedFileRejected): what it said about the
// other files is unknown.
func loadSearchBuildSettings(path string, files *savedFiles) (*searchBuildSettingsSnapshot, error) {
	if path == "" {
		return nil, nil
	}
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, files.missing(path)
		}
		return nil, err
	}
	defer file.Close()

	var snap searchBuildSettingsSnapshot
	if err := files.decode(file.File, path, &snap); err != nil {
		if errors.Is(err, ErrSavedFileRejected) {
			return nil, err
		}
		return nil, nil
	}
	if snap.FormatVersion != searchBuildSettingsFormatVersion {
		return nil, nil
	}
	return &snap, nil
}

func saveSearchBuildSettings(path string, snap searchBuildSettingsSnapshot, files *savedFiles) error {
	if path == "" {
		return nil
	}
	return files.save(path, &snap)
}

func (s *Service) currentSearchBuildSettings() searchBuildSettingsSnapshot {
	return searchBuildSettingsSnapshot{
		FormatVersion: searchBuildSettingsFormatVersion,
		SavedAtUnix:   time.Now().Unix(),
		BM25:          s.composeBM25BuildSettings(),
		Vector:        s.composeVectorBuildSettings(),
		HNSW:          s.composeHNSWBuildSettings(),
		Routing:       s.composeRoutingBuildSettings(),
		Strategy:      s.composeStrategyBuildSettings(),
	}
}

func (s *Service) composeBM25BuildSettings() string {
	properties := "*"
	if configured := s.FulltextProperties(); len(configured) > 0 {
		properties = listSetting(configured)
	}
	analyzer := analyzerFingerprint(s.bm25Analyzer).BuildSettings()
	settings := fmt.Sprintf("schema=%s;format=%s;%s;props=%s",
		bm25SettingsSchemaVersion,
		bm25V2FormatVersion,
		analyzer,
		properties)
	// The label allowlist joins the fingerprint only when set, so existing
	// indexes built without one stay valid.
	if labels := s.FulltextLabels(); len(labels) > 0 {
		settings += ";labels=" + listSetting(labels)
	}
	if !s.bm25Enabled.Load() {
		settings += ";enabled=false" // a text file beside it is of an earlier build
	}
	return settings
}

func (s *Service) composeVectorBuildSettings() string {
	dimensions := s.VectorIndexDimensions()
	// Whether the dimensions are fixed decides which lists of integers are vectors
	// (acceptsIntegerVector).
	settings := fmt.Sprintf("schema=%s;format=%s;dimensions=%d;fixed=%t;keys=%s",
		vectorSettingsSchemaVersion,
		vectorIndexFormatVersion,
		dimensions, s.vectorDimensionsFixed.Load(), vectorEntryKeyFormat)
	if !s.vectorEnabled.Load() {
		settings += ";enabled=false"
	}
	return settings
}

func (s *Service) composeHNSWBuildSettings() string { return hnswBuildSettings() }

func (s *Service) composeRoutingBuildSettings() string { return routingBuildSettings() }

// ivfHNSWGenerationSettings are the settings of everything built over the vectors:
// the graph, and the clusters and codes trained on them. A persisted IVF-HNSW
// generation saved under others is not restored.
func ivfHNSWGenerationSettings() string {
	return hnswBuildSettings() + "|" + routingBuildSettings()
}

// clusterGenerationSettings adds the number of clusters this service asks for, which
// is known once clustering is enabled.
func (s *Service) clusterGenerationSettings() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return fmt.Sprintf("%s|clusters=%d", ivfHNSWGenerationSettings(), s.clusterCount)
}

func hnswBuildSettings() string {
	hcfg := HNSWConfigFromEnv()
	return fmt.Sprintf("schema=%s;format=%s;m=%d;efc=%d;efs=%d;gpu_build=%t;keys=%s",
		hnswSettingsSchemaVersion,
		hnswIndexFormatVersionGraphOnly,
		hcfg.M, hcfg.EfConstruction, hcfg.EfSearch, hcfg.UseGPUBuild, vectorEntryKeyFormat) + variableSettings(graphBuildVariables)
}

func routingBuildSettings() string {
	maxIter := envutil.GetInt("NORNICDB_KMEANS_MAX_ITERATIONS", 5)
	if maxIter < 5 {
		maxIter = 5
	}
	if maxIter > 500 {
		maxIter = 500
	}
	routingMode := strings.TrimSpace(strings.ToLower(os.Getenv("NORNICDB_VECTOR_ROUTING_MODE")))
	if routingMode == "" {
		routingMode = "hybrid"
	}
	wSem := envFloat("NORNICDB_VECTOR_HYBRID_ROUTING_W_SEM", 0.7)
	wLex := envFloat("NORNICDB_VECTOR_HYBRID_ROUTING_W_LEX", 0.3)
	return fmt.Sprintf("schema=%s;mode=%s;w_sem=%.4f;w_lex=%.4f;lex_profile=%s;kmeans_max_iter=%d;keys=%s",
		routingSettingsSchemaVersion,
		routingMode, wSem, wLex, routingSettingsSchemaVersion, maxIter, vectorEntryKeyFormat) + variableSettings(trainingBuildVariables)
}

func (s *Service) composeStrategyBuildSettings() string {
	if ANNQualityFromEnv() != ANNQualityCompressed {
		return ""
	}
	s.mu.RLock()
	dimensions := s.activeVectorDimensions()
	vectorCount := s.embeddingCountLocked()
	vfsReady := s.vectorFileStore != nil && s.vectorFileStore.Count() > 0
	s.mu.RUnlock()
	profile := ResolveCompressedANNProfile(vectorCount, dimensions, vfsReady)
	return fmt.Sprintf("schema=%s;quality=%s;active=%t;dims=%d;lists=%d;segments=%d;bits=%d;nprobe=%d;rerank_topk=%d;train_max=%d;kmeans_max_iter=%d;overflow_max=%d;seed_max_terms=%d;seed_docs_per_term=%d;routing=%s",
		strategySettingsSchemaVersion,
		profile.Quality,
		profile.Active,
		profile.Dimensions,
		profile.IVFLists,
		profile.PQSegments,
		profile.PQBits,
		profile.NProbe,
		profile.RerankTopK,
		profile.TrainingSampleMax,
		profile.KMeansMaxIterations,
		profile.OverflowMax,
		profile.SeedMaxTerms,
		profile.SeedDocsPerTerm,
		profile.RoutingMode)
}

func (s *Service) persistSearchBuildSettings(fulltextPath, vectorPath, hnswPath string) {
	if !s.populationCanPersist() {
		return
	}
	path := searchBuildSettingsPath(fulltextPath, vectorPath, hnswPath)
	if path == "" {
		return
	}
	if err := saveSearchBuildSettings(path, s.currentSearchBuildSettings(), s.savedFiles); err != nil {
		s.recordSaveOutcome("search build settings save", err)
		s.logPrintf("⚠️ Background persist: failed to save build settings metadata to %s: %v", path, err)
	}
}
