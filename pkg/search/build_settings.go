package search

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/envutil"
	"github.com/orneryd/nornicdb/pkg/security"
)

const (
	searchBuildSettingsFormatVersion = 1
	bm25SettingsSchemaVersion        = "3"
	vectorSettingsSchemaVersion      = "2"
	hnswSettingsSchemaVersion        = "1"
	routingSettingsSchemaVersion     = "1"
	strategySettingsSchemaVersion    = "1"
)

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
		properties = strings.Join(configured, ",")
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
		settings += ";labels=" + strings.Join(labels, ",")
	}
	return settings
}

func (s *Service) composeVectorBuildSettings() string {
	dimensions := s.VectorIndexDimensions()
	return fmt.Sprintf("schema=%s;format=%s;dimensions=%d;keys=%s",
		vectorSettingsSchemaVersion,
		vectorIndexFormatVersion,
		dimensions, vectorEntryKeyFormat)
}

func (s *Service) composeHNSWBuildSettings() string { return hnswBuildSettings() }

func (s *Service) composeRoutingBuildSettings() string { return routingBuildSettings() }

// ivfHNSWGenerationSettings are the build settings a persisted IVF-HNSW
// generation was built with (graph and routing/k-means settings); a
// generation saved under other settings is not restored.
func ivfHNSWGenerationSettings() string {
	return hnswBuildSettings() + "|" + routingBuildSettings()
}

func hnswBuildSettings() string {
	hcfg := HNSWConfigFromEnv()
	return fmt.Sprintf("schema=%s;format=%s;m=%d;efc=%d;efs=%d;gpu_build=%t;keys=%s",
		hnswSettingsSchemaVersion,
		hnswIndexFormatVersionGraphOnly,
		hcfg.M, hcfg.EfConstruction, hcfg.EfSearch, hcfg.UseGPUBuild, vectorEntryKeyFormat)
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
		routingMode, wSem, wLex, routingSettingsSchemaVersion, maxIter, vectorEntryKeyFormat)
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
		s.recordLifetimeOutcome("search build settings save", err)
		s.logPrintf("⚠️ Background persist: failed to save build settings metadata to %s: %v", path, err)
	}
}
