package nornicdb

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	featureflags "github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/inference"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func writeRuntimeFeatureConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func clearRuntimeFeatureEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"NORNICDB_KALMAN_ENABLED",
		"NORNICDB_KMEANS_CLUSTERING_ENABLED",
		"NORNICDB_TOPOLOGY_AUTO_INTEGRATION_ENABLED",
		"NORNICDB_AUTO_TLP_ENABLED",
		"NORNICDB_TOPOLOGY_ALGORITHM",
		"NORNICDB_TOPOLOGY_WEIGHT",
		"NORNICDB_TOPOLOGY_TOPK",
		"NORNICDB_TOPOLOGY_MIN_SCORE",
		"NORNICDB_TOPOLOGY_GRAPH_REFRESH_INTERVAL",
		"NORNICDB_TOPOLOGY_AB_TEST_ENABLED",
		"NORNICDB_TOPOLOGY_AB_TEST_PERCENTAGE",
	} {
		t.Setenv(name, "")
	}
}

func openRuntimeFeatureConfig(t *testing.T, yaml string) *DB {
	t.Helper()
	path := writeRuntimeFeatureConfig(t, yaml)
	cfg, err := featureflags.LoadFromFile(path)
	require.NoError(t, err)
	cfg.Database.EncryptionMode = "plaintext"
	db, err := Open("", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func seedTopologyGraph(t *testing.T, db *DB) {
	t.Helper()
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		_, err := db.storage.CreateNode(t.Context(), &storage.Node{
			ID:     storage.NodeID(id),
			Labels: []string{"Doc"},
		})
		require.NoError(t, err)
	}
	for i, endpoints := range [][2]string{{"a", "b"}, {"a", "c"}, {"b", "d"}, {"c", "e"}} {
		require.NoError(t, db.storage.CreateEdge(t.Context(), &storage.Edge{
			ID:        storage.EdgeID(fmt.Sprintf("edge-%d", i)),
			StartNode: storage.NodeID(endpoints[0]),
			EndNode:   storage.NodeID(endpoints[1]),
			Type:      "KNOWS",
		}))
	}
}

func assertTopologyConfigApplied(t *testing.T, db *DB) {
	t.Helper()
	seedTopologyGraph(t, db)
	svc, err := db.GetOrCreateInferenceService("", nil)
	require.NoError(t, err)
	require.NotNil(t, svc)
	topo := svc.GetTopologyIntegration()
	require.NotNil(t, topo)

	suggestions, err := topo.SuggestTopological(t.Context(), "a")
	require.NoError(t, err)
	require.Len(t, suggestions, 1)
	require.Equal(t, "topology_jaccard", suggestions[0].Method)

	combined := topo.CombinedSuggestions(
		[]inference.EdgeSuggestion{{TargetID: "semantic", Confidence: 1}},
		[]inference.EdgeSuggestion{{TargetID: "topology", Confidence: 1}},
	)
	confidences := map[string]float64{}
	for _, suggestion := range combined {
		confidences[suggestion.TargetID] = suggestion.Confidence
	}
	require.InDelta(t, 0.3, confidences["semantic"], 1e-9)
	require.InDelta(t, 0.7, confidences["topology"], 1e-9)

	// interval=2 rebuilds on the third prediction after the initial build.
	_, err = topo.SuggestTopological(t.Context(), "a")
	require.NoError(t, err)
	_, err = topo.SuggestTopological(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, int64(2), topo.Stats().BuildsCompleted)
}

func TestConfigFileKmeansEnabledReachesRuntimeWithoutEnablingKalman(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	cleanupGPU := featureflags.WithGPUClusteringDisabled()
	t.Cleanup(cleanupGPU)
	cleanupKalman := featureflags.WithKalmanDisabled()
	t.Cleanup(cleanupKalman)

	db := openRuntimeFeatureConfig(t, `
memory:
  auto_links_enabled: true
kmeans:
  enabled: true
`)

	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
	require.NoError(t, err)
	require.True(t, svc.IsClusteringEnabled())

	inferenceSvc, err := db.GetOrCreateInferenceService("", nil)
	require.NoError(t, err)
	require.NotNil(t, inferenceSvc)
	require.Nil(t, inferenceSvc.GetKalmanAdapter())
}

func TestConfigFileAutoTLPValuesReachTopologyIntegration(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	cleanupTLP := featureflags.WithAutoTLPDisabled()
	t.Cleanup(cleanupTLP)

	db := openRuntimeFeatureConfig(t, `
memory:
  auto_links_enabled: true
auto_tlp:
  enabled: true
  algorithm: jaccard
  weight: 0.7
  top_k: 1
  min_score: 0.01
  graph_refresh_interval: 2
`)

	assertTopologyConfigApplied(t, db)
}

func TestTopologyEnvValuesReachTopologyIntegration(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	cleanupTLP := featureflags.WithAutoTLPDisabled()
	t.Cleanup(cleanupTLP)
	t.Setenv("NORNICDB_TOPOLOGY_AUTO_INTEGRATION_ENABLED", "true")
	t.Setenv("NORNICDB_TOPOLOGY_ALGORITHM", "jaccard")
	t.Setenv("NORNICDB_TOPOLOGY_WEIGHT", "0.7")
	t.Setenv("NORNICDB_TOPOLOGY_TOPK", "1")
	t.Setenv("NORNICDB_TOPOLOGY_MIN_SCORE", "0.01")
	t.Setenv("NORNICDB_TOPOLOGY_GRAPH_REFRESH_INTERVAL", "2")

	db := openRuntimeFeatureConfig(t, `
memory:
  auto_links_enabled: true
auto_tlp:
  enabled: false
  algorithm: adamic_adar
  weight: 0.4
  top_k: 10
  min_score: 0.3
  graph_refresh_interval: 100
`)

	assertTopologyConfigApplied(t, db)
}

func TestConfigFileAutoTLPMinScoreReachesTopologyIntegration(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	cleanupTLP := featureflags.WithAutoTLPDisabled()
	t.Cleanup(cleanupTLP)

	db := openRuntimeFeatureConfig(t, `
memory:
  auto_links_enabled: true
auto_tlp:
  enabled: true
  algorithm: jaccard
  top_k: 10
  min_score: 0.99
`)
	seedTopologyGraph(t, db)
	svc, err := db.GetOrCreateInferenceService("", nil)
	require.NoError(t, err)
	topo := svc.GetTopologyIntegration()
	require.NotNil(t, topo)

	suggestions, err := topo.SuggestTopological(t.Context(), "a")
	require.NoError(t, err)
	require.Empty(t, suggestions)
}

func TestKmeansEnvReachesRuntimeOwner(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	cleanupGPU := featureflags.WithGPUClusteringDisabled()
	t.Cleanup(cleanupGPU)
	t.Setenv("NORNICDB_KMEANS_CLUSTERING_ENABLED", "true")

	db := openRuntimeFeatureConfig(t, `
memory:
  auto_links_enabled: true
kmeans:
  enabled: false
`)

	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
	require.NoError(t, err)
	require.True(t, svc.IsClusteringEnabled())
}

func TestAutoTLPAliasEnvReachesRuntimeOwner(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	cleanupTLP := featureflags.WithAutoTLPDisabled()
	t.Cleanup(cleanupTLP)
	t.Setenv("NORNICDB_AUTO_TLP_ENABLED", "true")

	db := openRuntimeFeatureConfig(t, `
memory:
  auto_links_enabled: true
auto_tlp:
  enabled: false
`)

	svc, err := db.GetOrCreateInferenceService("", nil)
	require.NoError(t, err)
	require.NotNil(t, svc)
	require.NotNil(t, svc.GetTopologyIntegration())
}

func TestAutoTLPFeatureFlagUsesDefaultTopologyValuesWhenConfigZero(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	cleanupTLP := featureflags.WithAutoTLPEnabled()
	t.Cleanup(cleanupTLP)

	cfg := plaintextTestConfig()
	cfg.Memory.AutoLinksEnabled = true
	cfg.Memory.KmeansClusterInterval = 0
	cfg.Features = featureflags.FeatureFlagsConfig{}
	db, err := Open("", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	seedTopologyGraph(t, db)
	for i, endpoints := range [][2]string{{"b", "e"}, {"c", "d"}} {
		require.NoError(t, db.storage.CreateEdge(t.Context(), &storage.Edge{
			ID:        storage.EdgeID(fmt.Sprintf("extra-edge-%d", i)),
			StartNode: storage.NodeID(endpoints[0]),
			EndNode:   storage.NodeID(endpoints[1]),
			Type:      "KNOWS",
		}))
	}

	svc, err := db.GetOrCreateInferenceService("", nil)
	require.NoError(t, err)
	topo := svc.GetTopologyIntegration()
	require.NotNil(t, topo)

	suggestions, err := topo.SuggestTopological(t.Context(), "a")
	require.NoError(t, err)
	require.Len(t, suggestions, 2)
	for _, suggestion := range suggestions {
		require.Equal(t, "topology_adamic_adar", suggestion.Method)
	}
	combined := topo.CombinedSuggestions(
		[]inference.EdgeSuggestion{{TargetID: "semantic", Confidence: 1}},
		[]inference.EdgeSuggestion{{TargetID: "topology", Confidence: 1}},
	)
	confidences := map[string]float64{}
	for _, suggestion := range combined {
		confidences[suggestion.TargetID] = suggestion.Confidence
	}
	require.InDelta(t, 0.6, confidences["semantic"], 1e-9)
	require.InDelta(t, 0.4, confidences["topology"], 1e-9)
}

func TestAutoTLPRequestPercentage(t *testing.T) {
	clearRuntimeFeatureEnv(t)
	for _, pct := range []int{0, 37, 100} {
		t.Run(fmt.Sprint(pct), func(t *testing.T) {
			db := openRuntimeFeatureConfig(t, fmt.Sprintf("memory:\n  auto_links_enabled: true\nauto_tlp:\n  enabled: true\n  ab_test_enabled: true\n  ab_test_percentage: %d\n", pct))
			seedTopologyGraph(t, db)
			svc, err := db.GetOrCreateInferenceService("", nil)
			require.NoError(t, err)
			topo := svc.GetTopologyIntegration()
			require.NotNil(t, topo)
			for range 100 {
				_, err := svc.OnStore(t.Context(), "a", nil)
				require.NoError(t, err)
			}
			require.Equal(t, int64(pct), topo.Stats().PredictionsRun)
		})
	}
}
