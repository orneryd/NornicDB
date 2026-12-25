package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func clearTopologyKmeansEnv(t *testing.T) {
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

func writeTopologyKmeansConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestLoadFromFile_KmeansEnabledDoesNotEnableKalman(t *testing.T) {
	clearEnvVars(t)
	clearTopologyKmeansEnv(t)

	path := writeTopologyKmeansConfig(t, `
kmeans:
  enabled: true
`)

	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.True(t, cfg.Features.KmeansEnabled)
	require.False(t, cfg.Features.KalmanEnabled)
}

func TestLoadFromFile_KmeansEnvDoesNotEnableKalman(t *testing.T) {
	clearEnvVars(t)
	clearTopologyKmeansEnv(t)
	t.Setenv("NORNICDB_KMEANS_CLUSTERING_ENABLED", "true")

	path := writeTopologyKmeansConfig(t, `
kmeans:
  enabled: false
`)

	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.True(t, cfg.Features.KmeansEnabled)
	require.False(t, cfg.Features.KalmanEnabled)
}

func TestLoadFromFile_KmeansEnvFalseOverridesYAML(t *testing.T) {
	clearEnvVars(t)
	clearTopologyKmeansEnv(t)
	t.Setenv("NORNICDB_KMEANS_CLUSTERING_ENABLED", "false")

	path := writeTopologyKmeansConfig(t, `
kmeans:
  enabled: true
`)

	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.False(t, cfg.Features.KmeansEnabled)
	require.False(t, cfg.Features.KalmanEnabled)
}

func TestLoadFromFile_AutoTLPEnvFalseOverridesYAML(t *testing.T) {
	clearEnvVars(t)
	clearTopologyKmeansEnv(t)
	t.Setenv("NORNICDB_TOPOLOGY_AUTO_INTEGRATION_ENABLED", "false")
	t.Setenv("NORNICDB_TOPOLOGY_AB_TEST_ENABLED", "false")

	path := writeTopologyKmeansConfig(t, `
auto_tlp:
  enabled: true
  ab_test_enabled: true
`)

	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.False(t, cfg.Features.TopologyAutoIntegrationEnabled)
	require.False(t, cfg.Features.TopologyABTestEnabled)
}

func TestLoadFromFile_AutoTLPAliasFalseOverridesYAML(t *testing.T) {
	clearEnvVars(t)
	clearTopologyKmeansEnv(t)
	t.Setenv("NORNICDB_AUTO_TLP_ENABLED", "false")

	path := writeTopologyKmeansConfig(t, `
auto_tlp:
  enabled: true
`)

	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.False(t, cfg.Features.TopologyAutoIntegrationEnabled)
}

func TestLoadFromFile_TopologyYAMLAndEnvPrecedence(t *testing.T) {
	clearEnvVars(t)
	clearTopologyKmeansEnv(t)

	path := writeTopologyKmeansConfig(t, `
auto_tlp:
  enabled: true
  algorithm: jaccard
  weight: 0.7
  top_k: 99
  min_score: 0.61
  graph_refresh_interval: 123
  ab_test_enabled: true
  ab_test_percentage: 25
`)

	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.True(t, cfg.Features.TopologyAutoIntegrationEnabled)
	require.Equal(t, "jaccard", cfg.Features.TopologyAlgorithm)
	require.Equal(t, 0.7, cfg.Features.TopologyWeight)
	require.Equal(t, 99, cfg.Features.TopologyTopK)
	require.Equal(t, 0.61, cfg.Features.TopologyMinScore)
	require.Equal(t, 123, cfg.Features.TopologyGraphRefreshInterval)
	require.True(t, cfg.Features.TopologyABTestEnabled)
	require.Equal(t, 25, cfg.Features.TopologyABTestPercentage)

	t.Run("environment overrides YAML", func(t *testing.T) {
		clearEnvVars(t)
		clearTopologyKmeansEnv(t)
		t.Setenv("NORNICDB_TOPOLOGY_AUTO_INTEGRATION_ENABLED", "true")
		t.Setenv("NORNICDB_TOPOLOGY_ALGORITHM", "resource_allocation")
		t.Setenv("NORNICDB_TOPOLOGY_WEIGHT", "0.9")
		t.Setenv("NORNICDB_TOPOLOGY_TOPK", "15")
		t.Setenv("NORNICDB_TOPOLOGY_MIN_SCORE", "0.44")
		t.Setenv("NORNICDB_TOPOLOGY_GRAPH_REFRESH_INTERVAL", "77")
		t.Setenv("NORNICDB_TOPOLOGY_AB_TEST_ENABLED", "true")
		t.Setenv("NORNICDB_TOPOLOGY_AB_TEST_PERCENTAGE", "35")

		cfg, err := LoadFromFile(path)
		require.NoError(t, err)
		require.True(t, cfg.Features.TopologyAutoIntegrationEnabled)
		require.Equal(t, "resource_allocation", cfg.Features.TopologyAlgorithm)
		require.Equal(t, 0.9, cfg.Features.TopologyWeight)
		require.Equal(t, 15, cfg.Features.TopologyTopK)
		require.Equal(t, 0.44, cfg.Features.TopologyMinScore)
		require.Equal(t, 77, cfg.Features.TopologyGraphRefreshInterval)
		require.True(t, cfg.Features.TopologyABTestEnabled)
		require.Equal(t, 35, cfg.Features.TopologyABTestPercentage)
	})

	t.Run("auto_tlp alias enables when set", func(t *testing.T) {
		clearEnvVars(t)
		clearTopologyKmeansEnv(t)
		t.Setenv("NORNICDB_AUTO_TLP_ENABLED", "true")

		cfg, err := LoadFromFile(path)
		require.NoError(t, err)
		require.True(t, cfg.Features.TopologyAutoIntegrationEnabled)
	})
}

func TestLoadDefaults_TopologyAndKmeansDefaultsUnchanged(t *testing.T) {
	cfg := LoadDefaults()
	require.False(t, cfg.Features.KalmanEnabled)
	require.False(t, cfg.Features.KmeansEnabled)
	require.False(t, cfg.Features.TopologyAutoIntegrationEnabled)
	require.Equal(t, "adamic_adar", cfg.Features.TopologyAlgorithm)
	require.Equal(t, 0.4, cfg.Features.TopologyWeight)
	require.Equal(t, 10, cfg.Features.TopologyTopK)
	require.Equal(t, 0.3, cfg.Features.TopologyMinScore)
	require.Equal(t, 100, cfg.Features.TopologyGraphRefreshInterval)
	require.False(t, cfg.Features.TopologyABTestEnabled)
	require.Equal(t, 50, cfg.Features.TopologyABTestPercentage)
}

func TestLoadFromFile_TopologyExplicitZero(t *testing.T) {
	clearEnvVars(t)
	clearTopologyKmeansEnv(t)
	for _, source := range []string{"yaml", "env"} {
		t.Run(source, func(t *testing.T) {
			value := "0"
			if source == "env" {
				value = "1"
				for _, suffix := range []string{"WEIGHT", "MIN_SCORE", "AB_TEST_PERCENTAGE"} {
					t.Setenv("NORNICDB_TOPOLOGY_"+suffix, "0")
				}
			}
			path := writeTopologyKmeansConfig(t, "auto_tlp:\n  weight: "+value+"\n  min_score: "+value+"\n  ab_test_percentage: "+value+"\n")
			cfg, err := LoadFromFile(path)
			require.NoError(t, err)
			require.Zero(t, cfg.Features.TopologyWeight)
			require.Zero(t, cfg.Features.TopologyMinScore)
			require.Zero(t, cfg.Features.TopologyABTestPercentage)
		})
	}
}
