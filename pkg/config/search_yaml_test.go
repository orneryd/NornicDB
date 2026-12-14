package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSearchYAMLPrecedence(t *testing.T) {
	for _, key := range []string{"BM25_ENABLED", "BM25_WARMING", "VECTOR_ENABLED", "VECTOR_WARMING"} {
		unsetEnv(t, "NORNICDB_SEARCH_"+key)
	}
	const aliases = "memory:\n  search_bm25_enabled: false\n  search_bm25_warming: lazy\n  search_vector_enabled: false\n  search_vector_warming: lazy\n"
	const search = "search:\n  bm25_enabled: true\n  vector_warming: startup\n"
	path := filepath.Join(t.TempDir(), "config.yaml")
	logged := captureWarnings(t)
	read := func(text string) MemoryConfig {
		t.Helper()
		require.NoError(t, os.WriteFile(path, []byte(text), 0600))
		cfg, err := LoadFromFile(path)
		require.NoError(t, err)
		return cfg.Memory
	}
	cfg := read(aliases)
	require.False(t, cfg.SearchBM25Enabled)
	require.False(t, cfg.SearchVectorEnabled)
	require.Equal(t, "lazy", cfg.SearchBM25Warming)
	require.Equal(t, "lazy", cfg.SearchVectorWarming)
	cfg = read(search + aliases)
	require.True(t, cfg.SearchBM25Enabled)
	require.False(t, cfg.SearchVectorEnabled)
	require.Equal(t, "lazy", cfg.SearchBM25Warming)
	require.Equal(t, "startup", cfg.SearchVectorWarming)
	t.Setenv("NORNICDB_SEARCH_VECTOR_ENABLED", "true")
	t.Setenv("NORNICDB_SEARCH_BM25_ENABLED", "false")
	cfg = read(aliases + search)
	require.False(t, cfg.SearchBM25Enabled)
	require.True(t, cfg.SearchVectorEnabled)
	require.NotContains(t, logged(), "unknown YAML")
}

func TestUnknownYAMLSettingsWarnWithoutValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	logged := captureWarnings(t)
	require.NoError(t, os.WriteFile(path, []byte("audit:\n  token: secret-sentinel\nserver:\n  http_port: 17474\n  secret-key-sentinel: 1\n"), 0600))
	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.Equal(t, 17474, cfg.Server.HTTPPort)
	require.Contains(t, logged(), "unknown YAML")
	require.Contains(t, logged(), "[1 5]")
	require.NotContains(t, logged(), "secret-sentinel")
	require.NotContains(t, logged(), "secret-key-sentinel")
	require.NoError(t, os.WriteFile(path, []byte("server:\n  http_port: [bad]\n  unknown: 1\n"), 0600))
	_, err = LoadFromFile(path)
	require.Error(t, err)
}
