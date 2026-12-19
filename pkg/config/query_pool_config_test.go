package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQueryCacheAndPoolExplicitFalse(t *testing.T) {
	for _, k := range []string{"NORNICDB_POOL_ENABLED", "NORNICDB_QUERY_CACHE_ENABLED"} {
		t.Setenv(k, "")
	}
	p := filepath.Join(t.TempDir(), "memory.yaml")
	for _, tc := range []struct {
		file    string
		enabled bool
	}{
		{"unrelated_setting: true\n", true},
		{"memory: {}\n", true},
		{"memory:\n  query_cache_enabled: false\n  pool_enabled: false\n", false},
		{"memory:\n  query_cache_enabled: true\n  pool_enabled: true\n", true},
	} {
		require.NoError(t, os.WriteFile(p, []byte(tc.file), 0600))
		cfg, err := LoadFromFile(p)
		require.NoError(t, err)
		require.Equal(t, tc.enabled, cfg.Memory.QueryCacheEnabled)
		require.Equal(t, tc.enabled, cfg.Memory.PoolEnabled)
	}
}
