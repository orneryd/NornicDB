package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShippedExampleConfigurationLoads(t *testing.T) {
	t.Setenv("NORNICDB_RETENTION_ENABLED", "")
	t.Setenv("NORNICDB_RETENTION_POLICY_DAYS", "")
	path := filepath.Join("..", "..", "nornicdb.example.yaml")
	require.FileExists(t, path)
	cfg, err := LoadFromFile(path)
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.False(t, cfg.Compliance.RetentionEnabled)
	require.Equal(t, 0, cfg.Compliance.RetentionPolicyDays)
}
