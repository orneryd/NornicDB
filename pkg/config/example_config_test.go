package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShippedExampleConfigurationLoads(t *testing.T) {
	cfg, err := LoadFromFile(filepath.Join("..", "..", "nornicdb.example.yaml"))
	require.NoError(t, err)
	require.NotNil(t, cfg)
	require.False(t, cfg.Compliance.RetentionEnabled)
	require.Equal(t, 0, cfg.Compliance.RetentionPolicyDays)
}
