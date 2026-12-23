package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProductionEnvironmentDefaultsToNoPlainHTTP(t *testing.T) {
	t.Setenv("NORNICDB_ENV", "")
	t.Setenv("NODE_ENV", "production")
	t.Setenv("NORNICDB_ALLOW_HTTP", "")
	config := LoadFromEnv()
	require.Equal(t, "production", config.Server.Environment)
	require.False(t, config.Server.AllowHTTP)

	t.Setenv("NORNICDB_ALLOW_HTTP", "true")
	config = LoadFromEnv()
	require.True(t, config.Server.AllowHTTP, "explicit operator override must remain available")
}
