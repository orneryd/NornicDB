package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestN152580ServeEnvironmentDisablesQueryCache(t *testing.T) {
	t.Setenv("NORNICDB_LANGUAGE", "en")
	t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", cliTestStoragePassword)
	t.Setenv("NORNICDB_TELEMETRY_ENABLED", "false")
	t.Setenv("NORNICDB_QDRANT_GRPC_ENABLED", "false")
	dir := t.TempDir()
	t.Chdir(dir)

	httpPort := availableLoopbackPort(t)
	boltPort := availableLoopbackPort(t)
	store := filepath.Join(dir, "store-from-file")
	cfgPath := writeN152580Config(t, dir, "settings.yaml", fmt.Sprintf(`server:
  data_dir: %s
  http_port: %d
  bolt_port: %d
memory:
  query_cache_size: 5
  query_cache_ttl: 1000
`, store, httpPort, boltPort))
	t.Setenv("NORNICDB_QUERY_CACHE_ENABLED", "false")

	out, runErr := runServeN152580(t, []string{
		"serve", "--config=" + cfgPath, "--headless", "--no-auth",
		"--embedding-enabled=false", "--search-bm25-enabled=false",
		"--search-vector-enabled=false", "--stdio-log-max-kb=0",
		"--address=127.0.0.1",
	}, httpPort, boltPort)
	require.NoError(t, runErr, out)
	require.Contains(t, out, "Data directory:  "+store)
	require.NotContains(t, out, "Query cache:", "NORNICDB_QUERY_CACHE_ENABLED=false must disable the query cache")
	entries, err := os.ReadDir(store)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
}
