package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"golang.org/x/text/language"
)

type n152580SyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *n152580SyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *n152580SyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func writeN152580Config(t *testing.T, dir, name, contents string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, []byte(contents), 0600))
	return path
}

// runServeN152580 starts the real serve command in-process, waits for the
// expected HTTP and Bolt listeners, then cancels it for a graceful shutdown.
func runServeN152580(t *testing.T, args []string, httpPort, boltPort int) (string, error) {
	t.Helper()
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	root := newTestServerRoot(manager)
	out := &n152580SyncBuffer{}
	root.SetOut(out)
	root.SetErr(out)
	ctx, cancel := context.WithCancel(t.Context())
	root.SetContext(ctx)
	root.SetArgs(args)
	ended := make(chan error, 1)
	go func() { ended <- root.Execute() }()

	stopped := false
	stop := func() error {
		if stopped {
			return nil
		}
		stopped = true
		cancel()
		select {
		case err := <-ended:
			return err
		case <-time.After(20 * time.Second):
			t.Error("serve did not stop after context cancellation")
			return nil
		}
	}
	t.Cleanup(func() { _ = stop() })

	deadline := time.Now().Add(12 * time.Second)
	for {
		select {
		case err := <-ended:
			stopped = true
			return out.String(), err
		default:
		}
		ready := true
		for _, port := range []int{httpPort, boltPort} {
			conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 100*time.Millisecond)
			if err != nil {
				ready = false
				break
			}
			_ = conn.Close()
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			_ = stop()
			return out.String(), fmt.Errorf("listeners did not open on expected ports %d/%d", httpPort, boltPort)
		}
		time.Sleep(50 * time.Millisecond)
	}

	err = stop()
	return out.String(), err
}

func createN152580Store(t *testing.T, dir string, nodes int) {
	t.Helper()
	cfg := nornicdb.DefaultConfig()
	cfg.Database.DataDir = dir
	cfg.Database.EncryptionPassword = cliTestStoragePassword
	db, err := nornicdb.Open(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	for i := 0; i < nodes; i++ {
		_, err := db.GetStorage().CreateNode(t.Context(), &storage.Node{
			ID:         storage.NodeID(fmt.Sprintf("cfgprec:%d", i)),
			Labels:     []string{"ConfigPrecedenceNode"},
			Properties: map[string]any{"ordinal": i},
		})
		require.NoError(t, err)
	}
	require.NoError(t, db.Close())
}

func TestN152580ServeConfigFilePrecedence(t *testing.T) {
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
  gc_percent: 50
  query_cache_size: 5
  query_cache_ttl: 1000
`, store, httpPort, boltPort))

	out, runErr := runServeN152580(t, []string{
		"serve", "--config=" + cfgPath, "--headless", "--no-auth",
		"--embedding-enabled=false", "--search-bm25-enabled=false",
		"--search-vector-enabled=false", "--stdio-log-max-kb=0",
		"--address=127.0.0.1",
	}, httpPort, boltPort)
	require.NoError(t, runErr, out)

	require.Contains(t, out, "Data directory:  "+store)
	require.Contains(t, out, fmt.Sprintf("Bolt protocol:   bolt://localhost:%d", boltPort))
	require.Contains(t, out, fmt.Sprintf("HTTP API:        http://localhost:%d", httpPort))
	require.Contains(t, out, "GC percent:      50%")
	require.Contains(t, out, "Query cache:     ✅ 5 entries, TTL 1s")

	entries, err := os.ReadDir(store)
	require.NoError(t, err)
	require.NotEmpty(t, entries, "the configured data directory must contain the opened store")
	_, err = os.Stat(filepath.Join(dir, "data"))
	require.True(t, os.IsNotExist(err), "the default ./data directory must not be created")
}

func TestN152580ServeEnvironmentPrecedence(t *testing.T) {
	t.Setenv("NORNICDB_LANGUAGE", "en")
	t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", cliTestStoragePassword)
	t.Setenv("NORNICDB_TELEMETRY_ENABLED", "false")
	t.Setenv("NORNICDB_QDRANT_GRPC_ENABLED", "false")
	dir := t.TempDir()
	t.Chdir(dir)

	fileHTTP, fileBolt := availableLoopbackPort(t), availableLoopbackPort(t)
	envHTTP, envBolt := availableLoopbackPort(t), availableLoopbackPort(t)
	fileStore := filepath.Join(dir, "store-from-file")
	envStore := filepath.Join(dir, "store-from-environment")
	cfgPath := writeN152580Config(t, dir, "settings.yaml", fmt.Sprintf(`server:
  data_dir: %s
  http_port: %d
  bolt_port: %d
memory:
  gc_percent: 50
  query_cache_size: 5
  query_cache_ttl: 1000
`, fileStore, fileHTTP, fileBolt))

	t.Setenv("NEO4J_dbms_directories_data", envStore)
	t.Setenv("NEO4J_dbms_connector_http_listen__address_port", strconv.Itoa(envHTTP))
	t.Setenv("NEO4J_dbms_connector_bolt_listen__address_port", strconv.Itoa(envBolt))
	t.Setenv("NORNICDB_QUERY_CACHE_SIZE", "9")
	t.Setenv("NORNICDB_QUERY_CACHE_TTL", "2000")
	t.Setenv("NORNICDB_POOL_ENABLED", "false")
	t.Setenv("NORNICDB_GC_PERCENT", "60")

	out, runErr := runServeN152580(t, []string{
		"serve", "--config=" + cfgPath, "--headless", "--no-auth",
		"--embedding-enabled=false", "--search-bm25-enabled=false",
		"--search-vector-enabled=false", "--stdio-log-max-kb=0",
		"--address=127.0.0.1",
	}, envHTTP, envBolt)
	require.NoError(t, runErr, out)

	require.Contains(t, out, "Data directory:  "+envStore)
	require.Contains(t, out, fmt.Sprintf("Bolt protocol:   bolt://localhost:%d", envBolt))
	require.Contains(t, out, fmt.Sprintf("HTTP API:        http://localhost:%d", envHTTP))
	require.Contains(t, out, "GC percent:      60%")
	require.Contains(t, out, "Query cache:     ✅ 9 entries, TTL 2s")
	require.NotContains(t, out, "Object pooling:")
	entries, err := os.ReadDir(envStore)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	_, err = os.Stat(fileStore)
	require.True(t, os.IsNotExist(err), "the file data directory must not be used when the environment sets one")
}

func TestN152580ServeExplicitFlagsOverrideEnvironmentAndFile(t *testing.T) {
	t.Setenv("NORNICDB_LANGUAGE", "en")
	t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", cliTestStoragePassword)
	t.Setenv("NORNICDB_TELEMETRY_ENABLED", "false")
	t.Setenv("NORNICDB_QDRANT_GRPC_ENABLED", "false")
	dir := t.TempDir()
	t.Chdir(dir)

	fileHTTP, fileBolt := availableLoopbackPort(t), availableLoopbackPort(t)
	envHTTP, envBolt := availableLoopbackPort(t), availableLoopbackPort(t)
	flagHTTP, flagBolt := availableLoopbackPort(t), availableLoopbackPort(t)
	fileStore := filepath.Join(dir, "store-from-file")
	envStore := filepath.Join(dir, "store-from-environment")
	flagStore := filepath.Join(dir, "store-from-flag")
	cfgPath := writeN152580Config(t, dir, "settings.yaml", fmt.Sprintf(`server:
  data_dir: %s
  http_port: %d
  bolt_port: %d
memory:
  gc_percent: 50
  query_cache_size: 5
  query_cache_ttl: 1000
`, fileStore, fileHTTP, fileBolt))

	t.Setenv("NORNICDB_DATA_DIR", envStore)
	t.Setenv("NORNICDB_HTTP_PORT", strconv.Itoa(envHTTP))
	t.Setenv("NORNICDB_BOLT_PORT", strconv.Itoa(envBolt))
	t.Setenv("NORNICDB_GC_PERCENT", "60")
	t.Setenv("NORNICDB_QUERY_CACHE_SIZE", "9")
	t.Setenv("NORNICDB_QUERY_CACHE_TTL", "2000")
	t.Setenv("NORNICDB_POOL_ENABLED", "false")

	out, runErr := runServeN152580(t, []string{
		"serve", "--config=" + cfgPath, "--headless", "--no-auth",
		"--data-dir=" + flagStore,
		"--http-port=" + strconv.Itoa(flagHTTP),
		"--bolt-port=" + strconv.Itoa(flagBolt),
		"--gc-percent=80",
		"--query-cache-size=11",
		"--query-cache-ttl=3000",
		"--pool-enabled=true",
		"--embedding-enabled=false", "--search-bm25-enabled=false",
		"--search-vector-enabled=false", "--stdio-log-max-kb=0",
		"--address=127.0.0.1",
	}, flagHTTP, flagBolt)
	require.NoError(t, runErr, out)

	require.Contains(t, out, "Data directory:  "+flagStore)
	require.Contains(t, out, fmt.Sprintf("Bolt protocol:   bolt://localhost:%d", flagBolt))
	require.Contains(t, out, fmt.Sprintf("HTTP API:        http://localhost:%d", flagHTTP))
	require.Contains(t, out, "GC percent:      80%")
	require.Contains(t, out, "Query cache:     ✅ 11 entries, TTL 3s")
	require.Contains(t, out, "Object pooling:  ✅ enabled")
	entries, err := os.ReadDir(flagStore)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	_, err = os.Stat(envStore)
	require.True(t, os.IsNotExist(err))
}

func TestN152580ServeExplicitGCPercentDefaultOverridesFile(t *testing.T) {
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
  gc_percent: 50
`, store, httpPort, boltPort))

	out, runErr := runServeN152580(t, []string{
		"serve", "--config=" + cfgPath, "--headless", "--no-auth",
		"--gc-percent=100",
		"--embedding-enabled=false", "--search-bm25-enabled=false",
		"--search-vector-enabled=false", "--stdio-log-max-kb=0",
		"--address=127.0.0.1",
	}, httpPort, boltPort)
	require.NoError(t, runErr, out)
	require.NotContains(t, out, "GC percent:      50%", "an explicit --gc-percent=100 must override memory.gc_percent: 50")
}

func runShellN152580(t *testing.T, args []string, query string) (string, error) {
	t.Helper()
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	root := newTestServerRoot(manager)
	out := &n152580SyncBuffer{}
	root.SetOut(out)
	root.SetErr(out)
	root.SetArgs(args)

	input, writer, err := os.Pipe()
	require.NoError(t, err)
	_, err = writer.WriteString(query + "\nexit\n")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	previous := os.Stdin
	os.Stdin = input
	defer func() {
		os.Stdin = previous
		_ = input.Close()
	}()
	err = root.Execute()
	return out.String(), err
}

func TestN152580ShellAndDecayConfigurationPrecedence(t *testing.T) {
	t.Setenv("NORNICDB_LANGUAGE", "en")
	t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", cliTestStoragePassword)
	t.Setenv("NORNICDB_EMBEDDING_ENABLED", "false")
	t.Setenv("NORNICDB_TELEMETRY_ENABLED", "false")

	t.Run("shell uses database.data_dir from file", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)
		store := filepath.Join(dir, "shell-store")
		createN152580Store(t, store, 3)
		cfgPath := writeN152580Config(t, dir, "settings.yaml", fmt.Sprintf("database:\n  data_dir: %s\n", store))

		out, err := runShellN152580(t, []string{"shell", "--config=" + cfgPath}, "MATCH (n:ConfigPrecedenceNode) RETURN count(n) AS count;")
		require.NoError(t, err, out)
		require.Contains(t, out, "Opening database at "+store)
		require.Regexp(t, `(?m)^3$`, out)
		_, err = os.Stat(filepath.Join(dir, "data"))
		require.True(t, os.IsNotExist(err), "shell must not open the default ./data directory")
	})

	t.Run("shell explicit data-dir overrides file", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)
		fileStore := filepath.Join(dir, "shell-file-store")
		flagStore := filepath.Join(dir, "shell-flag-store")
		createN152580Store(t, fileStore, 3)
		createN152580Store(t, flagStore, 1)
		cfgPath := writeN152580Config(t, dir, "settings.yaml", fmt.Sprintf("database:\n  data_dir: %s\n", fileStore))

		out, err := runShellN152580(t, []string{"shell", "--config=" + cfgPath, "--data-dir=" + flagStore}, "MATCH (n:ConfigPrecedenceNode) RETURN count(n) AS count;")
		require.NoError(t, err, out)
		require.Contains(t, out, "Opening database at "+flagStore)
		require.Regexp(t, `(?m)^1$`, out)
	})

	decayCases := []struct {
		name       string
		wantOutput string
		override   string // "", "flag", or "env"
	}{
		{name: "decay stats uses storage.path from file", wantOutput: `Total nodes:\s+3`},
		{name: "decay stats explicit data-dir overrides file", wantOutput: `Total nodes:\s+1`, override: "flag"},
		{name: "decay stats environment overrides file", wantOutput: `Total nodes:\s+1`, override: "env"},
		{name: "decay suppress uses storage.path from file", wantOutput: `Total evaluated:\s+3`},
	}
	for _, tc := range decayCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			fileStore := filepath.Join(dir, "decay-file-store")
			otherStore := filepath.Join(dir, "decay-other-store")
			createN152580Store(t, fileStore, 3)
			createN152580Store(t, otherStore, 1)
			cfgPath := writeN152580Config(t, dir, "settings.yaml", fmt.Sprintf("storage:\n  path: %s\n", fileStore))
			args := []string{"decay", "stats", "--config=" + cfgPath}
			if strings.HasPrefix(tc.name, "decay suppress") {
				args = []string{"decay", "suppress", "--config=" + cfgPath}
			}
			expectedStore := fileStore
			switch tc.override {
			case "flag":
				args = append(args, "--data-dir="+otherStore)
				expectedStore = otherStore
			case "env":
				t.Setenv("NORNICDB_DATA_DIR", otherStore)
				expectedStore = otherStore
			}

			manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
			require.NoError(t, err)
			root := newTestServerRoot(manager)
			out := &n152580SyncBuffer{}
			root.SetOut(out)
			root.SetErr(out)
			root.SetArgs(args)
			err = root.Execute()
			output := out.String()
			require.NoError(t, err, output)
			require.Contains(t, output, "Opening database at "+expectedStore)
			require.Regexp(t, tc.wantOutput, output)
			_, statErr := os.Stat(filepath.Join(dir, "data"))
			require.True(t, os.IsNotExist(statErr), "decay must not open the default ./data directory")
		})
	}
}
