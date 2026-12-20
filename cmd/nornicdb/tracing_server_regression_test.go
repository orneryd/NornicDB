package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestServeExportsHTTPSpansToConfiguredCollector(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_TRACING_SERVE") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				main()
				return
			}
		}
		os.Exit(2)
	}
	var posts atomic.Int64
	var exportedSpans atomic.Int64
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/traces" {
			posts.Add(1)
			data, err := io.ReadAll(r.Body)
			if err == nil {
				var batch collectortrace.ExportTraceServiceRequest
				if proto.Unmarshal(data, &batch) == nil {
					for _, resource := range batch.ResourceSpans {
						for _, scope := range resource.ScopeSpans {
							exportedSpans.Add(int64(len(scope.Spans)))
						}
					}
				}
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(collector.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	yaml := fmt.Sprintf("observability:\n  tracing:\n    enabled: true\n    insecure: true\n    protocol: http/protobuf\n    endpoint: %s\n", collector.URL)
	require.NoError(t, os.WriteFile(configPath, []byte(yaml), 0600))
	logPath := filepath.Join(dir, "server.log")
	logFile, err := os.Create(logPath)
	require.NoError(t, err)
	defer logFile.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestServeExportsHTTPSpansToConfiguredCollector$", "--", "serve",
		"--config="+configPath, "--headless", "--no-auth", "--address=127.0.0.1", "--http-port="+fmt.Sprint(port),
		"--bolt-port=0", "--data-dir="+filepath.Join(dir, "data"), "--embedding-enabled=false",
		"--search-vector-enabled=false", "--search-bm25-enabled=false", "--stdio-log-max-kb=0")
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = logFile, logFile
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "NORNICDB_") && !strings.HasPrefix(value, "OTEL_") && !strings.HasPrefix(value, "NEO4J_") && !strings.HasPrefix(value, "HOME=") {
			cmd.Env = append(cmd.Env, value)
		}
	}
	cmd.Env = append(cmd.Env, "HOME="+dir, "NORNICDB_TEST_TRACING_SERVE=1", "NORNICDB_LANGUAGE=en",
		"NORNICDB_BOLT_ENABLED=false", "NORNICDB_TELEMETRY_LISTEN=127.0.0.1:0", "NORNICDB_TRACE_SAMPLE_RATIO=1")
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("tracing server did not exit")
		}
	})
	client := &http.Client{Timeout: time.Second}
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/health", port)
	ready := false
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		resp, requestErr := client.Get(endpoint)
		if requestErr == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
	}
	if !ready {
		logs, _ := os.ReadFile(logPath)
		t.Fatalf("server did not start: %s", logTail(logs))
	}
	for i := 0; i < 3000; i++ {
		resp, err := client.Get(endpoint)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if exportedSpans.Load() >= 3000 {
			return
		}
	}
	logs, _ := os.ReadFile(logPath)
	t.Fatalf("3,000 served requests exported %d spans in %d OTLP posts; server log: %s", exportedSpans.Load(), posts.Load(), logTail(logs))
}

func logTail(data []byte) string {
	if len(data) > 4000 {
		data = data[len(data)-4000:]
	}
	return string(data)
}
