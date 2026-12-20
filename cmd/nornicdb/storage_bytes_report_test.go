package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIdleServePublishesPendingJournalBytesNotValueLogCapacity(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_IDLE_WAL_METRIC_CHILD") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				main()
				return
			}
		}
		os.Exit(2)
	}

	dir := t.TempDir()
	telemetryAddr := reservePort(t)
	_, httpPort, err := net.SplitHostPort(reservePort(t))
	require.NoError(t, err)
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("storage:\n  bytes_metric_interval: 25ms\n"), 0600))
	logPath := filepath.Join(dir, "serve.log")
	logFile, err := os.Create(logPath)
	require.NoError(t, err)
	defer logFile.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestIdleServePublishesPendingJournalBytesNotValueLogCapacity$", "--", "serve",
		"--config="+configPath, "--headless", "--address=127.0.0.1", "--http-port="+httpPort,
		"--bolt-port=0", "--data-dir="+filepath.Join(dir, "data"), "--embedding-enabled=false", "--no-auth")
	cmd.Env = append(os.Environ(), "NORNICDB_TEST_IDLE_WAL_METRIC_CHILD=1", "NORNICDB_LANGUAGE=en",
		"NORNICDB_BOLT_ENABLED=false", "NORNICDB_EMBEDDING_ENABLED=false",
		"NORNICDB_TELEMETRY_ENABLED=true", "NORNICDB_TELEMETRY_LISTEN="+telemetryAddr)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("serve child did not exit")
		}
	})

	client := &http.Client{Timeout: time.Second}
	var latest string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		select {
		case exitErr := <-done:
			logBytes, _ := os.ReadFile(logPath)
			t.Fatalf("serve exited before metrics: %v: %s", exitErr, logBytes)
		default:
		}
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+telemetryAddr+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			continue
		}
		latest = string(body)
		var walBytes, lagBytes int64
		walFound := false
		lagFound := false
		for _, line := range strings.Split(latest, "\n") {
			if _, scanErr := fmt.Sscanf(line, "nornicdb_storage_bytes{kind=\"wal\"} %d", &walBytes); scanErr == nil {
				walFound = true
			}
			if _, scanErr := fmt.Sscanf(line, "nornicdb_storage_wal_lag_bytes %d", &lagBytes); scanErr == nil {
				lagFound = true
			}
		}
		if walFound && lagFound && walBytes == lagBytes && walBytes >= 0 && walBytes < 1<<20 {
			return
		}
	}
	logBytes, _ := os.ReadFile(logPath)
	var relevant []string
	for _, line := range strings.Split(latest, "\n") {
		if strings.HasPrefix(line, "nornicdb_storage_wal_lag_bytes") ||
			strings.HasPrefix(line, "nornicdb_storage_bytes{kind=\"wal\"") {
			relevant = append(relevant, line)
		}
	}
	t.Fatalf("idle serve did not publish bounded journal backlog in %s; matching metrics: %q; log: %s", telemetryAddr, relevant, fmt.Sprintf("%.2000s", logBytes))
}
