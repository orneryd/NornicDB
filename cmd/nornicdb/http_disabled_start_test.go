package main

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/stretchr/testify/require"
	"golang.org/x/text/language"
)

func availableLoopbackPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

func TestHTTPDisabledKeepsBoltAndClosesHTTPListener(t *testing.T) {
	t.Setenv("NORNICDB_HTTP_ENABLED", "false")
	assertConfiguredListenerDisabled(t, "{}\n", false)
}

func TestHTTPDisabledInYAMLKeepsBoltAndClosesHTTPListener(t *testing.T) {
	t.Setenv("NORNICDB_HTTP_ENABLED", "")
	assertConfiguredListenerDisabled(t, "server:\n  http_enabled: false\n", false)
}

func TestBoltDisabledInYAMLKeepsHTTPAndClosesBoltListener(t *testing.T) {
	t.Setenv("NORNICDB_BOLT_ENABLED", "")
	t.Setenv("NORNICDB_HTTP_ENABLED", "")
	assertConfiguredListenerDisabled(t, "server:\n  bolt_enabled: false\n", true)
}

func assertConfiguredListenerDisabled(t *testing.T, configContents string, boltDisabled bool) {
	t.Helper()
	t.Setenv("NORNICDB_BOLT_ENABLED", "")
	t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", cliTestStoragePassword)
	t.Setenv("NORNICDB_QDRANT_GRPC_ENABLED", "false")
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	root := newTestServerRoot(manager)
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	configPath := filepath.Join(t.TempDir(), "settings.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(configContents), 0600))
	httpPort := availableLoopbackPort(t)
	boltPort := availableLoopbackPort(t)
	root.SetArgs([]string{
		"serve", "--config=" + configPath, "--headless", "--no-auth",
		"--data-dir=" + filepath.Join(t.TempDir(), "data"),
		"--address=127.0.0.1", "--http-port=" + strconv.Itoa(httpPort),
		"--bolt-port=" + strconv.Itoa(boltPort), "--embedding-enabled=false",
		"--search-bm25-enabled=false", "--search-vector-enabled=false",
		"--stdio-log-max-kb=0",
	})
	ctx, cancel := context.WithCancel(t.Context())
	root.SetContext(ctx)
	ended := make(chan error, 1)
	go func() { ended <- root.Execute() }()
	defer func() {
		cancel()
		select {
		case <-ended:
		case <-time.After(10 * time.Second):
			t.Error("serve did not stop after cancellation")
		}
	}()

	openPort, closedPort := boltPort, httpPort
	if boltDisabled {
		openPort, closedPort = httpPort, boltPort
	}
	openAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(openPort))
	deadline := time.Now().Add(10 * time.Second)
	for {
		connection, err := net.DialTimeout("tcp", openAddress, 100*time.Millisecond)
		if err == nil {
			_ = connection.Close()
			break
		}
		select {
		case serveErr := <-ended:
			t.Fatalf("serve stopped before enabled listener opened: %v", serveErr)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("enabled listener did not open: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	connection, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(closedPort)), 200*time.Millisecond)
	if err == nil {
		_ = connection.Close()
	}
	require.Error(t, err, "disabled listener opened")
}
