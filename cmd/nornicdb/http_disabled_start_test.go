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
	t.Setenv("NORNICDB_ENCRYPTION_PASSWORD", cliTestStoragePassword)
	t.Setenv("NORNICDB_QDRANT_GRPC_ENABLED", "false")
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	root := newTestServerRoot(manager)
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	configPath := filepath.Join(t.TempDir(), "settings.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("{}\n"), 0600))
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

	boltAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(boltPort))
	deadline := time.Now().Add(10 * time.Second)
	for {
		connection, err := net.DialTimeout("tcp", boltAddress, 100*time.Millisecond)
		if err == nil {
			_ = connection.Close()
			break
		}
		select {
		case serveErr := <-ended:
			t.Fatalf("serve stopped before Bolt opened: %v", serveErr)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("Bolt did not open: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	connection, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(httpPort)), 200*time.Millisecond)
	if err == nil {
		_ = connection.Close()
	}
	require.Error(t, err, "HTTP listener opened despite NORNICDB_HTTP_ENABLED=false")
}
