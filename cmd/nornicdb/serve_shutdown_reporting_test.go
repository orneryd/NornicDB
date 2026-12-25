package main

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/stretchr/testify/require"
	"golang.org/x/text/language"
)

func TestServeInvalidFlagStillPrintsUsage(t *testing.T) {
	manager, err := localization.NewManager([]language.Tag{language.AmericanEnglish}, nil)
	require.NoError(t, err)
	root := newTestServerRoot(manager)
	var output bytes.Buffer
	root.SetOut(&output)
	root.SetErr(&output)
	root.SetArgs([]string{"serve", "--not-a-real-flag"})
	require.Error(t, root.Execute())
	require.Contains(t, output.String(), "Usage:")
}

func TestServeCloseFailureNeverReportsGracefulStop(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "settings.yaml")
	require.NoError(t, os.WriteFile(config, []byte("{}\n"), 0600))
	t.Setenv("NORNICDB_RETENTION_ENABLED", "true")
	t.Setenv("NORNICDB_RETENTION_POLICIES_FILE", dir)
	httpPort := serveReportingPort(t)
	boltPort := serveReportingPort(t)
	output, err := runServeN152580(t, []string{
		"serve", "--config=" + config, "--headless", "--no-auth", "--data-dir=" + filepath.Join(dir, "data"),
		"--embedding-enabled=false", "--search-bm25-enabled=false", "--search-vector-enabled=false",
		"--stdio-log-max-kb=0", "--http-port=" + strconv.Itoa(httpPort), "--bolt-port=" + strconv.Itoa(boltPort),
	}, httpPort, boltPort)
	require.ErrorContains(t, err, "save retention policies")
	require.NotContains(t, output, "Server stopped gracefully")
	require.NotContains(t, output, "Usage:")
}

func TestServeSuccessfulCloseReportsGracefulStop(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "settings.yaml")
	require.NoError(t, os.WriteFile(config, []byte("{}\n"), 0600))
	httpPort := serveReportingPort(t)
	boltPort := serveReportingPort(t)
	output, err := runServeN152580(t, []string{
		"serve", "--config=" + config, "--headless", "--no-auth", "--data-dir=" + filepath.Join(dir, "data"),
		"--embedding-enabled=false", "--search-bm25-enabled=false", "--search-vector-enabled=false",
		"--stdio-log-max-kb=0", "--http-port=" + strconv.Itoa(httpPort), "--bolt-port=" + strconv.Itoa(boltPort),
	}, httpPort, boltPort)
	require.NoError(t, err)
	require.Contains(t, output, "Server stopped gracefully")
}

func serveReportingPort(t *testing.T) int {
	t.Helper()
	_, port, err := net.SplitHostPort(reservePort(t))
	require.NoError(t, err)
	n, err := strconv.Atoi(port)
	require.NoError(t, err)
	return n
}
