package main

import (
	"bytes"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/config"
	dto "github.com/prometheus/client_model/go"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// auditTestConfig returns the default settings in a new working folder, and
// what the server logs.
func auditTestConfig(t *testing.T) (*config.Config, *bytes.Buffer) {
	t.Helper()
	t.Chdir(t.TempDir())
	var logged bytes.Buffer
	cfg := config.LoadDefaults()
	cfg.Database.DataDir = filepath.Join(t.TempDir(), "data")
	cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
	return cfg, &logged
}

func writeFormerAuditLog(t *testing.T) string {
	t.Helper()
	require.NoError(t, os.Mkdir("logs", 0700))
	require.NoError(t, os.WriteFile(formerAuditPath, []byte("{\"type\":\"LOGIN\"}\n"), 0600))
	path, err := filepath.Abs(formerAuditPath)
	require.NoError(t, err)
	return path
}

func TestAuditLogLiesInTheDataDirectoryByDefault(t *testing.T) {
	cfg, logged := auditTestConfig(t)
	logger, err := newServeAuditLogger(cfg, cfg.Logger)
	require.NoError(t, err)
	require.NoError(t, logger.Log(audit.Event{Type: audit.EventLogin}))
	require.NoError(t, logger.Close())
	require.FileExists(t, audit.DefaultPath(cfg.Database.DataDir))
	require.NoDirExists(t, "logs")
	require.Contains(t, logged.String(), "audit log opened")
	require.NotContains(t, logged.String(), "level=WARN")
}

func TestAuditLogGoesOnInTheFormerDefaultFile(t *testing.T) {
	cfg, logged := auditTestConfig(t)
	former := writeFormerAuditLog(t)
	require.Equal(t, formerAuditPath, serveAuditConfig(cfg, cfg.Logger).LogPath)

	// The data directory's file is the log as soon as there is one, whatever
	// folder a later start happens in, and the older events are named.
	path := audit.DefaultPath(cfg.Database.DataDir)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, nil, 0600))
	require.Equal(t, path, serveAuditConfig(cfg, cfg.Logger).LogPath)
	require.Contains(t, logged.String(), "level=WARN")
	require.Contains(t, logged.String(), filepath.Base(former))
}

// A rotation that was broken off leaves closed files and no current one.
func TestAuditLogGoesOnAtTheFormerPlaceWithClosedFilesOnly(t *testing.T) {
	cfg, logged := auditTestConfig(t)
	former := writeFormerAuditLog(t)
	require.NoError(t, os.Rename(former, former+".20261224T080000.000000000Z"))
	require.Equal(t, formerAuditPath, serveAuditConfig(cfg, cfg.Logger).LogPath)
	require.NotContains(t, logged.String(), "level=WARN")

	// The same holds for the data directory: closed files are a log.
	require.NoError(t, os.Remove(former))
	path := audit.DefaultPath(cfg.Database.DataDir)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path+".20261225T080000.000000000Z", nil, 0600))
	require.Equal(t, path, serveAuditConfig(cfg, cfg.Logger).LogPath)
	require.Contains(t, logged.String(), "former_path")
}

func TestAuditLogLeavesAFormerFileThatCannotBeWritten(t *testing.T) {
	cfg, logged := auditTestConfig(t)
	former := writeFormerAuditLog(t)
	require.NoError(t, os.Chmod(former, 0400))
	if file, err := os.OpenFile(former, os.O_WRONLY, 0); err == nil {
		_ = file.Close()
		t.Skip("this user may write every file")
	}
	require.Equal(t, audit.DefaultPath(cfg.Database.DataDir), serveAuditConfig(cfg, cfg.Logger).LogPath)
	require.Contains(t, logged.String(), "former_path")
}

// The log neither moves nor goes on without its rotation: the start says why.
func TestStartNamesTheFolderThatCannotBeListed(t *testing.T) {
	cfg, logged := auditTestConfig(t)
	former := writeFormerAuditLog(t)
	require.NoError(t, os.Chmod("logs", 0300))
	t.Cleanup(func() { _ = os.Chmod(filepath.Dir(former), 0700) })
	if _, err := os.ReadDir("logs"); err == nil {
		t.Skip("this user may list every folder")
	}
	require.Equal(t, formerAuditPath, serveAuditConfig(cfg, cfg.Logger).LogPath)
	_, err := newServeAuditLogger(cfg, cfg.Logger)
	require.ErrorContains(t, err, "listing the folder "+filepath.Dir(former))
	require.ErrorIs(t, err, os.ErrPermission)
	require.NotContains(t, logged.String(), "level=WARN")
}

func TestAuditSettingsReachTheLog(t *testing.T) {
	cfg, _ := auditTestConfig(t)
	writeFormerAuditLog(t)
	cfg.Compliance.AuditLogPath = filepath.Join(t.TempDir(), "set.log")
	cfg.Compliance.AuditRetentionDays = 30
	got := serveAuditConfig(cfg, cfg.Logger)
	require.Equal(t, cfg.Compliance.AuditLogPath, got.LogPath, "a path that is set goes before every default")
	require.Equal(t, 30, got.RetentionDays)
	require.EqualValues(t, 100<<20, got.RotationSize)
	require.True(t, got.SyncWrites)
	require.False(t, got.SyncChanges)

	cfg.Database.WALSyncMode = "Immediate "
	require.True(t, serveAuditConfig(cfg, cfg.Logger).SyncChanges)
	cfg.Database.WALSyncMode, cfg.Database.StrictDurability = "batch", true
	require.True(t, serveAuditConfig(cfg, cfg.Logger).SyncChanges)

	cfg.Compliance.AuditEnabled = false
	logger, err := newServeAuditLogger(cfg, cfg.Logger)
	require.NoError(t, err)
	require.Nil(t, logger)
}

func TestLostAuditEventsAreCounted(t *testing.T) {
	registry := prometheus.NewRegistry()
	attachAuditMetrics(registry, nil)
	families, err := registry.Gather()
	require.NoError(t, err)
	require.Empty(t, families, "no audit log, no metric")

	logger := audit.NewLoggerWithWriter(failingWriter{}, audit.DefaultConfig())
	require.Error(t, logger.Log(audit.Event{Type: audit.EventLogin})) // before the registry exists
	attachAuditMetrics(registry, logger)
	require.Error(t, logger.Log(audit.Event{Type: audit.EventLogin}))
	families, err = registry.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	require.Equal(t, "nornicdb_audit_events_lost_total", families[0].GetName())
	require.Equal(t, dto.MetricType_COUNTER, families[0].GetType())
	require.Equal(t, 2.0, families[0].GetMetric()[0].GetCounter().GetValue())
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, fs.ErrPermission }

// A path that cannot be written ends the start before the storage is opened: a
// large store takes many minutes to open.
func TestServeRefusesAuditPathBeforeOpeningTheStorage(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_AUDIT_REFUSED") == "1" {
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
	blocked := filepath.Join(dir, "blocked")
	require.NoError(t, os.WriteFile(blocked, nil, 0600))
	path := filepath.Join(blocked, "audit.log") // its folder is a file
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("{}\n"), 0600))
	data := filepath.Join(dir, "data")
	cmd := exec.Command(os.Args[0], "-test.run=^TestServeRefusesAuditPathBeforeOpeningTheStorage$", "--", "serve", "--config="+configPath,
		"--headless", "--address=127.0.0.1", "--http-port=0", "--bolt-port=0", "--data-dir="+data, "--no-auth", "--embedding-enabled=false")
	cmd.Dir = dir
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "NORNICDB_") && !strings.HasPrefix(value, "NEO4J_") && !strings.HasPrefix(value, "HOME=") {
			cmd.Env = append(cmd.Env, value)
		}
	}
	cmd.Env = append(cmd.Env, "HOME="+dir, "NORNICDB_TEST_AUDIT_REFUSED=1", "NORNICDB_LANGUAGE=en",
		"NORNICDB_AUDIT_LOG_PATH="+path, cliTestStoragePasswordEnv)
	output, err := cmd.CombinedOutput()
	require.Error(t, err, "%s", output)
	require.Contains(t, string(output), path)
	require.Contains(t, string(output), "NORNICDB_AUDIT_LOG_PATH")
	entries, err := os.ReadDir(data)
	require.NoError(t, err)
	require.Empty(t, entries, "the storage was opened first")
}
