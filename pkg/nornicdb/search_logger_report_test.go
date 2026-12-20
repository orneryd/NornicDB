package nornicdb

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/stretchr/testify/require"
)

func TestDatabaseSearchServiceUsesConfiguredOperatorLogger(t *testing.T) {
	for _, tc := range []struct {
		level      string
		wantSearch bool
	}{{"INFO", true}, {"WARN", false}} {
		t.Run(tc.level, func(t *testing.T) {
			logPath := filepath.Join(t.TempDir(), "server.jsonl")
			logger, writer, err := observability.NewLogger(observability.LoggerConfig{
				Level: tc.level, Format: "json", Output: logPath,
			}, observability.ServiceInfo{Name: "nornicdb", Version: "test", NodeID: "node-1"})
			require.NoError(t, err)
			if closer, ok := writer.(interface{ Close() error }); ok {
				t.Cleanup(func() { require.NoError(t, closer.Close()) })
			}
			cfg := plaintextTestConfig()
			cfg.Logger = logger
			cfg.DeferSearchWarmup = true
			db, err := Open("", cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
			require.NoError(t, err)
			require.NoError(t, svc.BuildIndexes(context.Background()))
			content, err := os.ReadFile(logPath)
			require.NoError(t, err)
			require.Equal(t, tc.wantSearch, strings.Contains(string(content), `"component":"search"`), "search events must follow the configured output and level")
			if tc.wantSearch {
				require.Contains(t, string(content), `"service":"nornicdb"`)
				require.Contains(t, string(content), `"node_id":"node-1"`)
			}
		})
	}
}

func TestDatabaseSearchLoggersRemainInstanceScoped(t *testing.T) {
	type instance struct {
		db      *DB
		logPath string
	}
	open := func(id string) instance {
		t.Helper()
		path := filepath.Join(t.TempDir(), id+".jsonl")
		logger, writer, err := observability.NewLogger(observability.LoggerConfig{
			Level: "INFO", Format: "json", Output: path,
		}, observability.ServiceInfo{Name: "nornicdb", Version: "test", NodeID: id})
		require.NoError(t, err)
		if closer, ok := writer.(interface{ Close() error }); ok {
			t.Cleanup(func() { require.NoError(t, closer.Close()) })
		}
		cfg := plaintextTestConfig()
		cfg.Logger = logger
		cfg.DeferSearchWarmup = true
		db, err := Open("", cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return instance{db: db, logPath: path}
	}
	first, second := open("first"), open("second")
	for _, current := range []instance{first, second} {
		svc, err := current.db.GetOrCreateSearchService(current.db.defaultDatabaseName(), current.db.storage)
		require.NoError(t, err)
		require.NoError(t, svc.BuildIndexes(context.Background()))
	}
	firstLog, err := os.ReadFile(first.logPath)
	require.NoError(t, err)
	secondLog, err := os.ReadFile(second.logPath)
	require.NoError(t, err)
	require.Contains(t, string(firstLog), `"component":"search"`)
	require.Contains(t, string(firstLog), `"node_id":"first"`)
	require.NotContains(t, string(firstLog), `"node_id":"second"`)
	require.Contains(t, string(secondLog), `"component":"search"`)
	require.Contains(t, string(secondLog), `"node_id":"second"`)
	require.NotContains(t, string(secondLog), `"node_id":"first"`)
}
