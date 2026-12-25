package cypher

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/stretchr/testify/require"
)

func TestUnmanagedSearchServiceUsesExecutorLogger(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cypher.jsonl")
	logger, writer, err := observability.NewLogger(observability.LoggerConfig{
		Level: "INFO", Format: "json", Output: path,
	}, observability.ServiceInfo{Name: "nornicdb", Version: "test", NodeID: "node-1"})
	require.NoError(t, err)
	if closer, ok := writer.(interface{ Close() error }); ok {
		t.Cleanup(func() { require.NoError(t, closer.Close()) })
	}
	exec, _ := newTestExecutor(t)
	exec.SetLogger(logger)
	svc := exec.newUnmanagedSearchService(2)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	require.NoError(t, svc.BuildIndexes(context.Background()))
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), `"component":"search"`)
	require.Contains(t, string(content), `"node_id":"node-1"`)
}
