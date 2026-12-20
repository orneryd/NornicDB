package nornicdb

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEmbedMonitoringStatsWaitsBrieflyForExactPendingCount(t *testing.T) {
	store := storage.NewMemoryEngine()
	t.Cleanup(func() { _ = store.Close() })
	worker := &EmbedWorker{storage: store}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	worker.claimMu.Lock()
	go func() {
		time.Sleep(5 * time.Millisecond)
		worker.claimMu.Unlock()
	}()
	stats := worker.monitoringStats(ctx)
	require.Zero(t, stats.Pending, "a brief claim should not produce an unknown count")
}
