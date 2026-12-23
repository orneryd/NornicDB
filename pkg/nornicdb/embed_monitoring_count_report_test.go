package nornicdb

import (
	"context"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEmbedMonitoringStatsWaitsBrieflyForExactPendingCount(t *testing.T) {
	store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	worker := &EmbedWorker{storage: store}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	worker.claimMu.Lock()
	released := make(chan struct{})
	go func() {
		time.Sleep(5 * time.Millisecond)
		worker.claimMu.Unlock()
		close(released)
	}()
	stats := worker.monitoringStats(ctx)
	<-released
	require.Zero(t, stats.Pending, "a brief claim should not produce an unknown count")
}
