package nornicdb

import (
	"context"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEmbedWorkerStatsDuringReset(t *testing.T) {
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	worker := NewEmbedWorker(newMockEmbedder(), engine, &EmbedWorkerConfig{
		NumWorkers: 1, ScanInterval: time.Hour, TriggerDebounceDelay: time.Hour,
	})
	t.Cleanup(worker.Close)
	previous := worker.generation()
	// Stats and external triggers are not joined by Reset. Run them as
	// independent callers while Reset replaces the worker generation.
	stats := make(chan WorkerStats, 1)
	go func() {
		worker.Trigger()
		stats <- worker.Stats()
	}()
	worker.Reset()
	require.Zero(t, (<-stats).Pending)
	require.ErrorIs(t, previous.Context().Err(), context.Canceled)
	require.NoError(t, worker.generation().Context().Err())
	require.Zero(t, worker.Stats().Pending)
}
