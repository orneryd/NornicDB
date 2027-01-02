package cypher

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDomainMemoryConcurrentOrdinaryGrowth(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	lease := mutationDomainMemory{memory: memoryRetention{scope: &tracker.root}}
	defer lease.close()
	start := make(chan struct{})
	failures := make(chan error, 4)
	var workers sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		workers.Add(1)
		go func(owned bool) {
			defer workers.Done()
			<-start
			for n := 0; n < 1000; n++ {
				var err error
				if owned {
					err = lease.grow(7)
				} else {
					err = tracker.root.grow(11)
				}
				if err != nil {
					failures <- err
					return
				}
			}
		}(worker%2 == 0)
	}
	close(start)
	workers.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	require.Equal(t, int64(36000), tracker.used.Load())
	require.Equal(t, int64(14000), tracker.statementResident.Load())
	require.Equal(t, int64(14000), lease.memory.held)
	tracker.root.releaseSince(0)
	require.Equal(t, int64(14000), tracker.used.Load())
	lease.close()
	lease.close()
	require.Zero(t, tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
	require.ErrorIs(t, lease.grow(1), storage.ErrTransactionClosed)
}

func TestMutationDomainMemoryOwnsRefusalCharge(t *testing.T) {
	for _, tc := range []struct {
		name   string
		global int64
		limits TransactionMemoryLimits
	}{
		{"transaction", 0, TransactionMemoryLimits{TransactionMax: 64}},
		{"database", 0, TransactionMemoryLimits{TransactionMax: 1024, DatabaseTotalMax: 64}},
		{"global", 64, TransactionMemoryLimits{TransactionMax: 1024}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := newRetentionTestTracker(t, tc.global, tc.limits)
			lease := mutationDomainMemory{memory: memoryRetention{scope: &tracker.root}}
			defer lease.close()
			err := lease.grow(65)
			require.Error(t, err)
			require.Equal(t, int64(65), lease.memory.held)
			require.Equal(t, int64(65), tracker.statementResident.Load())
			require.ErrorIs(t, lease.grow(1), err)
			require.Equal(t, int64(65), lease.memory.held)
			tracker.root.releaseSince(0)
			require.Equal(t, int64(65), tracker.used.Load())
			lease.close()
			lease.close()
			require.Zero(t, tracker.used.Load())
			require.Zero(t, tracker.statementResident.Load())
		})
	}
}

func TestMutationDomainMemoryPreexistingCancellationAndOverflow(t *testing.T) {
	t.Run("cancelled statement", func(t *testing.T) {
		tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1024})
		lease := mutationDomainMemory{memory: memoryRetention{scope: &tracker.root}}
		defer lease.close()
		require.ErrorIs(t, tracker.fail(context.Canceled), context.Canceled)
		require.ErrorIs(t, lease.grow(8), context.Canceled)
		require.Zero(t, lease.memory.held)
		require.Zero(t, tracker.used.Load())
		require.Zero(t, tracker.statementResident.Load())
	})
	t.Run("overflow", func(t *testing.T) {
		tracker := &transactionMemoryTracker{limit: math.MaxInt64}
		tracker.used.Store(math.MaxInt64 - 8)
		lease := mutationDomainMemory{memory: memoryRetention{scope: &memoryScope{tracker: tracker}}}
		require.Error(t, lease.grow(16))
		require.Zero(t, lease.memory.held)
		lease.close()
		require.Equal(t, int64(math.MaxInt64-8), tracker.used.Load())
		require.Zero(t, tracker.statementResident.Load())
	})
}
