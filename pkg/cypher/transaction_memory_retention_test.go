package cypher

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// These tests specify a new, opt-in serial metadata lease. They do not reproduce
// an existing product defect or establish automatic observer lifecycle wiring.
func newRetentionTestTracker(t *testing.T, global int64, limits TransactionMemoryLimits) *transactionMemoryTracker {
	t.Helper()
	resetTransactionMemory(t)
	ConfigureTransactionMemory(global, limits)
	tx := &runningTransaction{database: "retention-feature"}
	(&StorageExecutor{}).beginTransactionMemory(tx, nil)
	tracker := tx.memory.Load()
	require.NotNil(t, tracker)
	t.Cleanup(func() {
		tracker.end()
		tx.memory.Store(nil)
		transactionMemoryTrackers.Put(tracker)
		requirePoolsEmpty(t, "retention-feature")
	})
	return tracker
}

func TestMemoryRetentionNestedMarksKeepOuterMetadata(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4096})
	scope := &tracker.root
	require.NoError(t, scope.grow(40))
	outer := memoryRetention{scope: scope}
	defer outer.close()
	require.NoError(t, outer.grow(100))
	mark := scope.mark()
	require.Equal(t, int64(40), mark)
	require.NoError(t, scope.grow(60))
	require.NoError(t, outer.grow(50), "new metadata belongs to the outer statement even when made inside a nested lifetime")
	innerMark := scope.mark()
	require.Equal(t, int64(100), innerMark)
	inner := memoryRetention{scope: scope}
	defer inner.close()
	require.NoError(t, inner.grow(25))
	require.NoError(t, scope.grow(80))
	scope.releaseSince(innerMark)
	require.Equal(t, int64(275), tracker.used.Load())
	require.Equal(t, int64(175), tracker.statementResident.Load())
	inner.close()
	scope.releaseSince(mark)
	require.Equal(t, int64(190), tracker.used.Load())
	require.Equal(t, int64(150), tracker.statementResident.Load())
	outer.close()
	outer.close()
	inner.close()
	require.Equal(t, int64(40), tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
	scope.releaseSince(0)
	require.Zero(t, tracker.used.Load())
	tracker.end()
	requirePoolsEmpty(t, "retention-feature")
}

func TestMemoryRetentionOwnsOnlyChargedRefusals(t *testing.T) {
	for _, tc := range []struct {
		name          string
		global        int64
		limits        TransactionMemoryLimits
		code, setting string
	}{
		{"transaction", 0, TransactionMemoryLimits{TransactionMax: 64}, transactionMemoryLimitCode, transactionMemoryMaxSetting},
		{"database", 0, TransactionMemoryLimits{TransactionMax: 1024, DatabaseTotalMax: 64}, memoryPoolOutOfMemoryCode, databaseTransactionMemorySetting},
		{"global", 64, TransactionMemoryLimits{TransactionMax: 1024}, memoryPoolOutOfMemoryCode, globalTransactionMemorySetting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := newRetentionTestTracker(t, tc.global, tc.limits)
			lease := memoryRetention{scope: &tracker.root}
			defer lease.close()
			mark := tracker.root.mark()
			err := lease.grow(65)
			requireMemoryError(t, err, tc.code, tc.setting)
			require.Equal(t, int64(65), lease.held)
			require.Equal(t, int64(65), tracker.statementResident.Load())
			tracker.root.releaseSince(mark)
			require.Equal(t, int64(65), tracker.used.Load(), "nested cleanup cannot erase a charged failed allocation")
			require.ErrorIs(t, lease.grow(10), err)
			require.Equal(t, int64(65), lease.held, "the preexisting failure adds no charge")
			lease.close()
			lease.close()
			require.Zero(t, tracker.used.Load())
			require.Zero(t, tracker.statementResident.Load())
			tracker.end()
			requirePoolsEmpty(t, "retention-feature")
		})
	}
	t.Run("overflow does not acquire bytes", func(t *testing.T) {
		tracker := &transactionMemoryTracker{limit: math.MaxInt64}
		tracker.used.Store(math.MaxInt64 - 8)
		lease := memoryRetention{scope: &memoryScope{tracker: tracker}}
		requireMemoryError(t, lease.grow(16), transactionMemoryLimitCode, transactionMemoryMaxSetting)
		require.Zero(t, lease.held)
		require.Zero(t, tracker.statementResident.Load())
		lease.close()
		require.Equal(t, int64(math.MaxInt64-8), tracker.used.Load())
	})
}

func TestMemoryRetentionClosesBeforeStagedSettlement(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4096})
	lease := memoryRetention{scope: &tracker.root}
	defer lease.close()
	require.NoError(t, tracker.root.grow(20))
	require.NoError(t, lease.grow(100))
	lease.close() // Required caller boundary; no automatic observer seam exists.
	require.Zero(t, tracker.statementResident.Load())
	require.NoError(t, tracker.settleStaged(300))
	require.Equal(t, int64(300), tracker.used.Load())
	require.Equal(t, int64(300), tracker.retained)
	global, database := TransactionMemoryPoolUsage("retention-feature")
	require.Equal(t, int64(300), global)
	require.Equal(t, int64(300), database)
	lease.close()
	require.Equal(t, int64(300), tracker.used.Load(), "idempotent close cannot refund storage-owned bytes")
	tracker.end()
	requirePoolsEmpty(t, "retention-feature")
}

func TestMemoryRetentionLeavesOrdinaryScopesUnchanged(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4096})
	require.NoError(t, tracker.root.grow(30))
	mark := tracker.root.mark()
	require.Equal(t, int64(30), mark)
	require.NoError(t, tracker.root.grow(70))
	tracker.root.releaseSince(mark)
	require.Equal(t, int64(30), tracker.used.Load())
	require.Zero(t, tracker.statementResident.Load())
	var disabled memoryRetention
	require.NoError(t, disabled.grow(math.MaxInt64))
	disabled.close()
	disabled.close()
	require.Zero(t, disabled.held)
	require.Zero(t, tracker.statementResident.Load())
}

func TestMemoryRetentionSelectiveGiveOwnsSuccessfulCharge(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4096})
	lease := memoryRetention{scope: &tracker.root}
	defer lease.close()
	require.NoError(t, lease.grow(100))
	require.NoError(t, lease.grow(60))
	lease.give(60)
	require.Equal(t, int64(100), lease.held)
	require.Equal(t, int64(100), tracker.used.Load())
	require.Equal(t, int64(100), tracker.statementResident.Load())
	require.Panics(t, func() { lease.give(101) })
	require.Panics(t, func() { lease.give(-1) })
	require.Equal(t, int64(100), tracker.used.Load(), "invalid release cannot erase another live charge")
	lease.close()
	lease.close()
	require.Zero(t, tracker.used.Load())
	require.Panics(t, func() { lease.give(1) })
	require.NoError(t, tracker.settleStaged(80))
	require.Equal(t, int64(80), tracker.used.Load())
	lease.close()
	require.Equal(t, int64(80), tracker.used.Load())
}
