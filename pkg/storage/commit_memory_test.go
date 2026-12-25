package storage

import (
	"strconv"
	"testing"
)

// A small overlapping write must keep its authority through a bulk commit,
// but once it too finishes the database should not retain the bulk tables.
func TestBulkCommitReleasesRegistryCapacity(t *testing.T) {
	const count = 40000
	keys := make([]uniqueConstraintLockKey, count)
	deps := make([]any, count)
	for i := range keys {
		id := strconv.Itoa(i)
		keys[i] = uniqueConstraintLockKey{entityKind: 1, entityID: id}
		deps[i] = NodeID(id)
	}
	t.Run("locks", func(t *testing.T) {
		sm := &SchemaManager{}
		other := uniqueConstraintLockKey{entityKind: 1, entityID: "other"}
		release := acquireLocksForTest(sm, []uniqueConstraintLockKey{other})
		held := sm.uniqueConstraintCommitLocks[other]
		acquireLocksForTest(sm, keys)()
		if held == nil || sm.uniqueConstraintCommitLocks[other] != held {
			t.Fatal("lost an active lock")
		}
		release()
		if sm.uniqueConstraintCommitLocks != nil {
			t.Fatal("empty registry still owns bulk lock table")
		}
		acquireLocksForTest(sm, keys[:1])()
	})
	t.Run("publication", func(t *testing.T) {
		var stage publicationStage
		var order []int
		stage.register(1, &commitPublication{keys: deps, run: func() { order = append(order, 1) }})
		stage.register(2, &commitPublication{keys: deps[:1], run: func() { order = append(order, 2) }})
		stage.apply(2)
		if len(order) != 2 || order[0] != 1 || order[1] != 2 {
			t.Fatal(order)
		}
		if stage.byKey != nil {
			t.Fatal("empty stage still owns bulk dependency table")
		}
		stage.register(3, &commitPublication{keys: deps[:1], run: func() {}})
		stage.apply(3)
	})
}

func TestCommitBatchCombinesModesOnce(t *testing.T) {
	sm := &SchemaManager{}
	write := uniqueConstraintLockKey{entityKind: 1, entityID: "n"}
	read := write
	read.shared = true
	for _, keys := range [][]uniqueConstraintLockKey{{read, write, read}, {write, read, write}} {
		release := acquireLocksForTest(sm, keys)
		lock := sm.uniqueConstraintCommitLocks[write]
		if lock == nil || lock.refs != 1 || lock.holds != 1 || lock.readerCount() != 0 {
			t.Fatalf("expected one exclusive reference, got %+v", lock)
		}
		release()
		if len(sm.uniqueConstraintCommitLocks) != 0 {
			t.Fatal("duplicate key retained a reference")
		}
	}
}

func BenchmarkBulkCommitLocks(b *testing.B) {
	keys := make([]uniqueConstraintLockKey, 186000)
	for i := range keys {
		keys[i] = uniqueConstraintLockKey{label: "Item", property: "key", value: strconv.Itoa(i)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sm := &SchemaManager{}
		release, err := sm.acquireUniqueConstraintCommitLocks(b.Context(), "writer", keys)
		if err != nil {
			b.Fatal(err)
		}
		release()
	}
}
