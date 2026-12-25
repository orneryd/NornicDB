package cypher

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type publicKeyedChurnFixture struct {
	ctx     context.Context
	base    *storage.BadgerEngine
	store   *storage.NamespacedEngine
	peer    *StorageExecutor
	readers []*StorageExecutor
}

func newPublicKeyedChurnFixture(t testing.TB, readerCount, loadCreates, otherCreates int) *publicKeyedChurnFixture {
	t.Helper()
	ctx := context.Background()
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	store := storage.NewNamespacedEngine(base, "keyed")
	setup := NewStorageExecutor(store)
	run := func(exec *StorageExecutor, query string, params map[string]any) [][]any {
		t.Helper()
		result, err := exec.Execute(ctx, query, params)
		require.NoError(t, err, query)
		return result.Rows
	}
	run(setup, "UNWIND range(0,299) AS i CREATE (:Person {id:i, flag:0})", nil)
	run(setup, "CREATE INDEX person_id FOR (n:Person) ON (n.id)", nil)
	f := &publicKeyedChurnFixture{ctx: ctx, base: base, store: store, readers: make([]*StorageExecutor, 0, readerCount)}
	f.peer = NewStorageExecutor(store)
	for i := 0; i < readerCount; i++ {
		reader := NewStorageExecutor(store)
		run(reader, "BEGIN", nil)
		t.Cleanup(func() { _, _ = reader.Execute(context.Background(), "ROLLBACK", nil) })
		rows := run(reader, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(0)})
		require.Equal(t, [][]any{{int64(0)}}, rows, "reader must pin its snapshot before peer churn")
		f.readers = append(f.readers, reader)
	}
	if loadCreates > 0 {
		run(f.peer, fmt.Sprintf("UNWIND range(0,%d) AS i CREATE (:Load {id:i})", loadCreates-1), nil)
	}
	if otherCreates > 0 {
		run(f.peer, fmt.Sprintf("UNWIND range(0,%d) AS i CREATE (:Other {id:i})", otherCreates-1), nil)
	}
	return f
}

func totalAllocBytes(fn func()) uint64 {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestKeyedReadChurnPublicMatchSetMergeBounded(t *testing.T) {
	f := newPublicKeyedChurnFixture(t, 2, 8000, 12000)
	ctx := f.ctx
	reader := f.readers[0]
	readAll := func() {
		for i := 0; i < 300; i++ {
			result, err := reader.Execute(ctx, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(i)})
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(i)}}, result.Rows)
		}
	}
	readAllocs := testing.AllocsPerRun(2, readAll)
	t.Logf("300 keyed MATCH allocations after 20,000 unrelated peer commits: %.0f", readAllocs)
	require.Less(t, readAllocs, float64(300*2000),
		"keyed MATCH allocations must not scale with unrelated committed churn")
	readBytes := totalAllocBytes(readAll)
	t.Logf("300 keyed MATCH bytes allocated after 20,000 unrelated peer commits: %d", readBytes)
	require.Less(t, readBytes, uint64(100<<20),
		"keyed MATCH allocation volume must not scale with unrelated committed churn")

	mutateAllocs := testing.AllocsPerRun(1, func() {
		for i := 0; i < 300; i++ {
			result, err := reader.Execute(ctx, "MATCH (n:Person {id:$id}) SET n.flag = $flag RETURN n.id",
				map[string]any{"id": int64(i), "flag": int64(1)})
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(i)}}, result.Rows)
		}
	})
	t.Logf("300 keyed MATCH/SET allocations after 20,000 unrelated peer commits: %.0f", mutateAllocs)
	require.Less(t, mutateAllocs, float64(300*2000),
		"keyed MATCH/SET allocations must not scale with unrelated committed churn")
	rows, err := reader.Execute(ctx, "MATCH (n:Person {id:0}) RETURN n.flag", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, rows.Rows)
	_, err = reader.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)

	merger := f.readers[1]
	mergeAllocs := testing.AllocsPerRun(1, func() {
		for i := 0; i < 300; i++ {
			result, err := merger.Execute(ctx, "MERGE (n:Person {id:$id}) SET n.merged = true RETURN n.id",
				map[string]any{"id": int64(i)})
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(i)}}, result.Rows)
		}
	})
	t.Logf("300 keyed MERGE allocations after 20,000 unrelated peer commits: %.0f", mergeAllocs)
	require.Less(t, mergeAllocs, float64(300*2000),
		"keyed MERGE allocations must not scale with unrelated committed churn")
	rows, err = merger.Execute(ctx, "MATCH (n:Person {id:299}) RETURN n.merged", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{true}}, rows.Rows)
}

func TestKeyedReadChurnPublicLatePublicationControls(t *testing.T) {
	f := newPublicKeyedChurnFixture(t, 1, 2000, 400)
	ctx := f.ctx
	reader := f.readers[0]
	run := func(exec *StorageExecutor, query string, params map[string]any) [][]any {
		t.Helper()
		result, err := exec.Execute(ctx, query, params)
		require.NoError(t, err, query)
		return result.Rows
	}
	require.Equal(t, [][]any{{int64(0)}}, run(reader, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(0)}))
	run(f.peer, "MATCH (n:Person {id:0}) SET n.id = -1", nil)
	run(f.peer, "CREATE (:Person {id:999, flag:0})", nil)
	require.Equal(t, [][]any{{int64(0)}}, run(reader, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(0)}),
		"a post-BEGIN property change must retain the pinned keyed posting")
	require.Empty(t, run(reader, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(-1)}),
		"a peer's new value must not enter the pinned posting")
	require.Empty(t, run(reader, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(999)}),
		"a peer-created matching node must not enter the pinned label population")
	require.Equal(t, [][]any{{int64(1)}}, run(reader, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(1)}),
		"unrelated pinned keys remain intact")
	require.Equal(t, [][]any{{int64(-1)}}, run(f.peer, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(-1)}))
	require.Equal(t, [][]any{{int64(999)}}, run(f.peer, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(999)}))
}

func BenchmarkKeyedReadChurnPublicMatch(b *testing.B) {
	f := newPublicKeyedChurnFixture(b, 1, 8000, 12000)
	reader := f.readers[0]
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		result, err := reader.Execute(f.ctx, "MATCH (n:Person {id:$id}) RETURN n.id", map[string]any{"id": int64(i % 300)})
		if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(i%300) {
			b.Fatalf("keyed read failed: rows=%v err=%v", result.Rows, err)
		}
	}
}
