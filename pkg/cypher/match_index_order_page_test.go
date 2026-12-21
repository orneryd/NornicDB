package cypher

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// pageWorkContext counts ctx.Err() polls. The ordered property-index snapshot
// polls the context once per copied index entry, so the count is a
// deterministic measure of how much index work a statement performs.
type pageWorkContext struct {
	context.Context
	polls atomic.Int64
}

func (c *pageWorkContext) Err() error {
	c.polls.Add(1)
	return c.Context.Err()
}

// pageWorkFixture builds count nodes of label Row with a unique indexed `seq`
// and a filterable `keep` flag. One ordered read warms the index's sorted-key
// cache, which the index builds once after creation.
func pageWorkFixture(tb testing.TB, count int) *StorageExecutor {
	tb.Helper()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(tb), "page-work")
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for i := 0; i < count; i++ {
		_, err := store.CreateNode(tb.Context(), &storage.Node{
			ID:         storage.NodeID(fmt.Sprintf("node-%06d", i)),
			Labels:     []string{"Row"},
			Properties: map[string]interface{}{"seq": int64(i), "keep": i%7 == 0},
		})
		require.NoError(tb, err)
	}
	_, err := exec.Execute(tb.Context(), "CREATE INDEX row_seq FOR (n:Row) ON (n.seq)", nil)
	require.NoError(tb, err)
	_, err = exec.Execute(tb.Context(), "MATCH (n:Row) WHERE n.seq > $after RETURN n.seq ORDER BY n.seq LIMIT 1",
		map[string]interface{}{"after": int64(0)})
	require.NoError(tb, err)
	return exec
}

func pagePollCount(t *testing.T, exec *StorageExecutor, query string, params map[string]interface{}) (int64, [][]interface{}) {
	t.Helper()
	ctx := &pageWorkContext{Context: t.Context()}
	res, err := exec.Execute(ctx, query, params)
	require.NoError(t, err)
	return ctx.polls.Load(), res.Rows
}

// N152-656/N152-919: an ordered indexed page copies every index entry after
// its cursor before the visitor takes the page. The first page must cost what
// the last page costs: work follows the entries the page examines, not the
// entries after the cursor, even as the index grows.
func TestIndexedOrderPageWorkFollowsPageNotCursor(t *testing.T) {
	const limit = 10
	query := fmt.Sprintf("MATCH (n:Row) WHERE n.seq > $after RETURN n.seq ORDER BY n.seq LIMIT %d", limit)
	polls := map[int]int64{}
	for _, count := range []int{512, 4096} {
		exec := pageWorkFixture(t, count)
		// Warm this query shape's one-time planning work before measuring.
		_, rows := pagePollCount(t, exec, query, map[string]interface{}{"after": int64(count - limit - 1)})
		require.Len(t, rows, limit)
		lastPolls, lastRows := pagePollCount(t, exec, query, map[string]interface{}{"after": int64(count - limit - 1)})
		require.Len(t, lastRows, limit)
		firstPolls, firstRows := pagePollCount(t, exec, query, map[string]interface{}{"after": int64(-1)})
		require.Len(t, firstRows, limit)
		t.Logf("count=%d first-page polls=%d last-page polls=%d", count, firstPolls, lastPolls)
		require.LessOrEqual(t, firstPolls, lastPolls+8*limit,
			"count %d: first page polled %d, last page polled %d", count, firstPolls, lastPolls)
		polls[count] = firstPolls
	}
	require.LessOrEqual(t, polls[4096]-polls[512], int64(8*limit),
		"first-page work grew with the index after the cursor: %d on 512 nodes, %d on 4096 nodes",
		polls[512], polls[4096])
}

// N152-656/N152-919: a page whose WHERE rejects entries widens its index
// window only until the page fills, and its work follows the entries it
// examines rather than the rest of the index.
func TestIndexedOrderFilteredPageWorkFollowsExaminedEntries(t *testing.T) {
	const limit = 10
	query := fmt.Sprintf("MATCH (n:Row) WHERE n.seq > $after AND n.keep = true RETURN n.seq ORDER BY n.seq LIMIT %d", limit)
	want := [][]interface{}{{int64(0)}, {int64(7)}, {int64(14)}, {int64(21)}, {int64(28)}, {int64(35)}, {int64(42)}, {int64(49)}, {int64(56)}, {int64(63)}}
	var firstPolls []int64
	for _, count := range []int{512, 4096} {
		exec := pageWorkFixture(t, count)
		_, rows := pagePollCount(t, exec, query, map[string]interface{}{"after": int64(-1)})
		require.Equal(t, want, rows)
		polls, rows := pagePollCount(t, exec, query, map[string]interface{}{"after": int64(-1)})
		require.Equal(t, want, rows)
		firstPolls = append(firstPolls, polls)
	}
	// The 10th kept entry is seq 63 in both indexes; the rejected entries after
	// it must not be copied.
	require.LessOrEqual(t, firstPolls[1]-firstPolls[0], int64(8*limit),
		"filtered first-page work grew with the index after the cursor: %d on 512 nodes, %d on 4096 nodes",
		firstPolls[0], firstPolls[1])
}

// N152-656/N152-919: a filtered page that cannot fill near the end still
// returns every remaining row, widening its window past rejected entries and
// stopping when the range is exhausted.
func TestIndexedOrderFilteredPageNearEndReturnsRemainingRows(t *testing.T) {
	const count = 4096
	exec := pageWorkFixture(t, count)
	query := "MATCH (n:Row) WHERE n.seq > $after AND n.keep = true RETURN n.seq ORDER BY n.seq LIMIT 2"
	_, rows := pagePollCount(t, exec, query, map[string]interface{}{"after": int64(4080)})
	require.Equal(t, [][]interface{}{{int64(4081)}, {int64(4088)}}, rows)
	_, rows = pagePollCount(t, exec, query, map[string]interface{}{"after": int64(4088)})
	require.Equal(t, [][]interface{}{{int64(4095)}}, rows)
	_, rows = pagePollCount(t, exec, query, map[string]interface{}{"after": int64(4095)})
	require.Empty(t, rows)
}

// BenchmarkIndexedOrderKeysetPage measures an ordered page at the start and
// the end of a 4096-node index: N152-656/N152-919 cost follows the entries
// after the cursor.
func BenchmarkIndexedOrderKeysetPage(b *testing.B) {
	const count = 4096
	exec := pageWorkFixture(b, count)
	ctx := context.Background()
	const query = "MATCH (n:Row) WHERE n.seq > $after RETURN n.seq ORDER BY n.seq LIMIT 10"
	// Warm the query shape's one-time planning work before the timed runs.
	for _, after := range []int64{-1, count - 11} {
		if _, err := exec.Execute(ctx, query, map[string]interface{}{"after": after}); err != nil {
			b.Fatal(err)
		}
	}
	for _, position := range []struct {
		name  string
		after int64
	}{{"Start", -1}, {"End", count - 11}} {
		b.Run(position.name, func(b *testing.B) {
			params := map[string]interface{}{"after": position.after}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result, err := exec.Execute(ctx, query, params)
				if err != nil {
					b.Fatal(err)
				}
				if len(result.Rows) != 10 {
					b.Fatalf("got %d rows", len(result.Rows))
				}
			}
		})
	}
}
