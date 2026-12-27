package cypher

import (
	"context"
	"math"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRangeMaterializationChecksBudgetBeforeScalarConsumer(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(32 << 10))})
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()

	_, err := executor.Execute(ctx, "RETURN size(reverse(range(1, 2048))) AS value", nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	requirePoolsEmpty(t, "nornic")

	result, err := executor.Execute(ctx, "RETURN range(2, 6, 2) AS value", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{[]interface{}{int64(2), int64(4), int64(6)}}}, result.Rows)
}

func TestRangeConsumersUseOnlyTheValuesTheyNeed(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(32 << 10))})
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	for _, test := range []struct {
		name, query string
		want        interface{}
	}{
		{"size", "RETURN size((range(1, $end))) AS value", int64(2048)},
		{"pipeline size", "WITH size(range(1, $end)) AS value RETURN value", int64(2048)},
		{"head", "RETURN head(range(10000, 3, -3)) AS value", int64(10000)},
		{"last", "RETURN last(range(2, $end, 3)) AS value", int64(2048)},
		{"subscript", "RETURN range(2, $end)[1000] AS value", int64(1002)},
		{"negative subscript", "RETURN range(2, $end)[-2] AS value", int64(2047)},
		{"out of bounds", "RETURN range(2, $end)[$end] AS value", nil},
		{"membership", "RETURN 2047 IN range(1, $end, 2) AS value", true},
		{"predicate membership", "WITH 2047 AS x WHERE x IN range(1, $end, 2) RETURN x AS value", int64(2047)},
		{"negated membership", "RETURN NOT 2048 IN range(1, $end, 2) AS value", true},
		{"reduce", "RETURN reduce(total = 0, x IN range(1, $end) | total + x) AS value", int64(2098176)},
		{"any", "RETURN any(x IN range(1, $end) WHERE x = 1) AS value", true},
		{"all", "RETURN all(x IN range(1, $end) WHERE x > 0) AS value", true},
		{"none", "RETURN none(x IN range(1, $end) WHERE x < 0) AS value", true},
		{"single", "RETURN single(x IN range(1, $end) WHERE x = 7) AS value", true},
		{"list comprehension", "RETURN [x IN range(1, $end) WHERE x < 4 | x * 2] AS value", []interface{}{int64(2), int64(4), int64(6)}},
		{"empty comprehension", "RETURN [x IN range(1, $end) WHERE x < 0] AS value", []interface{}{}},
		{"unwind", "UNWIND range(1, $end) AS x WITH x WHERE x = 1 RETURN x AS value", int64(1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := executor.Execute(ctx, test.query, map[string]interface{}{"end": int64(2048)})
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{test.want}}, result.Rows)
			requirePoolsEmpty(t, "nornic")
		})
	}
	for _, query := range []string{
		"RETURN size([x IN range(1, $end) | x])",
		"RETURN size(reduce(items = [], x IN range(1, $end) | items + [x]))",
	} {
		_, err := executor.Execute(ctx, query, map[string]interface{}{"end": int64(2048)})
		requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
		requirePoolsEmpty(t, "nornic")
	}
}

func TestRangeMaterializationRefundsCanceledCharge(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	tracker := newTestMemoryTracker("nornic")
	t.Cleanup(tracker.end)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	poll := &cancelRangeOnPoll{
		Context: context.WithValue(ctx, memoryScopeKey{}, &tracker.root),
		cancel:  cancel,
		// The initial context check and the first chunk are admitted.
		remaining: 3,
	}
	sequence := cypherRange{start: 1, end: 2 * readProjectionCancellationInterval, step: 1}

	values, err := sequence.materialize(poll)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, values)
	require.Zero(t, tracker.used.Load(), "cancellation refunds the list's transaction charge")
}

type cancelRangeOnPoll struct {
	context.Context
	cancel    context.CancelFunc
	remaining int
}

func (c *cancelRangeOnPoll) Err() error {
	c.remaining--
	if c.remaining == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestRangeContextMembershipUsesSequence(t *testing.T) {
	resetTransactionMemory(t)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(32 << 10))})
	executor := newTransactionMemoryExecutor(t)
	tracker := newTestMemoryTracker("nornic")
	t.Cleanup(tracker.end)
	ctx := context.WithValue(withExpressionFailureSlot(t.Context()), memoryScopeKey{}, &tracker.root)
	nodes := map[string]*storage.Node{"doc": {Properties: map[string]interface{}{"rank": int64(2047)}}}

	value, ok := executor.evaluateInOperator(ctx, "doc.rank", "range(1, 2048)", nodes, nil, nil, nil, nil, 0)
	require.NoError(t, getExpressionFailure(ctx))
	require.True(t, ok)
	require.Equal(t, true, value)
	require.Zero(t, tracker.used.Load(), "the context evaluator must not allocate a range list")
}

func TestRangeProgressionScalarBounds(t *testing.T) {
	ctx := context.Background()
	for _, sequence := range []cypherRange{
		{start: -4, end: 7, step: 3},
		{start: 7, end: -4, step: -3},
		{start: 6, end: 1, step: 1},
		{start: math.MinInt64, end: math.MinInt64 + 4, step: 2},
		{start: 0, end: math.MinInt64, step: math.MinInt64},
	} {
		list, err := sequence.materialize(ctx)
		require.NoError(t, err)
		size, err := sequence.scalar("size")
		require.NoError(t, err)
		require.Equal(t, int64(len(list)), size)
		for i, value := range list {
			require.Equal(t, value, sequence.at(int64(i)))
			require.Equal(t, value, sequence.at(int64(i-len(list))))
			require.Equal(t, true, sequence.contains(value))
		}
		require.Nil(t, sequence.at(int64(len(list))))
		require.Nil(t, sequence.at(-int64(len(list))-1))
	}
	full := cypherRange{start: math.MinInt64, end: math.MaxInt64, step: 1}
	require.Equal(t, int64(math.MinInt64), full.at(0))
	require.Equal(t, int64(math.MaxInt64), full.at(-1))
	executor := &StorageExecutor{}
	for _, index := range []interface{}{uint64(math.MaxInt64) + 1, 0x1p63} {
		value, resolved, err := executor.evaluateCypherSubscript(ctx, "receiver", "index", func(part string) (interface{}, bool, error) {
			if part == "receiver" {
				return full, true, nil
			}
			return index, true, nil
		})
		require.NoError(t, err)
		require.True(t, resolved)
		require.Nil(t, value)
	}
	_, err := full.scalar("size")
	require.ErrorContains(t, err, "INTEGER limit")
	sequence := cypherRange{start: 1, end: 8, step: 2}
	require.Equal(t, true, sequence.contains(3.0))
	require.Equal(t, false, sequence.contains(3.25))
	require.Equal(t, false, sequence.contains("3"))
	require.Nil(t, sequence.contains(nil))
}

func BenchmarkRangeProjectionSize(b *testing.B) {
	// Keep query results uncached so every iteration evaluates the range.
	executor := NewStorageExecutor(newTestMemoryEngine(b), QueryCachePolicy{})
	params := map[string]interface{}{"end": int64(4096)}
	const stmt = "RETURN size(range(1, $end)) AS value"
	b.ReportAllocs()
	for b.Loop() {
		result, err := executor.Execute(b.Context(), stmt, params)
		if err != nil || result.Rows[0][0] != params["end"] {
			b.Fatalf("range length: %v, %v", result, err)
		}
	}
}
