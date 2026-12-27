package cypher

import (
	"fmt"
	"github.com/stretchr/testify/require"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"testing"
)

// Runtime settings are child-process owned; the package suite's limit is never
// changed. Each successful query retains just above the old 64 MiB threshold.
func TestRangeCeilingRuntimePolicy(t *testing.T) {
	const marker = "NORNIC_RANGE_CEILING_CASE"
	mode := os.Getenv(marker)
	if mode == "" {
		for _, mode := range []string{"range", "comprehension", "reduce", "reverse", "reject"} {
			t.Run(mode, func(t *testing.T) {
				output, err := runCypherTestProcess(t, "TestRangeCeilingRuntimePolicy", marker+"="+mode, "GOMEMLIMIT=512MiB")
				require.NoError(t, err, string(output))
				t.Log(string(output))
			})
		}
		return
	}
	resetTransactionMemory(t)
	require.Equal(t, int64(512<<20), debug.SetMemoryLimit(-1))
	executor := newTransactionMemoryExecutor(t)
	const count = 2800000
	query := ""
	switch mode {
	case "range":
		query = fmt.Sprintf("WITH range(1,%d) AS xs RETURN size(xs)", count)
	case "comprehension":
		query = fmt.Sprintf("RETURN size([x IN range(1,%d)|x])", count)
	case "reduce":
		query = fmt.Sprintf("RETURN size(reduce(a=[],x IN range(1,%d)|a+[x]))", count)
	case "reverse":
		query = fmt.Sprintf("RETURN size(reverse(range(1,%d)))", count)
	case "reject":
		_, err := executor.Execute(t.Context(), "RETURN range(1,2)", nil)
		require.NoError(t, err)
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err = executor.Execute(t.Context(), "RETURN range(1,1000000000)", nil)
		runtime.ReadMemStats(&after)
		requireMemoryError(t, err, transactionMemoryLimitCode, "range() materialization")
		require.Contains(t, err.Error(), "Currently using 0 B")
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<20), "reject billion elements before allocating their list")
		return
	default:
		t.Fatal("unknown child case")
	}
	runtime.GC()
	result, err := executor.Execute(t.Context(), query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(count)}}, result.Rows)
}

func TestRangeCeilingAdmissionArithmetic(t *testing.T) {
	for _, tc := range []struct{ owned, headroom, limit, want int64 }{
		{0, 256 << 20, 256 << 20, 128 << 20},
		{64 << 20, 192 << 20, 256 << 20, 128 << 20},
		{64 << 20, 256 << 20, 256 << 20, 128 << 20},
		{0, 20 << 20, 128 << 20, 64 << 20},
		{64 << 20, -1, math.MaxInt64, 64 << 20},
		{math.MaxInt64 / 2, math.MaxInt64 / 2, math.MaxInt64 - 1, (math.MaxInt64 - 1) / 2},
	} {
		require.Equal(t, tc.want, rangeCeilingFor(tc.owned, tc.headroom, tc.limit), "%+v", tc)
	}
}
