package cypher

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func TestListMemoryLifetime(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		fail        bool
		want        int64
	}{
		{"captured reduce", "WITH $s + 'x' AS captured RETURN size(reduce(a=[],i IN range(1,40)|a+[captured]))", false, 40},
		{"captured new output", "WITH $s + 'x' AS captured RETURN size([i IN range(1,40)|captured + toString(i)])", true, 0},
		{"captured prior row", "WITH $s + 'x' AS captured RETURN size([i IN range(1,40)|captured])", false, 40},
		{"handoff", "WITH range(1, 32000) AS xs RETURN size(xs)", false, 32000},
		{"discarded", "UNWIND range(1, 100) AS i RETURN sum(size(reverse(range(1, 100))))", false, 10000},
		{"siblings", "RETURN size(range(1, 1000) + range(1, 1000))", true, 0},
		{"prepend", "RETURN size(reduce(a = [], x IN range(1, 64) | [$s + toString(x)] + a))", true, 0},
		{"ordinary", "RETURN size([x IN $items | $s + toString(x)])", true, 0},
		{"initial accumulator", "RETURN size(reduce(a = " + strings.Repeat("$s + ", 63) + "$s, x IN range(1, 0) | a))", true, 0},
		{"initial list ownership", "RETURN size(reduce(a = range(1, 1000), x IN range(1, 1) | a))", false, 1000},
		{"implicit projection", "RETURN size([x IN $items WHERE x >= 0])", false, 64},
		{"last step", "RETURN size(reduce(a = {v: ''}, x IN range(1, 9) | CASE WHEN x = 9 THEN {v: " + strings.Repeat("$s + ", 63) + "$s} ELSE a END).v)", true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetTransactionMemory(t)
			limit := int64(32 << 10)
			if tc.name == "handoff" {
				limit = 1 << 20
			}
			SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: &limit})
			items := make([]interface{}, 64)
			for i := range items {
				items[i] = int64(i)
			}
			params := map[string]interface{}{}
			if strings.Contains(tc.query, "$s") {
				params["s"] = strings.Repeat("x", 1024)
			}
			if strings.Contains(tc.query, "$items") {
				params["items"] = items
			}
			result, err := newTransactionMemoryExecutor(t).Execute(t.Context(), tc.query, params)
			if tc.fail {
				requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
			} else {
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{tc.want}}, result.Rows)
			}
			requirePoolsEmpty(t, "nornic")
		})
	}
}
func TestRangeImportReferencesAreNotTheListAllocation(t *testing.T) {
	resetTransactionMemory(t)
	vector := make([]interface{}, 1536)
	for i := range vector {
		vector[i] = float64(i)
	}
	chunks := make([]interface{}, 3000)
	for i := range chunks {
		chunks[i] = map[string]interface{}{"text": fmt.Sprint(i), "embedding": vector}
	}
	result, err := newTransactionMemoryExecutor(t).Execute(t.Context(), "UNWIND [i IN range(0,size($data)-1) | {position:i,chunk:$data[i]}] AS r CREATE (:Chunk {position:r.position,text:r.chunk.text}) RETURN count(*)", map[string]interface{}{"data": chunks})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(3000)}}, result.Rows)
}

// Under a named runtime limit, the ceiling still covers newly produced payloads, even when an input
// parameter with the same contents is borrowed. Content equality is not ownership.
func TestRangeResultBudgetPreservesPayloadCeiling(t *testing.T) {
	if os.Getenv("NORNIC_RANGE_PAYLOAD_LIMIT_CHILD") == "" {
		output, err := runCypherTestProcess(t, t.Name(), "NORNIC_RANGE_PAYLOAD_LIMIT_CHILD=1", "GOMEMLIMIT=128MiB")
		require.NoError(t, err, string(output))
		return
	}
	require.Equal(t, int64(128<<20), debug.SetMemoryLimit(-1))
	resetTransactionMemory(t)
	borrowed := strings.Repeat("x", 1024)
	ctx := context.WithValue(t.Context(), paramsKey, map[string]interface{}{"s": borrowed})
	budget := newRangeResultBudget(ctx)
	produced := strings.Clone(borrowed)
	var err error
	for i := 0; i < 70000 && err == nil; i++ {
		err = budget.addValue(map[string]interface{}{"s": produced}, false)
	}
	requireMemoryError(t, err, transactionMemoryLimitCode, "range() materialization")
	require.Regexp(t, `Currently using [1-9][0-9]*(?:\.[0-9]+)? (?:KiB|MiB|GiB)`, err.Error())
	for _, expression := range []string{
		"[x IN range(1,80)|$s + toString(x)]",
		"reduce(a=[],x IN range(1,80)|a+[$s + toString(x)])",
	} {
		runtime.GC()
		_, err = newTransactionMemoryExecutor(t).Execute(t.Context(), "RETURN size("+expression+")", map[string]interface{}{"s": strings.Repeat("x", 1<<20)})
		requireMemoryError(t, err, transactionMemoryLimitCode, "range() materialization")
		require.Regexp(t, `Currently using [1-9][0-9]*(?:\.[0-9]+)? (?:KiB|MiB|GiB)`, err.Error())
	}

}

func TestListExpressionReleaseDropsIdentityReferences(t *testing.T) {
	frame := &listExpressionMemory{budgets: []*rangeResultBudget{{identity: listValueIdentity([]interface{}{int64(1)})}}}
	backing := frame.budgets
	frame.release(0)
	require.Empty(t, frame.budgets)
	require.Nil(t, backing[0], "released budget slots must not retain result identities")
}

func TestListRetainedHandoffKeepsBoxedSlots(t *testing.T) {
	resetTransactionMemory(t)
	limit := int64(42 << 10)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: &limit})
	_, err := newTransactionMemoryExecutor(t).Execute(t.Context(), "WITH [x IN range(1,1000)|x] AS xs RETURN size(reverse(range(1,1000))), size(xs)", nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	requirePoolsEmpty(t, "nornic")
}
