package cypher

import (
	"context"
	"math"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// lpad and rpad give the text they always gave, by the row evaluator and by the
// older one, also when the padding is written in more than one block.
func TestPadTextFillsToTheLength(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, tt := range []struct{ expression, want string }{
		{"lpad('go', 5, '.')", "...go"}, {"rpad('go', 5, '.')", "go..."}, {"lpad('go', 6, 'abc')", "abcago"}, {"rpad('go', 6, 'abc')", "goabca"}, {"lpad('go', 4)", "  go"},
		{"lpad('hello', 3, 'x')", "hel"}, {"rpad('hello', 3, 'x')", "hel"}, {"lpad('hello', 5, 'x')", "hello"}, {"rpad('hello', 0, 'x')", ""}, {"lpad('é', 4, 'ñü')", "ñüñé"}, {"rpad('日本', 5, '語')", "日本語語語"},
		{"lpad('x', 20002, 'ab')", strings.Repeat("ab", 10000) + "ax"}, {"rpad('x', 20002, 'ab')", "x" + strings.Repeat("ab", 10000) + "a"},
	} {
		result, err := exec.Execute(t.Context(), "RETURN "+tt.expression+" AS text", nil)
		require.NoError(t, err, tt.expression)
		require.Equal(t, [][]interface{}{{tt.want}}, result.Rows, tt.expression)
		require.Equal(t, tt.want, exec.evaluateExpressionWithContext(t.Context(), tt.expression, nil, nil), tt.expression)
	}
	for _, left := range []bool{true, false} {
		text, err := padText(t.Context(), "a\xff\xfe", 5, "\xffb", left)
		require.NoError(t, err)
		require.Equal(t, map[bool]string{true: "\uFFFDba\uFFFD\uFFFD", false: "a\uFFFD\uFFFD\uFFFDb"}[left], text, "bytes that are no characters")
	}
	require.Nil(t, exec.evaluateExpressionWithContext(t.Context(), "lpad('go', -1, '.')", nil, nil))
	require.Nil(t, exec.evaluateExpressionWithContext(t.Context(), "lpad('go', 5, '')", nil, nil))
}

// A length that no string can have, or that the transaction may not use, is
// refused before anything is reserved for it.
func TestPadTextRefusesALengthBeforeItIsBuilt(t *testing.T) {
	allocated := func(run func()) uint64 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		run()
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "padding"))
	refused := func(name string, length int64, text string) {
		var err error
		bytes := allocated(func() {
			_, err = exec.Execute(t.Context(), "RETURN size("+name+"('x', $length, '0')) AS n", map[string]interface{}{"length": length})
		})
		require.ErrorContains(t, err, text, "%s to %d", name, length)
		require.Less(t, bytes, uint64(1<<20), "%s to %d", name, length)
	}
	for _, name := range []string{"lpad", "rpad"} {
		for _, length := range []int64{1 << 31, 1e12, 1 << 62, math.MaxInt64} {
			refused(name, length, "2147483647")
		}
	}
	// What is reserved is the text, however long the padding is, and nothing for a
	// statement that has been cancelled.
	padding := strings.Repeat("ab", 1<<19)
	var text string
	bytes := allocated(func() {
		var err error
		text, err = padText(t.Context(), "x", 5<<18, padding, true)
		require.NoError(t, err)
	})
	require.Len(t, text, 5<<18)
	require.Less(t, bytes, uint64(len(text)+(64<<10)))
	invalid := "\xff" + padding + padding // 2 MiB that are no valid text as a whole
	bytes = allocated(func() {
		text, err := padText(t.Context(), "", 1, invalid, true)
		require.NoError(t, err)
		require.Equal(t, "\uFFFD", text)
	})
	require.Less(t, bytes, uint64(4<<10), "one character of a long padding")
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	bytes = allocated(func() {
		for _, call := range []struct {
			length  int
			padding string
		}{{1 << 30, "0"}, {1, invalid}} {
			_, err := padText(cancelled, "", call.length, call.padding, false)
			require.ErrorIs(t, err, context.Canceled)
		}
	})
	require.Less(t, bytes, uint64(64<<10))
	t.Cleanup(func() { SetDatabaseTransactionMemoryLimits("padding", DatabaseTransactionMemoryLimits{}) })
	SetDatabaseTransactionMemoryLimits("padding", DatabaseTransactionMemoryLimits{TransactionMax: new(int64(1 << 20))})
	for _, name := range []string{"lpad", "rpad"} {
		refused(name, 1e8, transactionMemoryMaxSetting)
	}
	for range 20 { // each value goes back to the limit
		_, err := exec.Execute(t.Context(), "RETURN size(lpad('x', 500000, '0')) + size(rpad('x', 500000, '0')) AS n", nil)
		require.NoError(t, err)
	}
}
