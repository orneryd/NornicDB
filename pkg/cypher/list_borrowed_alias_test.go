package cypher

import (
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
)

func TestListBorrowedStringAliases(t *testing.T) {
	for _, tc := range []struct {
		name, projection, value string
		fail                    bool
	}{
		{"trim", "trim($s)", " " + strings.Repeat("x", 1024) + " ", false},
		{"split", "split($s, ',')[1]", "," + strings.Repeat("x", 1024), false},
		{"substring copies", "substring($s, 1)", "," + strings.Repeat("x", 1024), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetTransactionMemory(t)
			limit := int64(32 << 10)
			SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: &limit})
			result, err := newTransactionMemoryExecutor(t).Execute(t.Context(), "RETURN size([x IN range(1,40) | "+tc.projection+"])", map[string]interface{}{"s": tc.value})
			if tc.fail {
				requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
			} else {
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(40)}}, result.Rows)
			}
			requirePoolsEmpty(t, "nornic")
		})
	}
}

func TestRangeBorrowedTypedParameterPayload(t *testing.T) {
	resetTransactionMemory(t)
	vector := make([]float32, 1536)
	chunks := make([]interface{}, 3000)
	for i := range chunks {
		chunks[i] = map[string]interface{}{"embedding": vector}
	}
	result, err := newTransactionMemoryExecutor(t).Execute(t.Context(), "RETURN size([i IN range(0,size($data)-1) | $data[i]])", map[string]interface{}{"data": chunks})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(3000)}}, result.Rows)
}

func TestListBorrowedReferencesRequireContainment(t *testing.T) {
	text := strings.Repeat("x", 64)
	source := text[20:40]
	references := &listReferenceSet{}
	references.add(source, 0)
	values := make([]interface{}, 32)
	references.add(values[8:16:16], 0)
	references.prepare()
	borrowed := &listBorrowedValues{parameters: references}
	for _, value := range []interface{}{source[1:], values[9:15:15]} {
		_, ok := borrowed.valueBytes(value)
		require.True(t, ok, "contained alias %T", value)
	}
	for _, value := range []interface{}{text[20:50], text[30:50], values[8:17:17], values[9:17:17], strings.Clone(source)} {
		_, ok := borrowed.valueBytes(value)
		require.False(t, ok, "separate or out-of-bounds payload %T", value)
	}
}
