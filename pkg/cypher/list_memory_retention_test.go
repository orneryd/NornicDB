package cypher

import (
	"github.com/stretchr/testify/require"
	"runtime"
	"strings"
	"testing"
	"unsafe"
	"weak"
)

func TestKnownListMetadataDoesNotOwnDiscardedValues(t *testing.T) {
	tracker := newTestMemoryTracker("nornic")
	t.Cleanup(tracker.end)
	reference := func() weak.Pointer[interface{}] {
		values := make([]interface{}, 64)
		tracker.noteList(values, 2048)
		bytes, known := tracker.knownListBytes(values)
		require.True(t, known)
		require.Equal(t, int64(2048), bytes)
		return weak.Make(unsafe.SliceData(values))
	}()
	runtime.GC()
	require.Nil(t, reference.Value(), "size metadata must not retain discarded backing arrays")
	runtime.KeepAlive(tracker)
}

func TestListParameterMetadataReleasedAfterStatement(t *testing.T) {
	resetTransactionMemory(t)
	limit := int64(1 << 20)
	SetDatabaseTransactionMemoryLimits("nornic", DatabaseTransactionMemoryLimits{TransactionMax: &limit})
	executor := newTransactionMemoryExecutor(t)
	reference := func() weak.Pointer[byte] {
		text := " " + strings.Repeat("x", 4096) + " "
		result, err := executor.Execute(t.Context(), "RETURN size([x IN range(1,40)|trim($s)])", map[string]interface{}{"s": text})
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(40)}}, result.Rows)
		return weak.Make(unsafe.StringData(text))
	}()
	runtime.GC()
	require.Nil(t, reference.Value(), "parameter identity metadata ends with the statement")
	runtime.KeepAlive(executor)
	requirePoolsEmpty(t, "nornic")
}

func TestKnownListMetadataPreservesLiveHandoffAcrossGC(t *testing.T) {
	tracker := newTestMemoryTracker("nornic")
	t.Cleanup(tracker.end)
	values := make([]interface{}, 64)
	tracker.noteList(values, 2048)
	runtime.GC()
	bytes, known := tracker.knownListBytes(values)
	require.True(t, known)
	require.Equal(t, int64(2048), bytes)
	different := make([]interface{}, 64)
	_, known = tracker.knownListBytes(different)
	require.False(t, known)
	runtime.KeepAlive(values)
}
