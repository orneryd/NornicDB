package storage

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/orneryd/nornicdb/pkg/util"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestStoredNodeRejectsTruncatedMetadataBeforeMapAllocation(t *testing.T) {
	var payload bytes.Buffer
	enc := msgpack.NewEncoder(&payload)
	require.NoError(t, enc.EncodeMapLen(1))
	require.NoError(t, enc.EncodeString("EmbedMeta"))
	// A header-only value is enough to exercise the size check without a
	// large on-disk fixture or a process memory limit.
	require.NoError(t, enc.EncodeMapLen(16<<10))
	var before, after runtime.MemStats
	var node Node
	runtime.ReadMemStats(&before)
	err := util.DecodeMsgpackBytes(payload.Bytes(), &node)
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(128<<10), "a missing metadata map must not be preallocated")
}
