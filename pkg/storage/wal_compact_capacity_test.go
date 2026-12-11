package storage

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func capacityTrialPayload(tb testing.TB) ([]Operation, []byte) {
	tb.Helper()
	ops := make([]Operation, 3)
	for i := range ops {
		ops[i] = Operation{Type: OpUpdateNode, Node: &Node{ID: "test:cap", Properties: map[string]any{"text": strings.Repeat("hello", 1<<20), "rev": int64(i)}}}
	}
	data, err := EncodeEntityTransaction(EntityTransactionRequest{Namespace: "test", LogicalID: "capacity", Mode: CommitModeExplicit, Operations: ops})
	require.NoError(tb, err)
	return ops, data
}

func TestCompactWALSpareCapacity(t *testing.T) {
	ops, data := capacityTrialPayload(t)
	want := compactWALPropertyPayload(data, ops)
	require.Greater(t, len(want), len(data)/3)
	for _, extra := range []int{-1, 0, 1, walCompactEnvelopeAllowance - 1, walCompactEnvelopeAllowance, walCompactEnvelopeAllowance + 1} {
		full := make([]byte, len(data), 3*len(want)+extra)
		copy(full, data)
		got := compactWALProperties(full, ops, true)
		require.Equal(t, want, got)
		scratch, private, used := compactReplayBuffers(full, got)
		require.Equal(t, extra >= walCompactEnvelopeAllowance, used)
		if used {
			scratch.Write(bytes.Repeat([]byte{1}, scratch.Cap()+1))
		}
		clear(got)
		expanded, err := expandWALPropertyPayload(private)
		require.NoError(t, err)
		require.Equal(t, data, expanded)
	}
}
