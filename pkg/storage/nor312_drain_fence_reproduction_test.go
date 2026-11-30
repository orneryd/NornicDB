package storage

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestNOR312PendingEmbeddingCounterSurvivesUnrelatedDropFailure pins the
// documented MAIN count, including through public wrappers. The existing
// deterministic cleanup hook leaves a real pending DROP intent; no corruption,
// network failure, timing race or synthetic counter implementation is used.
func TestNOR312PendingEmbeddingCounterSurvivesUnrelatedDropFailure(t *testing.T) {
	b := newTestEngine(t)
	b.SetEmbeddingsEnabled(true)
	peer := NewNamespacedEngine(b, "peer")
	_, err := peer.CreateNode(t.Context(), &Node{ID: "pending", Properties: map[string]any{"text": "still needs an embedding"}})
	require.NoError(t, err)
	_, err = b.CreateNode(t.Context(), &Node{ID: "victim:old", Properties: map[string]any{"text": "pending in the dropping namespace"}})
	require.NoError(t, err)
	require.Equal(t, 1, CountPendingEmbeddingIDs(t.Context(), peer, nil), "fixture must contain one pending peer before DROP")
	require.Equal(t, 2, CountPendingEmbeddingIDs(t.Context(), b, nil), "both namespaces have pending work before DROP")
	sentinel := errors.New("NOR312 deterministic intrinsic cleanup failure")
	b.dropPrefixTailHook = func(prefix string) error {
		if prefix == "victim:" {
			return sentinel
		}
		return nil
	}
	// Clear the hook even if a fixture precondition fails. The engine's existing
	// test owner joins and closes its real storage lifetime.
	t.Cleanup(func() { b.dropPrefixTailHook = nil })
	_, _, err = b.DeleteByPrefix("victim:")
	require.ErrorIs(t, err, sentinel)
	require.ErrorIs(t, b.pendingNamespaceConflict(""), ErrConflict)
	node, err := peer.GetNode(t.Context(), "pending")
	require.NoError(t, err, "the unrelated namespace remains readable")
	require.True(t, NodeNeedsEmbedding(node), "work must still exist, not merely an old queue count")
	count, err := ReadPendingEmbeddingCount(t.Context(), b, nil)
	require.Zero(t, count)
	require.ErrorIs(t, err, ErrConflict, "global drain cannot be certified during a DROP")
	require.Zero(t, CountPendingEmbeddingIDs(t.Context(), NewNamespacedEngine(b, "victim"), nil), "the dropping namespace remains fenced")
	composite := NewCompositeEngine(map[string]Engine{"peer": peer}, map[string]string{"peer": "peer"}, map[string]string{"peer": "read"})
	for _, view := range []struct {
		name   string
		engine Engine
	}{
		{"namespace", peer},
		{"wal", NewNamespacedEngine(NewWALEngine(b, nil), "peer")},
		{"composite", composite},
	} {
		t.Run(view.name, func(t *testing.T) {
			got, err := ReadPendingEmbeddingCount(t.Context(), view.engine, nil)
			require.NoError(t, err)
			require.Equal(t, 1, got, "unrelated cleanup must not hide pending work")
			require.Equal(t, 1, CountPendingEmbeddingIDs(t.Context(), view.engine, func(id []byte) bool { return string(id) == "pending" }))
			require.Zero(t, CountPendingEmbeddingIDs(t.Context(), view.engine, func(id []byte) bool { return string(id) == "peer:pending" }))
		})
	}
	b.dropPrefixTailHook = nil
	_, _, err = b.DeleteByPrefix("victim:")
	require.NoError(t, err)
	require.Equal(t, 1, CountPendingEmbeddingIDs(t.Context(), peer, nil), "resuming unrelated DROP must reveal the same outstanding peer work")
}
