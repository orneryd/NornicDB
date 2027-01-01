package multidb

import (
	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"

	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The server's per-database wrapper forwards the property-key lookup (#907).
func TestSizeTrackingEngineForwardsPropertyKeyLookup(t *testing.T) {
	inner := runtimeFixtureOwner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { _ = inner.Close() })
	tracked := &sizeTrackingEngine{PassedReads: storage.PassedReads{Engine: storage.NewNamespacedEngine(inner, "db")}}
	require.False(t, tracked.PropertyKeyKnown("k"))
	inner.NotePropertyKeysInNamespace("db", map[string]interface{}{"k": int64(1)})
	require.True(t, tracked.PropertyKeyKnown("k"))
	require.False(t, (&sizeTrackingEngine{PassedReads: storage.PassedReads{Engine: inner}}).PropertyKeyKnown("k"))
}
