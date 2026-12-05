package storage

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestReadGraphMutationVersionDispatch pins the single dispatch owner every
// cache consumer uses. A composite reports the participant it cannot open
// instead of a partial revision, and a nested composite keeps that failure
// through the aggregate walk.
func TestReadGraphMutationVersionDispatch(t *testing.T) {
	first := newTestMemoryEngine(t)
	second := newTestMemoryEngine(t)
	_, err := first.CreateNode(t.Context(), &Node{ID: "first:n", Labels: []string{"Doc"}})
	require.NoError(t, err)

	t.Run("engine without the capability", func(t *testing.T) {
		version, supported, err := ReadGraphMutationVersion(struct{ Engine }{newTestMemoryEngine(t)})
		require.NoError(t, err)
		require.False(t, supported)
		require.Zero(t, version)
	})

	t.Run("no-error provider reports its revision", func(t *testing.T) {
		version, supported, err := ReadGraphMutationVersion(first)
		require.NoError(t, err)
		require.True(t, supported)
		require.NotZero(t, version)
	})

	newComposite := func() *CompositeEngine {
		return NewCompositeEngine(
			map[string]Engine{"first": first, "second": second},
			map[string]string{"first": "first", "second": "second"},
			map[string]string{"first": "read", "second": "read"},
		)
	}

	t.Run("composite sums its constituents", func(t *testing.T) {
		firstVersion, firstSupported, err := ReadGraphMutationVersion(first)
		require.NoError(t, err)
		require.True(t, firstSupported)
		secondVersion, secondSupported, err := ReadGraphMutationVersion(second)
		require.NoError(t, err)
		require.True(t, secondSupported)

		version, supported, err := ReadGraphMutationVersion(newComposite())
		require.NoError(t, err)
		require.True(t, supported)
		require.Equal(t, firstVersion+secondVersion, version)
	})

	t.Run("an unversioned constituent cannot validate a composite cache", func(t *testing.T) {
		composite := NewCompositeEngine(
			map[string]Engine{"first": first, "unversioned": struct{ Engine }{second}},
			map[string]string{"first": "first", "unversioned": "second"},
			map[string]string{"first": "read", "unversioned": "read"},
		)
		version, supported, err := ReadGraphMutationVersion(composite)
		require.NoError(t, err)
		require.False(t, supported)
		require.Zero(t, version)
	})

	t.Run("participant failure is reported instead of a partial revision", func(t *testing.T) {
		accessErr := errors.New("second participant could not open")
		denied := newComposite().WithConstituentAccess(nil, func(alias string, engine Engine, _ bool) (Engine, error) {
			if alias == "second" {
				return nil, accessErr
			}
			return engine, nil
		})
		version, supported, err := ReadGraphMutationVersion(denied)
		require.ErrorIs(t, err, accessErr)
		require.Zero(t, version)
		require.False(t, supported)
	})

	t.Run("nested composite keeps the failure", func(t *testing.T) {
		innerErr := errors.New("inner participant could not open")
		inner := newComposite().WithConstituentAccess(nil, func(alias string, engine Engine, _ bool) (Engine, error) {
			if alias == "second" {
				return nil, innerErr
			}
			return engine, nil
		})
		outer := NewCompositeEngine(
			map[string]Engine{"inner": inner},
			map[string]string{"inner": "inner"},
			map[string]string{"inner": "read"},
		)
		version, supported, err := ReadGraphMutationVersion(outer)
		require.ErrorIs(t, err, innerErr)
		require.Zero(t, version)
		require.False(t, supported)
	})

	t.Run("WAL and namespace wrappers keep the failure", func(t *testing.T) {
		accessErr := errors.New("wrapped constituent could not open")
		denied := newComposite().WithConstituentAccess(nil, func(alias string, engine Engine, _ bool) (Engine, error) {
			if alias == "second" {
				return nil, accessErr
			}
			return engine, nil
		})
		for name, wrapped := range map[string]Engine{
			"wal":        &WALEngine{engine: denied},
			"namespaced": NewNamespacedEngine(denied, "first"),
			"traced":     NewTracedEngine(denied),
		} {
			t.Run(name, func(t *testing.T) {
				_, _, err := ReadGraphMutationVersion(wrapped)
				require.ErrorIs(t, err, accessErr)
				_, err = ReadNamespaces(wrapped)
				require.ErrorIs(t, err, accessErr)
				_, err = ReadEmbeddingCount(wrapped)
				require.ErrorIs(t, err, accessErr)
				_, err = ReadNamespaceSchema(wrapped, "second")
				require.ErrorIs(t, err, accessErr)
				status, err := ReadLifecycleStatus(wrapped)
				require.ErrorIs(t, err, accessErr)
				require.Nil(t, status)
				require.ErrorIs(t, PauseLifecycleChecked(wrapped), accessErr)
				require.ErrorIs(t, ResumeLifecycleChecked(wrapped), accessErr)
				release, err := RegisterSnapshotReaderChecked(wrapped, SnapshotReaderInfo{ReaderID: "wrapped"})
				require.ErrorIs(t, err, accessErr)
				require.Nil(t, release)
			})
		}
	})
}
