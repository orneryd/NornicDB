package replication

import (
	"errors"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestReplicatedEngineReportsCompositeCapabilityFailure(t *testing.T) {
	first := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	second := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	accessErr := errors.New("second participant unavailable")
	composite := storage.NewCompositeEngine(
		map[string]storage.Engine{"first": first, "second": second},
		map[string]string{"first": "first", "second": "second"},
		map[string]string{"first": "read", "second": "read"},
	).WithConstituentAccess(nil, func(alias string, engine storage.Engine, _ bool) (storage.Engine, error) {
		if alias == "second" {
			return nil, accessErr
		}
		return engine, nil
	})
	wrapped := NewReplicatedEngine(composite, nil, 0)
	_, err := storage.ReadNamespaces(wrapped)
	require.ErrorIs(t, err, accessErr)
	_, err = storage.ReadEmbeddingCount(wrapped)
	require.ErrorIs(t, err, accessErr)
	_, err = storage.ReadNamespaceSchema(wrapped, "second")
	require.ErrorIs(t, err, accessErr)
	require.Nil(t, storage.NewNamespacedEngine(wrapped, "second").GetSchema())
	require.Nil(t, storage.NewNamespacedEngine(wrapped, "missing").GetSchema())
	_, _, err = storage.ReadGraphMutationVersion(wrapped)
	require.ErrorIs(t, err, accessErr)
	_, err = storage.ReadLifecycleStatus(wrapped)
	require.ErrorIs(t, err, accessErr)
	_, err = storage.RegisterSnapshotReaderChecked(wrapped, storage.SnapshotReaderInfo{ReaderID: "replicated"})
	require.ErrorIs(t, err, accessErr)
	require.ErrorIs(t, storage.PauseLifecycleChecked(wrapped), accessErr)
	require.ErrorIs(t, storage.ResumeLifecycleChecked(wrapped), accessErr)
	require.ErrorIs(t, wrapped.TriggerPruneNow(t.Context()), accessErr)
}
