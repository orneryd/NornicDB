package auth

import (
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestFineGrainedGraphRevisionRejectsFailedCompositeParticipant(t *testing.T) {
	first := storage.NewMemoryEngine()
	second := storage.NewMemoryEngine()
	t.Cleanup(func() {
		require.NoError(t, first.Close())
		require.NoError(t, second.Close())
	})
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
	graph := &fineGrainedGraph{engine: composite}
	_, supported, err := storage.ReadGraphMutationVersion(graph)
	require.ErrorIs(t, err, accessErr)
	require.False(t, supported)
	_, supported = graph.GraphMutationVersion()
	require.False(t, supported, "legacy search consumers must not accept a partial revision")
	var searchVersion storage.GraphMutationVersionProvider = graph
	require.NotNil(t, searchVersion)
}
