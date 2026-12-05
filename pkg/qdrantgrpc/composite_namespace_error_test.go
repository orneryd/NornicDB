package qdrantgrpc

import (
	"errors"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A full Qdrant snapshot must report the failed composite namespace read
// before deciding whether the caller may access the complete population.
func TestAllowAllDatabaseAccessReportsCompositeNamespaceFailure(t *testing.T) {
	accessErr := errors.New("second constituent unavailable")
	first := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	second := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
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
	t.Cleanup(func() { require.NoError(t, composite.Close()) })
	server := &Server{
		baseStorage: composite,
		config:      &Config{},
		databaseAccessModeResolver: func([]string) auth.DatabaseAccessMode {
			return nil
		},
	}
	require.ErrorIs(t, server.AllowAllDatabaseAccess(t.Context()), accessErr)
}
