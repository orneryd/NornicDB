package nornicdb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResetSearchServicesForConfigRebuildsWithCurrentSettings(t *testing.T) {
	db := newCachedConfigSearchDB(t)
	defaultName := db.defaultDatabaseName()
	const tenant = "tenant"
	resolver := &countingSearchServiceResolver{dims: 3, minSim: 0.1}
	db.SetDbConfigResolver(resolver.resolver)
	t.Cleanup(func() {
		db.ResetSearchService(defaultName)
		db.ResetSearchService(tenant)
	})

	firstDefault, err := db.GetOrCreateSearchService(defaultName, nil)
	require.NoError(t, err)
	firstTenant, err := db.GetOrCreateSearchService(tenant, nil)
	require.NoError(t, err)
	require.Equal(t, 3, firstDefault.VectorIndexDimensions())
	require.Equal(t, 3, firstTenant.VectorIndexDimensions())
	require.InDelta(t, 0.1, firstTenant.GetDefaultMinSimilarity(), 1e-9)

	// Persisted index state is retained for the next build to validate.
	persisted := filepath.Join(db.config.Database.DataDir, "search", tenant, "marker")
	require.NoError(t, os.MkdirAll(filepath.Dir(persisted), 0o755))
	require.NoError(t, os.WriteFile(persisted, []byte("kept"), 0o600))

	resolver.mu.Lock()
	resolver.dims = 5
	resolver.minSim = 0.25
	resolver.mu.Unlock()

	db.ResetSearchServicesForConfig(defaultName, tenant)
	require.FileExists(t, persisted, "configuration reset must retain persisted search state")

	recreatedDefault, err := db.GetOrCreateSearchService(defaultName, nil)
	require.NoError(t, err)
	require.NotSame(t, firstDefault, recreatedDefault)
	require.Equal(t, 5, recreatedDefault.VectorIndexDimensions())
	require.InDelta(t, 0.25, recreatedDefault.GetDefaultMinSimilarity(), 1e-9)

	recreatedTenant, err := db.GetOrCreateSearchService(tenant, nil)
	require.NoError(t, err)
	require.NotSame(t, firstTenant, recreatedTenant)
	require.Equal(t, 5, recreatedTenant.VectorIndexDimensions())
	require.InDelta(t, 0.25, recreatedTenant.GetDefaultMinSimilarity(), 1e-9)
}
