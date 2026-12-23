package auth

import (
	"context"
	"sync/atomic"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// revisionBumpEngine simulates an unrelated committed system write after a
// role scan. The roles and policy themselves remain unchanged.
type revisionBumpEngine struct {
	storage.Engine
	reads  atomic.Int32
	onBump func()
}

func (e *revisionBumpEngine) GraphMutationVersion() (uint64, bool) {
	call := e.reads.Add(1)
	if call == 3 && e.onBump != nil {
		e.onBump()
	}
	if call >= 3 {
		return 1, true
	}
	return 0, true
}

func TestFineGrainedAdmissionRechecksRevokedPolicyAfterRetry(t *testing.T) {
	ctx := t.Context()
	system := newSystemEngine(t)
	owner := NewRoleStore(system)
	require.NoError(t, owner.CreateRole(ctx, "operator"))
	granted := FineGrainedCatalog{
		Definitions: []FineGrainedEntitlement{{ID: "retry", Action: "embedding.failures.retry",
			Scope: FineGrainedScope{Kind: FineGrainedDatabase, DatabaseID: "nornic"}}},
		Assignments: map[string][]string{"operator": {"retry"}},
	}
	require.NoError(t, owner.ReplaceFineGrainedCatalog(ctx, "", fgacTestActions, granted))
	_, revision, err := owner.ReadFineGrainedCatalog(ctx)
	require.NoError(t, err)
	engine := &revisionBumpEngine{Engine: system}
	engine.onBump = func() {
		require.NoError(t, owner.ReplaceFineGrainedCatalog(ctx, revision, fgacTestActions, FineGrainedCatalog{}))
	}
	roles := NewRoleStore(engine)
	runtime := NewFineGrainedRuntime(roles, fgacTestActions,
		func(name string) string { return name }, func() string { return "nornic" })
	admitted, err := runtime.Admit(ctx, []string{"operator"})
	require.NoError(t, err)
	require.False(t, admitted.AllowsDatabase("embedding.failures.retry", "nornic", ""))
}

func TestFineGrainedUserRefreshRetriesUnrelatedRevisionChange(t *testing.T) {
	ctx := t.Context()
	system := newSystemEngine(t)
	config := DefaultAuthConfig()
	config.JWTSecret = []byte("fgac-retry-test-signing-key-32bytes")
	users, err := NewAuthenticator(config, system)
	require.NoError(t, err)
	engine := &revisionBumpEngine{Engine: system}
	users.fgacUsers = &fineGrainedUsers{provider: engine}
	require.NoError(t, users.refreshFineGrainedUsers(ctx))
	require.GreaterOrEqual(t, engine.reads.Load(), int32(5))
}

func TestFineGrainedAdmissionRetriesUnrelatedRevisionChange(t *testing.T) {
	base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	engine := &revisionBumpEngine{Engine: base}
	roles := NewRoleStore(engine)
	request := NewFineGrainedRuntime(roles, fgacTestActions,
		func(name string) string { return name }, func() string { return "nornic" })
	admitted, err := request.Admit(context.Background(), []string{"admin"})
	require.NoError(t, err)
	require.NotNil(t, admitted)
	require.GreaterOrEqual(t, engine.reads.Load(), int32(4))
}
