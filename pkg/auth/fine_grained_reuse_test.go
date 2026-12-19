package auth

import (
	"fmt"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
)

func reusePolicyFixture(t testing.TB, n int) (*FineGrainedRuntime, *RoleStore) {
	t.Helper()
	base := storage.NewMemoryEngine()
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	owner := NewRoleStore(storage.NewNamespacedEngine(base, "system"))
	ctx := t.Context()
	require.NoError(t, owner.CreateRole(ctx, "operator"))
	catalog := FineGrainedCatalog{Assignments: map[string][]string{}}
	for i := range n {
		id := fmt.Sprintf("rule-%d", i)
		catalog.Definitions = append(catalog.Definitions, FineGrainedEntitlement{ID: id, Action: "embedding.failures.retry", Scope: FineGrainedScope{Kind: FineGrainedDatabase, DatabaseID: fmt.Sprintf("db%d", i)}})
		catalog.Assignments["operator"] = append(catalog.Assignments["operator"], id)
	}
	require.NoError(t, owner.ReplaceFineGrainedCatalog(ctx, "", fgacTestActions, catalog))
	return NewFineGrainedRuntime(owner, fgacTestActions, func(name string) string { return name }, func() string { return "db0" }), owner
}

func BenchmarkFineGrainedReuse(b *testing.B) {
	runtime, _ := reusePolicyFixture(b, 170)
	ctx := b.Context()
	roles := []string{"operator"}
	initial, err := runtime.Admit(ctx, roles)
	require.NoError(b, err)
	want, err := initial.AccessHash()
	require.NoError(b, err)
	for _, hash := range []bool{false, true} {
		b.Run(fmt.Sprint("hash=", hash), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				req, err := runtime.Admit(ctx, roles)
				if err != nil {
					b.Fatal(err)
				}
				if hash {
					if got, err := req.AccessHash(); err != nil || got != want {
						b.Fatal("wrong grant identity", err)
					}
				}
			}
		})
	}
}

func TestFineGrainedReuseBoundaries(t *testing.T) {
	rt, owner := reusePolicyFixture(t, 170)
	ctx := t.Context()
	roles := []string{"operator"}
	first, err := rt.Admit(ctx, roles)
	require.NoError(t, err)
	want, err := first.computeAccessHash()
	require.NoError(t, err)
	same, err := rt.Admit(ctx, roles)
	require.NoError(t, err)
	require.NotNil(t, first.Access.ruleHash)
	require.Same(t, first.Access.ruleHash, same.Access.ruleHash)
	check := func(req *FineGrainedRequest, match bool) {
		t.Helper()
		expected, err := req.computeAccessHash()
		require.NoError(t, err)
		actual, err := req.AccessHash()
		require.NoError(t, err)
		require.Equal(t, expected, actual)
		require.Equal(t, match, want == actual)
	}
	check(same, true)
	derived := *first
	derived.Access.boostedDatabase = "db0"
	check(&derived, false)
	tagged := *first
	tagged.Access.nativeABAC = true
	tagged.Access.nativeTags = []string{"category"}
	check(&tagged, false)
	check(first, true)

	// Keep the old request alive while switching role sets and replacing the catalog.
	other, err := rt.Admit(ctx, nil)
	require.NoError(t, err)
	check(other, false)
	require.False(t, other.AllowsDatabase("embedding.failures.retry", "db0", ""))
	require.True(t, first.AllowsDatabase("embedding.failures.retry", "db0", ""))
	_, revision, err := owner.ReadFineGrainedCatalog(ctx)
	require.NoError(t, err)
	require.NoError(t, owner.ReplaceFineGrainedCatalog(ctx, revision, fgacTestActions, FineGrainedCatalog{}))
	latest, err := rt.Admit(ctx, roles)
	require.NoError(t, err)
	require.False(t, latest.AllowsDatabase("embedding.failures.retry", "db0", ""))
	check(latest, false)
	check(first, true)

	require.NoError(t, owner.storage.DeleteNode(ctx, fineGrainedCatalogID))
	_, err = rt.Admit(ctx, roles)
	require.NoError(t, err)
	_, err = owner.storage.CreateNode(ctx, &storage.Node{ID: fineGrainedCatalogID, Labels: []string{"Catalog"}, Properties: map[string]any{"catalog": ""}})
	require.NoError(t, err)
	_, err = rt.Admit(ctx, roles)
	require.ErrorIs(t, err, ErrInvalidFineGrainedPolicy)
}

func TestFineGrainedReuseConcurrent(t *testing.T) {
	rt, _ := reusePolicyFixture(t, 20)
	ctx := t.Context()
	done := make(chan error, 8)
	for i := range 8 {
		go func() {
			var roles []string
			if i%2 == 0 {
				roles = []string{"operator"}
			}
			for range 30 {
				req, err := rt.Admit(ctx, roles)
				if err != nil {
					done <- err
					return
				}
				got, err := req.AccessHash()
				if err != nil {
					done <- err
					return
				}
				want, err := req.computeAccessHash()
				if err != nil || got != want || req.AllowsDatabase("embedding.failures.retry", "db0", "") != (i%2 == 0) {
					done <- fmt.Errorf("incorrect access for %v", roles)
					return
				}
			}
			done <- nil
		}()
	}
	for range 8 {
		require.NoError(t, <-done)
	}
}
