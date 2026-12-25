package server

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

func TestRoleGrantCannotBorrowAnotherRolesAllowlist(t *testing.T) {
	ctx := context.Background()
	server, users := setupTestServer(t)
	system, err := server.dbManager.GetStorage("system")
	require.NoError(t, err)
	server.roleStore = auth.NewRoleStore(system)
	server.allowlistStore = auth.NewAllowlistStore(system)
	require.NoError(t, server.allowlistStore.Load(ctx))
	server.privilegesStore = auth.NewPrivilegesStore(system)
	server.roleEntitlementsStore = auth.NewRoleEntitlementsStore(system)
	for _, role := range []string{"etl", "auditor"} {
		require.NoError(t, server.roleStore.CreateRole(ctx, role))
	}
	require.NoError(t, server.allowlistStore.SaveRoleDatabases(ctx, "etl", []string{"system"}))
	require.NoError(t, server.allowlistStore.SaveRoleDatabases(ctx, "auditor", []string{"nornic"}))
	require.NoError(t, server.roleEntitlementsStore.Set(ctx, "etl", []string{"read", "write"}))
	require.NoError(t, server.roleEntitlementsStore.Set(ctx, "auditor", []string{"read"}))
	require.Equal(t, auth.ResolvedAccess{Read: true}, server.GetResolvedAccessForRoles([]string{"etl", "auditor"}, "nornic"), "a missing database privilege entry must not allow a disallowed role to write")
	require.NoError(t, server.privilegesStore.SavePrivilege(ctx, "auditor", "nornic", true, false))
	for _, roles := range [][]auth.Role{{"etl", "auditor"}, {"auditor", "etl"}} {
		user := "user" + string(roles[0])
		_, err := users.CreateUser(ctx, user, "password123", roles)
		require.NoError(t, err)
		access := server.GetResolvedAccessForRoles([]string{string(roles[0]), string(roles[1])}, "nornic")
		require.Equal(t, auth.ResolvedAccess{Read: true}, access)
		require.Equal(t, "Neo.ClientError.Security.Forbidden", txErrorCode(t, server, "nornic", getAuthToken(t, users, user), "CREATE (:BorrowedWrite)"))
	}
}
