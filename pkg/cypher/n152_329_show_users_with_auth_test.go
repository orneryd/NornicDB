package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

// TestN152329ShowUsersWithAuth proves SHOW USER[S] WITH AUTH is admitted and
// answered under both parsers through the public executor path, with the
// provider listings, ALTER USER/RENAME lifecycle, SHOW USERS control and the
// provider-required refusal of the report reproduction. The ANTLR grammar does
// not model SHOW USER[S] WITH AUTH; admission must treat it as a NornicDB
// extension exactly as the default parser does, keeping the existing
// fine-grained administration semantics.
func TestN152329ShowUsersWithAuth(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		fixture := newSecurityDirectoryContractFixture(t)
		ctx := WithRequestIdentity(
			auth.WithFineGrainedRequest(t.Context(), fixture.admin),
			&RequestIdentity{Users: func() []UserListing {
				return UserListingsFromAuth(fixture.users.ListUsers())
			}},
		)
		run := func(statement string) (*ExecuteResult, error) {
			t.Helper()
			return fixture.executor.Execute(ctx, statement, nil)
		}
		mustRun := func(statement string) *ExecuteResult {
			t.Helper()
			result, err := run(statement)
			require.NoError(t, err, statement)
			return result
		}

		mustRun("CREATE USER analyst SET AUTH 'oidc-work' { SET ID 'employee-12' }")
		const usersWithAuth = "SHOW USERS WITH AUTH YIELD user, provider, auth WHERE user = 'analyst'"
		result := mustRun(usersWithAuth)
		require.Equal(t, []string{"user", "provider", "auth"}, result.Columns)
		require.Equal(t, [][]any{{
			"analyst", "oidc-work", map[string]any{"id": "employee-12"},
		}}, result.Rows)

		// Control: the plain SHOW USERS command retains its existing answer.
		control := mustRun("SHOW USERS YIELD user WHERE user = 'analyst'")
		require.Equal(t, []string{"user"}, control.Columns)
		require.Equal(t, [][]any{{"analyst"}}, control.Rows)

		// Negative path: a user cannot lose every authentication provider.
		_, err := run("ALTER USER analyst REMOVE ALL AUTH")
		require.ErrorIs(t, err, auth.ErrFineGrainedProviderRequired)

		mustRun("ALTER USER analyst REMOVE AUTH 'oidc-work' SET AUTH 'oidc-next' { SET ID 'profile-3' }")
		result = mustRun(usersWithAuth)
		require.Equal(t, [][]any{{
			"analyst", "oidc-next", map[string]any{"id": "profile-3"},
		}}, result.Rows)

		mustRun("RENAME USER analyst TO analyst_new")
		result = mustRun("SHOW USER WITH AUTH YIELD user, provider WHERE user = 'analyst_new'")
		require.Equal(t, []string{"user", "provider"}, result.Columns)
		require.Equal(t, [][]any{{"analyst_new", "oidc-next"}}, result.Rows)

		result = mustRun("SHOW USERS WITH AUTH")
		require.Equal(t, []string{
			"user", "roles", "passwordChangeRequired", "suspended", "home", "provider", "auth",
		}, result.Columns)
		require.Equal(t, [][]any{{
			"analyst_new", []string{"public"}, nil, false, nil, "oidc-next", map[string]any{"id": "profile-3"},
		}}, result.Rows)
		restricted := *fixture.admin
		restricted.Access = auth.FineGrainedAccess{}
		limited := auth.WithFineGrainedRequest(ctx, &restricted)
		for _, query := range []string{"SHOW USERS WITH AUTH", "SHOW USER WITH AUTH YIELD user, provider"} {
			_, err := fixture.executor.Execute(limited, query, nil)
			require.ErrorIs(t, err, auth.ErrFineGrainedForbidden, query)
		}
	})
}
