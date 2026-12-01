package bolt

import (
	"net"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

func TestBoltBearerRevocationStopsAnAuthenticatedSession(t *testing.T) {
	authenticator, adapter, server := boltAccountFixture(t)
	ctx := t.Context()
	user, err := authenticator.CreateUser(ctx, "bob", "password123", []auth.Role{auth.RoleAdmin})
	require.NoError(t, err)
	for _, scope := range []string{"token", "account"} {
		t.Run(scope, func(t *testing.T) {
			login, _, err := authenticator.Authenticate(ctx, user.Username, "password123", "", "")
			require.NoError(t, err)
			result, err := adapter.Authenticate("bearer", "", login.AccessToken)
			require.NoError(t, err)

			serverConn, clientConn := net.Pipe()
			defer serverConn.Close()
			defer clientConn.Close()
			require.NoError(t, clientConn.SetDeadline(time.Now().Add(10*time.Second)))
			session := newTestSession(serverConn, &mockExecutor{})
			session.server, session.authResult, session.authenticated = server, result, true
			if scope == "account" {
				claims, err := authenticator.ValidateToken(login.AccessToken)
				require.NoError(t, err)
				_, _, err = authenticator.RotateAccountJWT(ctx, claims, user.Username, "", "")
				require.NoError(t, err)
			} else {
				_, _, _, err = authenticator.RevokeToken(ctx, login.AccessToken)
				require.NoError(t, err)
			}
			done := make(chan error, 1)
			go func() {
				done <- session.dispatchMessage(MsgRun, buildRunMessageData("RETURN 1", nil, nil))
			}()
			code, _, err := AssertFailure(t, clientConn)
			require.NoError(t, err)
			require.Equal(t, "Neo.ClientError.Security.Unauthorized", code)
			require.NoError(t, <-done)
			_, err = adapter.Authenticate("bearer", "", login.AccessToken)
			require.Error(t, err)
		})
	}
}
