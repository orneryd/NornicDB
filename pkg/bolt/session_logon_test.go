package bolt

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/stretchr/testify/require"
)

func TestBolt51PooledDriver(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	accounts, adapter, fixture := boltAccountFixture(t)
	for name, role := range map[string]auth.Role{"bob": auth.RoleViewer, "alice": auth.RoleAdmin} {
		_, err := accounts.CreateUser(ctx, name, "password123", []auth.Role{role})
		require.NoError(t, err)
	}
	cfg := DefaultConfig()
	cfg.Authenticator = adapter
	cfg.RequireAuth = true
	server := New(cfg, &mockExecutor{executeFunc: func(ctx context.Context, query string, params map[string]any) (*QueryResult, error) {
		return &QueryResult{Columns: []string{"principal"}, Rows: [][]any{{cypher.GetAuthenticatedPrincipalFromContext(ctx)}}}, nil
	}})
	server.SetResolvedAccessResolver(fixture.resolvedAccessResolver)
	server.SetDatabaseAccessModeResolver(func(roles []string) auth.DatabaseAccessMode {
		return auth.NewAllowlistDatabaseAccessMode(map[string][]string{"admin": {"nornic", "private"}, "viewer": {"nornic"}}, roles)
	})
	port := serveBoltIntegrationServer(t, server)
	alice := neo4j.BasicAuth("alice", "password123", "")
	driver, err := neo4j.NewDriverWithContext(fmt.Sprintf("bolt://127.0.0.1:%d", port), alice, func(cfg *neo4j.Config) { cfg.MaxConnectionPoolSize = 1 })
	require.NoError(t, err)
	defer driver.Close(ctx)
	var id string
	for _, name := range []string{"alice", "bob", "alice"} {
		token := neo4j.BasicAuth(name, "password123", "")
		session := driver.NewSession(ctx, neo4j.SessionConfig{Auth: &token})
		result, err := session.Run(ctx, "RETURN 1", nil)
		require.NoError(t, err)
		record, err := result.Single(ctx)
		require.NoError(t, err)
		want, err := adapter.Authenticate("basic", name, "password123")
		require.NoError(t, err)
		require.Equal(t, []any{want.PrincipalID}, record.Values)
		require.NoError(t, session.Close(ctx))
		listings := server.ConnectionListings()
		require.Len(t, listings, 1)
		require.Equal(t, name, listings[0].Username)
		if id == "" {
			id = listings[0].ConnectionID
			require.NotEmpty(t, id)
		}
		require.Equal(t, id, listings[0].ConnectionID)
	}
	// A viewer reusing the admin socket cannot use its private database.
	viewer := neo4j.BasicAuth("bob", "password123", "")
	restricted := driver.NewSession(ctx, neo4j.SessionConfig{DatabaseName: "private", Auth: &viewer})
	_, err = restricted.Run(ctx, "RETURN 1", nil)
	var denied *neo4j.Neo4jError
	require.ErrorAs(t, err, &denied)
	require.Equal(t, "Neo.ClientError.Security.Forbidden", denied.Code)
	require.NoError(t, restricted.Close(ctx))
	bad := neo4j.BasicAuth("bob", "wrong-password", "")
	err = driver.VerifyAuthentication(ctx, &bad)
	require.Error(t, err)
	var invalid *neo4j.InvalidAuthenticationError
	require.ErrorAs(t, err, &invalid)
}

func TestBolt51LogoffReleasesIdentityAndDatabase(t *testing.T) {
	accounts, _, server := boltAccountFixture(t)
	_, err := accounts.CreateUser(t.Context(), "alice", "password123", []auth.Role{auth.RoleAdmin})
	require.NoError(t, err)
	_, err = accounts.CreateUser(t.Context(), "bob", "password123", []auth.Role{auth.RoleViewer})
	require.NoError(t, err)
	login, _, err := accounts.Authenticate(t.Context(), "alice", "password123", "", "")
	require.NoError(t, err)
	var acquired, released []string
	server.SetDatabaseConnectionAdmission(nil, func(db string) error { acquired = append(acquired, db); return nil }, func(db string) { released = append(released, db) })
	var out bytes.Buffer
	s := &Session{version: BoltV5_1, server: server, writer: bufio.NewWriter(&out)}
	send := func(kind byte, fields map[string]string, want byte) error {
		out.Reset()
		var data []byte
		if fields != nil {
			data = BuildHelloMessage(fields)[2:]
		}
		err := s.dispatchMessage(kind, data)
		require.Greater(t, out.Len(), 3)
		require.Equal(t, want, out.Bytes()[3])
		return err
	}
	require.NoError(t, send(MsgHello, map[string]string{"user_agent": "pool"}, MsgSuccess))
	require.False(t, s.authenticated)
	require.NoError(t, send(MsgLogon, map[string]string{"scheme": "bearer", "credentials": login.AccessToken, "db": "one"}, MsgSuccess))
	require.Equal(t, "alice", s.requestIdentity().User.Name)
	require.NotEmpty(t, s.forwardedAuthHeader)
	s.implicitBearer = login.AccessToken
	s.lastTxSequence = 17
	s.lastQueryDatabase = "one"
	require.NoError(t, send(MsgLogoff, nil, MsgSuccess))
	require.False(t, s.authenticated)
	require.Nil(t, s.authResult)
	require.Nil(t, s.identity)
	require.Empty(t, s.forwardedAuthHeader)
	require.Empty(t, s.implicitBearer)
	require.Empty(t, s.lastQueryDatabase)
	require.Zero(t, s.lastTxSequence)
	require.Empty(t, s.database)
	require.Equal(t, []string{"one"}, released)
	bob := map[string]string{"scheme": "basic", "principal": "bob", "credentials": "password123", "db": "two"}
	require.NoError(t, send(MsgLogon, bob, MsgSuccess))
	require.Equal(t, "bob", s.requestIdentity().User.Name)
	require.Equal(t, []string{"viewer"}, s.requestIdentity().User.Roles)
	require.Empty(t, s.forwardedAuthHeader)
	require.Equal(t, "two", s.database)
	require.Equal(t, []string{"one", "two"}, acquired)
	require.NoError(t, send(MsgLogoff, nil, MsgSuccess))
	require.NoError(t, accounts.ChangeUserState(t.Context(), "bob", auth.UserDisable))
	require.ErrorIs(t, send(MsgLogon, bob, MsgFailure), io.EOF)
	require.Nil(t, s.authResult)
	require.False(t, s.authenticated)
	require.Empty(t, s.admittedDatabase)
	require.Equal(t, acquired, released)
}

func TestBolt51RejectsInvalidTransitions(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		hello, ready, tx, stream bool
		kind                     byte
		data                     []byte
	}{
		{"logon before hello", false, false, false, false, MsgLogon, []byte{0xa0}},
		{"credentials in hello", false, false, false, false, MsgHello, BuildHelloMessage(map[string]string{"scheme": "basic"})[2:]},
		{"run before logon", true, false, false, false, MsgRun, nil},
		{"logoff before logon", true, false, false, false, MsgLogoff, nil},
		{"trailing bytes", true, false, false, false, MsgLogon, []byte{0xa0, 0xa0}},
		{"bad credential", true, false, false, false, MsgLogon, buildHelloMessageWithPatchBolt(map[string]any{"credentials": true})[2:]},
		{"repeat hello", true, true, false, false, MsgHello, []byte{0xa0}},
		{"repeat logon", true, true, false, false, MsgLogon, []byte{0xa0}},
		{"open transaction", true, true, true, false, MsgLogoff, nil},
		{"open stream", true, true, false, true, MsgLogoff, nil},
		{"logoff with fields", true, true, false, false, MsgLogoff, []byte{0xa0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			s := &Session{version: BoltV5_1, server: &Server{config: DefaultConfig()}, writer: bufio.NewWriter(&out), helloReceived: tc.hello, authenticated: tc.ready, inTransaction: tc.tx}
			if tc.stream {
				s.lastResult = &QueryResult{}
			}
			require.ErrorIs(t, s.dispatchMessage(tc.kind, tc.data), io.EOF)
			require.Equal(t, MsgFailure, out.Bytes()[3])
		})
	}
}

func TestBolt51AuthenticationFraming(t *testing.T) {
	for _, raw := range [][]byte{{0xB0, MsgLogon, 0xA0}, {0xB1, MsgLogoff}, {0xB2, MsgHello, 0xA0}} {
		framed := append([]byte{0, byte(len(raw))}, raw...)
		framed = append(framed, 0, 0)
		s := &Session{version: BoltV5_1, reader: bufio.NewReader(bytes.NewReader(framed))}
		msg, _, err := s.readWireMessage(nil)
		require.Error(t, err)
		require.Nil(t, msg)
	}
}
