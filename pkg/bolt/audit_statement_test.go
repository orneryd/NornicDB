package bolt

import (
	"bytes"
	"net"
	"testing"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/stretchr/testify/require"
)

func TestBoltRunWritesStatementAudit(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close(); _ = clientConn.Close() })
	var output bytes.Buffer
	session := newTestSession(serverConn, &mockExecutor{})
	session.server.config.AuditLogger = audit.NewLoggerWithWriter(&output, audit.Config{Enabled: true})
	session.authenticated = true
	session.authResult = &BoltAuthResult{Authenticated: true, PrincipalID: "sub-reader", Username: "reader", Roles: []string{"viewer"}}
	done := make(chan error, 1)
	go func() { done <- session.handleRun(buildRunMessageData("RETURN 'secret-literal' AS value", nil, nil)) }()
	_, err := AssertSuccess(t, clientConn)
	require.NoError(t, err)
	require.NoError(t, <-done)
	require.Contains(t, output.String(), `"type":"DATA_READ"`)
	require.Contains(t, output.String(), `"username":"reader"`)
	require.Contains(t, output.String(), `"protocol":"bolt"`)
	require.NotContains(t, output.String(), "secret-literal")
}
