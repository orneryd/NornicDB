package server

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/stretchr/testify/require"
)

func TestAuditTrailRecordsAuthenticatedHTTPAdmission(t *testing.T) {
	s, authenticator := setupTestServer(t)
	var output bytes.Buffer
	s.SetAuditLogger(audit.NewLoggerWithWriter(&output, audit.Config{Enabled: true}))
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	response := makeRequest(t, s, http.MethodGet, "/status", nil, token)
	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, output.String(), `"type":"HTTP_ACCESS"`)
	require.Contains(t, output.String(), `"username":"admin"`)
	require.Contains(t, output.String(), `"request_path":"/status"`)

	response = makeRequest(t, s, http.MethodGet, "/status", nil, "")
	require.Equal(t, http.StatusUnauthorized, response.Code)
	require.Contains(t, output.String(), `"type":"ACCESS_DENIED"`)
}
