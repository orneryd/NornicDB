package server

import (
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Exercise the documented requests and the obsolete forms that used to
// send clients to the wrong routes.
func TestDocumentedEndpointsMatchRouterAndDocs(t *testing.T) {
	server, authenticator := setupTestServer(t)
	token := getAuthToken(t, authenticator, "admin")
	createDatabase(t, server, "tenant_a", token)
	for _, tc := range []struct {
		method, path string
		body         map[string]any
		status       int
	}{
		{http.MethodGet, "/gdpr/export", nil, http.StatusMethodNotAllowed},
		{http.MethodDelete, "/nornicdb/gdpr/export", nil, http.StatusNotFound},
		{http.MethodDelete, "/gdpr/delete", nil, http.StatusMethodNotAllowed},
		{http.MethodGet, "/db/tenant_a/stats", nil, http.StatusNotFound},
		{http.MethodPost, "/gdpr/export", map[string]any{"user_id": "admin", "format": "json"}, http.StatusOK},
		{http.MethodPost, "/gdpr/delete", map[string]any{"user_id": "nobody", "confirm": true}, http.StatusOK},
		{http.MethodGet, "/db/tenant_a", nil, http.StatusOK},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			resp := makeRequest(t, server, tc.method, tc.path, tc.body, "Bearer "+token)
			require.Equal(t, tc.status, resp.Code, "%s", resp.Body.String())
			if tc.path == "/db/tenant_a" {
				require.Contains(t, resp.Body.String(), `"nodeCount"`)
				require.Contains(t, resp.Body.String(), `"edgeCount"`)
			}
		})
	}

	t.Run("viewer can only export own data", func(t *testing.T) {
		reader := getAuthToken(t, authenticator, "reader")
		claims, err := authenticator.ValidateToken(reader)
		require.NoError(t, err)
		require.NotEmpty(t, claims.Sub)
		request := map[string]any{"user_id": claims.Sub, "format": "json"}
		resp := makeRequest(t, server, http.MethodPost, "/gdpr/export", request, "Bearer "+reader)
		require.Equal(t, http.StatusOK, resp.Code, "%s", resp.Body.String())
		request["user_id"] = "another-subject"
		resp = makeRequest(t, server, http.MethodPost, "/gdpr/export", request, "Bearer "+reader)
		require.Equal(t, http.StatusForbidden, resp.Code)
		resp = makeRequest(t, server, http.MethodPost, "/gdpr/delete", map[string]any{"user_id": claims.Sub, "confirm": true}, "Bearer "+reader)
		require.Equal(t, http.StatusForbidden, resp.Code)
	})

	t.Run("documented endpoints match runtime routes", func(t *testing.T) {
		openapi := readDocumentationFile(t, "docs/api-reference/openapi.md")
		require.Contains(t, openapi, "`POST /gdpr/export`")
		require.NotContains(t, openapi, "GET /gdpr/export")

		rbac := readDocumentationFile(t, "docs/compliance/rbac.md")
		require.Contains(t, rbac, "| `POST /gdpr/export` | read |")
		require.Contains(t, rbac, "| `POST /gdpr/delete` | delete |")
		require.NotContains(t, rbac, "DELETE /nornicdb/gdpr/*")

		multiDB := readDocumentationFile(t, "docs/architecture/multi-db-implementation-spec.md")
		require.Contains(t, multiDB, "GET /db/tenant_a\n")
		require.NotContains(t, multiDB, "/db/tenant_a/stats")
	})
}

// readDocumentationFile reads a repository documentation file relative to the
// pkg/server test working directory.
func readDocumentationFile(t *testing.T, relativePath string) string {
	t.Helper()
	content, err := os.ReadFile("../../" + relativePath)
	require.NoError(t, err, "reading %s", relativePath)
	return strings.ReplaceAll(string(content), "\r\n", "\n")
}
