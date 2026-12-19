package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

func TestLogoutRevokesPresentedBearer(t *testing.T) {
	server, authenticator := setupTestServer(t)
	first := getAuthToken(t, authenticator, "admin")
	second := getAuthToken(t, authenticator, "admin")
	require.Equal(t, http.StatusOK, makeRequest(t, server, "GET", "/auth/me", nil, "Bearer "+first).Code)
	require.Equal(t, http.StatusOK, makeRequest(t, server, "GET", "/mcp/tools/list", nil, "Bearer "+first).Code)
	logout := makeRequest(t, server, "POST", "/auth/logout", nil, "Bearer "+first)
	require.Equal(t, http.StatusOK, logout.Code)
	require.Equal(t, http.StatusUnauthorized, makeRequest(t, server, "GET", "/auth/me", nil, "Bearer "+first).Code)
	require.Equal(t, http.StatusUnauthorized, makeRequest(t, server, "GET", "/mcp/tools/list", nil, "Bearer "+first).Code)
	require.Equal(t, http.StatusOK, makeRequest(t, server, "GET", "/auth/me", nil, "Bearer "+second).Code)
	var receipt struct {
		Receipt auth.RevocationReceipt `json:"receipt"`
	}
	require.NoError(t, json.Unmarshal(logout.Body.Bytes(), &receipt))
	require.NotEmpty(t, receipt.Receipt.ID)
	require.NotContains(t, logout.Body.String(), first)
	require.Equal(t, "token", receipt.Receipt.Scope)
	require.Len(t, logout.Result().Cookies(), 1)
	require.Negative(t, logout.Result().Cookies()[0].MaxAge)
	repeat := makeRequest(t, server, "POST", "/auth/logout", nil, "Bearer "+first)
	require.Equal(t, http.StatusOK, repeat.Code)
	require.JSONEq(t, logout.Body.String(), repeat.Body.String())

	cluster, err := authenticator.GenerateClusterToken("node-a", auth.RoleAdmin)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, makeRequest(t, server, "POST", "/auth/logout", nil, "Bearer "+cluster).Code)
	_, err = authenticator.ValidateToken(cluster)
	require.NoError(t, err)

}

func TestLogoutRevokesSessionCookieWithBasicAuthorization(t *testing.T) {
	server, authenticator := setupTestServer(t)
	token := getAuthToken(t, authenticator, "admin")
	require.Equal(t, http.StatusOK, makeRequest(t, server, "GET", "/auth/me", nil, "Bearer "+token).Code)

	req := httptest.NewRequest(http.MethodPost, "/auth/logout", nil)
	req.AddCookie(&http.Cookie{Name: "nornicdb_token", Value: token})
	req.Header.Set("Authorization", basicAuthorization("admin"))
	rec := httptest.NewRecorder()
	server.buildRouter().ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var response struct {
		Receipt *auth.RevocationReceipt `json:"receipt"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
	require.NotNil(t, response.Receipt)
	require.NotEmpty(t, response.Receipt.ID)
	require.Equal(t, "token", response.Receipt.Scope)
	require.NotContains(t, rec.Body.String(), token)
	cookies := rec.Result().Cookies()
	require.Len(t, cookies, 1)
	require.Equal(t, "nornicdb_token", cookies[0].Name)
	require.Negative(t, cookies[0].MaxAge)

	require.Equal(t, http.StatusUnauthorized, makeRequest(t, server, "GET", "/auth/me", nil, "Bearer "+token).Code)
	cookieCheck := httptest.NewRequest(http.MethodGet, "/auth/me", nil)
	cookieCheck.AddCookie(&http.Cookie{Name: "nornicdb_token", Value: token})
	cookieRec := httptest.NewRecorder()
	server.buildRouter().ServeHTTP(cookieRec, cookieCheck)
	require.Equal(t, http.StatusUnauthorized, cookieRec.Code)
}

func TestAccountJWTRotationRoutes(t *testing.T) {
	server, authenticator := setupTestServer(t)
	admin := "Bearer " + getAuthToken(t, authenticator, "admin")
	reader := "Bearer " + getAuthToken(t, authenticator, "reader")
	readerSession := "Bearer " + getAuthToken(t, authenticator, "reader")
	resp := makeRequest(t, server, "POST", "/auth/api-token", map[string]string{"expires_in": "1h"}, reader)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	var api struct {
		Token string `json:"token"`
	}
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &api))
	require.NotEmpty(t, api.Token)
	assertMe := func(token string, status int) {
		t.Helper()
		require.Equal(t, status, makeRequest(t, server, "GET", "/auth/me", nil, token).Code)
	}
	assertMe("Bearer "+api.Token, http.StatusOK)
	resp = makeRequest(t, server, "POST", "/auth/users/admin/token/rotate", nil, reader)
	require.Equal(t, http.StatusForbidden, resp.Code)
	resp = makeRequest(t, server, "POST", "/auth/users/reader/token/rotate", nil, admin)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	assertMe(admin, http.StatusOK)
	for _, token := range []string{reader, readerSession, "Bearer " + api.Token} {
		assertMe(token, http.StatusUnauthorized)
	}
	reader = "Bearer " + getAuthToken(t, authenticator, "reader")
	assertMe(reader, http.StatusOK)
	resp = makeRequest(t, server, "POST", "/auth/token/rotate", nil, reader)
	require.Equal(t, http.StatusOK, resp.Code)
	assertMe(reader, http.StatusUnauthorized)
	assertMe(admin, http.StatusOK)
}
