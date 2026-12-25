package server

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeServerOAuthProvider is a deterministic identity provider for the HTTP
// OAuth sign-in workflow. The test decides when the provider withdraws the
// user, so no external network or clock waiting is involved.
type fakeServerOAuthProvider struct {
	mu            sync.Mutex
	accessToken   string
	expiresIn     int64
	userWithdrawn bool
}

func (p *fakeServerOAuthProvider) serve(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/oauth2/v1/token":
		if err := r.ParseForm(); err != nil {
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.PostForm.Get("grant_type") != "authorization_code" && r.PostForm.Get("grant_type") != "refresh_token" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		p.mu.Lock()
		withdrawn := p.userWithdrawn
		accessToken, expiresIn := p.accessToken, p.expiresIn
		p.mu.Unlock()
		if withdrawn || r.PostForm.Get("grant_type") == "refresh_token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = fmt.Fprint(w, `{"error":"invalid_grant"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": accessToken, "token_type": "Bearer", "expires_in": expiresIn,
		})
	case "/oauth2/v1/userinfo":
		p.mu.Lock()
		withdrawn := p.userWithdrawn
		p.mu.Unlock()
		if withdrawn || r.Header.Get("Authorization") != "Bearer "+p.accessToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"sub":"subject-1","preferred_username":"oauthuser","email":"oauthuser@example.invalid","roles":["admin"]}`)
	default:
		http.NotFound(w, r)
	}
}

func (p *fakeServerOAuthProvider) withdrawUser() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.userWithdrawn = true
}

// signInThroughHTTPOAuth drives the published redirect and callback routes and
// returns the browser session token NornicDB issued.
func signInThroughHTTPOAuth(t *testing.T, router http.Handler) string {
	t.Helper()
	callback := oauthCallback(t, router, "authorization-code")
	require.Equal(t, http.StatusFound, callback.Code, callback.Body.String())
	token := oauthSessionCookie(callback)
	require.NotEmpty(t, token, "OAuth callback did not set the session cookie: %v", callback.Result().Cookies())
	return token
}

func oauthSessionCookie(callback *httptest.ResponseRecorder) string {
	for _, cookie := range callback.Result().Cookies() {
		if cookie.Name == "nornicdb_token" {
			return cookie.Value
		}
	}
	return ""
}

// oauthCallback answers a browser's return from the provider with this
// authorization code.
func oauthCallback(t *testing.T, router http.Handler, code string) *httptest.ResponseRecorder {
	t.Helper()
	request := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		return response
	}
	redirect := request("/auth/oauth/redirect")
	require.Equal(t, http.StatusFound, redirect.Code, redirect.Body.String())
	location, err := url.Parse(redirect.Header().Get("Location"))
	require.NoError(t, err)
	state := location.Query().Get("state")
	require.NotEmpty(t, state)

	callbackRequest := httptest.NewRequest(http.MethodGet, "/auth/oauth/callback?code="+url.QueryEscape(code)+"&state="+url.QueryEscape(state), nil)
	for _, cookie := range redirect.Result().Cookies() {
		callbackRequest.AddCookie(cookie)
	}
	callback := httptest.NewRecorder()
	router.ServeHTTP(callback, callbackRequest)
	return callback
}

func decodeSessionTokenClaims(t *testing.T, token string) (int64, int64) {
	t.Helper()
	segments := strings.Split(token, ".")
	require.Len(t, segments, 3)
	raw, err := base64.RawURLEncoding.DecodeString(segments[1])
	require.NoError(t, err)
	var claims struct {
		Iat int64 `json:"iat"`
		Exp int64 `json:"exp"`
	}
	require.NoError(t, json.Unmarshal(raw, &claims))
	return claims.Iat, claims.Exp
}

func setupHTTPOAuthProvider(t *testing.T, provider *fakeServerOAuthProvider) (*Server, http.Handler) {
	t.Helper()
	issuer := httptest.NewServer(http.HandlerFunc(provider.serve))
	t.Cleanup(issuer.Close)
	t.Setenv("NORNICDB_AUTH_PROVIDER", "oauth")
	t.Setenv("NORNICDB_OAUTH_ISSUER", issuer.URL)
	t.Setenv("NORNICDB_OAUTH_CLIENT_ID", "nornicdb-http-session-test")
	t.Setenv("NORNICDB_OAUTH_CLIENT_SECRET", "provider-client-secret")
	t.Setenv("NORNICDB_OAUTH_CALLBACK_URL", "http://127.0.0.1:7474/auth/oauth/callback")
	t.Setenv("NORNICDB_FGAC_REQUIRE_LOCAL_USER", "false")
	server, _ := setupTestServer(t)
	return server, server.buildRouter()
}

func oauthHTTPRequest(router http.Handler, path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	return response
}

// TestOAuthHTTPSessionEndsWhenProviderWithdrawsUser proves the published HTTP
// and MCP consumers reject an unexpired OAuth session after the provider
// withdraws the user.
func TestOAuthHTTPSessionEndsWhenProviderWithdrawsUser(t *testing.T) {
	provider := &fakeServerOAuthProvider{accessToken: "fixture-access-token", expiresIn: 120}
	_, router := setupHTTPOAuthProvider(t, provider)
	token := signInThroughHTTPOAuth(t, router)

	iat, exp := decodeSessionTokenClaims(t, token)
	require.Positive(t, exp)
	require.LessOrEqual(t, exp-iat, int64(120), "NornicDB token must not outlive the provider token")

	require.Equal(t, http.StatusOK, oauthHTTPRequest(router, "/auth/me", token).Code)
	require.Equal(t, http.StatusOK, oauthHTTPRequest(router, "/mcp/tools/list", token).Code)

	provider.withdrawUser()
	require.Equal(t, http.StatusUnauthorized, oauthHTTPRequest(router, "/auth/me", token).Code)
	require.Equal(t, http.StatusUnauthorized, oauthHTTPRequest(router, "/mcp/tools/list", token).Code)
}

// TestOAuthHTTPSessionEndsWhenProviderTokenExpires proves an OAuth session token
// is rejected once its stored provider token expiry has passed, while the
// NornicDB token itself is still unexpired.
func TestOAuthHTTPSessionEndsWhenProviderTokenExpires(t *testing.T) {
	provider := &fakeServerOAuthProvider{accessToken: "fixture-access-token", expiresIn: 3600}
	server, router := setupHTTPOAuthProvider(t, provider)
	token := signInThroughHTTPOAuth(t, router)

	require.Equal(t, http.StatusOK, oauthHTTPRequest(router, "/auth/me", token).Code)
	require.NoError(t, server.auth.UpdateUser(t.Context(), "oauthuser", "", map[string]string{
		"oauth_token_expiry": time.Now().Add(-time.Minute).Format(time.RFC3339),
	}))
	require.Equal(t, http.StatusUnauthorized, oauthHTTPRequest(router, "/auth/me", token).Code)
}
