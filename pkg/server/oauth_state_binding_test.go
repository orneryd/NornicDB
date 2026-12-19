package server

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func oauthStateCookieFromResponse(rec *httptest.ResponseRecorder) *http.Cookie {
	for _, cookie := range rec.Result().Cookies() {
		if cookie.Name == oauthStateCookieName {
			return cookie
		}
	}
	return nil
}

func sessionCookieFromResponse(rec *httptest.ResponseRecorder) *http.Cookie {
	for _, cookie := range rec.Result().Cookies() {
		if cookie.Name == "nornicdb_token" {
			return cookie
		}
	}
	return nil
}

func setOAuthBindingTestEnv(t *testing.T, issuerURL string) {
	t.Helper()
	t.Setenv("NORNICDB_AUTH_PROVIDER", "oauth")
	t.Setenv("NORNICDB_OAUTH_ISSUER", issuerURL)
	t.Setenv("NORNICDB_OAUTH_CLIENT_ID", "test-client")
	t.Setenv("NORNICDB_OAUTH_CLIENT_SECRET", "test-secret")
	t.Setenv("NORNICDB_OAUTH_CALLBACK_URL", "http://localhost:7474/auth/oauth/callback")
}

func newOAuthBindingTestIssuer(t *testing.T, tokenRequests *atomic.Int32) *httptest.Server {
	t.Helper()
	issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth2/v1/token":
			if tokenRequests != nil {
				tokenRequests.Add(1)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"provider-token","token_type":"Bearer","expires_in":3600}`))
		case "/oauth2/v1/userinfo":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"sub":"sub-1","email":"oauth@example.com","preferred_username":"oauthuser","roles":["viewer"]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(issuer.Close)
	return issuer
}

func TestOAuthRedirectSetsBrowserBoundStateCookie(t *testing.T) {
	server, _ := setupTestServer(t)
	setOAuthBindingTestEnv(t, "http://localhost:8888")

	for _, tc := range []struct {
		name   string
		tls    *tls.ConnectionState
		secure bool
	}{
		{name: "http", secure: false},
		{name: "https", tls: &tls.ConnectionState{}, secure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/auth/oauth/redirect", nil)
			req.Host = "localhost:7474"
			req.TLS = tc.tls
			rec := httptest.NewRecorder()
			server.handleOAuthRedirect(rec, req)
			require.Equal(t, http.StatusFound, rec.Code)

			location, err := url.Parse(rec.Header().Get("Location"))
			require.NoError(t, err)
			state := location.Query().Get("state")
			require.NotEmpty(t, state)

			cookie := oauthStateCookieFromResponse(rec)
			require.NotNil(t, cookie, "redirect must bind OAuth state to the initiating browser")
			require.Equal(t, state, cookie.Value)
			require.True(t, cookie.HttpOnly)
			require.Equal(t, http.SameSiteLaxMode, cookie.SameSite)
			require.Equal(t, "/", cookie.Path)
			require.Equal(t, 600, cookie.MaxAge)
			require.Equal(t, tc.secure, cookie.Secure)
		})
	}
}

func TestOAuthCallbackRequiresMatchingBrowserStateCookie(t *testing.T) {
	server, _ := setupTestServer(t)
	var tokenRequests atomic.Int32
	issuer := newOAuthBindingTestIssuer(t, &tokenRequests)
	setOAuthBindingTestEnv(t, issuer.URL)

	redirectReq := httptest.NewRequest(http.MethodGet, "/auth/oauth/redirect", nil)
	redirectReq.Host = "localhost:7474"
	redirectRec := httptest.NewRecorder()
	server.handleOAuthRedirect(redirectRec, redirectReq)
	require.Equal(t, http.StatusFound, redirectRec.Code)

	authorize, err := url.Parse(redirectRec.Header().Get("Location"))
	require.NoError(t, err)
	state := authorize.Query().Get("state")
	require.NotEmpty(t, state)
	stateCookie := oauthStateCookieFromResponse(redirectRec)
	require.NotNil(t, stateCookie)

	callbackPath := "/auth/oauth/callback?code=fixture-code&state=" + url.QueryEscape(state)

	t.Run("missing browser state cookie is rejected before code exchange", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, callbackPath, nil)
		rec := httptest.NewRecorder()
		server.handleOAuthCallback(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Nil(t, sessionCookieFromResponse(rec))
		require.Equal(t, int32(0), tokenRequests.Load())
	})

	t.Run("mismatched browser state cookie is rejected before code exchange", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, callbackPath, nil)
		req.AddCookie(&http.Cookie{Name: oauthStateCookieName, Value: "attacker-issued-state"})
		rec := httptest.NewRecorder()
		server.handleOAuthCallback(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Nil(t, sessionCookieFromResponse(rec))
		require.Equal(t, int32(0), tokenRequests.Load())
	})

	t.Run("matching browser state cookie completes the flow after rejected attempts", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, callbackPath, nil)
		req.AddCookie(stateCookie)
		rec := httptest.NewRecorder()
		server.handleOAuthCallback(rec, req)
		require.Equal(t, http.StatusFound, rec.Code, rec.Body.String())
		require.Equal(t, "/", rec.Header().Get("Location"))
		require.NotNil(t, sessionCookieFromResponse(rec))
		require.Equal(t, int32(1), tokenRequests.Load())
	})
}
