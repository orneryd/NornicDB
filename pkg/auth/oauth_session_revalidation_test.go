package auth

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// fakeOAuthSessionProvider is a deterministic identity provider for one
// authorization-code sign-in. The test controls the provider token's lifetime,
// whether the provider still recognizes the user, and whether the access token
// is still accepted, so provider withdrawal and token expiry are modeled
// without waiting for a clock.
type fakeOAuthSessionProvider struct {
	mu                sync.Mutex
	accessToken       string
	refreshToken      string
	expiresIn         int64
	userWithdrawn     bool
	accessTokenDenied bool
	refreshDenied     bool
	userinfoRequests  int
}

func (p *fakeOAuthSessionProvider) server(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth2/v1/token":
			p.handleToken(w, r)
		case "/oauth2/v1/userinfo":
			p.handleUserinfo(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func (p *fakeOAuthSessionProvider) handleToken(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch r.PostForm.Get("grant_type") {
	case "authorization_code":
		if p.userWithdrawn {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":"invalid_grant"}`)
			return
		}
		_ = json.NewEncoder(w).Encode(OAuthTokenData{
			AccessToken: p.accessToken, TokenType: "Bearer",
			ExpiresIn: p.expiresIn, RefreshToken: p.refreshToken,
		})
	case "refresh_token":
		if p.userWithdrawn || p.refreshDenied || p.refreshToken == "" ||
			r.PostForm.Get("refresh_token") != p.refreshToken {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"invalid_grant"}`)
			return
		}
		p.accessToken += "-renewed"
		p.accessTokenDenied = false
		p.refreshToken += "-renewed"
		_ = json.NewEncoder(w).Encode(OAuthTokenData{
			AccessToken: p.accessToken, TokenType: "Bearer",
			ExpiresIn: p.expiresIn, RefreshToken: p.refreshToken,
		})
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

func (p *fakeOAuthSessionProvider) handleUserinfo(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.userinfoRequests++
	if p.userWithdrawn || p.accessTokenDenied || r.Header.Get("Authorization") != "Bearer "+p.accessToken {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(OAuthUserInfo{
		Sub: "subject-1", Email: "oauthuser@example.invalid",
		PreferredUsername: "oauthuser", Roles: []string{"admin"},
	})
}

func (p *fakeOAuthSessionProvider) withdrawUser() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.userWithdrawn = true
}

func (p *fakeOAuthSessionProvider) expireAccessToken() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.accessTokenDenied = true
}

func (p *fakeOAuthSessionProvider) userinfoCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.userinfoRequests
}

func configureFakeOAuthProvider(t *testing.T, issuer string) {
	t.Helper()
	t.Setenv("NORNICDB_AUTH_PROVIDER", "oauth")
	t.Setenv("NORNICDB_OAUTH_ISSUER", issuer)
	t.Setenv("NORNICDB_OAUTH_CLIENT_ID", "nornicdb-session-test")
	t.Setenv("NORNICDB_OAUTH_CLIENT_SECRET", "provider-client-secret")
	t.Setenv("NORNICDB_OAUTH_CALLBACK_URL", "http://127.0.0.1:7474/auth/oauth/callback")
	t.Setenv("NORNICDB_FGAC_REQUIRE_LOCAL_USER", "false")
}

func newOAuthSessionAuthenticator(t *testing.T) *Authenticator {
	t.Helper()
	config := DefaultAuthConfig()
	config.JWTSecret = []byte("oauth-session-revalidation-test-secret-32b")
	authenticator, err := NewAuthenticator(config, storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "system"))
	require.NoError(t, err)
	return authenticator
}

var oauthTestStateCounter atomic.Int64

func completeOAuthSignIn(t *testing.T, manager *OAuthManager) (*User, string) {
	t.Helper()
	state := fmt.Sprintf("oauth-session-state-%d", oauthTestStateCounter.Add(1))
	manager.statesMu.Lock()
	manager.states[state] = time.Now().Add(time.Minute)
	manager.statesMu.Unlock()
	user, token, _, err := manager.HandleCallback(t.Context(), "authorization-code", state)
	require.NoError(t, err)
	require.NotEmpty(t, token)
	return user, token
}

func setupFakeOAuthSignIn(t *testing.T, provider *fakeOAuthSessionProvider) (*Authenticator, *OAuthManager, *User, string) {
	t.Helper()
	issuer := provider.server(t)
	configureFakeOAuthProvider(t, issuer.URL)
	authenticator := newOAuthSessionAuthenticator(t)
	manager := NewOAuthManager(authenticator)
	user, token := completeOAuthSignIn(t, manager)
	return authenticator, manager, user, token
}

// TestOAuthTokenLifetimeEndsWithProviderToken proves the issued NornicDB token
// no longer outlives the provider token through a one-hour minimum.
func TestOAuthTokenLifetimeEndsWithProviderToken(t *testing.T) {
	provider := &fakeOAuthSessionProvider{accessToken: "provider-access-token", expiresIn: 120}
	authenticator, _, _, token := setupFakeOAuthSignIn(t, provider)

	claims, err := authenticator.verifyJWT(t.Context(), token)
	require.NoError(t, err)
	require.Positive(t, claims.Exp)
	lifetime := claims.Exp - claims.Iat
	require.Positive(t, lifetime)
	require.LessOrEqual(t, lifetime, int64(120), "NornicDB token must end with the provider token")

	validated, err := authenticator.ValidateToken(token)
	require.NoError(t, err)
	require.Equal(t, "oauthuser", validated.Username)
	require.GreaterOrEqual(t, provider.userinfoCount(), 1, "validation must ask the provider")
}

func TestOAuthTokenLifetimeRespectsConfiguredLimit(t *testing.T) {
	provider := &fakeOAuthSessionProvider{accessToken: "provider-access-token", expiresIn: 3600}
	issuer := provider.server(t)
	configureFakeOAuthProvider(t, issuer.URL)
	authenticator := newOAuthSessionAuthenticator(t)
	authenticator.config.TokenExpiry = 30 * time.Second
	manager := NewOAuthManager(authenticator)
	_, token := completeOAuthSignIn(t, manager)
	claims, err := authenticator.verifyJWT(t.Context(), token)
	require.NoError(t, err)
	require.LessOrEqual(t, claims.Exp-claims.Iat, int64(30))
}

// TestOAuthTokenEndsWhenProviderWithdrawsUser proves a cached, unexpired
// NornicDB token stops working once the provider withdraws the user.
func TestOAuthTokenEndsWhenProviderWithdrawsUser(t *testing.T) {
	provider := &fakeOAuthSessionProvider{
		accessToken: "provider-access-token", refreshToken: "provider-refresh-token", expiresIn: 3600,
	}
	authenticator, _, _, token := setupFakeOAuthSignIn(t, provider)

	_, err := authenticator.ValidateToken(token)
	require.NoError(t, err)

	provider.withdrawUser()
	_, err = authenticator.ValidateToken(token)
	require.ErrorIs(t, err, ErrInvalidToken)
}

// TestOAuthTokenEndsWhenProviderTokenExpires models provider token expiry on
// both the stored provider expiry and the provider's own rejection.
func TestOAuthTokenEndsWhenProviderTokenExpires(t *testing.T) {
	t.Run("stored provider expiry passed", func(t *testing.T) {
		provider := &fakeOAuthSessionProvider{accessToken: "provider-access-token", expiresIn: 3600}
		authenticator, _, user, token := setupFakeOAuthSignIn(t, provider)

		require.NoError(t, authenticator.UpdateUser(t.Context(), user.Username, "", map[string]string{
			"oauth_token_expiry": time.Now().Add(-time.Minute).Format(time.RFC3339),
		}))
		_, err := authenticator.ValidateToken(token)
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("provider no longer accepts access token", func(t *testing.T) {
		provider := &fakeOAuthSessionProvider{accessToken: "provider-access-token", expiresIn: 3600}
		authenticator, _, _, token := setupFakeOAuthSignIn(t, provider)

		provider.expireAccessToken()
		_, err := authenticator.ValidateToken(token)
		require.ErrorIs(t, err, ErrInvalidToken)
	})
}

// TestOAuthProviderRenewalIsPersistedDuringValidation proves a provider refresh
// performed by validation is stored, so the rotated refresh credential is not
// replayed or lost on the next request.
func TestOAuthProviderRenewalIsPersistedDuringValidation(t *testing.T) {
	provider := &fakeOAuthSessionProvider{
		accessToken: "provider-access-token", refreshToken: "provider-refresh-token", expiresIn: 3600,
	}
	authenticator, _, user, token := setupFakeOAuthSignIn(t, provider)

	require.NoError(t, authenticator.UpdateUser(t.Context(), user.Username, "", map[string]string{
		"oauth_token_expiry": time.Now().Add(-time.Minute).Format(time.RFC3339),
	}))
	provider.expireAccessToken()

	_, err := authenticator.ValidateToken(token)
	require.NoError(t, err)

	stored, ok := authenticator.storedUser(user.Username)
	require.True(t, ok)
	require.Equal(t, "provider-access-token-renewed", stored.Metadata["oauth_access_token"])
	require.Equal(t, "provider-refresh-token-renewed", stored.Metadata["oauth_refresh_token"])
	expiry, err := time.Parse(time.RFC3339, stored.Metadata["oauth_token_expiry"])
	require.NoError(t, err)
	require.True(t, expiry.After(time.Now()))

	_, err = authenticator.ValidateToken(token)
	require.NoError(t, err)
}

// TestOAuthSessionPreservesRotationAndAccountDisabling proves the existing
// account checks still reject OAuth session tokens before the provider is
// consulted.
func TestOAuthSessionPreservesRotationAndAccountDisabling(t *testing.T) {
	t.Run("token rotation invalidates the OAuth session token", func(t *testing.T) {
		provider := &fakeOAuthSessionProvider{accessToken: "provider-access-token", expiresIn: 3600}
		authenticator, manager, user, token := setupFakeOAuthSignIn(t, provider)

		claims, err := authenticator.ValidateToken(token)
		require.NoError(t, err)
		_, _, err = authenticator.RotateAccountJWT(t.Context(), claims, user.Username, "", "")
		require.NoError(t, err)
		_, err = authenticator.ValidateToken(token)
		require.ErrorIs(t, err, ErrInvalidToken)

		_, refreshed := completeOAuthSignIn(t, manager)
		_, err = authenticator.ValidateToken(refreshed)
		require.NoError(t, err)
	})

	t.Run("disabling the account rejects the OAuth session token", func(t *testing.T) {
		provider := &fakeOAuthSessionProvider{accessToken: "provider-access-token", expiresIn: 3600}
		authenticator, _, user, token := setupFakeOAuthSignIn(t, provider)

		_, err := authenticator.ValidateToken(token)
		require.NoError(t, err)
		require.NoError(t, authenticator.ChangeUserState(t.Context(), user.Username, UserDisable))
		_, err = authenticator.ValidateToken(token)
		require.ErrorIs(t, err, ErrInvalidToken)
	})
}
