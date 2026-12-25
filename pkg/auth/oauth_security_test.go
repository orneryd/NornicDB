package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestOAuthStateUsesCryptographicRandomness verifies that OAuth state is
// generated from the cryptographic random source rather than a predictable
// timestamp.
func TestOAuthStateUsesCryptographicRandomness(t *testing.T) {
	mgr := newOAuthTestManager(t, "http://localhost:8888")

	fixed := bytes.Repeat([]byte{0x5a}, 32)
	original := rand.Reader
	rand.Reader = bytes.NewReader(bytes.Repeat(fixed, 8))
	t.Cleanup(func() { rand.Reader = original })

	state, authURL, err := mgr.GenerateAuthURL("http://localhost:7474")
	require.NoError(t, err)

	expected := base64.RawURLEncoding.EncodeToString(fixed)
	require.Equal(t, expected, state)

	parsed, err := url.Parse(authURL)
	require.NoError(t, err)
	require.Equal(t, expected, parsed.Query().Get("state"))

	decoded, err := base64.RawURLEncoding.DecodeString(state)
	require.NoError(t, err)
	require.Len(t, decoded, 32)
}

// TestOAuthStateIsNotPredictableTimestamp verifies that ordinary generated
// states are unique 256-bit values rather than base64-encoded timestamps.
func TestOAuthStateIsNotPredictableTimestamp(t *testing.T) {
	mgr := newOAuthTestManager(t, "http://localhost:8888")

	seen := make(map[string]struct{}, 32)
	for i := 0; i < 32; i++ {
		state, _, err := mgr.GenerateAuthURL("http://localhost:7474")
		require.NoError(t, err)

		decoded, err := base64.RawURLEncoding.DecodeString(state)
		require.NoError(t, err, "state must be raw random bytes, not a padded timestamp")
		require.Len(t, decoded, 32, "state must carry 256 bits of randomness")

		_, duplicate := seen[state]
		require.False(t, duplicate, "OAuth state values must not repeat")
		seen[state] = struct{}{}
	}
}

// TestOAuthGeneratedLocalAccountPasswordUsesCryptographicRandomness verifies
// that a local account created by the OAuth callback receives a password from
// the cryptographic random source, not a timestamp-derived value.
func TestOAuthGeneratedLocalAccountPasswordUsesCryptographicRandomness(t *testing.T) {
	issuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth2/v1/token":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(OAuthTokenData{
				AccessToken: "provider-access-token",
				TokenType:   "Bearer",
				ExpiresIn:   3600,
			})
		case "/oauth2/v1/userinfo":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(OAuthUserInfo{
				Sub:               "sub-1",
				Email:             "oauth@example.com",
				PreferredUsername: "oauthuser",
				Roles:             []string{"viewer"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer issuer.Close()

	mgr := newOAuthTestManager(t, issuer.URL)
	mgr.states["state-1"] = time.Now().Add(time.Minute)

	fixed := bytes.Repeat([]byte{0x3c}, 32)
	original := rand.Reader
	rand.Reader = bytes.NewReader(bytes.Repeat(fixed, 64))
	t.Cleanup(func() { rand.Reader = original })

	user, _, _, err := mgr.HandleCallback(context.Background(), "code-1", "state-1")
	require.NoError(t, err)
	require.Equal(t, "oauthuser", user.Username)

	generatedPassword := base64.RawURLEncoding.EncodeToString(fixed)
	_, authenticated, err := mgr.authenticator.Authenticate(context.Background(), "oauthuser", generatedPassword, "", "")
	require.NoError(t, err, "OAuth-created local account password must come from the cryptographic random source")
	require.NotNil(t, authenticated)
}
