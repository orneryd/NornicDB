package server

import (
	"crypto"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

func TestMLDSAAccountTokensAuthenticateOverHTTP(t *testing.T) {
	for _, test := range []struct {
		name string
		alg  mldsa.Parameters
	}{
		{"ML-DSA-65", mldsa.MLDSA65()},
		{"ML-DSA-87", mldsa.MLDSA87()},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, authenticator := setupTestServer(t)
			key, err := mldsa.GenerateKey(test.alg)
			require.NoError(t, err)
			publicDER, err := x509.MarshalPKIXPublicKey(key.Public())
			require.NoError(t, err)
			user, err := authenticator.CreateUserWithJWTKey(t.Context(), "pq-user", "test-password", []auth.Role{auth.RoleViewer}, base64.RawURLEncoding.EncodeToString(publicDER))
			require.NoError(t, err)
			header, err := json.Marshal(map[string]string{"alg": test.name, "typ": "nornicdb-account+jwt", "kid": user.JWTKeyID()})
			require.NoError(t, err)
			claims, err := json.Marshal(auth.JWTClaims{Sub: user.ID, Username: user.Username, JTI: "pq-http-test", Exp: time.Now().Add(time.Hour).Unix()})
			require.NoError(t, err)
			message := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(claims)
			signature, err := key.Sign(rand.Reader, []byte(message), crypto.Hash(0))
			require.NoError(t, err)
			token := message + "." + base64.RawURLEncoding.EncodeToString(signature)
			require.Greater(t, len(token), 4096)
			require.Less(t, len(token), 8192)
			require.Equal(t, http.StatusOK, makeRequest(t, server, http.MethodGet, "/auth/me", nil, "Bearer "+token).Code)
		})
	}
}
