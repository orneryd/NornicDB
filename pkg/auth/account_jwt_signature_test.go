package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/jsontext"
	"github.com/stretchr/testify/require"
)

func TestAccountJWTSignaturePolicy(t *testing.T) {
	a := newTestAuthenticator(t)
	pq44, err := mldsa.GenerateKey(mldsa.MLDSA44())
	require.NoError(t, err)
	pq65, err := mldsa.GenerateKey(mldsa.MLDSA65())
	require.NoError(t, err)
	pq87, err := mldsa.GenerateKey(mldsa.MLDSA87())
	require.NoError(t, err)
	_, ed, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	strong, err := rsa.GenerateKey(rand.Reader, 3072)
	require.NoError(t, err)
	legacy, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	weak, err := rsa.GenerateKey(rand.Reader, 1024)
	require.NoError(t, err)

	encode := func(key crypto.Signer) string {
		t.Helper()
		data, err := x509.MarshalPKIXPublicKey(key.Public())
		require.NoError(t, err)
		return base64.RawURLEncoding.EncodeToString(data)
	}
	_, err = a.CreateUserWithJWTKey(t.Context(), "weak", "test-password", []Role{RoleViewer}, encode(legacy))
	require.ErrorIs(t, err, ErrInvalidJWTKey)

	for _, tc := range []struct {
		alg string
		key crypto.Signer
	}{
		{"ML-DSA-44", pq44}, {"ML-DSA-65", pq65}, {"ML-DSA-87", pq87},
		{"Ed25519", ed}, {"ES256", ec}, {"PS256", strong}, {"RS256", strong}, {"legacy", legacy},
	} {
		t.Run(tc.alg, func(t *testing.T) {
			alg := tc.alg
			if alg == "legacy" {
				a.config.AccountJWTMinRSABits = 2048
				defer func() { a.config.AccountJWTMinRSABits = defaultAccountJWTMinRSABits }()
				alg = "PS256"
			}
			issuer, err := a.CreateUserWithJWTKey(t.Context(), "issuer-"+tc.alg, "test-password", []Role{RoleViewer}, encode(tc.key))
			require.NoError(t, err)
			token := func(declared string) string {
				t.Helper()
				header, err := jsontext.Marshal(jwtHeader{Algorithm: declared, Type: accountJWTType, KeyID: issuer.JWTKeyID()})
				require.NoError(t, err)
				claims, err := jsontext.Marshal(JWTClaims{Sub: issuer.ID, Username: issuer.Username, JTI: newTokenID(), Exp: time.Now().Add(time.Hour).Unix()})
				require.NoError(t, err)
				message := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(claims)
				raw := []byte(message)
				digest := sha256.Sum256(raw)
				var sig []byte
				switch key := tc.key.(type) {
				case *ecdsa.PrivateKey:
					r, s, err := ecdsa.Sign(rand.Reader, key, digest[:])
					require.NoError(t, err)
					sig = make([]byte, 64)
					r.FillBytes(sig[:32])
					s.FillBytes(sig[32:])
				case *rsa.PrivateKey:
					if alg == "PS256" {
						sig, err = rsa.SignPSS(rand.Reader, key, crypto.SHA256, digest[:], &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
					} else {
						sig, err = rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
					}
					require.NoError(t, err)
				default:
					sig, err = key.Sign(rand.Reader, raw, crypto.Hash(0))
					require.NoError(t, err)
				}
				return message + "." + base64.RawURLEncoding.EncodeToString(sig)
			}
			valid := token(alg)
			claims, err := a.ValidateToken(valid)
			require.NoError(t, err)
			require.Equal(t, issuer.ID, claims.Sub)
			_, err = a.ValidateToken(token("none"))
			require.ErrorIs(t, err, ErrInvalidToken)
			wrong := "ML-DSA-87"
			if alg == wrong {
				wrong = "ML-DSA-65"
			}
			_, err = a.ValidateToken(token(wrong))
			require.ErrorIs(t, err, ErrInvalidToken)
			if _, isRSA := tc.key.(*rsa.PrivateKey); isRSA {
				cfg := a.config
				cfg.AccountJWTDenyRSA = true
				reopened, err := NewAuthenticator(cfg, a.storage)
				require.NoError(t, err)
				_, err = reopened.ValidateToken(valid)
				require.ErrorIs(t, err, ErrInvalidToken)
			}
			if tc.alg == "legacy" {
				_, err = a.CreateUserWithJWTKey(t.Context(), "too-weak", "test-password", []Role{RoleViewer}, encode(weak))
				require.ErrorIs(t, err, ErrInvalidJWTKey)
				cfg := a.config
				cfg.AccountJWTMinRSABits = defaultAccountJWTMinRSABits
				reopened, err := NewAuthenticator(cfg, a.storage)
				require.NoError(t, err)
				_, err = reopened.ValidateToken(valid)
				require.ErrorIs(t, err, ErrInvalidToken)
			}
		})
	}
}
