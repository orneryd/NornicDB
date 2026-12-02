package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/jsontext"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestAccountJWTRevocationPersists(t *testing.T) {
	a := newTestAuthenticator(t)
	ctx := t.Context()
	user, err := a.CreateUser(ctx, "alice", "alice-password", []Role{RoleViewer})
	require.NoError(t, err)
	first, err := a.GenerateAPIToken(user, "first", time.Hour)
	require.NoError(t, err)
	second, err := a.GenerateAPIToken(user, "second", 0)
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	_, err = a.ValidateToken(first)
	require.NoError(t, err)

	receipt, owner, _, err := a.RevokeToken(ctx, first)
	require.NoError(t, err)
	require.Equal(t, user.ID, owner.Sub)
	require.Equal(t, "token", receipt.Scope)
	require.NotZero(t, receipt.TokenExpiresAt)
	_, err = a.ValidateToken(first)
	require.ErrorIs(t, err, ErrInvalidToken)

	reopened, err := NewAuthenticator(a.config, a.storage)
	require.NoError(t, err)
	repeat, _, _, err := reopened.RevokeToken(ctx, first)
	require.NoError(t, err)
	require.Equal(t, receipt, repeat)
	_, err = reopened.ValidateToken(first)
	require.ErrorIs(t, err, ErrInvalidToken)
	claims, err := reopened.ValidateToken(second)
	require.NoError(t, err)

	rotation, keyID, err := reopened.RotateAccountJWT(ctx, claims, user.Username, "", "")
	require.NoError(t, err)
	require.Equal(t, "account", rotation.Scope)
	require.NotEqual(t, user.JWTKeyID(), keyID)

	reopened, err = NewAuthenticator(a.config, a.storage)
	require.NoError(t, err)
	_, err = reopened.ValidateToken(second)
	require.ErrorIs(t, err, ErrInvalidToken)
	next, _, err := reopened.Authenticate(ctx, user.Username, "alice-password", "", "")
	require.NoError(t, err)
	_, err = reopened.ValidateToken(next.AccessToken)
	require.NoError(t, err)
}

func TestAccountOwnedJWTStaysBoundToItsAccountAndGeneration(t *testing.T) {
	a := newTestAuthenticator(t)
	ctx := t.Context()
	key, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	publicKey := base64.RawURLEncoding.EncodeToString(key)
	_, err = a.CreateUserWithJWTKey(ctx, "malformed", "test-password", []Role{RoleViewer}, "weak")
	require.ErrorIs(t, err, ErrInvalidJWTKey)
	issuer, err := a.CreateUserWithJWTKey(ctx, "issuer", "issuer-password", []Role{RoleViewer}, publicKey)
	require.NoError(t, err)
	other, err := a.CreateUser(ctx, "other", "other-password", []Role{RoleAdmin})
	require.NoError(t, err)
	sign := func(id, sub, username string, expiry time.Time) string {
		t.Helper()
		header, err := jsontext.Marshal(jwtHeader{Algorithm: "EdDSA", Type: accountJWTType, KeyID: id})
		require.NoError(t, err)
		body, err := jsontext.Marshal(JWTClaims{Sub: sub, Username: username, JTI: newTokenID(), Roles: []string{"admin"}, Exp: expiry.Unix()})
		require.NoError(t, err)
		message := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(body)
		return message + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(privateKey, []byte(message)))
	}
	expiry := time.Now().Add(time.Hour)
	token := sign(issuer.JWTKeyID(), issuer.ID, issuer.Username, expiry)
	claims, err := a.ValidateToken(token)
	require.NoError(t, err)
	require.Equal(t, []string{"viewer"}, claims.Roles)
	parts := strings.Split(token, ".")
	parts[2] = parts[2][:6] + "\n" + parts[2][6:]
	for _, invalid := range []string{
		sign(issuer.JWTKeyID(), other.ID, other.Username, expiry),
		sign(other.JWTKeyID(), other.ID, other.Username, expiry),
		sign(issuer.JWTKeyID(), "cluster-node", issuer.Username, expiry),
		strings.Join(parts, "."),
	} {
		_, err := a.ValidateToken(invalid)
		require.ErrorIs(t, err, ErrInvalidToken)
	}
	expired := sign(issuer.JWTKeyID(), issuer.ID, issuer.Username, time.Now().Add(-time.Second))
	_, err = a.ValidateToken(expired)
	require.ErrorIs(t, err, ErrSessionExpired)
	receipt, _, _, err := a.RevokeToken(ctx, expired)
	require.NoError(t, err)
	require.Nil(t, receipt)

	_, _, err = a.RotateAccountJWT(ctx, claims, issuer.Username, publicKey, "wrong")
	require.ErrorIs(t, err, ErrInvalidCredentials)
	_, keyID, err := a.RotateAccountJWT(ctx, claims, issuer.Username, publicKey, "issuer-password")
	require.NoError(t, err)
	_, err = a.ValidateToken(token)
	require.ErrorIs(t, err, ErrInvalidToken)
	_, err = a.ValidateToken(sign(keyID, issuer.ID, issuer.Username, expiry))
	require.NoError(t, err)
}

func TestAccountJWTRevocationFailsWithoutPublishingWhenStorageRejectsIt(t *testing.T) {
	a, fault := combinedUserFixture(t)
	ctx := t.Context()
	login, _, err := a.Authenticate(ctx, "worker", "password123", "", "")
	require.NoError(t, err)
	claims, err := a.ValidateToken(login.AccessToken)
	require.NoError(t, err)
	events := recordAuditEvents(a)
	fault.RejectUpdate = func(*storage.Node) bool { return true }
	receipt, _, _, err := a.RevokeToken(ctx, login.AccessToken)
	require.ErrorIs(t, err, errRoleMutation)
	require.Nil(t, receipt)
	rotation, keyID, err := a.RotateAccountJWT(ctx, claims, "worker", "", "")
	require.ErrorIs(t, err, errRoleMutation)
	require.Empty(t, rotation.ID)
	require.Empty(t, keyID)
	require.Empty(t, *events)
	_, err = a.ValidateToken(login.AccessToken)
	require.NoError(t, err)

	fault.RejectUpdate = nil
	receipt, _, _, err = a.RevokeToken(ctx, login.AccessToken)
	require.NoError(t, err)
	require.NotEmpty(t, receipt.ID)
	_, err = a.ValidateToken(login.AccessToken)
	require.ErrorIs(t, err, ErrInvalidToken)
}

func TestAccountJWTRevocationBoundsPersistentState(t *testing.T) {
	a := newTestAuthenticator(t)
	ctx := t.Context()
	user, err := a.CreateUser(ctx, "bounded", "password123", []Role{RoleViewer})
	require.NoError(t, err)
	first, err := a.GenerateAPIToken(user, "first", 0)
	require.NoError(t, err)
	other, err := a.GenerateAPIToken(user, "other", 0)
	require.NoError(t, err)

	const limit = 128
	err = a.mutateStoredUser(ctx, user.Username, "seed revocations", func(stored *User) (AuditEvent, error) {
		stored.revokedTokens = make(map[string]RevocationReceipt, limit)
		for i := range limit {
			stored.revokedTokens[strconv.Itoa(i)] = RevocationReceipt{ID: strconv.Itoa(i), Scope: "token"}
		}
		return AuditEvent{EventType: "test_seed_revocations"}, nil
	}, nil)
	require.NoError(t, err)

	receipt, _, _, err := a.RevokeToken(ctx, first)
	require.NoError(t, err)
	require.Equal(t, "account", receipt.Scope)
	stored, exists := a.storedUser(user.Username)
	require.True(t, exists)
	require.LessOrEqual(t, len(stored.revokedTokens), limit)
	require.NotEqual(t, user.JWTKeyID(), stored.JWTKeyID())
	require.Empty(t, stored.revokedTokens)
	_, err = a.ValidateToken(other)
	require.ErrorIs(t, err, ErrInvalidToken)
	_, err = a.ValidateToken(first)
	require.ErrorIs(t, err, ErrInvalidToken)
	repeated, _, _, err := a.RevokeToken(ctx, first)
	require.NoError(t, err)
	require.Nil(t, repeated)

	reopened, err := NewAuthenticator(a.config, a.storage)
	require.NoError(t, err)
	_, err = reopened.ValidateToken(other)
	require.ErrorIs(t, err, ErrInvalidToken)
}

func TestMalformedStoredRevocationStateCannotReadmitToken(t *testing.T) {
	for name, damaged := range map[string]any{
		"malformed JSON":   "{bad",
		"wrong value type": 42,
	} {
		t.Run(name, func(t *testing.T) {
			a := newTestAuthenticator(t)
			ctx := t.Context()
			user, err := a.CreateUser(ctx, "damaged", "password123", []Role{RoleViewer})
			require.NoError(t, err)
			healthy, err := a.CreateUser(ctx, "healthy", "password123", []Role{RoleViewer})
			require.NoError(t, err)
			token, err := a.GenerateAPIToken(user, "revoked", 0)
			require.NoError(t, err)
			healthyToken, err := a.GenerateAPIToken(healthy, "healthy", time.Hour)
			require.NoError(t, err)
			_, _, _, err = a.RevokeToken(ctx, token)
			require.NoError(t, err)

			node, err := a.storage.GetNode(ctx, storage.NodeID("user:"+user.Username))
			require.NoError(t, err)
			node.Properties["revoked_tokens"] = damaged
			require.NoError(t, a.storage.UpdateNode(ctx, storage.NodeUpdateRequest{After: node}))

			reopened, err := NewAuthenticator(a.config, a.storage)
			require.NoError(t, err)
			_, err = reopened.ValidateToken(token)
			require.ErrorIs(t, err, ErrInvalidToken)
			_, err = reopened.ValidateToken(healthyToken)
			require.NoError(t, err)
			reopened.fgacUsers = &fineGrainedUsers{}
			require.NoError(t, reopened.refreshFineGrainedUsers(ctx))
			_, err = reopened.ValidateToken(token)
			require.ErrorIs(t, err, ErrInvalidToken)
			_, err = reopened.ValidateToken(healthyToken)
			require.NoError(t, err)
		})
	}
}
