package auth

import (
	"encoding/base64"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-webauthn/webauthn/webauthn"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestPasskeyAuthenticator is the passkey-enabled fixture: the stored
// directory of newTestAuthenticator plus a configured browser origin.
func newTestPasskeyAuthenticator(t *testing.T) *Authenticator {
	t.Helper()
	config := AuthConfig{
		SecurityEnabled:   true,
		JWTSecret:         []byte("test-secret-at-least-32-bytes!!"),
		MinPasswordLength: 8,
		MaxFailedLogins:   5,
		LockoutDuration:   15 * time.Minute,
		BcryptCost:        4, // Low cost for faster tests
		WebAuthnOrigin:    "http://localhost:7474",
	}
	memoryStorage := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	authenticator := mustNewAuthenticator(t, config, memoryStorage)
	require.True(t, authenticator.PasskeysEnabled())
	return authenticator
}

// passkeyLoginClaims issues the standard session which authenticated enrollment
// presents.
func passkeyLoginClaims(t *testing.T, authenticator *Authenticator, username string) *JWTClaims {
	t.Helper()
	ctx := t.Context()
	token, _, err := authenticator.Authenticate(ctx, username, "password123", "", "")
	require.NoError(t, err)
	claims, err := authenticator.ValidateToken(token.AccessToken)
	require.NoError(t, err)
	return claims
}

// passkeyAssertionCredential builds a well formed WebAuthn assertion body. It
// parses but cannot verify, which is enough to reach the account resolution an
// unauthenticated finish performs before signature validation.
func passkeyAssertionCredential(t testing.TB, userHandle, credentialID []byte) []byte {
	t.Helper()
	clientData, err := json.Marshal(map[string]string{
		"type":      "webauthn.get",
		"challenge": base64.RawURLEncoding.EncodeToString(make([]byte, 32)),
		"origin":    "http://localhost:7474",
	})
	require.NoError(t, err)
	authenticatorData := make([]byte, 37)
	authenticatorData[32] = 0x01 // user present
	encode := base64.RawURLEncoding.EncodeToString
	payload, err := json.Marshal(map[string]any{
		"id":    encode(credentialID),
		"rawId": encode(credentialID),
		"type":  "public-key",
		"response": map[string]string{
			"clientDataJSON":    encode(clientData),
			"authenticatorData": encode(authenticatorData),
			"signature":         encode([]byte("synthetic-signature")),
			"userHandle":        encode(userHandle),
		},
	})
	require.NoError(t, err)
	return payload
}

// enrollTestPasskey publishes one enrolled credential through the canonical
// user-record writer, as the enrollment path does.
func enrollTestPasskey(t *testing.T, authenticator *Authenticator, username, credentialID string) {
	t.Helper()
	require.NoError(t, authenticator.mutateStoredUser(t.Context(), username, "passkey enrollment", func(user *User) (AuditEvent, error) {
		user.passkeys = append(slices.Clone(user.passkeys), storedPasskey{
			Credential: webauthn.Credential{ID: []byte(credentialID)},
			CreatedAt:  time.Now().UTC(),
		})
		return AuditEvent{EventType: "passkey_enrolled"}, nil
	}, nil))
}

// passkeyPendingChallenges reports the challenge store state a quota decision
// observes.
func passkeyPendingChallenges(a *Authenticator) (total int, scopes map[string]int) {
	a.passkeyAuth.mu.Lock()
	defer a.passkeyAuth.mu.Unlock()
	scopes = make(map[string]int, len(a.passkeyAuth.scopes))
	for scope, count := range a.passkeyAuth.scopes {
		scopes[scope] = count
	}
	return len(a.passkeyAuth.pending), scopes
}

func TestPasskeyLoginChallengesAreQuotaedPerPeer(t *testing.T) {
	ctx := t.Context()
	authenticator := newTestPasskeyAuthenticator(t)
	const peer = "203.0.113.5:41000"

	ids := make([]string, 0, maxPasskeyScopeChallenges)
	for i := 0; i < maxPasskeyScopeChallenges; i++ {
		id, options, err := authenticator.BeginPasskeyLoginForPeer(peer)
		require.NoErrorf(t, err, "begin %d of %d", i+1, maxPasskeyScopeChallenges)
		require.NotEmpty(t, id)
		require.NotEmpty(t, options.Response.Challenge)
		ids = append(ids, id)
	}

	_, _, err := authenticator.BeginPasskeyLoginForPeer(peer)
	require.ErrorIs(t, err, ErrPasskeyBusy)

	// A peer is its own address: another source port cannot buy another quota.
	_, _, err = authenticator.BeginPasskeyLoginForPeer("203.0.113.5:42000")
	require.ErrorIs(t, err, ErrPasskeyBusy)

	// Another peer begins normally while the first peer is at its quota.
	otherID, otherOptions, err := authenticator.BeginPasskeyLoginForPeer("198.51.100.7:41000")
	require.NoError(t, err)
	require.NotEmpty(t, otherID)
	require.NotEmpty(t, otherOptions.Response.Challenge)

	total, scopes := passkeyPendingChallenges(authenticator)
	require.Equal(t, maxPasskeyScopeChallenges+1, total)
	require.Equal(t, maxPasskeyScopeChallenges, scopes[passkeySourceScope(peer)])
	require.Equal(t, 1, scopes[passkeySourceScope("198.51.100.7:41000")])
	require.Less(t, total, maxPasskeyChallenges)

	// Completing a ceremony releases the slot it held.
	_, err = authenticator.passkeyAuth.take(ids[0], "")
	require.NoError(t, err)
	_, _, err = authenticator.BeginPasskeyLoginForPeer(peer)
	require.NoError(t, err)
	total, scopes = passkeyPendingChallenges(authenticator)
	require.Equal(t, maxPasskeyScopeChallenges+1, total)
	require.Equal(t, maxPasskeyScopeChallenges, scopes[passkeySourceScope(peer)])

	// The scope key ignores caller-controlled forwarding headers: it is derived
	// from the connection address alone.
	_, _, err = authenticator.BeginPasskeyLoginForPeer(peer)
	require.ErrorIs(t, err, ErrPasskeyBusy)
	_, _, err = authenticator.BeginPasskeyLoginForPeer("")
	require.NoError(t, err, "an unknown peer address uses its own scope")
	require.NoError(t, ctx.Err())
}

func TestBeginPasskeyLoginKeepsExistingAPI(t *testing.T) {
	a := newTestPasskeyAuthenticator(t)
	id, options, err := a.BeginPasskeyLogin()
	require.NoError(t, err)
	require.NotEmpty(t, id)
	require.NotNil(t, options)
}

func TestPasskeyRegistrationChallengesAreQuotaedPerAccount(t *testing.T) {
	ctx := t.Context()
	authenticator := newTestPasskeyAuthenticator(t)
	for _, username := range []string{"alice", "bob"} {
		_, err := authenticator.CreateUser(ctx, username, "password123", []Role{RoleViewer})
		require.NoError(t, err)
	}
	alice := passkeyLoginClaims(t, authenticator, "alice")
	bob := passkeyLoginClaims(t, authenticator, "bob")

	for i := 0; i < maxPasskeyScopeChallenges; i++ {
		_, _, err := authenticator.BeginPasskeyRegistration(ctx, alice, "password123")
		require.NoErrorf(t, err, "enrollment begin %d of %d", i+1, maxPasskeyScopeChallenges)
	}
	_, _, err := authenticator.BeginPasskeyRegistration(ctx, alice, "password123")
	require.ErrorIs(t, err, ErrPasskeyBusy)

	// Another account enrolls normally while the first account is at its quota.
	id, options, err := authenticator.BeginPasskeyRegistration(ctx, bob, "password123")
	require.NoError(t, err)
	require.NotEmpty(t, id)
	require.NotEmpty(t, options.Response.Challenge)

	total, scopes := passkeyPendingChallenges(authenticator)
	require.Equal(t, maxPasskeyScopeChallenges+1, total)
	require.Less(t, total, maxPasskeyChallenges)
	require.Equal(t, maxPasskeyScopeChallenges, scopes[passkeyAccountScope(alice.Sub)])
	require.Equal(t, 1, scopes[passkeyAccountScope(bob.Sub)])

	// Enrollment binds the account password before the quota, so a wrong
	// password still reports the credential failure rather than the quota.
	_, _, err = authenticator.BeginPasskeyRegistration(ctx, alice, "wrong-password")
	require.ErrorIs(t, err, ErrInvalidCredentials)

	// An unauthenticated login peer keeps its own quota.
	_, _, err = authenticator.BeginPasskeyLoginForPeer("203.0.113.9:40000")
	require.NoError(t, err)
}

func TestPasskeyChallengeQuotaReleasesExpiredChallenges(t *testing.T) {
	authenticator := newTestPasskeyAuthenticator(t)
	const peer = "203.0.113.5:41000"
	for i := 0; i < maxPasskeyScopeChallenges; i++ {
		_, _, err := authenticator.BeginPasskeyLoginForPeer(peer)
		require.NoError(t, err)
	}
	_, _, err := authenticator.BeginPasskeyLoginForPeer(peer)
	require.ErrorIs(t, err, ErrPasskeyBusy)

	authenticator.passkeyAuth.mu.Lock()
	for id, saved := range authenticator.passkeyAuth.pending {
		saved.session.Expires = time.Now().Add(-time.Second)
		authenticator.passkeyAuth.pending[id] = saved
	}
	authenticator.passkeyAuth.mu.Unlock()

	_, _, err = authenticator.BeginPasskeyLoginForPeer(peer)
	require.NoError(t, err, "a lapsed challenge must not hold the peer's quota")
	total, scopes := passkeyPendingChallenges(authenticator)
	require.Equal(t, 1, total)
	require.Equal(t, 1, scopes[passkeySourceScope(peer)])
}

func TestPasskeyUserIndexFollowsPublishedRecords(t *testing.T) {
	ctx := t.Context()
	authenticator := newTestPasskeyAuthenticator(t)
	for _, username := range []string{"alice", "bob"} {
		_, err := authenticator.CreateUser(ctx, username, "password123", []Role{RoleViewer})
		require.NoError(t, err)
	}
	alice := passkeyLoginClaims(t, authenticator, "alice")
	bob := passkeyLoginClaims(t, authenticator, "bob")

	// An account without an enrolled credential owns no user handle.
	_, ok := authenticator.passkeyUsername(alice.Sub)
	require.False(t, ok)
	require.True(t, authenticator.passkeyUsers.loaded)

	enrollTestPasskey(t, authenticator, "alice", "credential-alice")
	username, ok := authenticator.passkeyUsername(alice.Sub)
	require.True(t, ok)
	require.Equal(t, "alice", username)
	_, ok = authenticator.passkeyUsername(bob.Sub)
	require.False(t, ok)

	// Removing the credential through the canonical writer drops the entry, and
	// the unrelated account is untouched.
	require.NoError(t, authenticator.mutateStoredUser(ctx, "alice", "passkey removal", func(user *User) (AuditEvent, error) {
		user.passkeys = nil
		return AuditEvent{EventType: "passkey_removed"}, nil
	}, nil))
	_, ok = authenticator.passkeyUsername(alice.Sub)
	require.False(t, ok)

	// Enrolling again publishes the entry, and deleting the account withdraws it.
	enrollTestPasskey(t, authenticator, "bob", "credential-bob")
	username, ok = authenticator.passkeyUsername(bob.Sub)
	require.True(t, ok)
	require.Equal(t, "bob", username)
	require.NoError(t, authenticator.DeleteUser(ctx, "bob"))
	_, ok = authenticator.passkeyUsername(bob.Sub)
	require.False(t, ok)

	// A failed publication leaves the index on the live record.
	require.ErrorIs(t, authenticator.mutateStoredUser(ctx, "alice", "passkey enrollment", func(user *User) (AuditEvent, error) {
		user.passkeys = append(slices.Clone(user.passkeys), storedPasskey{Credential: webauthn.Credential{ID: []byte("credential-alice")}})
		return AuditEvent{}, ErrInvalidPasskey
	}, nil), ErrInvalidPasskey)
	_, ok = authenticator.passkeyUsername(alice.Sub)
	require.False(t, ok)
}

func TestPasskeyUserIndexFollowsDirectoryReplacement(t *testing.T) {
	ctx := t.Context()
	authenticator := newTestPasskeyAuthenticator(t)
	_, err := authenticator.CreateUser(ctx, "alice", "password123", []Role{RoleViewer})
	require.NoError(t, err)
	alice := passkeyLoginClaims(t, authenticator, "alice")
	enrollTestPasskey(t, authenticator, "alice", "credential-alice")
	_, ok := authenticator.passkeyUsername(alice.Sub)
	require.True(t, ok)
	require.True(t, authenticator.passkeyUsers.loaded)

	// A record written behind the live cache appears only after the directory is
	// reloaded, and the index follows that replacement.
	carol := &User{
		ID:           "carol-account-id",
		Username:     "carol",
		Email:        "carol@localhost",
		PasswordHash: "$2a$04$notused",
		Roles:        []Role{RoleViewer},
		CreatedAt:    time.Now(),
		UpdatedAt:    time.Now(),
		passkeys:     []storedPasskey{{Credential: webauthn.Credential{ID: []byte("credential-carol")}}},
	}
	require.NoError(t, authenticator.saveUser(ctx, carol, nil))
	_, ok = authenticator.passkeyUsername(carol.ID)
	require.False(t, ok, "the live directory does not hold carol yet")

	authenticator.fgacUsers = &fineGrainedUsers{}
	require.NoError(t, authenticator.refreshFineGrainedUsers(ctx))
	require.True(t, authenticator.passkeyUsers.loaded, "the index is rebased on the replacement image")
	username, ok := authenticator.passkeyUsername(carol.ID)
	require.True(t, ok)
	require.Equal(t, "carol", username)
	username, ok = authenticator.passkeyUsername(alice.Sub)
	require.True(t, ok)
	require.Equal(t, "alice", username)

	// Removing the record and reloading withdraws the entry.
	require.NoError(t, authenticator.storage.DeleteNode(ctx, storage.NodeID("user:carol")))
	require.NoError(t, authenticator.refreshFineGrainedUsers(ctx))
	_, ok = authenticator.passkeyUsername(carol.ID)
	require.False(t, ok)

	// The initial-load path installs the directory with the index unbuilt, so a
	// reload no passkey login follows costs nothing.
	authenticator.passkeyUsers.clear()
	require.NoError(t, authenticator.loadUsers())
	require.False(t, authenticator.passkeyUsers.loaded)
	username, ok = authenticator.passkeyUsername(alice.Sub)
	require.True(t, ok)
	require.Equal(t, "alice", username)
	require.True(t, authenticator.passkeyUsers.loaded)
}

func TestPasskeyLoginFinishRejectsUnknownUserHandle(t *testing.T) {
	ctx := t.Context()
	authenticator := newTestPasskeyAuthenticator(t)
	_, err := authenticator.CreateUser(ctx, "alice", "password123", []Role{RoleViewer})
	require.NoError(t, err)
	alice := passkeyLoginClaims(t, authenticator, "alice")
	enrollTestPasskey(t, authenticator, "alice", "credential-alice")
	before, ok := authenticator.storedUser("alice")
	require.True(t, ok)
	lastLogin := before.LastLogin

	id, _, err := authenticator.BeginPasskeyLoginForPeer("203.0.113.5:41000")
	require.NoError(t, err)
	token, err := authenticator.FinishPasskeyLogin(ctx, id, passkeyAssertionCredential(t, []byte("unknown-account-id"), []byte("credential-alice")), "203.0.113.5", "TestAgent")
	require.ErrorIs(t, err, ErrInvalidPasskey)
	require.Nil(t, token)

	// The failed attempt neither resolved another account nor changed one, and it
	// consumed only its own challenge.
	stored, ok := authenticator.storedUser("alice")
	require.True(t, ok)
	require.True(t, stored.LastLogin.Equal(lastLogin))
	require.Zero(t, stored.FailedLogins)
	_, err = authenticator.FinishPasskeyLogin(ctx, id, passkeyAssertionCredential(t, []byte("unknown-account-id"), []byte("credential-alice")), "", "")
	require.ErrorIs(t, err, ErrInvalidPasskey, "a finished challenge cannot be replayed")

	// A known account without an enrolled credential is not addressable either.
	id, _, err = authenticator.BeginPasskeyLoginForPeer("203.0.113.5:41000")
	require.NoError(t, err)
	_, err = authenticator.FinishPasskeyLogin(ctx, id, passkeyAssertionCredential(t, []byte(alice.Sub), []byte("unrelated-credential")), "", "")
	require.ErrorIs(t, err, ErrInvalidPasskey)
}

func TestPasskeyUserIndexConcurrentPublication(t *testing.T) {
	ctx := t.Context()
	authenticator := newTestPasskeyAuthenticator(t)
	const accounts = 8
	ids := make(map[string]string, accounts)
	for i := 0; i < accounts; i++ {
		username := "user" + string(rune('a'+i))
		_, err := authenticator.CreateUser(ctx, username, "password123", []Role{RoleViewer})
		require.NoError(t, err)
		claims := passkeyLoginClaims(t, authenticator, username)
		ids[username] = claims.Sub
	}

	var wait sync.WaitGroup
	for i := 0; i < accounts; i++ {
		username := "user" + string(rune('a'+i))
		wait.Add(2)
		go func() {
			defer wait.Done()
			for round := 0; round < 8; round++ {
				_, _ = authenticator.passkeyUsername(ids[username])
			}
		}()
		go func() {
			defer wait.Done()
			for round := 0; round < 4; round++ {
				assert.NoError(t, authenticator.mutateStoredUser(ctx, username, "passkey enrollment", func(user *User) (AuditEvent, error) {
					if len(user.passkeys) == 0 {
						user.passkeys = append(slices.Clone(user.passkeys), storedPasskey{Credential: webauthn.Credential{ID: []byte(username + "-credential")}})
					}
					return AuditEvent{EventType: "passkey_enrolled"}, nil
				}, nil))
				assert.NoError(t, authenticator.refreshFineGrainedUsers(ctx))
			}
		}()
	}
	wait.Wait()
	for username, id := range ids {
		resolved, ok := authenticator.passkeyUsername(id)
		require.True(t, ok, username)
		require.Equal(t, username, resolved)
	}
}
