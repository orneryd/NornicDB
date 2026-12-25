package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-webauthn/webauthn/webauthn"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// oauthPeople is an identity provider with several people. The authorization
// code of a sign-in names the person.
type oauthPeople struct {
	mu     sync.Mutex
	people map[string]OAuthUserInfo
	url    string
}

func newOAuthPeople(t *testing.T, people map[string]OAuthUserInfo) *oauthPeople {
	t.Helper()
	provider := &oauthPeople{people: maps.Clone(people)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/oauth2/v1/token" {
			_ = json.NewEncoder(w).Encode(OAuthTokenData{AccessToken: "token-of-" + r.FormValue("code"), TokenType: "Bearer", ExpiresIn: 3600})
			return
		}
		provider.mu.Lock()
		person, known := provider.people[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer token-of-")]
		provider.mu.Unlock()
		if !known {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(person)
	}))
	t.Cleanup(server.Close)
	provider.url = server.URL
	return provider
}

func (p *oauthPeople) change(code string, person OAuthUserInfo) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.people[code] = person
}

func oauthSignIn(t *testing.T, manager *OAuthManager, code string) (*User, string, error) {
	t.Helper()
	state := fmt.Sprintf("state-%d", oauthTestStateCounter.Add(1))
	manager.statesMu.Lock()
	manager.states[state] = time.Now().Add(time.Minute)
	manager.statesMu.Unlock()
	user, token, _, err := manager.HandleCallback(t.Context(), code, state)
	return user, token, err
}

func requireUnlinked(t *testing.T, err error, username, issuer, subject string) {
	t.Helper()
	var unlinked *UnlinkedAccountError
	require.ErrorAs(t, err, &unlinked)
	require.Equal(t, UnlinkedAccountError{Username: username, Issuer: issuer, Subject: subject}, *unlinked)
}

// markSignedInBefore leaves on the account what a sign-in left before accounts
// were linked, and returns a token that sign-in would have got.
func markSignedInBefore(t *testing.T, users *Authenticator, username, code string) string {
	t.Helper()
	require.NoError(t, users.UpdateUser(t.Context(), username, "", map[string]string{
		"auth_method": "oauth", "oauth_access_token": "token-of-" + code, "oauth_token_expiry": time.Now().Add(time.Hour).Format(time.RFC3339),
		"oauth_refresh_token": "refresh-of-" + code,
	}))
	user, _ := users.storedUser(username)
	token, err := users.GenerateAPIToken(user, "test", 0)
	require.NoError(t, err)
	return token
}

// A sign-in opens the account linked to its person, the pair of issuer and
// subject, and no other: not a native account with the name the provider
// sends, not the account of another person with that name, and not the account
// of the person with this subject at another provider.
func TestOAuthSignInNeverTakesAnAccountOver(t *testing.T) {
	provider := newOAuthPeople(t, map[string]OAuthUserInfo{
		"1": {Sub: "idp-1", PreferredUsername: "admin"},
		"2": {Sub: "idp-2", PreferredUsername: "alice", Roles: []string{"viewer"}},
		"3": {Sub: "idp-3", PreferredUsername: "carol", Roles: []string{"viewer"}},
		"4": {Sub: "idp-4", PreferredUsername: "carol", Roles: []string{"admin"}},
		"5": {Sub: "", PreferredUsername: "nobody"},
	})
	configureFakeOAuthProvider(t, provider.url)
	users := newOAuthSessionAuthenticator(t)
	manager := NewOAuthManager(users)
	native := map[string]*User{}
	for name, role := range map[string]Role{"admin": RoleAdmin, "alice": RoleEditor} {
		_, err := users.CreateUser(t.Context(), name, "password123", []Role{role})
		require.NoError(t, err)
		native[name], _ = users.storedUser(name)
	}

	for code, name := range map[string]string{"1": "admin", "2": "alice"} {
		_, _, err := oauthSignIn(t, manager, code)
		requireUnlinked(t, err, name, provider.url, "idp-"+code)
		after, _ := users.storedUser(name)
		require.Equal(t, native[name], after, "the native account is untouched")
	}

	carol, _, err := oauthSignIn(t, manager, "3")
	require.NoError(t, err)
	require.Equal(t, []Role{RoleViewer}, carol.Roles)
	_, _, err = oauthSignIn(t, manager, "4")
	requireUnlinked(t, err, "carol", provider.url, "idp-4")
	_, _, err = oauthSignIn(t, manager, "5")
	require.ErrorContains(t, err, "no subject")
	require.Equal(t, 3, users.UserCount())

	// The name at the provider may change, even into one that exists here.
	provider.change("3", OAuthUserInfo{Sub: "idp-3", PreferredUsername: "admin", Roles: []string{"admin"}})
	again, token, err := oauthSignIn(t, manager, "3")
	require.NoError(t, err)
	require.Equal(t, carol.ID, again.ID)
	claims, err := users.ValidateToken(token)
	require.NoError(t, err)
	require.Equal(t, "carol", claims.Username)
	require.Equal(t, []string{"viewer"}, claims.Roles)

	// The same provider, written with a slash at the end.
	t.Setenv("NORNICDB_OAUTH_ISSUER", provider.url+"/")
	again, _, err = oauthSignIn(t, manager, "3")
	require.NoError(t, err)
	require.Equal(t, carol.ID, again.ID)

	// Another provider has subjects of its own.
	other := newOAuthPeople(t, map[string]OAuthUserInfo{"3": {Sub: "idp-3", PreferredUsername: "carol"}})
	t.Setenv("NORNICDB_OAUTH_ISSUER", other.url)
	_, _, err = oauthSignIn(t, manager, "3")
	requireUnlinked(t, err, "carol", other.url, "idp-3")
	_, err = users.ValidateToken(token)
	require.ErrorIs(t, err, ErrInvalidToken, "a session of the provider before")
}

// lookupGate reports each lookup of one record.
type lookupGate struct {
	storage.Engine
	id     storage.NodeID
	looked func()
}

func (g *lookupGate) GetInnerEngine() storage.Engine { return g.Engine }

func (g *lookupGate) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	node, err := g.Engine.GetNode(ctx, id)
	if id == g.id {
		g.looked()
	}
	return node, err
}

// First sign-ins of one person at the same moment end in one account.
func TestOAuthFirstSignInsOfOnePersonShareOneAccount(t *testing.T) {
	const signIns = 8
	configureFakeOAuthProvider(t, "https://identity.example")
	person := &OAuthUserInfo{Sub: "idp-1", PreferredUsername: "carol"}
	var lookups atomic.Int64
	allLooked := make(chan struct{})
	users := newOAuthSessionAuthenticator(t)
	users.storage = &lookupGate{Engine: users.storage, id: fineGrainedProviderSubjectID("https://identity.example", "idp-1"), looked: func() {
		if lookups.Add(1) == signIns {
			close(allLooked)
		}
	}}
	manager := NewOAuthManager(users)

	// No account is written until every sign-in has found none.
	require.NoError(t, users.recordOrder.lock(t.Context()))
	ids, failures := make([]string, signIns), make([]error, signIns)
	var done sync.WaitGroup
	for i := range signIns {
		done.Go(func() {
			user, err := manager.signInAccount(t.Context(), person)
			if failures[i] = err; err == nil {
				ids[i] = user.ID
			}
		})
	}
	<-allLooked
	users.recordOrder.unlock()
	done.Wait()
	for i := range signIns {
		require.NoError(t, failures[i])
		require.NotEmpty(t, ids[i])
		require.Equal(t, ids[0], ids[i])
	}
	require.Equal(t, 1, users.UserCount())
}

// The record of an account that signed in before accounts were linked doesn't
// tell who that was, nor whether a native account was taken over. Nobody gets
// it by its name, and sessions from that time end, until an administrator has
// linked it.
func TestOAuthAccountsOfEarlierSignInsWaitForTheirLink(t *testing.T) {
	provider := newOAuthPeople(t, map[string]OAuthUserInfo{
		"1": {Sub: "idp-1", PreferredUsername: "carol", Roles: []string{"admin"}},
		"2": {Sub: "idp-2", PreferredUsername: "carol"},
	})
	configureFakeOAuthProvider(t, provider.url)
	users := newOAuthSessionAuthenticator(t)
	manager := NewOAuthManager(users)
	_, err := users.CreateUser(t.Context(), "carol", "a password nobody knows", []Role{RoleEditor})
	require.NoError(t, err)
	earlier := markSignedInBefore(t, users, "carol", "1")

	_, err = users.ValidateToken(earlier)
	require.ErrorIs(t, err, ErrInvalidToken)
	for _, code := range []string{"1", "2"} {
		_, _, err = oauthSignIn(t, manager, code)
		requireUnlinked(t, err, "carol", provider.url, "idp-"+code)
	}

	subject := "idp-1"
	require.NoError(t, users.UpdateAccount(t.Context(), "carol", AccountChange{OAuthSubject: &subject}))
	links, err := users.AccountLinks(t.Context(), "carol")
	require.NoError(t, err)
	require.Equal(t, []AccountLink{{Provider: provider.url, Subject: subject}}, links)
	user, token, err := oauthSignIn(t, manager, "1")
	require.NoError(t, err)
	require.Equal(t, []Role{RoleEditor}, user.Roles, "the account keeps its roles")
	_, err = users.ValidateToken(token)
	require.NoError(t, err)
	_, err = users.ValidateToken(earlier)
	require.ErrorIs(t, err, ErrInvalidToken, "whoever got it may be somebody else")
	stored, _ := users.storedUser("carol")
	require.NotContains(t, stored.Metadata, "oauth_refresh_token", "the credentials of the earlier sign-in are gone")
	_, _, err = oauthSignIn(t, manager, "2")
	requireUnlinked(t, err, "carol", provider.url, "idp-2")
}

// enrollWorkingPasskey stores a passkey whose private key the test holds, and
// returns the login with it.
func enrollWorkingPasskey(t *testing.T, users *Authenticator, username string) func(*testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	point, err := key.PublicKey.Bytes()
	require.NoError(t, err)
	// The COSE form of an ES256 key: {1: 2, 3: -7, -1: 1, -2: x, -3: y}.
	cose := slices.Concat([]byte{0xa5, 0x01, 0x02, 0x03, 0x26, 0x20, 0x01, 0x21, 0x58, 0x20}, point[1:33], []byte{0x22, 0x58, 0x20}, point[33:])
	require.NoError(t, users.mutateStoredUser(t.Context(), username, "passkey enrollment", func(user *User) (AuditEvent, error) {
		user.passkeys = []storedPasskey{{Credential: webauthn.Credential{ID: []byte("credential"), PublicKey: cose}, CreatedAt: time.Now().UTC()}}
		return AuditEvent{EventType: "passkey_enrolled"}, nil
	}, nil))
	account, _ := users.storedUser(username)
	return func(t *testing.T) string {
		id, options, err := users.BeginPasskeyLogin()
		require.NoError(t, err)
		encode := base64.RawURLEncoding.EncodeToString
		client, err := json.Marshal(map[string]string{"type": "webauthn.get", "challenge": encode(options.Response.Challenge), "origin": "http://localhost:7474"})
		require.NoError(t, err)
		party, clientHash := sha256.Sum256([]byte("localhost")), sha256.Sum256(client)
		data := append(party[:], 0x05, 0, 0, 0, 1) // user present and verified, first use
		signed := sha256.Sum256(slices.Concat(data, clientHash[:]))
		signature, err := ecdsa.SignASN1(rand.Reader, key, signed[:])
		require.NoError(t, err)
		response, err := json.Marshal(map[string]any{
			"id": encode([]byte("credential")), "rawId": encode([]byte("credential")), "type": "public-key",
			"response": map[string]string{
				"clientDataJSON": encode(client), "authenticatorData": encode(data), "signature": encode(signature), "userHandle": encode([]byte(account.ID)),
			},
		})
		require.NoError(t, err)
		token, err := users.FinishPasskeyLogin(t.Context(), id, response, "", "")
		require.NoError(t, err)
		return token.AccessToken
	}
}

// A login with the account's own password or passkey proves that an unlinked
// account is native. It ends what an earlier takeover left: the owner's tokens
// work, those of the person at the provider don't.
func TestNativeLoginReclaimsAnAccountTakenOverBefore(t *testing.T) {
	provider := newOAuthPeople(t, map[string]OAuthUserInfo{"1": {Sub: "idp-1", PreferredUsername: "admin"}})
	configureFakeOAuthProvider(t, provider.url)

	t.Run("password", func(t *testing.T) {
		users := newOAuthSessionAuthenticator(t)
		NewOAuthManager(users)
		_, err := users.CreateUser(t.Context(), "admin", "password123", []Role{RoleAdmin})
		require.NoError(t, err)
		taken := markSignedInBefore(t, users, "admin", "1")

		for range 2 {
			login, _, err := users.Authenticate(t.Context(), "admin", "password123", "", "")
			require.NoError(t, err)
			_, err = users.ValidateToken(login.AccessToken)
			require.NoError(t, err)
			_, err = users.ValidateToken(taken)
			require.ErrorIs(t, err, ErrInvalidToken)
		}
		reopened, err := NewAuthenticator(users.config, users.storage)
		require.NoError(t, err)
		stored, _ := reopened.storedUser("admin")
		require.Empty(t, stored.Metadata)
	})

	t.Run("passkey", func(t *testing.T) {
		users := newTestPasskeyAuthenticator(t)
		NewOAuthManager(users)
		_, err := users.CreateUser(t.Context(), "admin", "password123", []Role{RoleAdmin})
		require.NoError(t, err)
		login := enrollWorkingPasskey(t, users, "admin")
		taken := markSignedInBefore(t, users, "admin", "1")
		token := login(t)
		_, err = users.ValidateToken(token)
		require.NoError(t, err)
		_, err = users.ValidateToken(taken)
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("wrong password", func(t *testing.T) {
		users := newOAuthSessionAuthenticator(t)
		NewOAuthManager(users)
		_, err := users.CreateUser(t.Context(), "admin", "password123", []Role{RoleAdmin})
		require.NoError(t, err)
		markSignedInBefore(t, users, "admin", "1")
		before, _ := users.storedUser("admin")
		_, _, err = users.Authenticate(t.Context(), "admin", "a wrong password", "", "")
		require.ErrorIs(t, err, ErrInvalidCredentials)
		after, _ := users.storedUser("admin")
		require.Equal(t, before.jwtKeyID, after.jwtKeyID)
		require.Equal(t, before.Metadata, after.Metadata)
	})

	t.Run("linked account", func(t *testing.T) {
		users := newOAuthSessionAuthenticator(t)
		manager := NewOAuthManager(users)
		_, err := users.CreateUser(t.Context(), "admin", "password123", []Role{RoleAdmin})
		require.NoError(t, err)
		subject := "idp-1"
		require.NoError(t, users.UpdateAccount(t.Context(), "admin", AccountChange{OAuthSubject: &subject}))
		_, session, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		_, _, err = users.Authenticate(t.Context(), "admin", "password123", "", "")
		require.NoError(t, err)
		_, err = users.ValidateToken(session)
		require.NoError(t, err, "both ways into the account are its owner's")
	})
}

// A change of the link ends every token of the account; the same link again
// changes nothing.
func TestOAuthLinkChanges(t *testing.T) {
	provider := newOAuthPeople(t, map[string]OAuthUserInfo{
		"1": {Sub: "idp-1", PreferredUsername: "one"}, "2": {Sub: "idp-2", PreferredUsername: "two"},
	})
	configureFakeOAuthProvider(t, provider.url)
	link := func(users *Authenticator, name, subject string) error {
		return users.UpdateAccount(t.Context(), name, AccountChange{OAuthSubject: &subject})
	}
	setup := func(t *testing.T) (*Authenticator, *OAuthManager, string) {
		users := newOAuthSessionAuthenticator(t)
		_, err := users.CreateUser(t.Context(), "alice", "password123", []Role{RoleEditor})
		require.NoError(t, err)
		login, _, err := users.Authenticate(t.Context(), "alice", "password123", "", "")
		require.NoError(t, err)
		return users, NewOAuthManager(users), login.AccessToken
	}
	valid := func(t *testing.T, users *Authenticator, token string) bool {
		_, err := users.ValidateToken(token)
		if err != nil {
			require.ErrorIs(t, err, ErrInvalidToken)
		}
		return err == nil
	}

	t.Run("native account", func(t *testing.T) {
		users, manager, native := setup(t)
		require.NoError(t, link(users, "alice", "idp-1"))
		require.False(t, valid(t, users, native))
		login, _, err := users.Authenticate(t.Context(), "alice", "password123", "", "")
		require.NoError(t, err)
		require.True(t, valid(t, users, login.AccessToken), "the password keeps working")
		user, _, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.Equal(t, "alice", user.Username)
		_, _, err = oauthSignIn(t, manager, "2")
		require.NoError(t, err)
		require.Equal(t, 2, users.UserCount(), "the other person has an account of their own")
	})

	t.Run("same person again", func(t *testing.T) {
		users, manager, _ := setup(t)
		require.NoError(t, link(users, "alice", "idp-1"))
		_, session, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.NoError(t, link(users, "alice", "idp-1"))
		require.True(t, valid(t, users, session))
	})

	t.Run("other person", func(t *testing.T) {
		users, manager, native := setup(t)
		require.NoError(t, link(users, "alice", "idp-1"))
		_, first, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.NoError(t, link(users, "alice", "idp-2"))
		require.False(t, valid(t, users, first))
		require.False(t, valid(t, users, native))
		user, second, err := oauthSignIn(t, manager, "2")
		require.NoError(t, err)
		require.Equal(t, "alice", user.Username)
		require.True(t, valid(t, users, second))
		require.False(t, valid(t, users, first))
		user, _, err = oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.Equal(t, "one", user.Username)
	})

	t.Run("removed", func(t *testing.T) {
		users, manager, _ := setup(t)
		require.NoError(t, link(users, "alice", "idp-1"))
		_, session, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.NoError(t, link(users, "alice", ""))
		require.False(t, valid(t, users, session))
		stored, _ := users.storedUser("alice")
		require.Empty(t, stored.Metadata)
		links, err := users.AccountLinks(t.Context(), "alice")
		require.NoError(t, err)
		require.Empty(t, links)
		login, _, err := users.Authenticate(t.Context(), "alice", "password123", "", "")
		require.NoError(t, err)
		require.True(t, valid(t, users, login.AccessToken))
	})

	t.Run("person of another account", func(t *testing.T) {
		users, manager, _ := setup(t)
		_, session, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		before, _ := users.storedUser("alice")
		subject, disabled := "idp-1", true
		err = users.UpdateAccount(t.Context(), "alice", AccountChange{Roles: []Role{RoleAdmin}, Disabled: &disabled, OAuthSubject: &subject})
		require.ErrorIs(t, err, errFineGrainedProviderSubjectBound)
		after, _ := users.storedUser("alice")
		require.Equal(t, before, after, "the whole change is refused")
		require.True(t, valid(t, users, session))
	})

	t.Run("deleted account", func(t *testing.T) {
		users, manager, _ := setup(t)
		first, session, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.NoError(t, users.DeleteUser(t.Context(), "one"))
		require.False(t, valid(t, users, session))
		second, _, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.NotEqual(t, first.ID, second.ID)
		require.NoError(t, users.DeleteUser(t.Context(), "one"))
		for _, record := range []storage.NodeID{fineGrainedProviderSubjectID(provider.url, "idp-1"), fineGrainedProviderBindingID(second.ID)} {
			_, err = users.storage.GetNode(t.Context(), record)
			require.ErrorIs(t, err, storage.ErrNotFound, "the link goes with its account")
		}

		// The link of an account deleted while no provider was configured binds nobody.
		third, _, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		t.Setenv("NORNICDB_AUTH_PROVIDER", "")
		require.NoError(t, users.DeleteUser(t.Context(), "one"))
		t.Setenv("NORNICDB_AUTH_PROVIDER", "oauth")
		fourth, _, err := oauthSignIn(t, manager, "1")
		require.NoError(t, err)
		require.NotEqual(t, third.ID, fourth.ID)
		require.NoError(t, users.DeleteUser(t.Context(), "one"))
		require.NoError(t, link(users, "alice", "idp-1"))
	})

	t.Run("refused", func(t *testing.T) {
		users, _, _ := setup(t)
		require.ErrorIs(t, link(users, "alice", " "), ErrInvalidFineGrainedPolicy)
		require.ErrorIs(t, link(users, "missing", "idp-1"), ErrUserNotFound)
		t.Setenv("NORNICDB_OAUTH_ISSUER", "https://name:secret@identity.example")
		require.ErrorIs(t, link(users, "alice", "idp-1"), ErrOAuthNotConfigured, "the issuer is stored and logged")
		t.Setenv("NORNICDB_AUTH_PROVIDER", "")
		require.ErrorIs(t, link(users, "alice", "idp-1"), ErrOAuthNotConfigured)
	})
}

// The statement that a refusal names can be run as it is.
func TestNamedLinkErrorQuotesNames(t *testing.T) {
	refused := &NamedLinkError{Username: "a`b", Provider: `it's \ here`, Subject: "idp-1"}
	require.Equal(t, "ALTER USER `a``b` REMOVE AUTH 'it\\'s \\\\ here'", refused.Statement())
	require.ErrorContains(t, refused, refused.Statement())
}

// The first sign-in stores the account and its link together or not at all.
func TestOAuthAccountAndLinkAreStoredTogether(t *testing.T) {
	provider := newOAuthPeople(t, map[string]OAuthUserInfo{"1": {Sub: "idp-1", PreferredUsername: "carol"}})
	configureFakeOAuthProvider(t, provider.url)
	refused := errors.New("storage refused the write")
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "system")
	fault := storagefault.NewMutationFailureEngine(engine, "", refused, 0, WithStoreTransaction)
	config := DefaultAuthConfig()
	config.JWTSecret = []byte("oauth-session-revalidation-test-secret-32b")
	users, err := NewAuthenticator(config, fault)
	require.NoError(t, err)
	manager := NewOAuthManager(users)

	for _, id := range []storage.NodeID{fineGrainedProviderSubjectID(provider.url, "idp-1"), "user:carol"} {
		fault.Select(storagefault.MutationCreate, id, 0)
		_, _, err = oauthSignIn(t, manager, "1")
		require.ErrorIs(t, err, refused)
		require.Zero(t, users.UserCount())
		_, err = fineGrainedProviderUserID(t.Context(), engine, provider.url, "idp-1")
		require.ErrorIs(t, err, storage.ErrNotFound)
		_, err = engine.GetNode(t.Context(), "user:carol")
		require.ErrorIs(t, err, storage.ErrNotFound)
	}
	fault.Select("", "", 0)
	_, _, err = oauthSignIn(t, manager, "1")
	require.NoError(t, err)
}

// With fine-grained access control the link that SET AUTH writes opens the
// account too. NORNICDB_FGAC_REQUIRE_LOCAL_USER keeps admitting only the
// accounts linked under NORNICDB_FGAC_OIDC_PROVIDER, which may name the issuer.
func TestOAuthSignInUsesTheFineGrainedLink(t *testing.T) {
	provider := newOAuthPeople(t, map[string]OAuthUserInfo{
		"1": {Sub: "employee-1", PreferredUsername: "analyst"},
		"2": {Sub: "employee-2", PreferredUsername: "analyst"},
		"3": {Sub: "employee-3", PreferredUsername: "carol"},
	})
	configureFakeOAuthProvider(t, provider.url)
	t.Setenv("NORNICDB_FGAC_OIDC_PROVIDER", "oidc-work")
	users, roles := currentRolesAuthenticator(t)
	runtime := NewFineGrainedRuntime(roles, fgacTestActions, nil, nil)
	runtime.SetSecurityDirectory(users, RoleMutationStores{Users: users})
	require.NoError(t, runtime.CreateUserAccount(t.Context(), FineGrainedAccount{
		Name: "analyst", Providers: map[string]string{"oidc-work": "employee-1"},
	}))
	manager := NewOAuthManager(users)

	analyst, token, err := oauthSignIn(t, manager, "1")
	require.NoError(t, err)
	require.Equal(t, "analyst", analyst.Username)
	_, err = users.ValidateToken(token)
	require.NoError(t, err)
	_, _, err = oauthSignIn(t, manager, "2")
	requireUnlinked(t, err, "analyst", provider.url, "employee-2")
	carol, _, err := oauthSignIn(t, manager, "3")
	require.NoError(t, err)
	entries, err := runtime.UserProviders(t.Context())
	require.NoError(t, err)
	shown := map[string]string{}
	for _, entry := range entries {
		if entry.Name != "native" {
			shown[entry.User.Username] = entry.Name + " " + entry.Subject
		}
	}
	require.Equal(t, map[string]string{"analyst": "oidc-work employee-1", "carol": provider.url + " employee-3"}, shown)

	require.NoError(t, runtime.AlterUser(t.Context(), "carol", FineGrainedUserAlteration{
		Providers: &FineGrainedProviderChange{Remove: []string{provider.url}},
	}))
	_, _, err = oauthSignIn(t, manager, "3")
	requireUnlinked(t, err, "carol", provider.url, "employee-3")
	subject := "employee-3"
	require.NoError(t, users.UpdateAccount(t.Context(), "carol", AccountChange{OAuthSubject: &subject}))

	t.Setenv("NORNICDB_FGAC_REQUIRE_LOCAL_USER", "true")
	_, _, err = oauthSignIn(t, manager, "3")
	require.ErrorIs(t, err, ErrInvalidCredentials)
	t.Setenv("NORNICDB_FGAC_OIDC_PROVIDER", provider.url)
	again, _, err := oauthSignIn(t, manager, "3")
	require.NoError(t, err)
	require.Equal(t, carol.ID, again.ID)
}

// Under fine-grained access control accounts and links are replicated: a change
// of the link and the end of the earlier tokens reach a standby as one entry,
// so no state of the standby has one without the other.
func TestStandbyEndsTokensWithTheChangeOfTheLink(t *testing.T) {
	provider := newOAuthPeople(t, map[string]OAuthUserInfo{
		"1": {Sub: "idp-1", PreferredUsername: "one"}, "2": {Sub: "idp-2", PreferredUsername: "two"},
	})
	configureFakeOAuthProvider(t, provider.url)
	t.Setenv("NORNICDB_FGAC_OIDC_PROVIDER", "oidc-work")
	engines := make([]storage.Engine, 2)
	logs := make([]*replication.StorageAdapter, 2)
	for i := range engines {
		engines[i] = fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
		var err error
		logs[i], err = replication.NewStorageAdapterWithWAL(engines[i], t.TempDir())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, logs[i].Close()) })
	}
	primary := replication.NewStandaloneReplicator(replication.DefaultConfig(), logs[0])
	require.NoError(t, primary.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, primary.Shutdown()) })
	directory := func(engine storage.Engine) (*Authenticator, *FineGrainedRuntime) {
		system := storage.NewNamespacedEngine(engine, "system")
		config := DefaultAuthConfig()
		config.JWTSecret = []byte("oauth-session-revalidation-test-secret-32b")
		users, err := NewAuthenticator(config, system)
		require.NoError(t, err)
		runtime := NewFineGrainedRuntime(NewRoleStore(system), fgacTestActions, nil, nil)
		runtime.SetSecurityDirectory(users, RoleMutationStores{Users: users})
		return users, runtime
	}
	users, runtime := directory(replication.NewReplicatedEngine(engines[0], primary, 0))
	manager := NewOAuthManager(users)
	var applied uint64
	// Each entry is a state in which the standby may take over.
	standby := func(check func(*Authenticator)) {
		t.Helper()
		require.NoError(t, logs[0].FlushWAL())
		entries, err := logs[0].GetWALEntries(applied, 100)
		require.NoError(t, err)
		require.NotEmpty(t, entries)
		for _, entry := range entries {
			applied, err = replication.NewWALApplier(logs[1]).ApplyBatch(t.Context(), []*replication.WALEntry{entry})
			require.NoError(t, err)
			users, _ := directory(engines[1])
			NewOAuthManager(users)
			check(users)
		}
	}

	require.NoError(t, runtime.CreateUserAccount(t.Context(), FineGrainedAccount{Name: "alice", Providers: map[string]string{"oidc-work": "idp-1"}}))
	_, first, err := oauthSignIn(t, manager, "1")
	require.NoError(t, err)
	standby(func(*Authenticator) {})
	replica, _ := directory(engines[1])
	NewOAuthManager(replica)
	_, err = replica.ValidateToken(first)
	require.NoError(t, err)

	require.NoError(t, runtime.AlterUser(t.Context(), "alice", FineGrainedUserAlteration{
		Providers: &FineGrainedProviderChange{Set: map[string]string{"oidc-work": "idp-2"}},
	}))
	_, second, err := oauthSignIn(t, manager, "2")
	require.NoError(t, err)
	standby(func(replica *Authenticator) {
		_, err := replica.ValidateToken(first)
		require.ErrorIs(t, err, ErrInvalidToken)
	})
	replica, _ = directory(engines[1])
	NewOAuthManager(replica)
	_, err = replica.ValidateToken(second)
	require.NoError(t, err)
}
