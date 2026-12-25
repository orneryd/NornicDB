package auth

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-webauthn/webauthn/protocol"
	"github.com/go-webauthn/webauthn/webauthn"
	"golang.org/x/crypto/bcrypt"
)

const (
	passkeyTimeout       = 5 * time.Minute
	maxPasskeyChallenges = 2048
	// maxPasskeyScopeChallenges bounds the challenges one quota scope holds at
	// once: one unauthenticated login peer, or one authenticated enrollment
	// account. A scope therefore stays well inside the global store, so other
	// peers keep beginning ceremonies while one peer is at its quota.
	maxPasskeyScopeChallenges = 128
	maxAccountPasskeys        = 20
)

var (
	// ErrInvalidPasskey reports an invalid or expired WebAuthn response.
	ErrInvalidPasskey = errors.New("invalid or expired passkey response")
	// ErrPasskeyBusy reports that the bounded challenge store is full.
	ErrPasskeyBusy = errors.New("too many passkey requests, try again shortly")
	// ErrPasskeyLimit reports that the account cannot enroll another credential.
	ErrPasskeyLimit = errors.New("account has reached its passkey limit")
)

type passkeyAuthenticator struct {
	web     *webauthn.WebAuthn
	mu      sync.Mutex
	pending map[string]passkeyChallenge
	// scopes counts the pending challenges admitted under each quota scope.
	scopes map[string]int
}

type passkeyChallenge struct {
	session      webauthn.SessionData
	accountID    string // Nonempty only for enrollment.
	passwordHash string
	keyID        string
	scope        string // Quota scope that admitted this challenge.
}

type storedPasskey struct {
	Credential webauthn.Credential `json:"credential"`
	CreatedAt  time.Time           `json:"created_at"`
}

// PasskeyInfo is safe to return to the account owner for credential management.
type PasskeyInfo struct {
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"created_at"`
}

type passkeyUser struct{ account *User }

func (u passkeyUser) WebAuthnID() []byte          { return []byte(u.account.ID) }
func (u passkeyUser) WebAuthnName() string        { return u.account.Username }
func (u passkeyUser) WebAuthnDisplayName() string { return u.account.Username }

func (u passkeyUser) WebAuthnCredentials() []webauthn.Credential {
	credentials := make([]webauthn.Credential, len(u.account.passkeys))
	for i, passkey := range u.account.passkeys {
		credentials[i] = passkey.Credential
	}
	return credentials
}

func newPasskeyAuthenticator(origin string) (*passkeyAuthenticator, error) {
	parsed, err := url.Parse(origin)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Path != "" ||
		parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
		(parsed.Scheme != "https" && !(parsed.Scheme == "http" && parsed.Hostname() == "localhost")) {
		return nil, errors.New("WebAuthn origin must be an HTTPS origin or http://localhost with an optional port")
	}
	rp, err := webauthn.New(&webauthn.Config{
		RPID: parsed.Hostname(), RPDisplayName: "NornicDB", RPOrigins: []string{origin},
		AuthenticatorSelection: protocol.AuthenticatorSelection{
			ResidentKey:      protocol.ResidentKeyRequirementRequired,
			UserVerification: protocol.VerificationRequired,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("invalid WebAuthn configuration: %w", err)
	}
	return &passkeyAuthenticator{
		web:     rp,
		pending: make(map[string]passkeyChallenge),
		scopes:  make(map[string]int),
	}, nil
}

// put admits one pending challenge for scope. The global cap and the scope cap
// are both enforced after expired challenges are dropped, so lapsed challenges
// never hold a peer's quota.
func (a *passkeyAuthenticator) put(session *webauthn.SessionData, challenge passkeyChallenge, scope string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	a.dropExpired(now)
	if len(a.pending) >= maxPasskeyChallenges || a.scopes[scope] >= maxPasskeyScopeChallenges {
		return "", ErrPasskeyBusy
	}
	session.Expires = now.Add(passkeyTimeout)
	challenge.session = *session
	challenge.scope = scope
	id := newTokenID()
	a.pending[id] = challenge
	a.scopes[scope]++
	return id, nil
}

// dropExpired removes every expired pending challenge with its scope count.
// The caller holds mu.
func (a *passkeyAuthenticator) dropExpired(now time.Time) {
	for id, saved := range a.pending {
		if !now.Before(saved.session.Expires) {
			a.drop(id)
		}
	}
}

// drop removes one pending challenge and releases its scope count. The caller
// holds mu.
func (a *passkeyAuthenticator) drop(id string) {
	saved := a.pending[id]
	delete(a.pending, id)
	if remaining := a.scopes[saved.scope] - 1; remaining > 0 {
		a.scopes[saved.scope] = remaining
	} else {
		delete(a.scopes, saved.scope)
	}
}

func (a *passkeyAuthenticator) take(id, accountID string) (passkeyChallenge, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	saved, ok := a.pending[id]
	if !ok || saved.accountID != accountID {
		return passkeyChallenge{}, ErrInvalidPasskey
	}
	a.drop(id)
	if !time.Now().Before(saved.session.Expires) {
		return passkeyChallenge{}, ErrInvalidPasskey
	}
	return saved, nil
}

// passkeySourceScope is the quota scope of one unauthenticated login peer. It
// is derived from the connection's own peer address: forwarding headers are
// caller-controlled, so they must never select, widen or escape a peer's quota.
func passkeySourceScope(remoteAddr string) string {
	host := strings.TrimSpace(remoteAddr)
	if peer, _, err := net.SplitHostPort(host); err == nil {
		host = peer
	}
	if address := net.ParseIP(host); address != nil {
		host = address.String()
	}
	return "source:" + strings.ToLower(host)
}

// passkeyAccountScope is the quota scope of one authenticated account's
// enrollment.
func passkeyAccountScope(accountID string) string { return "account:" + accountID }

// PasskeysEnabled reports whether browser WebAuthn ceremonies are configured.
func (a *Authenticator) PasskeysEnabled() bool { return a.passkeyAuth != nil }

// AllowsPasskeyOrigin checks the configured browser origin for WebAuthn requests.
func (a *Authenticator) AllowsPasskeyOrigin(origin string) bool {
	return origin == "" || origin == a.config.WebAuthnOrigin
}

func (a *Authenticator) currentPasskeyAccount(ctx context.Context, claims *JWTClaims) (*User, error) {
	if a.passkeyAuth == nil || claims == nil {
		return nil, ErrInvalidCredentials
	}
	if a.fgacUsers != nil {
		if err := a.refreshFineGrainedUsers(ctx); err != nil {
			return nil, err
		}
	}
	user, _ := a.storedUser(claims.Username)
	if !accountMatchesClaims(user, claims) || user.PasswordChangeRequired ||
		(claims.Exp > 0 && claims.Exp <= time.Now().Unix()) {
		return nil, ErrInvalidCredentials
	}
	return user, nil
}

// BeginPasskeyRegistration starts an enrollment after confirming the account password.
func (a *Authenticator) BeginPasskeyRegistration(ctx context.Context, claims *JWTClaims, password string) (string, *protocol.CredentialCreation, error) {
	user, err := a.currentPasskeyAccount(ctx, claims)
	if err != nil {
		return "", nil, err
	}
	if bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)) != nil {
		return "", nil, ErrInvalidCredentials
	}
	if len(user.passkeys) >= maxAccountPasskeys {
		return "", nil, ErrPasskeyLimit
	}
	exclusions := make([]protocol.CredentialDescriptor, 0, len(user.passkeys))
	for _, passkey := range user.passkeys {
		exclusions = append(exclusions, passkey.Credential.Descriptor())
	}
	options, session, err := a.passkeyAuth.web.BeginRegistration(passkeyUser{user}, webauthn.WithExclusions(exclusions))
	if err != nil {
		return "", nil, err
	}
	id, err := a.passkeyAuth.put(session, passkeyChallenge{accountID: user.ID, passwordHash: user.PasswordHash, keyID: user.jwtKeyID}, passkeyAccountScope(user.ID))
	return id, options, err
}

// FinishPasskeyRegistration verifies and persists the credential under the same account.
func (a *Authenticator) FinishPasskeyRegistration(ctx context.Context, claims *JWTClaims, id string, response []byte) error {
	if a.passkeyAuth == nil || claims == nil {
		return ErrInvalidCredentials
	}
	challenge, err := a.passkeyAuth.take(id, claims.Sub)
	if err != nil {
		return err
	}
	parsed, err := protocol.ParseCredentialCreationResponseBytes(response)
	if err != nil {
		return ErrInvalidPasskey
	}
	return a.mutateStoredUser(ctx, claims.Username, "passkey enrollment", func(user *User) (AuditEvent, error) {
		if !accountMatchesClaims(user, claims) || user.ID != challenge.accountID || user.jwtKeyID != challenge.keyID ||
			user.PasswordHash != challenge.passwordHash || user.PasswordChangeRequired ||
			(claims.Exp > 0 && time.Now().Unix() >= claims.Exp) {
			return AuditEvent{}, ErrInvalidCredentials
		}
		if len(user.passkeys) >= maxAccountPasskeys {
			return AuditEvent{}, ErrPasskeyLimit
		}
		credential, err := a.passkeyAuth.web.CreateCredential(passkeyUser{user}, challenge.session, parsed)
		if err != nil || passkeyIndex(user.passkeys, credential.ID) >= 0 {
			return AuditEvent{}, ErrInvalidPasskey
		}
		user.passkeys = append(slices.Clone(user.passkeys), storedPasskey{Credential: *credential, CreatedAt: time.Now().UTC()})
		return AuditEvent{EventType: "passkey_enrolled"}, nil
	}, nil)
}

// BeginPasskeyLogin creates a discoverable challenge for platform and roaming
// keys. Call BeginPasskeyLoginForPeer from an HTTP boundary so one caller cannot
// exhaust the shared challenge store.
func (a *Authenticator) BeginPasskeyLogin() (string, *protocol.CredentialAssertion, error) {
	return a.BeginPasskeyLoginForPeer("")
}

// BeginPasskeyLoginForPeer creates a discoverable challenge for the connection's
// peer address. Forwarding headers must not be supplied as remoteAddr.
func (a *Authenticator) BeginPasskeyLoginForPeer(remoteAddr string) (string, *protocol.CredentialAssertion, error) {
	if a.passkeyAuth == nil {
		return "", nil, ErrInvalidPasskey
	}
	options, session, err := a.passkeyAuth.web.BeginDiscoverableLogin(webauthn.WithUserVerification(protocol.VerificationRequired))
	if err != nil {
		return "", nil, err
	}
	id, err := a.passkeyAuth.put(session, passkeyChallenge{}, passkeySourceScope(remoteAddr))
	return id, options, err
}

// FinishPasskeyLogin checks the account, credential and user verification before
// issuing the standard NornicDB session.
func (a *Authenticator) FinishPasskeyLogin(ctx context.Context, id string, response []byte, ipAddress, userAgent string) (*TokenResponse, error) {
	if a.passkeyAuth == nil {
		return nil, ErrInvalidPasskey
	}
	challenge, err := a.passkeyAuth.take(id, "")
	if err != nil {
		return nil, err
	}
	parsed, err := protocol.ParseCredentialRequestResponseBytes(response)
	if err != nil {
		return nil, ErrInvalidPasskey
	}
	// The library validates the signature and user handle against this account.
	// Credential removal and authenticator counters share the ordered user writer.
	if a.fgacUsers != nil {
		if err := a.refreshFineGrainedUsers(ctx); err != nil {
			return nil, err
		}
	}
	// The user handle is unauthenticated input: resolve its account through the
	// passkey user-ID index instead of comparing it against every stored user.
	username, ok := a.passkeyUsername(string(parsed.Response.UserHandle))
	if !ok {
		return nil, ErrInvalidPasskey
	}
	var authenticated *User
	err = a.mutateStoredUser(ctx, username, "passkey login", func(user *User) (AuditEvent, error) {
		if user.Disabled || user.PasswordChangeRequired || user.ID != string(parsed.Response.UserHandle) {
			return AuditEvent{}, ErrInvalidPasskey
		}
		index := passkeyIndex(user.passkeys, parsed.RawID)
		if index < 0 {
			return AuditEvent{}, ErrInvalidPasskey
		}
		_, credential, err := a.passkeyAuth.web.ValidatePasskeyLogin(func(_, _ []byte) (webauthn.User, error) {
			return passkeyUser{user}, nil
		}, challenge.session, parsed)
		if err != nil || credential.Authenticator.CloneWarning {
			return AuditEvent{}, ErrInvalidPasskey
		}
		user.passkeys = slices.Clone(user.passkeys)
		user.passkeys[index].Credential = *credential
		user.LastLogin = time.Now()
		user.FailedLogins = 0
		user.LockedUntil = time.Time{}
		a.reclaimNativeAccount(ctx, user)
		authenticated = user
		return AuditEvent{EventType: "passkey_used", IPAddress: ipAddress, UserAgent: userAgent}, nil
	}, nil)
	if errors.Is(err, ErrUserNotFound) {
		return nil, ErrInvalidPasskey
	}
	if err != nil {
		return nil, err
	}
	token, _, err := a.finishNativeLogin(authenticated, ipAddress, userAgent)
	return token, err
}

func passkeyIndex(passkeys []storedPasskey, id []byte) int {
	return slices.IndexFunc(passkeys, func(passkey storedPasskey) bool { return bytes.Equal(passkey.Credential.ID, id) })
}

// ListPasskeys returns the current account's enrolled credential descriptors.
func (a *Authenticator) ListPasskeys(ctx context.Context, claims *JWTClaims) ([]PasskeyInfo, error) {
	user, err := a.currentPasskeyAccount(ctx, claims)
	if err != nil {
		return nil, err
	}
	result := make([]PasskeyInfo, 0, len(user.passkeys))
	for _, passkey := range user.passkeys {
		result = append(result, PasskeyInfo{ID: base64.RawURLEncoding.EncodeToString(passkey.Credential.ID), CreatedAt: passkey.CreatedAt})
	}
	return result, nil
}

// RemovePasskey deletes one enrolled credential after confirming the account password.
func (a *Authenticator) RemovePasskey(ctx context.Context, claims *JWTClaims, id, password string) error {
	current, err := a.currentPasskeyAccount(ctx, claims)
	if err != nil {
		return err
	}
	if bcrypt.CompareHashAndPassword([]byte(current.PasswordHash), []byte(password)) != nil {
		return ErrInvalidCredentials
	}
	credentialID, err := base64.RawURLEncoding.Strict().DecodeString(strings.TrimSpace(id))
	if err != nil {
		return ErrInvalidPasskey
	}
	return a.mutateStoredUser(ctx, claims.Username, "passkey removal", func(user *User) (AuditEvent, error) {
		if !accountMatchesClaims(user, claims) || current.PasswordHash != user.PasswordHash || user.PasswordChangeRequired ||
			(claims.Exp > 0 && time.Now().Unix() >= claims.Exp) {
			return AuditEvent{}, ErrInvalidCredentials
		}
		index := passkeyIndex(user.passkeys, credentialID)
		if index < 0 {
			return AuditEvent{}, ErrInvalidPasskey
		}
		user.passkeys = slices.Delete(slices.Clone(user.passkeys), index, index+1)
		return AuditEvent{EventType: "passkey_removed"}, nil
	}, nil)
}

// passkeyUserIndex resolves a WebAuthn user handle to an account name without
// walking the account directory: a login finish is unauthenticated and supplies
// that handle, so the lookup must not cost one comparison per stored account.
//
// The index holds account names, not records: the published record stays owned
// by the user-record writer, and a republished record cannot leave a stale
// pointer behind. Entries cover exactly the accounts that have an enrolled
// credential, the only population a discoverable login can assert.
//
// It is derived state, so canonical publication keeps it in step while mu is
// held: publishStoredUser and forgetStoredUser update it entry by entry, and
// replaceStoredUsers (initial load, restore, fine-grained refresh) rebases it on
// the replacement image.
type passkeyUserIndex struct {
	byID   map[string]string
	loaded bool
}

// lookup returns the account name that owns userHandle. The caller holds mu.
func (i *passkeyUserIndex) lookup(userHandle string) (string, bool) {
	if !i.loaded {
		return "", false
	}
	username, ok := i.byID[userHandle]
	return username, ok
}

// load builds the index from a published directory image. The caller holds mu.
func (i *passkeyUserIndex) load(users map[string]*User) {
	i.byID = make(map[string]string, len(users))
	for username, user := range users {
		if len(user.passkeys) > 0 {
			i.byID[user.ID] = username
		}
	}
	i.loaded = true
}

// rebase rebuilds a loaded index over a complete directory image; an index that
// was never built stays unbuilt. The caller holds mu.
func (i *passkeyUserIndex) rebase(users map[string]*User) {
	if !i.loaded {
		return
	}
	i.load(users)
}

// clear drops the index so the next lookup rebuilds it from the current
// directory.
func (i *passkeyUserIndex) clear() {
	i.byID = nil
	i.loaded = false
}

// replace applies the publication of one account record: previous is the
// record the directory held for username, or nil. An index that was never built
// stays unbuilt. The caller holds mu.
func (i *passkeyUserIndex) replace(username string, previous, current *User) {
	if !i.loaded {
		return
	}
	if previous != nil && len(previous.passkeys) > 0 {
		delete(i.byID, previous.ID)
	}
	if current != nil && len(current.passkeys) > 0 {
		i.byID[current.ID] = username
	}
}

// passkeyUsername resolves the account that owns an unauthenticated login's
// user handle. The first lookup after a directory replacement builds the index
// under the write lock; every later lookup reads it under the read lock.
func (a *Authenticator) passkeyUsername(userHandle string) (string, bool) {
	if userHandle == "" {
		return "", false
	}
	a.mu.RLock()
	if a.passkeyUsers.loaded {
		username, ok := a.passkeyUsers.lookup(userHandle)
		a.mu.RUnlock()
		return username, ok
	}
	a.mu.RUnlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.passkeyUsers.loaded {
		a.passkeyUsers.load(a.users)
	}
	return a.passkeyUsers.lookup(userHandle)
}
