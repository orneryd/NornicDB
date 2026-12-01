package auth

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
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
	maxAccountPasskeys   = 20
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
}

type passkeyChallenge struct {
	session      webauthn.SessionData
	accountID    string // Nonempty only for enrollment.
	passwordHash string
	keyID        string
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
	return &passkeyAuthenticator{web: rp, pending: make(map[string]passkeyChallenge)}, nil
}

func (a *passkeyAuthenticator) put(session *webauthn.SessionData, challenge passkeyChallenge) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	for id, saved := range a.pending {
		if !now.Before(saved.session.Expires) {
			delete(a.pending, id)
		}
	}
	if len(a.pending) >= maxPasskeyChallenges {
		return "", ErrPasskeyBusy
	}
	session.Expires = now.Add(passkeyTimeout)
	challenge.session = *session
	id := newTokenID()
	a.pending[id] = challenge
	return id, nil
}

func (a *passkeyAuthenticator) take(id, accountID string) (passkeyChallenge, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	saved, ok := a.pending[id]
	if !ok || saved.accountID != accountID {
		return passkeyChallenge{}, ErrInvalidPasskey
	}
	delete(a.pending, id)
	if !time.Now().Before(saved.session.Expires) {
		return passkeyChallenge{}, ErrInvalidPasskey
	}
	return saved, nil
}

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
	id, err := a.passkeyAuth.put(session, passkeyChallenge{accountID: user.ID, passwordHash: user.PasswordHash, keyID: user.jwtKeyID})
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

// BeginPasskeyLogin creates a discoverable challenge for platform and roaming keys.
func (a *Authenticator) BeginPasskeyLogin() (string, *protocol.CredentialAssertion, error) {
	if a.passkeyAuth == nil {
		return "", nil, ErrInvalidPasskey
	}
	options, session, err := a.passkeyAuth.web.BeginDiscoverableLogin(webauthn.WithUserVerification(protocol.VerificationRequired))
	if err != nil {
		return "", nil, err
	}
	id, err := a.passkeyAuth.put(session, passkeyChallenge{})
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
	var username string
	var authenticated *User
	a.mu.RLock()
	for name, user := range a.users {
		if user.ID == string(parsed.Response.UserHandle) {
			username = name
			break
		}
	}
	a.mu.RUnlock()
	if username == "" {
		return nil, ErrInvalidPasskey
	}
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
