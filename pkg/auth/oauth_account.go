package auth

// Whose account a sign-in through the OAuth provider opens.
//
// A person is the pair of issuer and subject: the provider promises that a
// subject is unique and stays with its person. The user name it sends is
// neither; several people may share one, and anybody may take one that exists
// here. It only names the account a first sign-in creates, and never selects
// an existing one.
//
// The link is the provider binding that Cypher's SET AUTH writes too
// (fine_grained_provider_bindings.go), with the issuer as the provider's name.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/orneryd/nornicdb/pkg/security"
)

// ErrOAuthNotConfigured refuses to link an account while no OAuth provider is
// configured.
var ErrOAuthNotConfigured = errors.New("OAuth not configured")

// UnlinkedAccountError refuses a sign-in whose user name belongs to an account
// that is not linked to this person. An administrator can link it
// (AccountChange.OAuthSubject).
type UnlinkedAccountError struct {
	Username string
	Issuer   string
	Subject  string
}

func (e *UnlinkedAccountError) Error() string {
	return fmt.Sprintf("the account %q is not linked to this sign-in", e.Username)
}

// oauthIssuer is the provider name under which accounts are linked to people of
// the configured OAuth provider: its issuer, with or without a slash at the
// end. It is empty while no provider is configured, and for an address that no
// sign-in accepts, such as one with credentials: the name is stored and logged.
func oauthIssuer() string {
	config := GetOAuthConfig()
	if !config.IsConfigured() || security.ValidateURL(config.Issuer, security.URLPolicy{SchemePolicy: security.URLAbsoluteScheme, MaxLength: -1, HostPolicy: security.URLAnyHost, RejectCredentials: true}) != nil {
		return ""
	}
	return strings.TrimRight(config.Issuer, "/")
}

// fineGrainedOAuthProvider is the name of the OAuth provider in Cypher's SET
// AUTH.
func fineGrainedOAuthProvider() string {
	if name := strings.TrimSpace(os.Getenv("NORNICDB_FGAC_OIDC_PROVIDER")); name != "" {
		return name
	}
	return "oidc"
}

// oauthProviderNames returns the names under which an account can be linked to
// a person of the configured provider, in the order they are asked. With
// fine-grained access control a link written with SET AUTH goes first.
func (a *Authenticator) oauthProviderNames() []string {
	issuer := oauthIssuer()
	switch {
	case issuer == "":
		return nil
	case a.fgacUsers != nil:
		return []string{fineGrainedOAuthProvider(), issuer}
	default:
		return []string{issuer}
	}
}

// oauthAccount returns the account linked to one person of the configured
// provider, or ErrUserNotFound.
func (a *Authenticator) oauthAccount(ctx context.Context, subject string) (*User, error) {
	for _, provider := range a.oauthProviderNames() {
		if user, err := a.accountLinkedTo(ctx, provider, subject); !errors.Is(err, ErrUserNotFound) {
			return user, err
		}
	}
	return nil, ErrUserNotFound
}

// OAuthSubject returns the subject of the person at the configured OAuth
// provider to whom the account is linked, or "" if there is none.
func (a *Authenticator) OAuthSubject(ctx context.Context, username string) (string, error) {
	user, exists := a.storedUser(username)
	if !exists {
		return "", ErrUserNotFound
	}
	return a.oauthSubjectOf(ctx, user)
}

func (a *Authenticator) oauthSubjectOf(ctx context.Context, user *User) (string, error) {
	providers := a.oauthProviderNames()
	if len(providers) == 0 {
		return "", nil
	}
	linked, err := readFineGrainedProviderBindings(ctx, a.storage, user.ID)
	if err != nil {
		return "", err
	}
	for _, provider := range providers {
		if subject := linked[provider]; subject != "" {
			return subject, nil
		}
	}
	return "", nil
}

// signInAccount returns the account of the person who signed in. The first
// sign-in creates it, linked, under the name the provider sends and with the
// roles it claims, as far as they exist here (ConvertOAuthRoles). A name that
// is taken refuses the sign-in with UnlinkedAccountError, whoever has it: the
// stored record of an account that was used through the provider before
// accounts were linked doesn't tell whether a sign-in made it or took it over,
// nor who that was.
func (m *OAuthManager) signInAccount(ctx context.Context, person *OAuthUserInfo) (*User, error) {
	a := m.authenticator
	if strings.TrimSpace(person.Sub) == "" {
		return nil, errors.New("the provider sent no subject (sub), so the person can't be identified")
	}
	user, err := a.oauthAccount(ctx, person.Sub)
	if err == nil {
		return a.copyUserForToken(user), nil
	}
	if !errors.Is(err, ErrUserNotFound) {
		return nil, fmt.Errorf("failed to find the user's account: %w", err)
	}

	username := person.PreferredUsername
	if username == "" {
		username = person.Email
	}
	if username == "" {
		username = person.Sub
	}
	roles, err := ConvertOAuthRoles(person.Roles, func(name string) (bool, error) {
		return a.customRoleExists(ctx, name)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read the user's roles: %w", err)
	}
	// OAuth users do not have a native password to memorize; the account gets an
	// unguessable random one.
	created, err := a.createUserRecord(ctx, username, newTokenID(), roles, userCreateRecord{
		providers: map[string]string{oauthIssuer(): person.Sub},
	})
	if errors.Is(err, ErrUserExists) {
		// A sign-in of the same person at the same moment may have created it.
		if user, err := a.oauthAccount(ctx, person.Sub); err == nil {
			return a.copyUserForToken(user), nil
		}
		return nil, &UnlinkedAccountError{Username: username, Issuer: oauthIssuer(), Subject: person.Sub}
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create user: %w", err)
	}
	return created, nil
}

// setOAuthSubject links the account to one person at the configured provider,
// or with "" to nobody. Whoever used the account through the provider so far
// loses it with every token, unless this very person is linked already.
func (a *Authenticator) setOAuthSubject(ctx context.Context, username, subject string) error {
	issuer := oauthIssuer()
	if issuer == "" {
		return ErrOAuthNotConfigured
	}
	change := &FineGrainedProviderChange{Remove: []string{issuer}}
	details := "OAuth link removed"
	if subject != "" {
		change.Set = map[string]string{issuer: subject}
		details = fmt.Sprintf("linked to the OAuth subject %q", subject)
	}
	return a.mutateStoredUserWithProviders(ctx, username, "OAuth link", func(user *User) (AuditEvent, error) {
		linked, err := readFineGrainedProviderBindings(ctx, a.storage, user.ID)
		if err != nil {
			return AuditEvent{}, err
		}
		if current := linked[issuer]; current == "" && usedThroughOAuth(user) || current != "" && current != subject {
			endOAuthUse(user)
		}
		return AuditEvent{EventType: "user_update", Details: details}, nil
	}, nil, change)
}

// usedThroughOAuth reports whether a sign-in through the provider has opened
// the account.
func usedThroughOAuth(user *User) bool { return user.Metadata["auth_method"] == "oauth" }

// endOAuthUse removes what sign-ins through the provider left on the account
// and ends every token signed for it.
func endOAuthUse(user *User) {
	for _, key := range []string{"auth_method", "oauth_access_token", "oauth_token_expiry", "oauth_refresh_token"} {
		delete(user.Metadata, key)
	}
	user.jwtKeyID = newTokenID()
	user.revokedTokens = nil
}

// reclaimNativeAccount runs when somebody has logged in with the account's
// password or passkey. Accounts made by a sign-in have a password nobody knows,
// so this login proves that an unlinked account is native, and that sign-ins
// through the provider had taken it over before accounts were linked: they end
// here. Until then the account's own tokens would follow the provider's session
// too, and be refused. The same holds once no provider, or another one, is
// configured.
func (a *Authenticator) reclaimNativeAccount(ctx context.Context, user *User) {
	if !usedThroughOAuth(user) {
		return
	}
	if subject, err := a.oauthSubjectOf(ctx, user); err != nil || subject != "" {
		return
	}
	endOAuthUse(user)
	a.audit(AuditEvent{
		EventType: "account_jwt_rotated", Username: user.Username, UserID: user.ID, Success: true,
		Details: "native login ended the OAuth sign-ins of an account that is not linked",
	})
}
