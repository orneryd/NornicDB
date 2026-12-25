// Package auth provides OAuth 2.0 authentication support for NornicDB.
//
// This package implements OAuth 2.0 authorization code flow with token validation
// and refresh capabilities. It integrates with external OAuth providers to authenticate
// users and issue NornicDB JWT tokens.
//
// OAuth Flow:
//  1. User initiates OAuth login → redirects to OAuth provider
//  2. User authenticates with OAuth provider
//  3. OAuth provider redirects back with authorization code
//  4. Exchange code for access token
//  5. Get user info from OAuth provider
//  6. Find the NornicDB account linked to this issuer and subject, or create it
//  7. Issue NornicDB JWT token
//  8. Validate OAuth tokens on subsequent requests
//
// Security Features:
//   - CSRF protection via state parameter
//   - OAuth token validation on each request
//   - Automatic token refresh when expired
//   - Short-lived NornicDB tokens (match OAuth token expiry)
//
// Example Usage:
//
//	// Configure OAuth
//	os.Setenv("NORNICDB_AUTH_PROVIDER", "oauth")
//	os.Setenv("NORNICDB_OAUTH_ISSUER", "http://localhost:8888")
//	os.Setenv("NORNICDB_OAUTH_CLIENT_ID", "nornicdb-local-test")
//	os.Setenv("NORNICDB_OAUTH_CLIENT_SECRET", "local-test-secret-123")
//	os.Setenv("NORNICDB_OAUTH_CALLBACK_URL", "http://localhost:7474/auth/oauth/callback")
//
//	// Create OAuth manager
//	oauthMgr := oauth.NewManager(authenticator)
//
//	// Generate authorization URL
//	state, authURL, err := oauthMgr.GenerateAuthURL("http://localhost:7474")
//
//	// Handle callback
//	user, token, expiry, err := oauthMgr.HandleCallback(r.Context(), code, state)
package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/pkg/security"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/observability"
)

// OAuthManager manages OAuth 2.0 authentication flow and token validation.
type OAuthManager struct {
	authenticator *Authenticator
	states        map[string]time.Time // OAuth state storage (CSRF protection)
	statesMu      sync.RWMutex
}

// OAuthConfig holds OAuth provider configuration.
type OAuthConfig struct {
	Provider     string // "oauth" to enable
	Issuer       string // OAuth provider base URL
	ClientID     string // OAuth client ID
	ClientSecret string // OAuth client secret
	CallbackURL  string // OAuth callback URL
}

// OAuthTokenData represents an OAuth access token response.
type OAuthTokenData struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int64  `json:"expires_in"`
	Scope        string `json:"scope"`
	RefreshToken string `json:"refresh_token,omitempty"`
}

// OAuthUserInfo represents user information from OAuth provider.
type OAuthUserInfo struct {
	Sub                string   `json:"sub"`
	Email              string   `json:"email"`
	PreferredUsername  string   `json:"preferred_username"`
	Roles              []string `json:"roles"`
	providerAttributes map[string]any
}

// NewOAuthManager creates a new OAuth manager.
func NewOAuthManager(authenticator *Authenticator) *OAuthManager {
	manager := &OAuthManager{
		authenticator: authenticator,
		states:        make(map[string]time.Time),
	}
	if authenticator != nil {
		authenticator.mu.Lock()
		authenticator.oauthSessions = manager
		authenticator.mu.Unlock()
	}
	return manager
}

// GetConfig returns the current OAuth configuration from environment variables.
func GetOAuthConfig() *OAuthConfig {
	provider := os.Getenv("NORNICDB_AUTH_PROVIDER")
	if provider != "oauth" {
		return nil
	}

	return &OAuthConfig{
		Provider:     provider,
		Issuer:       os.Getenv("NORNICDB_OAUTH_ISSUER"),
		ClientID:     os.Getenv("NORNICDB_OAUTH_CLIENT_ID"),
		ClientSecret: os.Getenv("NORNICDB_OAUTH_CLIENT_SECRET"),
		CallbackURL:  os.Getenv("NORNICDB_OAUTH_CALLBACK_URL"),
	}
}

// IsConfigured checks if OAuth is properly configured.
func (c *OAuthConfig) IsConfigured() bool {
	return c != nil && c.Issuer != "" && c.ClientID != "" && c.ClientSecret != "" && c.CallbackURL != ""
}

// GenerateAuthURL generates an OAuth authorization URL and stores state for CSRF protection.
// Returns the state parameter and the authorization URL.
func (m *OAuthManager) GenerateAuthURL(baseURL string) (string, string, error) {
	config := GetOAuthConfig()
	if !config.IsConfigured() {
		return "", "", fmt.Errorf("OAuth not configured")
	}
	if err := security.ValidateURL(config.Issuer, security.URLPolicy{SchemePolicy: security.URLAbsoluteScheme, MaxLength: -1, HostPolicy: security.URLAnyHost, RejectCredentials: true}); err != nil {
		return "", "", fmt.Errorf("invalid OAuth issuer: %w", err)
	}

	// Generate a cryptographically random state parameter for CSRF protection.
	state := newTokenID()

	// Store state in memory with TTL (10 minutes)
	m.statesMu.Lock()
	m.states[state] = time.Now().Add(10 * time.Minute)
	m.statesMu.Unlock()

	// Clean up expired states (run in background)
	go m.cleanupExpiredStates()

	// Build OAuth authorization URL (URL-encode all query parameters)
	authRoute := fmt.Sprintf("/oauth2/v1/authorize?response_type=code&client_id=%s&redirect_uri=%s&state=%s&scope=%s",
		config.ClientID, url.QueryEscape(config.CallbackURL), url.QueryEscape(state), url.QueryEscape("openid profile email"))
	authURL, err := observability.ComposeRequestURL(config.Issuer, authRoute, observability.AppendRequestRoute)
	if err != nil {
		return "", "", fmt.Errorf("failed to compose OAuth authorization URL: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret)...))
	}

	return state, authURL, nil
}

// ValidateState validates an OAuth state parameter and removes it (one-time use).
func (m *OAuthManager) ValidateState(state string) error {
	m.statesMu.Lock()
	defer m.statesMu.Unlock()

	expiry, exists := m.states[state]
	if !exists {
		return fmt.Errorf("state not found or expired")
	}

	// Check if state has expired
	if time.Now().After(expiry) {
		delete(m.states, state)
		return fmt.Errorf("state expired")
	}

	// Remove used state (one-time use)
	delete(m.states, state)
	return nil
}

// cleanupExpiredStates removes expired OAuth states.
func (m *OAuthManager) cleanupExpiredStates() {
	m.statesMu.Lock()
	defer m.statesMu.Unlock()

	now := time.Now()
	for st, expiry := range m.states {
		if now.After(expiry) {
			delete(m.states, st)
		}
	}
}

// ExchangeCode exchanges an authorization code for an access token.
func (m *OAuthManager) ExchangeCode(code string) (_ *OAuthTokenData, err error) {
	config := GetOAuthConfig()
	defer func() {
		err = observability.RedactClientError(err, config.Issuer, config.ClientSecret, code)
	}()
	if !config.IsConfigured() {
		return nil, fmt.Errorf("OAuth not configured")
	}
	if err := security.ValidateURL(config.Issuer, security.URLPolicy{SchemePolicy: security.URLAbsoluteScheme, MaxLength: -1, HostPolicy: security.URLAnyHost, RejectCredentials: true}); err != nil {
		return nil, fmt.Errorf("invalid OAuth issuer: %w", err)
	}

	// Exchange authorization code for access token
	tokenURL, err := observability.ComposeRequestURL(config.Issuer, "/oauth2/v1/token", observability.AppendRequestRoute)
	if err != nil {
		return nil, fmt.Errorf("failed to compose OAuth token URL: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, code)...))
	}
	reqBody := url.Values{}
	reqBody.Set("grant_type", "authorization_code")
	reqBody.Set("code", code)
	reqBody.Set("redirect_uri", config.CallbackURL)
	reqBody.Set("client_id", config.ClientID)
	reqBody.Set("client_secret", config.ClientSecret)

	tokenResp, err := http.PostForm(tokenURL, reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to exchange token: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, code)...))
	}
	defer tokenResp.Body.Close()

	if tokenResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(tokenResp.Body)
		return nil, fmt.Errorf("token exchange failed: status %d, body: %s", tokenResp.StatusCode, observability.RedactText(string(body), observability.ClientCredentials(config.Issuer, config.ClientSecret, code)...))
	}

	var tokenData OAuthTokenData
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokenData); err != nil {
		return nil, fmt.Errorf("failed to parse token response: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, code)...))
	}

	return &tokenData, nil
}

// GetUserInfo retrieves user information from the OAuth provider.
func (m *OAuthManager) GetUserInfo(accessToken string) (*OAuthUserInfo, error) {
	return m.getOAuthUserInfo(context.Background(), accessToken, nil)
}

func (m *OAuthManager) getOAuthUserInfo(ctx context.Context, accessToken string, attributeNames []string) (_ *OAuthUserInfo, err error) {
	config := GetOAuthConfig()
	defer func() {
		err = observability.RedactClientError(err, config.Issuer, config.ClientSecret, accessToken)
	}()
	if !config.IsConfigured() {
		return nil, fmt.Errorf("OAuth not configured")
	}
	if err := security.ValidateURL(config.Issuer, security.URLPolicy{SchemePolicy: security.URLAbsoluteScheme, MaxLength: -1, HostPolicy: security.URLAnyHost, RejectCredentials: true}); err != nil {
		return nil, fmt.Errorf("invalid OAuth issuer: %w", err)
	}

	// Get user info from OAuth provider
	userinfoURL, err := observability.ComposeRequestURL(config.Issuer, "/oauth2/v1/userinfo", observability.AppendRequestRoute)
	if err != nil {
		return nil, fmt.Errorf("failed to compose OAuth userinfo URL: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, accessToken)...))
	}
	requestCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	userinfoReq, err := http.NewRequestWithContext(requestCtx, http.MethodGet, userinfoURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create userinfo request: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, accessToken)...))
	}
	userinfoReq.Header.Set("Authorization", fmt.Sprintf("Bearer %s", accessToken))

	userinfoResp, err := http.DefaultClient.Do(userinfoReq)
	if err != nil {
		return nil, fmt.Errorf("failed to get userinfo: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, accessToken)...))
	}
	defer userinfoResp.Body.Close()

	if userinfoResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(userinfoResp.Body)
		return nil, fmt.Errorf("userinfo request failed: status %d, body: %s", userinfoResp.StatusCode, observability.RedactText(string(body), observability.ClientCredentials(config.Issuer, config.ClientSecret, accessToken)...))
	}

	var userInfo OAuthUserInfo
	decoder := json.NewDecoder(userinfoResp.Body)
	if len(attributeNames) == 0 {
		if err := decoder.Decode(&userInfo); err != nil {
			return nil, fmt.Errorf("failed to parse userinfo: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, accessToken)...))
		}
		return &userInfo, nil
	}
	var profile json.RawMessage
	if err := decoder.Decode(&profile); err != nil {
		return nil, fmt.Errorf("failed to parse userinfo: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, accessToken)...))
	}
	var values map[string]json.RawMessage
	if err := json.Unmarshal(profile, &userInfo); err != nil || json.Unmarshal(profile, &values) != nil {
		return nil, fmt.Errorf("invalid userinfo profile")
	}
	userInfo.providerAttributes = make(map[string]any)
	for _, name := range attributeNames {
		if raw, ok := values[name]; ok {
			var value any
			if json.Unmarshal(raw, &value) != nil {
				return nil, fmt.Errorf("invalid userinfo attribute")
			}
			userInfo.providerAttributes[name] = value
		}
	}

	return &userInfo, nil
}

// HandleCallback handles the OAuth callback, exchanges code for token, gets user info,
// and creates/updates the NornicDB user account.
// Returns the user, NornicDB JWT token, and OAuth token expiry time.
//
// The account is the one linked to this person, the pair of issuer and subject
// (signInAccount). The first sign-in creates it with the roles the provider
// claims, as far as they exist here. A user for whom that leaves no role is
// signed in and opens no database. Later sign-ins keep the account's stored
// roles, which an administrator may have changed. An existing account that is
// not linked to the person is refused with UnlinkedAccountError.
//
// ctx is the callback request's lifetime and reaches the account write it owns:
// a canceled callback does not create an account or persist OAuth token
// metadata. The metadata refresh after a successful account create stays
// best-effort; the callback reports the account outcome, not that refresh.
func (m *OAuthManager) HandleCallback(ctx context.Context, code, state string) (*User, string, time.Time, error) {
	// Validate state
	if err := m.ValidateState(state); err != nil {
		return nil, "", time.Time{}, fmt.Errorf("invalid state: %w", err)
	}

	// Exchange code for access token
	tokenData, err := m.ExchangeCode(code)
	if err != nil {
		return nil, "", time.Time{}, fmt.Errorf("failed to exchange code: %w", err)
	}

	// Calculate OAuth token expiry time
	oauthTokenExpiry := time.Now()
	if tokenData.ExpiresIn > 0 {
		oauthTokenExpiry = oauthTokenExpiry.Add(time.Duration(tokenData.ExpiresIn) * time.Second)
	} else {
		// Default to 1 hour if not specified
		oauthTokenExpiry = oauthTokenExpiry.Add(1 * time.Hour)
	}

	if m.authenticator.fgacUsers != nil && strings.EqualFold(os.Getenv("NORNICDB_FGAC_REQUIRE_LOCAL_USER"), "true") {
		return m.admitLinkedOAuthUser(ctx, tokenData.AccessToken, oauthTokenExpiry)
	}

	// Get user info from OAuth provider
	userInfo, err := m.GetUserInfo(tokenData.AccessToken)
	if err != nil {
		return nil, "", time.Time{}, fmt.Errorf("failed to get userinfo: %w", err)
	}

	user, err := m.signInAccount(ctx, userInfo)
	if err != nil {
		return nil, "", time.Time{}, err
	}

	// Preserve unrelated metadata, and replace the old provider credentials
	// with the credentials from this successful sign-in.
	err = m.authenticator.mutateStoredUser(ctx, user.Username, "user update", func(current *User) (AuditEvent, error) {
		// The account may have been deleted, or linked to somebody else, meanwhile.
		if current.ID != user.ID || current.jwtKeyID != user.jwtKeyID {
			return AuditEvent{}, ErrInvalidCredentials
		}
		beginOAuthSession(current, userInfo.Sub)
		user.jwtKeyID = current.jwtKeyID
		current.Metadata["auth_method"] = "oauth"
		current.Metadata["oauth_access_token"] = tokenData.AccessToken
		current.Metadata["oauth_token_expiry"] = oauthTokenExpiry.Format(time.RFC3339)
		if tokenData.RefreshToken != "" {
			current.Metadata["oauth_refresh_token"] = tokenData.RefreshToken
		} else {
			delete(current.Metadata, "oauth_refresh_token")
		}
		return AuditEvent{EventType: "user_update", Details: "OAuth session stored"}, nil
	}, nil)
	if err != nil {
		return nil, "", time.Time{}, fmt.Errorf("failed to store OAuth session: %w", err)
	}

	// Generate the NornicDB JWT so it ends no later than the provider's access
	// token; validation also asks the provider again. Longer provider lifetimes
	// are capped at 24 hours.
	nornicdbTokenExpiry := time.Until(oauthTokenExpiry)
	if nornicdbTokenExpiry <= 0 {
		return nil, "", time.Time{}, fmt.Errorf("OAuth access token expired")
	}
	if nornicdbTokenExpiry > 24*time.Hour {
		nornicdbTokenExpiry = 24 * time.Hour
	}
	if configured := m.authenticator.config.TokenExpiry; configured > 0 && configured < nornicdbTokenExpiry {
		nornicdbTokenExpiry = configured
	}

	token, err := m.authenticator.GenerateAPIToken(user, "oauth", nornicdbTokenExpiry)
	if err != nil {
		return nil, "", time.Time{}, fmt.Errorf("failed to generate token: %w", err)
	}

	return user, token, oauthTokenExpiry, nil
}

func (m *OAuthManager) admitLinkedOAuthUser(ctx context.Context, accessToken string, expiry time.Time) (*User, string, time.Time, error) {
	provider := fineGrainedOAuthProvider()
	var attributes []string
	for _, name := range strings.Split(os.Getenv("NORNICDB_FGAC_OIDC_ATTRIBUTES"), ",") {
		if name = strings.TrimSpace(name); name != "" {
			attributes = append(attributes, name)
		}
	}
	profile, err := m.getOAuthUserInfo(ctx, accessToken, attributes)
	if err != nil {
		return nil, "", time.Time{}, err
	}
	user, err := m.authenticator.fineGrainedUserForProvider(ctx, provider, profile.Sub)
	if err != nil {
		return nil, "", time.Time{}, err
	}
	if limit := time.Now().Add(24 * time.Hour); expiry.After(limit) {
		expiry = limit
	}
	var token string
	err = m.authenticator.mutateStoredUser(ctx, user.Username, "linked OAuth sign-in", func(current *User) (AuditEvent, error) {
		if current.ID != user.ID || current.jwtKeyID != user.jwtKeyID || current.Disabled {
			return AuditEvent{}, ErrInvalidCredentials
		}
		beginOAuthSession(current, profile.Sub)
		user.jwtKeyID = current.jwtKeyID
		var err error
		if token, err = m.authenticator.issueFineGrainedProviderToken(user, provider, profile.Sub, profile.providerAttributes, expiry); err != nil {
			return AuditEvent{}, err
		}
		current.Metadata[linkedOAuthAccessToken] = accessToken
		current.Metadata[linkedOAuthTokenDigest] = tokenFingerprint(token)
		return AuditEvent{EventType: "user_update", Details: "linked OAuth session stored"}, nil
	}, nil)
	if err != nil {
		return nil, "", time.Time{}, fmt.Errorf("failed to store linked OAuth session: %w", err)
	}

	return user, token, expiry, nil
}

// oauthSessionUser snapshots the provider session an OAuth account recorded at
// sign-in for re-verification with its identity provider. The snapshot owns its
// metadata so a provider refresh cannot race the live account record. Accounts
// without an OAuth sign-in return nil.
func oauthSessionUser(user *User) *User {
	if user == nil || user.Metadata == nil || user.Metadata["auth_method"] != "oauth" {
		return nil
	}
	metadata := make(map[string]string, len(user.Metadata))
	for key, value := range user.Metadata {
		metadata[key] = value
	}
	return &User{ID: user.ID, Username: user.Username, Email: user.Email, Metadata: metadata}
}

type oauthSessionFields struct {
	accessToken  string
	expiry       string
	refreshToken string
}

func oauthSessionMetadata(metadata map[string]string) oauthSessionFields {
	return oauthSessionFields{
		accessToken:  metadata["oauth_access_token"],
		expiry:       metadata["oauth_token_expiry"],
		refreshToken: metadata["oauth_refresh_token"],
	}
}

// revalidateOAuthSession asks the identity provider whether the account's OAuth
// session still exists. A withdrawn user or an expired provider token ends the
// NornicDB token instead of letting it outlive the provider session. So does an
// account that is not linked to the person: a sign-in from before accounts were
// linked may have taken it over. Credentials renewed by the provider are
// persisted before the session is accepted.
func (a *Authenticator) revalidateOAuthSession(ctx context.Context, oauth *OAuthManager, username string, session *User) error {
	before := oauthSessionMetadata(session.Metadata)
	person, err := oauth.oauthSessionPerson(session)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	linked, err := a.oauthAccount(ctx, person.Sub)
	if err != nil && !errors.Is(err, ErrUserNotFound) {
		return err
	}
	if linked == nil || linked.ID != session.ID {
		return fmt.Errorf("%w: the account is not linked to the person who signed in", ErrInvalidToken)
	}
	after := oauthSessionMetadata(session.Metadata)
	update := make(map[string]string)
	if after.accessToken != before.accessToken {
		update["oauth_access_token"] = after.accessToken
	}
	if after.expiry != before.expiry {
		update["oauth_token_expiry"] = after.expiry
	}
	if after.refreshToken != before.refreshToken {
		update["oauth_refresh_token"] = after.refreshToken
	}
	if len(update) == 0 {
		return nil
	}
	return a.UpdateUser(ctx, username, "", update)
}

// ValidateOAuthToken validates that an OAuth user's OAuth access token is still valid
// by calling the OAuth provider's userinfo endpoint.
func (m *OAuthManager) ValidateOAuthToken(user *User) error {
	_, err := m.oauthSessionPerson(user)
	return err
}

// oauthSessionPerson asks the provider who the access token stored for an OAuth
// user belongs to, and renews an expired one if it can. It returns nil for a
// user who did not sign in through the provider.
func (m *OAuthManager) oauthSessionPerson(user *User) (*OAuthUserInfo, error) {
	if user == nil {
		return nil, fmt.Errorf("user is nil")
	}

	// Check if user is OAuth-authenticated
	if user.Metadata == nil {
		return nil, nil // Not OAuth user, skip validation
	}

	authMethod, ok := user.Metadata["auth_method"]
	if !ok || authMethod != "oauth" {
		return nil, nil // Not OAuth user, skip validation
	}

	// Get OAuth access token from metadata
	oauthToken, ok := user.Metadata["oauth_access_token"]
	if !ok || oauthToken == "" {
		return nil, fmt.Errorf("OAuth access token missing")
	}

	// Check if token has expired (if expiry is stored)
	if expiryStr, ok := user.Metadata["oauth_token_expiry"]; ok && expiryStr != "" {
		expiry, err := time.Parse(time.RFC3339, expiryStr)
		if err != nil {
			return nil, fmt.Errorf("invalid OAuth access token expiry: %w", err)
		}
		if !time.Now().Before(expiry) {
			// Token expired - try to refresh if refresh token is available
			if refreshToken, ok := user.Metadata["oauth_refresh_token"]; ok && refreshToken != "" {
				if refreshErr := m.RefreshOAuthToken(user, refreshToken); refreshErr != nil {
					return nil, fmt.Errorf("OAuth access token expired and refresh failed: %w", refreshErr)
				}
				return m.GetUserInfo(user.Metadata["oauth_access_token"])
			}
			return nil, fmt.Errorf("OAuth access token expired")
		}
	}

	// Validate token by calling OAuth provider's userinfo endpoint
	person, err := m.GetUserInfo(oauthToken)
	if err != nil {
		// Token is invalid - try to refresh if refresh token is available
		if refreshToken, ok := user.Metadata["oauth_refresh_token"]; ok && refreshToken != "" {
			if refreshErr := m.RefreshOAuthToken(user, refreshToken); refreshErr != nil {
				return nil, fmt.Errorf("OAuth access token invalid and refresh failed: %w", refreshErr)
			}
			return m.GetUserInfo(user.Metadata["oauth_access_token"])
		}
		return nil, fmt.Errorf("OAuth access token invalid: %w", err)
	}

	// Token is valid
	return person, nil
}

// RefreshOAuthToken attempts to refresh an expired OAuth access token using a refresh token.
func (m *OAuthManager) RefreshOAuthToken(user *User, refreshToken string) (err error) {
	config := GetOAuthConfig()
	defer func() {
		err = observability.RedactClientError(err, config.Issuer, config.ClientSecret, refreshToken)
	}()
	if !config.IsConfigured() {
		return fmt.Errorf("OAuth configuration incomplete")
	}
	if err := security.ValidateURL(config.Issuer, security.URLPolicy{SchemePolicy: security.URLAbsoluteScheme, MaxLength: -1, HostPolicy: security.URLAnyHost, RejectCredentials: true}); err != nil {
		return fmt.Errorf("invalid OAuth issuer: %w", err)
	}

	// Request new access token using refresh token
	tokenURL, err := observability.ComposeRequestURL(config.Issuer, "/oauth2/v1/token", observability.AppendRequestRoute)
	if err != nil {
		return fmt.Errorf("failed to compose OAuth token URL: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, refreshToken)...))
	}
	reqBody := url.Values{}
	reqBody.Set("grant_type", "refresh_token")
	reqBody.Set("refresh_token", refreshToken)
	reqBody.Set("client_id", config.ClientID)
	reqBody.Set("client_secret", config.ClientSecret)

	requestCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	refreshReq, err := http.NewRequestWithContext(requestCtx, http.MethodPost, tokenURL, strings.NewReader(reqBody.Encode()))
	if err != nil {
		return fmt.Errorf("failed to create OAuth refresh request: %w", err)
	}
	refreshReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	tokenResp, err := http.DefaultClient.Do(refreshReq)
	if err != nil {
		return fmt.Errorf("failed to refresh OAuth token: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, refreshToken)...))
	}
	defer tokenResp.Body.Close()

	if tokenResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(tokenResp.Body)
		return fmt.Errorf("OAuth token refresh failed: status %d, body: %s", tokenResp.StatusCode, observability.RedactText(string(body), observability.ClientCredentials(config.Issuer, config.ClientSecret, refreshToken)...))
	}

	var tokenData OAuthTokenData
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokenData); err != nil {
		return fmt.Errorf("failed to parse refresh token response: %w", observability.RedactError(err, observability.ClientCredentials(config.Issuer, config.ClientSecret, refreshToken)...))
	}

	// Calculate new expiry
	oauthTokenExpiry := time.Now()
	if tokenData.ExpiresIn > 0 {
		oauthTokenExpiry = oauthTokenExpiry.Add(time.Duration(tokenData.ExpiresIn) * time.Second)
	} else {
		oauthTokenExpiry = oauthTokenExpiry.Add(1 * time.Hour)
	}

	// Update metadata (this won't persist without UpdateUser method, but will work for current session)
	// Note: In production, you'd want to persist this via an UpdateUser method
	if user.Metadata == nil {
		user.Metadata = make(map[string]string)
	}
	user.Metadata["oauth_access_token"] = tokenData.AccessToken
	user.Metadata["oauth_token_expiry"] = oauthTokenExpiry.Format(time.RFC3339)
	if tokenData.RefreshToken != "" {
		user.Metadata["oauth_refresh_token"] = tokenData.RefreshToken
	}

	return nil
}

// ConvertOAuthRoles returns the roles of this server that a provider's role
// claims name: a built-in role, a user-defined role that exists here (asked by
// its normalized name), or, when no role has that name, "developer" for the
// editor. Every other claim is left out, so missing, empty or unknown claims
// give no role. The result is never nil.
//
// Example: with a role "analyst" stored, the claims ["Analyst", "sales"] give
// ["analyst"].
func ConvertOAuthRoles(claimed []string, exists func(name string) (bool, error)) ([]Role, error) {
	result := make([]Role, 0, len(claimed))
	for _, claim := range claimed {
		switch builtin := Role(strings.ToLower(claim)); builtin {
		case RoleAdmin, RoleEditor, RoleViewer:
			result = append(result, builtin)
			continue
		}
		name := NormalizeRoleName(claim)
		if name == "" || IsBuiltinRole(name) {
			continue
		}
		found, err := exists(name)
		if err != nil {
			return nil, err
		}
		if found {
			result = append(result, Role(name))
		} else if name == "developer" {
			result = append(result, RoleEditor)
		}
	}
	return result, nil
}

// customRoleExists reads whether a user-defined role is stored beside the
// users.
func (a *Authenticator) customRoleExists(ctx context.Context, name string) (bool, error) {
	if a.storage == nil {
		return false, nil
	}
	role, err := storedRole(ctx, a.storage, name)
	return role != nil, err
}
