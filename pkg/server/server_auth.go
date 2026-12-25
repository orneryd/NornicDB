package server

import (
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/httpresponse"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// =============================================================================
// Authentication Handlers
// =============================================================================

func (s *Server) handleToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}

	if s.auth == nil {
		s.writeAuthenticationNotConfigured(w, r)
		return
	}

	// Parse request body
	var req struct {
		Username  string `json:"username"`
		Password  string `json:"password"`
		GrantType string `json:"grant_type"`
	}

	if err := s.readJSON(r, &req); err != nil {
		s.writeInvalidRequestBody(w, r)
		return
	}

	// Support OAuth 2.0 password grant
	if req.GrantType != "" && req.GrantType != "password" {
		s.writeLocalizedError(w, r, http.StatusBadRequest, localization.UnsupportedGrantType(), ErrBadRequest)
		return
	}

	// Authenticate
	tokenResp, _, err := s.auth.Authenticate(
		r.Context(),
		req.Username,
		req.Password,
		getClientIP(r),
		r.UserAgent(),
	)

	if err != nil {
		status := http.StatusUnauthorized
		if err == auth.ErrAccountLocked {
			status = http.StatusTooManyRequests
		}
		s.writeError(w, status, err.Error(), ErrUnauthorized)
		return
	}

	writeLoginSession(w, r, tokenResp)
}

func writeLoginSession(w http.ResponseWriter, r *http.Request, token *auth.TokenResponse) {
	http.SetCookie(w, sessionTokenCookie(r, token.AccessToken, 86400*7))
	w.Header().Set("Cache-Control", "no-store")
	httpresponse.WritePropertyJSON(w, http.StatusOK, token)
}

func authorizationBearerToken(r *http.Request) (string, bool) {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		return "", false
	}
	scheme, token, _ := strings.Cut(headers[0], " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	return token, true
}

func requestSessionToken(r *http.Request) string {
	cookie := getCookie(r, "nornicdb_token")
	if cookie == "" {
		cookie = getCookie(r, "token")
	}
	query := r.URL.Query()
	return auth.ExtractToken("", r.Header.Get("X-API-Key"), cookie, query.Get("token"), query.Get("api_key"))
}

func requestBearerToken(r *http.Request) string {
	if len(r.Header.Values("Authorization")) != 0 {
		token, _ := authorizationBearerToken(r)
		return token
	}
	return requestSessionToken(r)
}

// logoutToken selects the account JWT to revoke for logout. A single
// non-Bearer Authorization header does not carry a JWT, so logout still
// revokes the session cookie or other presented token.
func logoutToken(r *http.Request) string {
	if token, ok := authorizationBearerToken(r); ok {
		return token
	}
	if len(r.Header.Values("Authorization")) > 1 {
		return ""
	}
	return requestSessionToken(r)
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}
	var receipt *auth.RevocationReceipt
	if s.isRBACEnforced() {
		revoked, claims, provider, err := s.auth.RevokeToken(r.Context(), logoutToken(r))
		if err != nil {
			s.logAudit(r, "", string(audit.EventLogout), false, "token revocation failed")
			s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
			return
		}
		if revoked != nil {
			s.logAudit(r, claims.Sub, string(audit.EventLogout), true, "receipt "+revoked.ID)
			if s.canReadLogoutReceipt(r, claims, provider) {
				receipt = revoked
			}
		}
	}
	clearSessionCookies(w, r)
	httpresponse.WritePropertyJSON(w, http.StatusOK, struct {
		Status  string                  `json:"status"`
		Receipt *auth.RevocationReceipt `json:"receipt,omitempty"`
	}{s.localizedText(w, r, localization.LogoutComplete()), receipt})
}

// Logout revokes the token regardless of receipt permissions. Admission here
// only governs the response field for the previously verified token owner.
func (s *Server) canReadLogoutReceipt(r *http.Request, claims *auth.JWTClaims, provider *auth.FineGrainedProviderSession) bool {
	if s.fineGrainedRuntime == nil {
		return true
	}
	ctx := auth.WithRequestIdentity(provider.WithContext(r.Context()), auth.RequestIdentity{
		ID: auth.PrincipalID(claims), Username: claims.Username,
	})
	principal, err := s.fineGrainedRuntime.Admit(ctx, nil)
	return err == nil && principal.AllowsDBMS(auth.FGACSelfRevocationRead, "")
}

func clearSessionCookies(w http.ResponseWriter, r *http.Request) {
	cookie := sessionTokenCookie(r, "", -1)
	http.SetCookie(w, cookie)
	if getCookie(r, "token") != "" {
		cookie.Name = "token"
		http.SetCookie(w, cookie)
	}
}

func (s *Server) handleRotateAccountJWT(w http.ResponseWriter, r *http.Request) {
	claims := s.selfServiceClaims(w, r, http.MethodPost, localization.PostRequired())
	if claims == nil {
		return
	}
	username := r.PathValue("username")
	target := username
	rotateAction, setAction := auth.FGACUserJWTRotate, auth.FGACUserJWTSet
	readAction, receiptAction := auth.FGACUserJWTRead, auth.FGACUserRevocationRead
	if username == "" {
		username = claims.Username
		rotateAction, setAction = auth.FGACSelfJWTRotate, auth.FGACSelfJWTSet
		readAction, receiptAction = auth.FGACSelfJWTRead, auth.FGACSelfRevocationRead
	}
	if !accountFieldAllowed(r, rotateAction, target) {
		s.writeNeo4jInsufficientPermissions(w, r)
		return
	}
	var request struct {
		PublicKey string `json:"jwt_public_key"`
		Password  string `json:"password"`
	}
	if r.ContentLength != 0 {
		if err := s.readJSON(r, &request); err != nil {
			s.writeInvalidRequestBody(w, r)
			return
		}
	}
	if request.PublicKey != "" && !accountFieldAllowed(r, setAction, target) {
		s.writeNeo4jInsufficientPermissions(w, r)
		return
	}
	receipt, keyID, err := s.auth.RotateAccountJWT(r.Context(), claims, username, request.PublicKey, request.Password)
	if err != nil {
		switch {
		case errors.Is(err, auth.ErrInvalidJWTKey):
			s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
		case errors.Is(err, auth.ErrInvalidCredentials):
			s.writeBoundaryError(w, r, http.StatusUnauthorized, err, ErrUnauthorized)
		case errors.Is(err, auth.ErrUserNotFound):
			s.writeUserNotFound(w, r)
		default:
			s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		}
		return
	}
	if username == claims.Username {
		clearSessionCookies(w, r)
	}
	s.logAudit(r, claims.Sub, "ACCOUNT_JWT_ROTATED", true, "target "+username+", receipt "+receipt.ID)
	response := struct {
		Receipt *auth.RevocationReceipt `json:"receipt,omitempty"`
		KeyID   string                  `json:"jwt_key_id,omitempty"`
	}{}
	if accountFieldAllowed(r, readAction, target) {
		response.KeyID = keyID
	}
	if accountFieldAllowed(r, receiptAction, target) {
		response.Receipt = &receipt
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

// handleGenerateAPIToken generates a stateless API token for MCP servers.
// Its route requires authentication, not an administrative entitlement.
// Identity and roles come exclusively from the authenticated claims.
// The tokens inherit the user's roles and are not stored - they are
// validated by signature on each request.
func (s *Server) handleGenerateAPIToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}

	if s.auth == nil {
		s.writeAuthenticationNotConfigured(w, r)
		return
	}

	// Get the authenticated user's claims
	claims := getClaims(r)
	if claims == nil {
		s.writeNotAuthenticated(w, r)
		return
	}

	// Parse request body
	var req struct {
		Subject   string `json:"subject"`    // Label for the token (e.g., "my-mcp-server")
		ExpiresIn string `json:"expires_in"` // Duration string (e.g., "24h", "7d", "365d", "0" for never)
	}

	if err := s.readJSON(r, &req); err != nil {
		s.writeInvalidRequestBody(w, r)
		return
	}

	if req.Subject == "" {
		req.Subject = "api-token"
	}

	// Parse expiry duration
	var expiry time.Duration
	if req.ExpiresIn != "" && req.ExpiresIn != "0" && req.ExpiresIn != "never" {
		// Handle special "d" suffix for days
		expiresIn := req.ExpiresIn
		if strings.HasSuffix(expiresIn, "d") {
			days, err := strconv.Atoi(strings.TrimSuffix(expiresIn, "d"))
			if err != nil {
				s.writeLocalizedError(w, r, http.StatusBadRequest, localization.InvalidExpiresIn(), ErrBadRequest)
				return
			}
			expiry = time.Duration(days) * 24 * time.Hour
		} else {
			var err error
			expiry, err = time.ParseDuration(expiresIn)
			if err != nil {
				s.writeLocalizedError(w, r, http.StatusBadRequest, localization.InvalidExpiresInWithHelp(), ErrBadRequest)
				return
			}
		}
	}

	token, err := s.auth.GenerateAPITokenForClaims(claims, req.Subject, expiry)
	if err != nil {
		s.writeLocalizedError(w, r, http.StatusInternalServerError, localization.APITokenGenerationFailed(), err)
		return
	}

	// Calculate expiration time for response
	var expiresAt *time.Time
	if expiry > 0 {
		t := time.Now().Add(expiry)
		expiresAt = &t
	}

	response := struct {
		Token     string     `json:"token"`
		Subject   string     `json:"subject"`
		ExpiresAt *time.Time `json:"expires_at,omitempty"`
		ExpiresIn int64      `json:"expires_in,omitempty"` // seconds
		Roles     []string   `json:"roles"`
	}{
		Token:     token,
		Subject:   req.Subject,
		ExpiresAt: expiresAt,
		Roles:     claims.Roles,
	}
	if expiry > 0 {
		response.ExpiresIn = int64(expiry.Seconds())
	}

	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

// handleAuthConfig returns auth configuration for the UI
func (s *Server) handleAuthConfig(w http.ResponseWriter, r *http.Request) {
	config := struct {
		DevLoginEnabled      bool `json:"devLoginEnabled"` // No passwordless development route.
		PasswordLoginEnabled bool `json:"passwordLoginEnabled"`
		SecurityEnabled      bool `json:"securityEnabled"`
		PasskeysEnabled      bool `json:"passkeysEnabled,omitempty"`
		OAuthProviders       []struct {
			Name        string `json:"name"`
			URL         string `json:"url"`
			DisplayName string `json:"displayName"`
		} `json:"oauthProviders"`
	}{
		PasswordLoginEnabled: s.isRBACEnforced(),
		SecurityEnabled:      s.isRBACEnforced(),
		PasskeysEnabled:      s.passkeysEnabled(),
		OAuthProviders: []struct {
			Name        string `json:"name"`
			URL         string `json:"url"`
			DisplayName string `json:"displayName"`
		}{},
	}

	// Check if OAuth is configured
	authProvider := os.Getenv("NORNICDB_AUTH_PROVIDER")
	if authProvider == "oauth" {
		issuer := os.Getenv("NORNICDB_OAUTH_ISSUER")
		if issuer != "" {
			// Add OAuth provider to the list
			config.OAuthProviders = append(config.OAuthProviders, struct {
				Name        string `json:"name"`
				URL         string `json:"url"`
				DisplayName string `json:"displayName"`
			}{
				Name:        "oauth",
				URL:         fmt.Sprintf("%s/auth/oauth/redirect", s.getBaseURL(r)),
				DisplayName: "OAuth",
			})
		}
	}

	httpresponse.WritePropertyJSON(w, http.StatusOK, config)
}

// getBaseURL returns the base URL for the server from the request
func (s *Server) getBaseURL(r *http.Request) string {
	scheme := "http"
	if isHTTPSRequest(r) {
		scheme = "https"
	}

	host := requestHost(r)
	if host == "" {
		address := s.config.Address
		if address == "" || address == "0.0.0.0" || address == "::" {
			address = "localhost"
		}
		host = fmt.Sprintf("%s:%d", address, s.config.Port)
	}

	basePath := s.config.BasePath
	if basePath == "" {
		basePath = r.Header.Get("X-Base-Path")
	}
	if basePath != "" && !strings.HasPrefix(basePath, "/") {
		basePath = "/" + basePath
	}

	return fmt.Sprintf("%s://%s%s", scheme, host, basePath)
}

func isHTTPSRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	if trusted, _ := r.Context().Value(contextKeyTrustedProxy).(bool); !trusted {
		return false
	}

	// Support TLS termination behind reverse proxies.
	// X-Forwarded-Proto can be a comma-separated list; use first hop.
	forwardedProto := r.Header.Get("X-Forwarded-Proto")
	if forwardedProto == "" {
		return false
	}
	firstProto := strings.TrimSpace(strings.Split(forwardedProto, ",")[0])
	return strings.EqualFold(firstProto, "https")
}

func sessionTokenCookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name:     "nornicdb_token",
		Value:    value,
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   maxAge,
	}
}

const oauthStateCookieName = "nornicdb_oauth_state"

// oauthStateCookie binds the OAuth state parameter to the browser that
// initiated the authorization redirect. The callback requires this cookie to
// match the state query parameter and expires with the manager state lifetime.
func oauthStateCookie(r *http.Request, value string) *http.Cookie {
	return &http.Cookie{
		Name:     oauthStateCookieName,
		Value:    value,
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   600,
	}
}

// handleOAuthRedirect initiates the OAuth 2.0 authorization flow
// GET /auth/oauth/redirect
func (s *Server) handleOAuthRedirect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeMethodNotAllowed(w, r)
		return
	}

	if s.oauthManager == nil {
		s.writeOAuthNotConfigured(w, r)
		return
	}

	baseURL := s.getBaseURL(r)
	state, authURL, err := s.oauthManager.GenerateAuthURL(baseURL)
	if err != nil {
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return
	}

	http.SetCookie(w, oauthStateCookie(r, state))

	s.logEvent(r.Context(), slog.LevelInfo, localization.ServerOAuthRedirectStateStoredEvent(state[:16]))

	http.Redirect(w, r, authURL, http.StatusFound)
}

// handleOAuthCallback handles the OAuth 2.0 callback and exchanges code for token
// GET /auth/oauth/callback
func (s *Server) handleOAuthCallback(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeMethodNotAllowed(w, r)
		return
	}

	if s.oauthManager == nil {
		s.writeOAuthNotConfigured(w, r)
		return
	}

	code := r.URL.Query().Get("code")
	state := r.URL.Query().Get("state") // Go automatically URL-decodes query parameters
	errorParam := r.URL.Query().Get("error")

	if errorParam != "" {
		errorDesc := r.URL.Query().Get("error_description")
		s.writeLocalizedError(w, r, http.StatusBadRequest, localization.OAuthCallbackFailed(errorParam, errorDesc), ErrBadRequest)
		return
	}

	if code == "" {
		s.writeLocalizedError(w, r, http.StatusBadRequest, localization.MissingAuthorizationCode(), ErrBadRequest)
		return
	}

	if state == "" {
		s.writeLocalizedError(w, r, http.StatusBadRequest, localization.MissingStateParameter(), ErrBadRequest)
		return
	}

	// The callback must come from the browser that initiated the redirect.
	if !auth.SecureCompare(getCookie(r, oauthStateCookieName), state) {
		s.logEvent(r.Context(), slog.LevelWarn, localization.ServerOAuthCallbackFailedEvent())
		s.writeBoundaryError(w, r, http.StatusBadRequest, fmt.Errorf("invalid state: browser state cookie missing or mismatched"), ErrBadRequest)
		return
	}

	// Handle callback using OAuth manager
	user, token, _, err := s.oauthManager.HandleCallback(r.Context(), code, state)
	var unlinked *auth.UnlinkedAccountError
	if errors.As(err, &unlinked) {
		s.logEvent(r.Context(), slog.LevelWarn, localization.ServerOAuthAccountNotLinkedEvent(unlinked.Username, unlinked.Issuer, unlinked.Subject))
		s.writeLocalizedError(w, r, http.StatusForbidden, localization.AccountNotLinked(unlinked.Username), ErrForbidden)
		return
	}
	if err != nil {
		s.logEvent(r.Context(), slog.LevelWarn, localization.ServerOAuthCallbackFailedEvent())
		s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
		return
	}

	tokenResponse := &auth.TokenResponse{
		AccessToken: token,
		TokenType:   "Bearer",
	}

	// Set HTTP-only cookie for browser sessions
	http.SetCookie(w, sessionTokenCookie(r, tokenResponse.AccessToken, 86400*7))

	s.logEvent(r.Context(), slog.LevelInfo, localization.ServerOAuthUserAuthenticatedEvent())
	// Under fine-grained access control the policy decides, not the role's list.
	if len(user.Roles) == 0 && s.fineGrainedRuntime == nil {
		s.logEvent(r.Context(), slog.LevelWarn, localization.ServerOAuthUserWithoutRoleEvent(user.Username))
	}

	// Redirect to UI
	http.Redirect(w, r, "/", http.StatusFound)
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeMethodNotAllowed(w, r)
		return
	}

	// If auth is disabled, return anonymous admin user (canonical role from auth)
	if !s.isRBACEnforced() {
		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]interface{}{
			"id":       "anonymous",
			"username": "anonymous",
			"roles":    []string{string(auth.RoleAdmin)},
			"enabled":  true,
		})
		return
	}

	claims := getClaims(r)
	if claims == nil {
		s.writeLocalizedError(w, r, http.StatusUnauthorized, localization.NoUserContext(), ErrUnauthorized)
		return
	}

	user, err := s.auth.GetUserByID(claims.Sub)
	if err != nil {
		s.writeUserNotFound(w, r)
		return
	}

	// Enhance response with authentication method info
	response := map[string]interface{}{
		"id":         claims.Sub,
		"username":   user.Username,
		"email":      user.Email,
		"roles":      user.Roles,
		"created_at": user.CreatedAt,
		"updated_at": user.UpdatedAt,
		"last_login": user.LastLogin,
		"disabled":   user.Disabled,
		"metadata":   user.Metadata,
	}

	if accountFieldAllowed(r, auth.FGACSelfJWTRead, "") {
		response["jwt_key_id"] = user.JWTKeyID()
	}
	if accountFieldAllowed(r, auth.FGACSelfPasskeysRead, "") || accountFieldAllowed(r, auth.FGACSelfPasskeysManage, "") {
		response["passkeys_enabled"] = s.passkeysEnabled()
	}

	// Determine authentication method
	// Check metadata first, then infer from OAuth configuration
	authMethod := "password" // default
	if user.Metadata != nil {
		if method, ok := user.Metadata["auth_method"]; ok {
			authMethod = method
		}
	}

	// If OAuth is configured and user metadata indicates OAuth, or if we can't determine,
	// check if OAuth is the current auth provider
	if authMethod == "oauth" || (authMethod == "password" && os.Getenv("NORNICDB_AUTH_PROVIDER") == "oauth") {
		// If user has metadata indicating OAuth, or if OAuth is the only auth method configured,
		// mark as OAuth (this is a heuristic - in production you'd store this properly)
		if user.Metadata != nil && user.Metadata["auth_method"] == "oauth" {
			authMethod = "oauth"
		} else if os.Getenv("NORNICDB_AUTH_PROVIDER") == "oauth" {
			// If OAuth is the only auth provider, user is likely OAuth-authenticated
			// (This is a simplification - in practice you'd track this properly)
			authMethod = "oauth"
		}
	}

	if s.fineGrainedRuntime != nil {
		response["fgac_enabled"] = true
	}
	response["auth_method"] = authMethod
	if authMethod == "oauth" {
		if issuer := os.Getenv("NORNICDB_OAUTH_ISSUER"); issuer != "" {
			response["oauth_provider"] = issuer
		}
	}

	httpresponse.WritePropertyJSON(w, http.StatusOK, response)
}

// handleChangePassword allows users to change their own password.
func (s *Server) handleChangePassword(w http.ResponseWriter, r *http.Request) {
	claims := s.selfServiceClaims(w, r, http.MethodPost, localization.PostRequired())
	if claims == nil {
		return
	}

	var req struct {
		OldPassword string `json:"old_password"`
		NewPassword string `json:"new_password"`
	}

	username, ok := s.readSelfServiceActor(w, r, &req, claims)
	if !ok {
		return
	}

	// Change password
	if err := s.auth.ChangePassword(r.Context(), username, req.OldPassword, req.NewPassword); err != nil {
		if err == auth.ErrInvalidCredentials {
			s.writeLocalizedError(w, r, http.StatusUnauthorized, localization.OldPasswordIncorrect(), ErrUnauthorized)
			return
		}
		s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
		return
	}

	s.logAudit(r, claims.Sub, "password_change", true, "user changed own password")
	httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"status": s.localizedText(w, r, localization.PasswordChanged())})
}

// handleUpdateProfile allows users to update their own profile information.
func (s *Server) handleUpdateProfile(w http.ResponseWriter, r *http.Request) {
	claims := s.selfServiceClaims(w, r, http.MethodPut, localization.PutRequired())
	if claims == nil {
		return
	}

	var req struct {
		Email    string            `json:"email,omitempty"`
		Metadata map[string]string `json:"metadata,omitempty"`
	}

	username, ok := s.readSelfServiceActor(w, r, &req, claims)
	if !ok {
		return
	}

	// Update user profile
	if err := s.auth.UpdateUser(r.Context(), username, req.Email, req.Metadata); err != nil {
		s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
		return
	}

	s.logAudit(r, claims.Sub, "profile_update", true, "user updated own profile")
	httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"status": s.localizedText(w, r, localization.ProfileUpdated())})
}

func (s *Server) handleUsers(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// List users
		users := s.auth.ListUsers()
		linked := make([]linkedUser, len(users))
		for i, user := range users {
			var err error
			if linked[i], err = s.withLinks(r.Context(), user); err != nil {
				s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
				return
			}
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, linked)

	case http.MethodPost:
		// Create user
		var req struct {
			Username  string   `json:"username"`
			Password  string   `json:"password"`
			Roles     []string `json:"roles"`
			PublicKey string   `json:"jwt_public_key"`
		}

		if err := s.readJSON(r, &req); err != nil {
			s.writeInvalidRequestBody(w, r)
			return
		}

		if req.PublicKey != "" && !accountFieldAllowed(r, auth.FGACUserJWTSet, req.Username) {
			s.writeNeo4jInsufficientPermissions(w, r)
			return
		}
		roles := authRoleValues(req.Roles)

		user, err := s.auth.CreateUserWithJWTKey(r.Context(), req.Username, req.Password, roles, req.PublicKey)
		if err != nil {
			s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
			return
		}

		created := struct {
			*auth.User
			KeyID  string `json:"jwt_key_id,omitempty"`
			Notice string `json:"notice,omitempty"`
		}{User: user}
		if len(user.Roles) == 0 && s.fineGrainedRuntime == nil {
			created.Notice = s.localizedText(w, r, localization.AccountWithoutRole())
		}
		if accountFieldAllowed(r, auth.FGACUserJWTRead, req.Username) {
			created.KeyID = user.JWTKeyID()
		}
		httpresponse.WritePropertyJSON(w, http.StatusCreated, created)

	default:
		s.writeGetOrPostRequired(w, r)
	}
}

func (s *Server) handleUserByID(w http.ResponseWriter, r *http.Request) {
	username := strings.TrimPrefix(r.URL.Path, "/auth/users/")
	if username == "" {
		// Empty username - delegate to list users handler
		s.handleUsers(w, r)
		return
	}

	switch r.Method {
	case http.MethodGet:
		user, err := s.auth.GetUser(username)
		if err != nil {
			s.writeUserNotFound(w, r)
			return
		}
		linked, err := s.withLinks(r.Context(), user)
		if err != nil {
			s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
			return
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, linked)

	case http.MethodPut:
		// Without roles the user keeps theirs; an empty list takes them all.
		// oauth_subject links the account to one person at the OAuth provider;
		// an empty one removes the link.
		var req struct {
			Roles        []string `json:"roles,omitempty"`
			Disabled     *bool    `json:"disabled,omitempty"`
			OAuthSubject *string  `json:"oauth_subject,omitempty"`
		}

		if err := s.readJSON(r, &req); err != nil {
			s.writeInvalidRequestBody(w, r)
			return
		}

		if req.OAuthSubject != nil && !accountFieldAllowed(r, "dbms.user.auth.set", "") {
			s.writeNeo4jInsufficientPermissions(w, r)
			return
		}
		change := auth.AccountChange{Roles: authRoleValues(req.Roles), Disabled: req.Disabled, OAuthSubject: req.OAuthSubject}
		err := s.auth.UpdateAccount(r.Context(), username, change)
		var named *auth.NamedLinkError
		if errors.As(err, &named) {
			s.writeLocalizedError(w, r, http.StatusConflict, localization.AccountLinkedByName(named.Username, named.Provider, named.Statement()), ErrBadRequest)
			return
		}
		if err != nil {
			s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
			return
		}

		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"status": "updated"})

	case http.MethodDelete:
		if err := s.auth.DeleteUser(r.Context(), username); err != nil {
			s.writeUserNotFound(w, r)
			return
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"status": "deleted"})

	default:
		s.writeGetPutOrDeleteRequired(w, r)
	}
}

// handleEntitlements serves GET /auth/entitlements. Returns the canonical list of entitlements (global + per-database) for UI and docs.
func (s *Server) handleEntitlements(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeGetRequired(w, r)
		return
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, auth.AllEntitlements())
}

// handleRoleEntitlements serves GET/PUT /auth/role-entitlements (per-role global entitlements, admin only).
// GET returns { role: string, entitlements: string[] }[] (all roles with effective entitlements).
// PUT accepts { role: string, entitlements: string[] } and sets that role's entitlements.
func (s *Server) handleRoleEntitlements(w http.ResponseWriter, r *http.Request) {
	if s.roleEntitlementsStore == nil {
		s.writeLocalizedNeo4jError(w, r, http.StatusServiceUnavailable, "Neo.ClientError.General.Unavailable", localization.RoleEntitlementsUnavailable())
		return
	}
	switch r.Method {
	case http.MethodGet:
		var roles []string
		if s.roleStore != nil {
			roles = auth.ReadRoleCatalog(s.roleStore, nil).RoleNames
		}
		out := make([]struct {
			Role         string   `json:"role"`
			Entitlements []string `json:"entitlements"`
		}, 0, len(roles))
		for _, role := range roles {
			ent := auth.PermissionsForRole(role, s.roleEntitlementsStore)
			out = append(out, struct {
				Role         string   `json:"role"`
				Entitlements []string `json:"entitlements"`
			}{Role: role, Entitlements: ent})
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, out)
	case http.MethodPut:
		var body struct {
			Role         string   `json:"role"`
			Entitlements []string `json:"entitlements"`
			Mappings     []struct {
				Role         string   `json:"role"`
				Entitlements []string `json:"entitlements"`
			} `json:"mappings"`
		}
		if err := s.readJSON(r, &body); err != nil {
			s.writeNeo4jInvalidRequestBody(w, r, "Neo.ClientError.Request.InvalidFormat")
			return
		}
		validEntitlementIDs := make(map[string]struct{})
		for _, id := range auth.GlobalEntitlementIDs() {
			validEntitlementIDs[id] = struct{}{}
		}
		normalize := func(ids []string) ([]string, error) {
			out := make([]string, 0, len(ids))
			seen := make(map[string]struct{})
			for _, id := range ids {
				id = strings.ToLower(strings.TrimSpace(id))
				if id == "" {
					continue
				}
				if _, valid := validEntitlementIDs[id]; !valid {
					return nil, fmt.Errorf("invalid entitlement id %q; valid: %s", id, strings.Join(auth.GlobalEntitlementIDs(), ", "))
				}
				if _, ok := seen[id]; !ok {
					seen[id] = struct{}{}
					out = append(out, id)
				}
			}
			return out, nil
		}
		// Every entry is checked before anything is written, and the whole
		// request is one write: all of its entries are stored, or none.
		mappings := make(map[string][]string)
		if len(body.Mappings) > 0 {
			for _, m := range body.Mappings {
				role := auth.NormalizeRoleName(m.Role)
				if role == "" {
					continue
				}
				norm, err := normalize(m.Entitlements)
				if err != nil {
					s.writeBoundaryNeo4jError(w, r, http.StatusBadRequest, "Neo.ClientError.Request.InvalidFormat", err)
					return
				}
				mappings[role] = norm
			}
		} else if body.Role != "" {
			norm, err := normalize(body.Entitlements)
			if err != nil {
				s.writeBoundaryNeo4jError(w, r, http.StatusBadRequest, "Neo.ClientError.Request.InvalidFormat", err)
				return
			}
			mappings[auth.NormalizeRoleName(body.Role)] = norm
		} else {
			s.writeLocalizedNeo4jError(w, r, http.StatusBadRequest, "Neo.ClientError.Request.InvalidFormat", localization.RoleEntitlementsBodyInvalid())
			return
		}
		if err := s.roleEntitlementsStore.SetMappings(r.Context(), mappings); err != nil {
			s.logEvent(r.Context(), slog.LevelWarn, localization.ServerRBACRoleEntitlementsSetFailedEvent(len(mappings)))
			s.writeRoleRecordError(w, r, err)
			return
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"status": "updated"})
	default:
		s.writeGetOrPutRequired(w, r)
	}
}

// handleRoles owns the role resource: GET/POST /auth/roles and PATCH/DELETE
// /auth/roles/:name. Both routes retain their administrator permission boundary.
// Collection and item policies share admission, request validation, mutation
// dispatch and responses while preserving their distinct wire error contracts.
// POST accepts { name: string, databases?: string[] } with the lists of
// /auth/access/databases, creates the role together with its list, and answers
// both. Without databases the new role opens none.
func (s *Server) handleRoles(w http.ResponseWriter, r *http.Request) {
	roleName := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/auth/roles/"))
	if r.URL.Path == "/auth/roles" {
		roleName = ""
	}
	collection := roleName == ""
	if s.roleStore == nil {
		message := localization.RolesUnavailableDetailed()
		if !collection {
			message = localization.RolesUnavailable()
		}
		s.writeLocalizedNeo4jError(w, r, http.StatusServiceUnavailable, "Neo.ClientError.General.Unavailable", message)
		return
	}
	if collection {
		if r.Method == http.MethodGet {
			roles := auth.ReadRoleCatalog(s.roleStore, nil).RoleNames
			if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil {
				roles = principal.Runtime.RoleNames()
			}
			httpresponse.WritePropertyJSON(w, http.StatusOK, roles)
			return
		}
		if r.Method != http.MethodPost {
			s.writeGetOrPostRequired(w, r)
			return
		}
	} else if r.Method != http.MethodPatch && r.Method != http.MethodDelete {
		s.writeLocalizedError(w, r, http.StatusMethodNotAllowed, localization.PatchOrDeleteRequired(), ErrMethodNotAllowed)
		return
	}
	var body struct {
		Name      string   `json:"name"`
		Databases []string `json:"databases"`
	}
	name := ""
	if r.Method != http.MethodDelete {
		if err := s.readJSON(r, &body); err != nil {
			s.writeNeo4jInvalidRequestBody(w, r, "Neo.ClientError.Request.InvalidFormat")
			return
		}
		name = strings.TrimSpace(body.Name)
		if name == "" {
			s.writeNeo4jRequestFieldRequired(w, r, "Neo.ClientError.Request.InvalidFormat", "name")
			return
		}
	}
	stores := auth.RoleMutationStores{Allowlist: s.allowlistStore, Privileges: s.privilegesStore, Entitlements: s.roleEntitlementsStore, Users: s.auth}
	if s.fineGrainedRuntime != nil &&
		(auth.NormalizeRoleName(name) == auth.FineGrainedPublicRole || auth.NormalizeRoleName(roleName) == auth.FineGrainedPublicRole) {
		s.writeRoleRecordError(w, r, auth.ErrCannotDeleteBuiltinRole)
		return
	}
	var err error
	switch r.Method {
	case http.MethodPost:
		if body.Databases == nil {
			body.Databases = []string{}
		}
		err = s.roleStore.CreateRoleWithStores(r.Context(), body.Name, body.Databases, stores)
	case http.MethodPatch:
		if s.fineGrainedRuntime != nil {
			err = s.fineGrainedRuntime.RenameRole(r.Context(), roleName, name)
			break
		}
		err = s.roleStore.RenameRoleWithStores(r.Context(), roleName, name, stores)
	case http.MethodDelete:
		if s.fineGrainedRuntime != nil {
			err = s.fineGrainedRuntime.DropRole(r.Context(), roleName)
			break
		}
		err = s.roleStore.DeleteRoleWithStores(r.Context(), roleName, stores)
	}
	if err != nil {
		switch {
		case !collection && (err == auth.ErrCannotDeleteBuiltinRole || err == auth.ErrRoleNotFound):
			s.writeBoundaryNeo4jError(w, r, http.StatusBadRequest, "Neo.ClientError.General.SchemaViolation", err)
		case r.Method != http.MethodDelete && err == auth.ErrRoleExists:
			message := localization.RoleAlreadyExists()
			if !collection {
				message = localization.NewRoleNameAlreadyExists()
			}
			s.writeLocalizedNeo4jError(w, r, http.StatusConflict, "Neo.ClientError.General.SchemaViolation", message)
		case collection && (err == auth.ErrInvalidRoleName || err == auth.ErrInvalidDatabaseList):
			s.writeBoundaryNeo4jError(w, r, http.StatusBadRequest, "Neo.ClientError.Request.InvalidFormat", err)
		default:
			s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.ClientError.General.UnknownError", err)
		}
		return
	}
	if collection {
		if len(body.Databases) == 0 && s.fineGrainedRuntime == nil {
			s.logEvent(r.Context(), slog.LevelWarn, localization.ServerRBACRoleOpensNoDatabaseEvent(auth.NormalizeRoleName(name), "it was created without databases"))
		}
		httpresponse.WritePropertyJSON(w, http.StatusCreated, struct {
			Name      string   `json:"name"`
			Databases []string `json:"databases"`
		}{strings.ToLower(strings.TrimSpace(body.Name)), body.Databases})
		return
	}
	field, value := "name", name
	if r.Method == http.MethodDelete {
		field, value = "status", "deleted"
	}
	httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{field: value})
}

// roleDatabasesJSON is one role's list on the interface: ["*"] alone for all
// databases, names for exactly these, [] for none.
type roleDatabasesJSON struct {
	Role      string   `json:"role"`
	Databases []string `json:"databases"`
}

// handleAccessDatabases serves GET/PUT /auth/access/databases (per-database allowlist, admin only).
// GET returns { role: string, databases: string[] }[] for every role, also one that opens nothing.
// PUT accepts { role: string, databases: string[] } or { mappings: [{ role, databases }] } and persists to system DB.
// databases is ["*"] for all databases, names, or [] for none; it is required, and "*" beside names is refused.
// A name need not belong to an existing database: it is stored and applies once a database has that name.
func (s *Server) handleAccessDatabases(w http.ResponseWriter, r *http.Request) {
	if s.allowlistStore == nil {
		s.writeLocalizedNeo4jError(w, r, http.StatusServiceUnavailable, "Neo.ClientError.General.Unavailable", localization.DatabaseAllowlistUnavailable())
		return
	}

	switch r.Method {
	case http.MethodGet:
		if err := s.allowlistStore.Refresh(r.Context()); err != nil {
			s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
			return
		}
		allowlist := s.allowlistStore.Allowlist()
		if s.roleStore != nil {
			for _, role := range auth.ReadRoleCatalog(s.roleStore, nil).RoleNames {
				if _, listed := allowlist[role]; !listed {
					allowlist[role] = nil
				}
			}
		}
		out := make([]roleDatabasesJSON, 0, len(allowlist))
		for _, role := range slices.Sorted(maps.Keys(allowlist)) {
			out = append(out, roleDatabasesJSON{Role: role, Databases: append([]string{}, allowlist[role]...)})
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, out)

	case http.MethodPut:
		var req struct {
			Role      string               `json:"role"`
			Databases []string             `json:"databases"`
			Mappings  *[]roleDatabasesJSON `json:"mappings"`
		}
		if err := s.readJSON(r, &req); err != nil {
			s.writeNeo4jInvalidRequestBody(w, r, "Neo.ClientError.Request.InvalidFormat")
			return
		}
		rows := []roleDatabasesJSON{{Role: req.Role, Databases: req.Databases}}
		if req.Mappings != nil {
			rows = *req.Mappings
		} else if req.Role == "" {
			s.writeNeo4jRequestFieldRequired(w, r, "Neo.ClientError.Request.InvalidFormat", "role")
			return
		}
		mappings := make(map[string][]string, len(rows))
		for _, row := range rows {
			// A forgotten field is not an empty list, which closes every database.
			if row.Databases == nil {
				s.writeNeo4jRequestFieldRequired(w, r, "Neo.ClientError.Request.InvalidFormat", "databases")
				return
			}
			mappings[row.Role] = row.Databases
		}
		if err := s.allowlistStore.SaveMappings(r.Context(), mappings); err != nil {
			s.logEvent(r.Context(), slog.LevelWarn, localization.ServerRBACAllowlistSaveFailedEvent())
			s.writeRoleRecordError(w, r, err)
			return
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"status": "updated"})

	default:
		s.writeGetOrPutRequired(w, r)
	}
}

// writeRoleRecordError answers a failed write of role records (entitlements,
// database allowlist, database privileges): a role that doesn't exist is the
// client's error, as for a role rename or delete, and so is a list that is
// none; anything else is the server's.
func (s *Server) writeRoleRecordError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, auth.ErrRoleNotFound) || errors.Is(err, auth.ErrInvalidRoleName) {
		s.writeBoundaryNeo4jError(w, r, http.StatusBadRequest, "Neo.ClientError.General.SchemaViolation", err)
		return
	}
	if errors.Is(err, auth.ErrInvalidDatabaseList) {
		s.writeBoundaryNeo4jError(w, r, http.StatusBadRequest, "Neo.ClientError.Request.InvalidFormat", err)
		return
	}
	s.writeBoundaryNeo4jError(w, r, http.StatusInternalServerError, "Neo.ClientError.General.UnknownError", err)
}

// handleAccessPrivileges serves GET/PUT /auth/access/privileges (per-DB read/write, admin only, Phase 4).
// GET returns [{ role, database, read, write }, ...]. PUT accepts the same array and replaces the matrix.
func (s *Server) handleAccessPrivileges(w http.ResponseWriter, r *http.Request) {
	if s.privilegesStore == nil {
		s.writeLocalizedNeo4jError(w, r, http.StatusServiceUnavailable, "Neo.ClientError.General.Unavailable", localization.DatabasePrivilegesUnavailable())
		return
	}
	switch r.Method {
	case http.MethodGet:
		httpresponse.WritePropertyJSON(w, http.StatusOK, s.privilegesStore.Matrix())
	case http.MethodPut:
		var entries []struct {
			Role     string `json:"role"`
			Database string `json:"database"`
			Read     bool   `json:"read"`
			Write    bool   `json:"write"`
		}
		if err := s.readJSON(r, &entries); err != nil {
			s.writeNeo4jInvalidRequestBody(w, r, "Neo.ClientError.Request.InvalidFormat")
			return
		}
		if err := s.privilegesStore.PutMatrix(r.Context(), entries); err != nil {
			s.logEvent(r.Context(), slog.LevelWarn, localization.ServerRBACPrivilegesPutMatrixFailedEvent())
			s.writeRoleRecordError(w, r, err)
			return
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"status": "updated"})
	default:
		s.writeGetOrPutRequired(w, r)
	}
}
