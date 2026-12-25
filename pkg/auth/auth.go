// Package auth provides authentication and authorization for NornicDB.
//
// This package implements JWT authentication with role-based access control,
// designed to meet regulatory compliance requirements:
//   - GDPR Art.32: Technical and organizational measures to ensure security
//   - HIPAA §164.312(a): Access Control - Unique User Identification
//   - FISMA AC-2: Account Management
//   - SOC 2 CC6.1: Logical access controls
//
// Architecture:
//   - JWT tokens (HS256 algorithm) for stateless authentication
//   - Multiple credential sources: Bearer header, cookies, query parameters
//   - Role-based access control (RBAC) with 4 roles: admin, editor, viewer, none
//   - Account lockout after failed login attempts
//   - Password hashing with bcrypt
//   - Audit logging for compliance
//
// Example Usage:
//
//	// Initialize authenticator
//	config := auth.DefaultAuthConfig()
//	config.JWTSecret = []byte("your-secret-key-min-32-chars")
//	config.MinPasswordLength = 12
//
//	authenticator, err := auth.NewAuthenticator(config)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Set audit logging (required for HIPAA/GDPR)
//	authenticator.SetAuditLogger(func(event auth.AuditEvent) {
//		log.Printf("[AUDIT] %s: %s (success=%v)",
//			event.EventType, event.Username, event.Success)
//	})
//
//	// Create users
//	admin, _ := authenticator.CreateUser("admin", "SecurePass123!",
//		[]auth.Role{auth.RoleAdmin})
//
//	viewer, _ := authenticator.CreateUser("alice", "AlicePass456!",
//		[]auth.Role{auth.RoleViewer})
//
//	// Authenticate and get JWT token
//	tokenResp, user, err := authenticator.Authenticate(
//		"admin", "SecurePass123!", "192.168.1.1", "Mozilla/5.0")
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	fmt.Printf("Token: %s\n", tokenResp.AccessToken)
//	fmt.Printf("Type: %s\n", tokenResp.TokenType) // "Bearer"
//
//	// Validate token
//	claims, err := authenticator.ValidateToken(tokenResp.AccessToken)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Check permissions
//	if user.HasPermission(auth.PermWrite) {
//		fmt.Println("User can write")
//	}
//
// OAuth 2.0 Compatibility:
//
// The token endpoint follows RFC 6749 (OAuth 2.0) format:
//
//	POST /auth/token
//	Content-Type: application/x-www-form-urlencoded
//
//	grant_type=password&username=alice&password=secret
//
// Response:
//
//	{
//	  "access_token": "eyJhbGc...",
//	  "token_type": "Bearer",
//	  "expires_in": 3600  // omitted if never expires
//	}
//
// Compliance Features:
//
// GDPR Art.32 (Security):
//   - Password hashing (bcrypt with configurable cost)
//   - Token-based authentication (no session storage)
//   - Account lockout (prevents brute force)
//   - Audit logging (tracks all authentication events)
//
// HIPAA §164.312(a) (Access Control):
//   - Unique user identification (User.ID)
//   - Role-based permissions
//   - Account disable/enable
//   - Failed login tracking
//
// FISMA AC-2 (Account Management):
//   - User creation with roles
//   - Account lockout
//   - Audit trail
//   - Password policy enforcement
//
// Security Best Practices:
//   - bcrypt for password hashing (adjustable cost)
//   - HMAC-SHA256 for JWT signatures
//   - Constant-time string comparison (prevents timing attacks)
//   - Account lockout after N failed attempts
//   - No password in logs or responses
//
// ELI12 (Explain Like I'm 12):
//
// Think of this like your school's login system:
//
// 1. **Creating an account**: Like signing up for a school portal with username/password
// 2. **Logging in**: Like entering your credentials at the library computer
// 3. **JWT token**: Like a hall pass that proves you're allowed to be here
// 4. **Roles**: Like student vs teacher vs admin - different people can do different things
// 5. **Account lockout**: If you get your password wrong 5 times, you're locked out for 15 minutes
// 6. **Audit log**: Like the principal keeping a record of who entered the building and when
//
// The system makes sure only the right people can access the right data!
package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"golang.org/x/crypto/bcrypt"
)

// Errors for authentication operations.
var (
	ErrUserNotFound       = errors.New("user not found")
	ErrUserExists         = errors.New("user already exists")
	ErrInvalidCredentials = errors.New("invalid credentials")
	ErrAccountLocked      = errors.New("account locked due to failed login attempts")
	ErrPasswordTooShort   = errors.New("password does not meet minimum length requirement")
	ErrInvalidToken       = errors.New("invalid or expired token")
	ErrInsufficientRole   = errors.New("insufficient role permissions")
	ErrSessionExpired     = errors.New("session expired")
	ErrNoCredentials      = errors.New("no credentials provided")
	ErrMissingSecret      = errors.New("JWT secret not configured")
)

// Role represents a user role with associated permissions.
type Role string

// Predefined roles following Neo4j conventions.
const (
	RoleAdmin  Role = "admin"  // Full access including user management
	RoleEditor Role = "editor" // Read/write data
	RoleViewer Role = "viewer" // Read only
	RoleNone   Role = "none"   // No access
)

// Permission represents an action that can be performed.
type Permission string

// Permissions map to Neo4j-compatible actions.
const (
	PermRead       Permission = "read"
	PermWrite      Permission = "write"
	PermCreate     Permission = "create"
	PermDelete     Permission = "delete"
	PermAdmin      Permission = "admin"
	PermSchema     Permission = "schema"
	PermUserManage Permission = "user_manage"
)

// RolePermissions maps roles to their allowed permissions.
// Follows Neo4j's RBAC model.
var RolePermissions = map[Role][]Permission{
	RoleAdmin:  {PermRead, PermWrite, PermCreate, PermDelete, PermAdmin, PermSchema, PermUserManage},
	RoleEditor: {PermRead, PermWrite, PermCreate, PermDelete},
	RoleViewer: {PermRead},
	RoleNone:   {},
}

// User represents an authenticated user account.
//
// Users have:
//   - Unique ID and username
//   - Password (hashed with bcrypt, never exposed)
//   - One or more roles (admin, editor, viewer, none)
//   - Timestamps for auditing
//   - Metadata for custom properties
//
// Security features:
//   - PasswordHash is never serialized (json:"-" tag)
//   - FailedLogins and LockedUntil track brute force attempts
//   - Disabled flag allows account suspension
//
// Example:
//
//	user := &auth.User{
//		ID:       "usr-abc123",
//		Username: "alice",
//		Email:    "alice@example.com",
//		Roles:    []auth.Role{auth.RoleEditor},
//		Metadata: map[string]string{
//			"department": "Engineering",
//			"team":       "Backend",
//		},
//	}
//
//	// Check permissions
//	if user.HasRole(auth.RoleAdmin) {
//		fmt.Println("User is admin")
//	}
//
//	if user.HasPermission(auth.PermWrite) {
//		fmt.Println("User can write data")
//	}
type User struct {
	ID                     string            `json:"id"`
	Username               string            `json:"username"`
	Email                  string            `json:"email,omitempty"`
	PasswordHash           string            `json:"-"` // Never serialize
	Roles                  []Role            `json:"roles"`
	CreatedAt              time.Time         `json:"created_at"`
	UpdatedAt              time.Time         `json:"updated_at"`
	LastLogin              time.Time         `json:"last_login,omitempty"`
	FailedLogins           int               `json:"-"` // Internal tracking
	LockedUntil            time.Time         `json:"-"` // Internal tracking
	Disabled               bool              `json:"disabled,omitempty"`
	HomeDatabase           string            `json:"home_database,omitempty"`
	PasswordChangeRequired bool              `json:"password_change_required,omitempty"`
	SecurityTags           []string          `json:"-"`
	Metadata               map[string]string `json:"metadata,omitempty"`
	jwtKeyID               string
	jwtPublicKey           string
	revokedTokens          map[string]RevocationReceipt
	passkeys               []storedPasskey
}

// JWTKeyID identifies the account's current signing key generation.
func (u *User) JWTKeyID() string { return u.jwtKeyID }

// HasRole checks if the user has a specific role.
//
// A user can have multiple roles. This method returns true if any of
// the user's roles match the specified role.
//
// Example:
//
//	user := &auth.User{
//		Roles: []auth.Role{auth.RoleEditor, auth.RoleViewer},
//	}
//
//	if user.HasRole(auth.RoleAdmin) {
//		fmt.Println("Is admin") // Not printed
//	}
//
//	if user.HasRole(auth.RoleEditor) {
//		fmt.Println("Is editor") // Printed
//	}
func (u *User) HasRole(role Role) bool {
	for _, r := range u.Roles {
		if r == role {
			return true
		}
	}
	return false
}

// HasPermission checks if the user has a specific permission through any of their roles.
//
// Permissions are granted by roles. This method checks all the user's roles
// and returns true if any role grants the requested permission.
//
// Permission hierarchy:
//   - RoleAdmin: read, write, create, delete, admin, schema, user_manage
//   - RoleEditor: read, write, create, delete
//   - RoleViewer: read
//   - RoleNone: (no permissions)
//
// Example:
//
//	user := &auth.User{
//		Roles: []auth.Role{auth.RoleEditor},
//	}
//
//	if user.HasPermission(auth.PermRead) {
//		fmt.Println("Can read") // Printed
//	}
//
//	if user.HasPermission(auth.PermWrite) {
//		fmt.Println("Can write") // Printed
//	}
//
//	if user.HasPermission(auth.PermUserManage) {
//		fmt.Println("Can manage users") // NOT printed (needs RoleAdmin)
//	}
func (u *User) HasPermission(perm Permission) bool {
	for _, role := range u.Roles {
		perms, ok := RolePermissions[role]
		if !ok {
			continue
		}
		for _, p := range perms {
			if p == perm {
				return true
			}
		}
	}
	return false
}

// JWTClaims represents the claims in a JWT token.
// Standard JWT claims structure.
type JWTClaims struct {
	Sub             string   `json:"sub"`                // Subject (user ID)
	Email           string   `json:"email,omitempty"`    // User email
	Username        string   `json:"username,omitempty"` // Username
	Roles           []string `json:"roles"`              // User roles
	Iat             int64    `json:"iat"`                // Issued at (Unix timestamp)
	Exp             int64    `json:"exp,omitempty"`      // Expiration (Unix timestamp, 0 = never)
	JTI             string   `json:"jti,omitempty"`
	tokenKeyID      string
	tokenDigest     string
	providerSession *FineGrainedProviderSession
}

// PrincipalID returns a stable identity only from validated claims.
func PrincipalID(claims *JWTClaims) string {
	if claims == nil {
		return "anonymous"
	}
	if value := strings.TrimSpace(claims.Sub); value != "" {
		return "sub:" + value
	}
	if value := strings.TrimSpace(claims.Username); value != "" {
		return "user:" + value
	}
	if value := strings.TrimSpace(claims.Email); value != "" {
		return "email:" + value
	}
	return "anonymous"
}

// UsernamePrincipalID returns the canonical identity for validated basic auth.
func UsernamePrincipalID(username string) string {
	if value := strings.TrimSpace(username); value != "" {
		return "user:" + value
	}
	return "anonymous"
}

// TokenResponse follows OAuth 2.0 RFC 6749 token response format.
// Compatible with standard OAuth 2.0 token endpoints.
type TokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`           // Always "Bearer"
	ExpiresIn   int64  `json:"expires_in,omitempty"` // Seconds until expiration (omitted if never expires)
	Scope       string `json:"scope,omitempty"`
}

// AuthConfig holds authentication configuration.
type AuthConfig struct {
	// Password policy
	MinPasswordLength int
	BcryptCost        int

	// Token settings
	JWTSecret            []byte
	AccountJWTMinRSABits int
	AccountJWTDenyRSA    bool
	TokenExpiry          time.Duration // 0 = never expire (default)
	// WebAuthnOrigin is the configured browser origin. Empty disables passkeys.
	WebAuthnOrigin string

	// Lockout settings
	MaxFailedLogins int
	LockoutDuration time.Duration

	// Default admin username (never gets locked out)
	// This ensures the root admin account is always accessible
	DefaultAdminUsername string

	// Feature flags
	SecurityEnabled bool
}

// DefaultAuthConfig returns default authentication configuration.
// Returns sensible defaults.
func DefaultAuthConfig() AuthConfig {
	return AuthConfig{
		MinPasswordLength:    8,
		BcryptCost:           bcrypt.DefaultCost,
		TokenExpiry:          0, // Never expire by default
		MaxFailedLogins:      5,
		LockoutDuration:      15 * time.Minute,
		DefaultAdminUsername: "admin", // Default root admin username
		SecurityEnabled:      true,
	}
}

// Authenticator manages users and authentication.
type Authenticator struct {
	mu     sync.RWMutex
	users  map[string]*User // keyed by username (in-memory cache for fast lookups)
	config AuthConfig

	// recordOrder orders every stored user-record write (recordWriteOrder);
	// it is taken before mu.
	recordOrder recordWriteOrder
	fgacUsers   *fineGrainedUsers

	// oauthSessions verifies an OAuth sign-in with its identity provider on
	// every token validation. NewOAuthManager installs it.
	oauthSessions *OAuthManager

	// Storage engine for persistence (required)
	storage storage.Engine

	// Audit callback for compliance logging
	auditLog func(event AuditEvent)

	// Cached token validation results for repeated auth checks.
	tokenCache  *tokenCache
	passkeyAuth *passkeyAuthenticator

	// passkeyUsers is the lazy user-ID index a passkey login uses instead of
	// scanning users. It is derived from users and maintained under mu.
	passkeyUsers passkeyUserIndex

	// metrics holds the Plan-04-06 AuthMetrics bag for the
	// auth_attempts_total{result, protocol} counter (D-11 / D-05e / GAP-6).
	// Injected via SetAuthMetrics; nil-safe pre-injection.
	metrics authMetricsHolder

	// passwordListeners are told a user's name once the user's password
	// has changed (OnPasswordChange).
	passwordListeners []func(username string)
}

// AuditEvent represents an authentication-related event for compliance logging.
// Required for GDPR Art.30, HIPAA §164.312(b), FISMA AU controls.
type AuditEvent struct {
	Timestamp   time.Time `json:"timestamp"`
	EventType   string    `json:"event_type"`
	Username    string    `json:"username,omitempty"`
	UserID      string    `json:"user_id,omitempty"`
	IPAddress   string    `json:"ip_address,omitempty"`
	UserAgent   string    `json:"user_agent,omitempty"`
	Success     bool      `json:"success"`
	Details     string    `json:"details,omitempty"`
	RequestPath string    `json:"request_path,omitempty"`
}

// NewAuthenticator creates a new Authenticator with the given configuration.
//
// The authenticator manages user accounts, authentication, and authorization.
// All operations are thread-safe.
//
// Configuration validation:
//   - If SecurityEnabled=true, JWTSecret is required (min 32 bytes recommended)
//   - MinPasswordLength defaults to 8 characters
//   - BcryptCost defaults to bcrypt.DefaultCost (10)
//   - MaxFailedLogins defaults to 5
//   - LockoutDuration defaults to 15 minutes
//
// Example:
//
//	// Production configuration
//	config := auth.AuthConfig{
//		MinPasswordLength: 12,
//		BcryptCost:        12,  // Higher = more secure but slower
//		JWTSecret:         []byte("your-secret-key-at-least-32-chars-long"),
//		TokenExpiry:       24 * time.Hour,  // Tokens expire after 24h
//		MaxFailedLogins:   5,
//		LockoutDuration:   30 * time.Minute,
//		SecurityEnabled:   true,
//	}
//
//	auth, err := auth.NewAuthenticator(config)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Development configuration (no security)
//	devConfig := auth.AuthConfig{
//		SecurityEnabled: false,  // All requests allowed
//	}
//	auth = auth.NewAuthenticator(devConfig)
//
// Returns error if SecurityEnabled=true but JWTSecret is empty.
//
// Example 1 - Production HIPAA-Compliant Setup:
//
//	config := auth.DefaultAuthConfig()
//	config.SecurityEnabled = true
//	config.JWTSecret = []byte(os.Getenv("JWT_SECRET")) // Min 32 bytes
//	config.MinPasswordLength = 12
//	config.BcryptCost = 12 // High cost for security
//	config.MaxFailedAttempts = 5
//	config.LockoutDuration = 30 * time.Minute
//	config.TokenExpiry = 4 * time.Hour
//
//	authenticator, err := auth.NewAuthenticator(config)
//	if err != nil {
//		log.Fatal("Failed to initialize auth:", err)
//	}
//
//	// Set up HIPAA-required audit logging
//	authenticator.SetAuditLogger(func(event auth.AuditEvent) {
//		auditLogger.Log(audit.Event{
//			Type:      audit.EventLogin,
//			UserID:    event.UserID,
//			Username:  event.Username,
//			IPAddress: event.IPAddress,
//			Success:   event.Success,
//			Metadata:  map[string]string{"reason": event.Message},
//		})
//	})
//
//	// Create admin user with strong password
//	admin, err := authenticator.CreateUser("admin",
//		"Str0ng!P@ssw0rd#2024", []auth.Role{auth.RoleAdmin})
//
// Example 2 - Multi-Tenant SaaS with Short-Lived Tokens:
//
//	config := auth.DefaultAuthConfig()
//	config.SecurityEnabled = true
//	config.JWTSecret = loadSecretFromVault()
//	config.TokenExpiry = 15 * time.Minute // Short-lived tokens
//	config.MaxFailedAttempts = 3          // Strict lockout
//
//	authenticator, err := auth.NewAuthenticator(config)
//	if err != nil {
//		return nil, fmt.Errorf("auth init failed: %w", err)
//	}
//
//	// Create per-tenant users
//	for _, tenant := range tenants {
//		user, err := authenticator.CreateUser(
//			fmt.Sprintf("%s-%s", tenant.ID, username),
//			generateStrongPassword(),
//			[]auth.Role{auth.RoleEditor},
//		)
//		if err != nil {
//			log.Printf("Failed to create user for tenant %s: %v", tenant.ID, err)
//		}
//	}
//
// Example 3 - Development Mode (No Security):
//
//	config := auth.DefaultAuthConfig()
//	config.SecurityEnabled = false // Bypass all auth checks
//
//	authenticator, err := auth.NewAuthenticator(config)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// In dev mode, any token is accepted
//	// WARNING: Never use in production!
//	claims, _ := authenticator.ValidateToken("any-token") // Always succeeds
//
// Example 4 - API Integration with Rate Limiting:
//
//	config := auth.DefaultAuthConfig()
//	config.JWTSecret = []byte("secure-secret-32-chars-minimum!!")
//	config.MaxFailedAttempts = 5
//
//	authenticator, err := auth.NewAuthenticator(config)
//	if err != nil {
//		return nil, err
//	}
//
//	// Track failed attempts for rate limiting
//	authenticator.SetAuditLogger(func(event auth.AuditEvent) {
//		if event.EventType == "login_failed" {
//			rateLimiter.RecordFailure(event.IPAddress)
//			if rateLimiter.IsBlocked(event.IPAddress) {
//				firewall.BlockIP(event.IPAddress, 1*time.Hour)
//			}
//		}
//	})
//
// ELI12:
//
// Think of NewAuthenticator like hiring a bouncer for a club:
//
//   - The bouncer checks IDs (validates JWT tokens)
//   - They remember troublemakers (account lockout after failed attempts)
//   - They keep a guest list (user database)
//   - They write down who comes in (audit logging)
//   - They have different wristbands for VIP, regular, and just-looking (roles)
//
// SecurityEnabled = true means "bouncer is on duty"
// SecurityEnabled = false means "anyone can walk in" (explicit compatibility mode)
//
// Real-world Analogy:
//
//	JWT tokens are like temporary wristbands:
//	- When you log in, you get a wristband (token)
//	- Show the wristband to access stuff (no need to login again)
//	- Wristband expires after a few hours (token expiry)
//	- If you lose it, get a new one by logging in again
//
// Why JWT Instead of Sessions?
//
//	Sessions: "I'll remember you" (server stores state)
//	JWT: "Here's a signed badge, prove yourself each time" (stateless)
//
//	JWT Benefits:
//	- Works across multiple servers (no shared session storage)
//	- Scales better (no memory for sessions)
//	- Mobile-friendly (just store the token)
//
// Security Features:
//   - Passwords hashed with bcrypt (can't be reversed)
//   - Account lockout (prevents password guessing)
//   - Token expiry (stolen tokens eventually die)
//   - Audit logging (track who did what)
//
// Compliance:
//   - GDPR Art.32: Security measures ✓
//   - HIPAA §164.312(a): Access control ✓
//   - FISMA AC-2: Account management ✓
//   - SOC 2 CC6.1: Logical access controls ✓
//
// Performance:
//   - bcrypt hashing: ~50-200ms (intentionally slow for security)
//   - Token validation: ~1ms (just signature check)
//   - Thread-safe for concurrent authentication
//
// Thread Safety:
//
//	All methods are thread-safe for concurrent use.
//
// Storage Engine (Required):
//
//	Users are always persisted to the provided storage engine.
//	For testing, use a memory storage engine via dependency injection.
//
//	// Production: System database storage
//	systemStorage := dbManager.GetStorage("system")
//	auth, err := auth.NewAuthenticator(config, systemStorage)
//
//	// Testing: Memory storage engine
//	memoryStorage := storage.NewMemoryEngine()
//	auth, err := auth.NewAuthenticator(config, memoryStorage)
func NewAuthenticator(config AuthConfig, storage storage.Engine) (*Authenticator, error) {
	if storage == nil {
		return nil, fmt.Errorf("storage engine is required")
	}

	if config.SecurityEnabled && len(config.JWTSecret) == 0 {
		return nil, ErrMissingSecret
	}

	switch config.AccountJWTMinRSABits {
	case 0:
		config.AccountJWTMinRSABits = defaultAccountJWTMinRSABits
	case 2048, 3072, 4096:
	default:
		return nil, fmt.Errorf("account JWT RSA minimum must be 2048, 3072, or 4096 bits")
	}

	if config.BcryptCost == 0 {
		config.BcryptCost = bcrypt.DefaultCost
	}
	if config.MinPasswordLength == 0 {
		config.MinPasswordLength = 8
	}
	if config.MaxFailedLogins == 0 {
		config.MaxFailedLogins = 5
	}
	if config.LockoutDuration == 0 {
		config.LockoutDuration = 15 * time.Minute
	}

	auth := &Authenticator{
		users:   make(map[string]*User),
		config:  config,
		storage: storage,
		tokenCache: newTokenCache(
			DefaultAuthCacheEntries,
			DefaultAuthCacheTTL,
		),
	}

	if config.SecurityEnabled && config.WebAuthnOrigin != "" {
		var err error
		auth.passkeyAuth, err = newPasskeyAuthenticator(config.WebAuthnOrigin)
		if err != nil {
			return nil, err
		}
	}

	// Load users from storage
	if err := auth.loadUsers(); err != nil {
		return nil, fmt.Errorf("failed to load users: %w", err)
	}

	return auth, nil
}

// SetAuditLogger sets the audit logging callback.
func (a *Authenticator) SetAuditLogger(fn func(AuditEvent)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.auditLog = fn
}

func (a *Authenticator) logAudit(event AuditEvent) {
	if a.auditLog != nil {
		event.Timestamp = time.Now()
		a.auditLog(event)
	}
}

// loadUsers loads all users from the system database.
// Users are stored as nodes with labels ["_User", "_System"].
// A non-nil transaction is an already admitted staged view; nil asks this
// operation to own admission. Both use the same record mutation implementation.
func (a *Authenticator) loadUsers() error {
	if a.storage == nil {
		return nil
	}
	users, err := a.readStoredUsers(context.Background())
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.replaceStoredUsers(users)
	a.mu.Unlock()
	return nil
}

// readStoredUsers reads one complete directory image without publishing it.
func (a *Authenticator) readStoredUsers(ctx context.Context) (map[string]*User, error) {
	users := make(map[string]*User)
	err := a.storage.StreamNodesWithOptions(ctx, storage.StreamNodesOptions{Label: "_User", QueryNodes: true}, func(node *storage.Node) error {
		if slices.Contains(node.Labels, "_User") {
			user := mapUserRecord(loadUserRecord, nil, node).User
			users[user.Username] = user
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to stream users: %w", err)
	}
	return users, nil
}

// saveUser saves a user to the system database.
// Users are stored as nodes with labels ["_User", "_System"].
//
// ctx is the lifetime of the operation that asked for the write: a login's
// best-effort bookkeeping passes the login's own context, a user mutation passes
// its caller's. A non-nil transaction is an already admitted staged view; nil
// asks this operation to own admission.
func (a *Authenticator) saveUser(ctx context.Context, user *User, transaction storage.Engine) error {
	mutate := func(view storage.Engine) error {
		node := mapUserRecord(storeUserRecord, user, nil).Node

		// Check if node exists
		nodeID := storage.NodeID("user:" + user.Username)
		existing, err := view.GetNode(ctx, nodeID)
		if err == storage.ErrNotFound {
			// Create new user node
			node.ID = nodeID
			_, err = view.CreateNode(ctx, node)
			return err
		}
		if err != nil {
			return fmt.Errorf("failed to check existing user: %w", err)
		}

		// Update existing user node
		node.ID = nodeID
		node.CreatedAt = existing.CreatedAt // Preserve original creation time
		return view.UpdateNode(ctx, storage.NodeUpdateRequest{Before: existing, After: node})
	}
	if transaction != nil {
		return mutate(transaction)
	}
	return a.withUserStoreTransaction(ctx, mutate)
}

// persistUserRecord is the persist step of a change that writes one user
// record; operation names the change in its error.
func (a *Authenticator) withUserStoreTransaction(ctx context.Context, mutate func(storage.Engine) error) error {
	if a.fgacUsers != nil {
		return withFineGrainedStoreTransaction(ctx, a.storage, mutate)
	}
	return WithStoreTransaction(ctx, a.storage, mutate)
}

func (a *Authenticator) persistUserRecord(user *User, operation string) func(context.Context) error {
	return func(ctx context.Context) error {
		if err := a.saveUser(ctx, user, nil); err != nil {
			return fmt.Errorf("failed to persist %s: %w", operation, err)
		}
		return nil
	}
}

// deleteUserNode removes the stored user record and its links under the
// caller's lifetime. While fine-grained access control is off, the links that
// SET AUTH wrote stay dormant.
func (a *Authenticator) deleteUserNode(ctx context.Context, username string) error {
	nodeID := storage.NodeID("user:" + username)
	release := a.fgacUsers != nil
	var dormant map[string]string
	if user, exists := a.storedUser(username); exists && !release {
		linked, err := readFineGrainedProviderBindings(ctx, a.storage, user.ID)
		if err != nil {
			return err
		}
		if issuer := oauthIssuer(); linked[issuer] != "" {
			delete(linked, issuer)
			release, dormant = true, linked
		}
	}
	return a.withUserStoreTransaction(ctx, func(view storage.Engine) error {
		if release {
			node, err := view.GetNode(ctx, nodeID)
			if err != nil {
				return err
			}
			user := mapUserRecord(loadUserRecord, nil, node).User
			if err := writeFineGrainedProviderBindings(ctx, view, user.ID, dormant); err != nil {
				return err
			}
		}
		return view.DeleteNode(ctx, nodeID)
	})
}

// CreateUser creates a new user account with the given credentials and roles.
//
// The password is immediately hashed with bcrypt and never stored in plain text.
// Without roles the user has none and opens no database until UpdateRoles
// assigns one.
//
// Parameters:
//   - username: Unique username (must not already exist)
//   - password: Plain text password (will be hashed)
//   - roles: User roles; none if empty
//
// Returns:
//   - User object (without password hash)
//   - ErrUserExists if username already taken
//   - ErrPasswordTooShort if password doesn't meet minimum length
//
// Example:
//
//	// Create admin user
//	admin, err := auth.CreateUser(ctx, "admin", "SecurePassword123!",
//		[]auth.Role{auth.RoleAdmin})
//	if err != nil {
//		return err
//	}
//
//	// Create a user who may read
//	user, err := auth.CreateUser(ctx, "alice", "AlicePass456!",
//		[]auth.Role{auth.RoleViewer})
//
//	// Create user with multiple roles
//	editor, err := auth.CreateUser(ctx, "bob", "BobPass789!",
//		[]auth.Role{auth.RoleEditor, auth.RoleViewer})
//
// Audit event: Logs "user_create" with success/failure.
//
// Compliance: HIPAA §164.308(a)(3)(ii)(A) - Unique user IDs
//
// ctx owns admission and the durable user write. A canceled ctx reports its own
// error: nothing is persisted, no live user is published and no audit event is
// recorded.
func (a *Authenticator) CreateUser(ctx context.Context, username, password string, roles []Role) (*User, error) {
	return a.CreateUserWithJWTKey(ctx, username, password, roles, "")
}

// CreateUserWithJWTKey creates an account and optionally registers its public signing key.
func (a *Authenticator) CreateUserWithJWTKey(ctx context.Context, username, password string, roles []Role, publicKey string) (*User, error) {
	if roles == nil {
		roles = []Role{}
	}
	return a.createUserRecord(ctx, username, password, roles, userCreateRecord{jwtPublicKey: publicKey})
}

// userCreateRecord is the account state one CREATE USER statement declares
// besides the native password and roles.
type userCreateRecord struct {
	passwordChangeRequired bool
	disabled               bool
	homeDatabase           string
	providers              map[string]string
	jwtPublicKey           string
}

// createUser creates a native account with the directory's default
// attributes.
func (a *Authenticator) createUser(ctx context.Context, username, password string, roles []Role, passwordChangeRequired bool) (*User, error) {
	return a.createUserRecord(ctx, username, password, roles, userCreateRecord{passwordChangeRequired: passwordChangeRequired})
}

// createUserRecord is the one native account creation: the password hash and
// the statement's declared attributes are persisted and published together.
func (a *Authenticator) createUserRecord(ctx context.Context, username, password string, roles []Role, record userCreateRecord) (*User, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var created *User
	err := a.writeUserRecords(ctx, func() (userRecordChange, error) {
		// Check if user exists
		if _, exists := a.storedUser(username); exists {
			a.audit(AuditEvent{
				EventType: "user_create",
				Username:  username,
				Success:   false,
				Details:   "user already exists",
			})
			return userRecordChange{}, ErrUserExists
		}

		var hash string
		if password != "" || len(record.providers) == 0 {
			var err error
			hash, err = a.hashNativePassword(password)
			if err != nil {
				return userRecordChange{}, err
			}
		}

		if record.jwtPublicKey != "" && a.accountJWTPublicKey(record.jwtPublicKey) == nil {
			return userRecordChange{}, ErrInvalidJWTKey
		}

		// Create user
		now := time.Now()
		user := &User{
			ID:                     generateID(),
			jwtKeyID:               newTokenID(),
			jwtPublicKey:           record.jwtPublicKey,
			Username:               username,
			Email:                  username + "@localhost", // Default pattern for dev users
			PasswordHash:           hash,
			PasswordChangeRequired: record.passwordChangeRequired,
			Roles:                  roles,
			Disabled:               record.disabled,
			HomeDatabase:           record.homeDatabase,
			CreatedAt:              now,
			UpdatedAt:              now,
			Metadata:               make(map[string]string),
		}
		persist := a.persistUserRecord(user, "user")
		if len(record.providers) > 0 {
			persist = a.persistUserAndProviders(user, FineGrainedProviderChange{Set: record.providers})
		}

		return userRecordChange{
			persist: persist,
			publish: func() {
				a.publishStoredUser(username, user)
				a.logAudit(AuditEvent{
					EventType: "user_create",
					Username:  username,
					UserID:    user.ID,
					Success:   true,
					Details:   fmt.Sprintf("created with roles %v", roles),
				})
				created = user
			},
		}, nil
	})
	if err != nil {
		return nil, err
	}

	// Return copy without password hash, but preserve ID for newly created users
	// (ID is safe to expose for newly created users, not internal DB IDs)
	safeCopy := a.copyUserSafe(created)
	safeCopy.ID = created.ID // Preserve ID for newly created users
	return safeCopy, nil
}

// Authenticate verifies user credentials and returns a JWT token.
//
// This implements the OAuth 2.0 password grant flow (RFC 6749 Section 4.3).
// On successful authentication:
//  1. Password is verified with bcrypt
//  2. Failed login counter is reset
//  3. LastLogin timestamp is updated
//  4. JWT token is generated
//  5. Audit event is logged
//
// Security features:
//   - Account lockout after MaxFailedLogins attempts
//   - Disabled accounts cannot authenticate
//   - Timing attack resistant (doesn't reveal if user exists)
//   - Failed attempts are logged for security monitoring
//
// Parameters:
//   - username: User's username
//   - password: User's password (plain text)
//   - ipAddress: Client IP for audit logging
//   - userAgent: Client User-Agent for audit logging
//
// Returns:
//   - TokenResponse: OAuth 2.0 token response (access_token, token_type, expires_in)
//   - User: User object (without password)
//   - Error: ErrInvalidCredentials, ErrAccountLocked, or ErrUserNotFound
//
// Example:
//
//	token, user, err := auth.Authenticate(
//		"alice",
//		"AlicePassword123!",
//		"192.168.1.100",
//		"Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
//	)
//	if err != nil {
//		if errors.Is(err, auth.ErrAccountLocked) {
//			http.Error(w, "Account locked. Try again in 15 minutes.", 423)
//			return
//		}
//		http.Error(w, "Invalid credentials", 401)
//		return
//	}
//
//	// Use token in Authorization header
//	fmt.Printf("Authorization: Bearer %s\n", token.AccessToken)
//
//	// Set cookie for browser sessions
//	http.SetCookie(w, &http.Cookie{
//		Name:     "token",
//		Value:    token.AccessToken,
//		HttpOnly: true,
//		Secure:   true,
//		SameSite: http.SameSiteStrictMode,
//	})
//
// Compliance:
//   - HIPAA §164.312(a)(2)(i): Unique User Identification
//   - HIPAA §164.312(d): Person or Entity Authentication
//   - GDPR Art.32: Technical measures to ensure security
//   - FISMA AC-7: Unsuccessful Login Attempts
//
// ctx owns admission only. Credential acceptance and the best-effort login
// bookkeeping keep their existing distinction: a rejected credential still
// records its failed-login state and audit event, and a storage refusal of that
// bookkeeping never turns an accepted credential into a failed login. A canceled
// caller is refused before any state is read or written, so it reports its own
// error rather than an uncommitted login outcome, and no credential material is
// ever included in an error or audit detail.
func (a *Authenticator) Authenticate(ctx context.Context, username, password, ipAddress, userAgent string) (*TokenResponse, *User, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if a.fgacUsers != nil {
		if err := a.refreshFineGrainedUsers(ctx); err != nil {
			return nil, nil, err
		}
	}
	for {
		response, user, changed, err := a.authenticateObserved(ctx, username, password, ipAddress, userAgent)
		if !changed {
			return response, user, err
		}
		// The record changed while its password was checked (a password
		// change, a lockout, an unlock): check again against the new one.
	}
}

// authenticateObserved runs one login attempt against the record it observes.
// The password check runs outside every lock. A refusal decided by the record
// alone (unknown, locked, disabled, the default admin's wrong password) writes
// nothing. Any other outcome changes the stored record through the one
// user-record owner (writeUserRecords), and only while the live record still
// decides the login the same way (loginFacts: password hash, disabled flag,
// lock state); changed reports that it does not, and the caller checks again.
// A changed password therefore never authenticates once its change is
// published, while another login's bookkeeping alone does not force a second
// password check.
func (a *Authenticator) authenticateObserved(ctx context.Context, username, password, ipAddress, userAgent string) (*TokenResponse, *User, bool, error) {
	observed, exists := a.storedUser(username)
	if !exists {
		a.audit(AuditEvent{
			EventType: "login",
			Username:  username,
			IPAddress: ipAddress,
			UserAgent: userAgent,
			Success:   false,
			Details:   "user not found",
		})
		return nil, nil, false, ErrInvalidCredentials // Don't reveal if user exists
	}

	// Check if account is locked (default admin account is never locked)
	isDefaultAdmin := a.config.DefaultAdminUsername != "" && username == a.config.DefaultAdminUsername
	facts := a.loginFacts(observed, isDefaultAdmin)
	switch {
	case facts.locked:
		a.audit(AuditEvent{
			EventType: "login",
			Username:  username,
			UserID:    observed.ID,
			IPAddress: ipAddress,
			UserAgent: userAgent,
			Success:   false,
			Details:   "account locked",
		})
		return nil, nil, false, ErrAccountLocked
	case observed.Disabled:
		a.audit(AuditEvent{
			EventType: "login",
			Username:  username,
			UserID:    observed.ID,
			IPAddress: ipAddress,
			UserAgent: userAgent,
			Success:   false,
			Details:   "account disabled",
		})
		return nil, nil, false, ErrInvalidCredentials
	}

	// Verify password, outside every lock.
	matched := bcrypt.CompareHashAndPassword([]byte(observed.PasswordHash), []byte(password)) == nil
	if !matched && isDefaultAdmin {
		// Default admin failed login - log but don't lock (ensures admin access is always available)
		a.audit(AuditEvent{
			EventType: "login",
			Username:  username,
			UserID:    observed.ID,
			IPAddress: ipAddress,
			UserAgent: userAgent,
			Success:   false,
			Details:   fmt.Sprintf("invalid password (root admin account %s - no lockout)", username),
		})
		return nil, nil, false, ErrInvalidCredentials
	}

	// The outcome changes the stored record: publish it through the one
	// user-record owner, best effort, if the live record still decides the
	// login the same way.
	var user *User
	err := a.writeUserRecords(ctx, func() (userRecordChange, error) {
		current, exists := a.storedUser(username)
		if !exists || a.loginFacts(current, isDefaultAdmin) != facts {
			return userRecordChange{}, errLoginRecordChanged
		}
		user = cloneStoredUser(current)
		user.UpdatedAt = time.Now()
		if matched {
			// Reset failed login counter on success
			user.FailedLogins = 0
			user.LockedUntil = time.Time{}
			user.LastLogin = user.UpdatedAt
			a.reclaimNativeAccount(ctx, user)
		} else {
			// Increment failed login counter
			user.FailedLogins++
			if user.FailedLogins >= a.config.MaxFailedLogins {
				user.LockedUntil = time.Now().Add(a.config.LockoutDuration)
			}
		}
		return userRecordChange{
			bestEffort: true,
			// Persist login state changes; ignore error - don't fail on storage issues
			persist: func(ctx context.Context) error { return a.saveUser(ctx, user, nil) },
			publish: func() {
				a.publishStoredUser(username, user)
				if !matched {
					a.logAudit(AuditEvent{
						EventType: "login",
						Username:  username,
						UserID:    user.ID,
						IPAddress: ipAddress,
						UserAgent: userAgent,
						Success:   false,
						Details:   fmt.Sprintf("invalid password (attempt %d/%d)", user.FailedLogins, a.config.MaxFailedLogins),
					})
				}
			},
		}, nil
	})
	if errors.Is(err, errLoginRecordChanged) {
		return nil, nil, true, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	if !matched {
		return nil, nil, false, ErrInvalidCredentials
	}

	response, safeCopy, err := a.finishNativeLogin(user, ipAddress, userAgent)
	return response, safeCopy, false, err
}

// finishNativeLogin issues the same session for password and passkey authentication.
func (a *Authenticator) finishNativeLogin(user *User, ipAddress, userAgent string) (*TokenResponse, *User, error) {
	token, err := a.issueUserJWT(user, a.config.TokenExpiry)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to generate token: %w", err)
	}

	// Build OAuth 2.0 compliant response
	response := &TokenResponse{
		AccessToken: token,
		TokenType:   "Bearer",
		Scope:       "default",
	}

	// Only include expires_in if token actually expires
	if a.config.TokenExpiry > 0 {
		response.ExpiresIn = int64(a.config.TokenExpiry.Seconds())
	}

	a.audit(AuditEvent{
		EventType: "login",
		Username:  user.Username,
		UserID:    user.ID,
		IPAddress: ipAddress,
		UserAgent: userAgent,
		Success:   true,
		Details:   "token generated",
	})

	// Return user copy without password hash, but preserve ID for authentication flows
	// (ID is needed for JWT claims and user lookups)
	safeCopy := a.copyUserSafe(user)
	safeCopy.ID = user.ID // Preserve ID for authentication flows
	return response, safeCopy, nil
}

// errLoginRecordChanged reports that the record a login was checked against
// changed before the login could publish its outcome.
var errLoginRecordChanged = errors.New("auth: user record changed during login")

// loginDecision is what a stored user record contributes to a login's
// outcome: a login checked against one record holds for another with equal
// facts.
type loginDecision struct {
	passwordHash string
	disabled     bool
	locked       bool
}

func (a *Authenticator) loginFacts(user *User, isDefaultAdmin bool) loginDecision {
	return loginDecision{
		passwordHash: user.PasswordHash,
		disabled:     user.Disabled,
		locked:       !isDefaultAdmin && !user.LockedUntil.IsZero() && time.Now().Before(user.LockedUntil),
	}
}

// ValidateToken validates a JWT token and returns the claims.
//
// The token is verified using HMAC-SHA256. If valid, returns the decoded claims
// including user ID, username, roles, and expiration.
//
// Validation checks:
//  1. Token format (header.payload.signature)
//  2. Signature verification (HMAC-SHA256)
//  3. Expiration (if Exp > 0)
//  4. Not before (if configured)
//
// If SecurityEnabled=false, returns dummy claims allowing all access.
//
// The token can include "Bearer " prefix (will be stripped).
//
// Parameters:
//   - token: JWT token string (with or without "Bearer " prefix)
//
// Returns:
//   - JWTClaims: Decoded claims with user info and roles
//   - Error: ErrInvalidToken, ErrSessionExpired, or ErrNoCredentials
//
// Example:
//
//	// From Authorization header
//	authHeader := r.Header.Get("Authorization") // "Bearer eyJhbGc..."
//	claims, err := auth.ValidateToken(authHeader)
//	if err != nil {
//		http.Error(w, "Unauthorized", 401)
//		return
//	}
//
//	fmt.Printf("User: %s\n", claims.Username)
//	fmt.Printf("Roles: %v\n", claims.Roles)
//
//	// Check if user has admin role
//	hasAdmin := false
//	for _, role := range claims.Roles {
//		if role == string(auth.RoleAdmin) {
//			hasAdmin = true
//			break
//		}
//	}
//
// Security:
//   - Uses constant-time comparison to prevent timing attacks
//   - Validates expiration to prevent replay attacks
//   - Checks signature to prevent tampering
func (a *Authenticator) ValidateToken(token string) (*JWTClaims, error) {
	claims, _, err := a.ValidateTokenWithFineGrainedProvider(context.Background(), token)
	return claims, err
}

// ValidateTokenWithFineGrainedProvider validates the token and returns any
// verified external-provider context for FGAC-aware protocols.
func (a *Authenticator) ValidateTokenWithFineGrainedProvider(ctx context.Context, token string) (*JWTClaims, *FineGrainedProviderSession, error) {
	if !a.config.SecurityEnabled {
		// Security disabled - return dummy claims
		return &JWTClaims{
			Sub:   "anonymous",
			Roles: []string{string(RoleAdmin)},
		}, nil, nil
	}

	if token == "" {
		return nil, nil, ErrNoCredentials
	}

	// Strip "Bearer " prefix if present
	token = normalizeToken(token)

	if a.fgacUsers != nil && strings.HasPrefix(token, fineGrainedProviderTokenHeader+".") {
		session, claims, err := a.validateFineGrainedProviderToken(ctx, token)
		return claims, session, err
	}

	if a.tokenCache != nil {
		if cached, ok := a.tokenCache.get(token); ok {
			current, err := a.CurrentClaimsContext(ctx, cached)
			return current, nil, err
		}
	}

	claims, err := a.verifyJWT(ctx, token)
	if err != nil {
		return nil, nil, err
	}
	if a.tokenCache != nil {
		a.tokenCache.set(token, claims)
	}
	current, err := a.CurrentClaimsContext(ctx, claims)
	return current, nil, err
}

// clusterSubjectPrefix starts the subject of a cluster node's token
// (GenerateClusterToken): an identity that is not a user account.
const clusterSubjectPrefix = "cluster-"

// CurrentClaims is the one owner of a principal's roles on every request:
// claims with the roles its user account holds now, as the user store
// records them. Bearer tokens, cached Basic authentication and Bolt
// sessions all read a principal's roles through it. A role removed from the
// user, or deleted (which detaches it from every user), stops applying at
// once, as in Neo4j, where privileges follow the current role membership.
// A deleted or disabled account, or another account created under the same
// name, authorizes nothing: ErrInvalidToken. The one identity that is not a
// user account is a cluster node's token, which keeps its own roles. claims
// is never changed.
func (a *Authenticator) CurrentClaims(claims *JWTClaims) (*JWTClaims, error) {
	return a.CurrentClaimsContext(context.Background(), claims)
}

// CurrentClaimsContext refreshes the principal using the caller's lifetime.
func (a *Authenticator) CurrentClaimsContext(ctx context.Context, claims *JWTClaims) (*JWTClaims, error) {
	if claims == nil {
		return nil, ErrInvalidToken
	}
	if claims.tokenDigest != "" && claims.Exp > 0 && time.Now().Unix() >= claims.Exp {
		return nil, ErrSessionExpired
	}
	if strings.HasPrefix(claims.Sub, clusterSubjectPrefix) {
		return claims, nil
	}
	if a.fgacUsers != nil {
		if err := a.refreshFineGrainedUsers(ctx); err != nil {
			return nil, err
		}
	}
	a.mu.RLock()
	user := a.users[claims.Username]
	if !accountMatchesClaims(user, claims) {
		a.mu.RUnlock()
		return nil, ErrInvalidToken
	}
	current := *claims
	current.Roles = make([]string, len(user.Roles))
	for i, role := range user.Roles {
		current.Roles[i] = string(role)
	}
	oauth := a.oauthSessions
	var oauthSession *User
	// OAuth sign-in tokens carry a digest; cached Basic credentials do not
	// and stay governed by the account record alone.
	if claims.tokenDigest != "" {
		oauthSession = oauthSessionUser(user)
	}
	a.mu.RUnlock()

	// The provider is the authority on a withdrawn OAuth user or an expired
	// provider token, so validation asks it again outside the account lock.
	if claims.providerSession != nil {
		if err := claims.providerSession.validateProvider(ctx, a); err != nil {
			return nil, err
		}
	} else if oauthSession != nil {
		if oauth == nil {
			return nil, ErrInvalidToken
		}
		if err := a.revalidateOAuthSession(ctx, oauth, claims.Username, oauthSession); err != nil {
			return nil, err
		}
	}
	return &current, nil
}

// GetUserByID retrieves a user by their ID.
func (a *Authenticator) GetUserByID(id string) (*User, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	for _, user := range a.users {
		if user.ID == id {
			return a.copyUserSafe(user), nil
		}
	}
	return nil, ErrUserNotFound
}

// GetUser returns user info by username without sensitive data.
func (a *Authenticator) GetUser(username string) (*User, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	user, exists := a.users[username]
	if !exists {
		return nil, ErrUserNotFound
	}

	return a.copyUserSafe(user), nil
}

// ListUsers returns all users without sensitive data.
func (a *Authenticator) ListUsers() []*User {
	a.mu.RLock()
	defer a.mu.RUnlock()

	users := make([]*User, 0, len(a.users))
	for _, u := range a.users {
		users = append(users, a.copyUserSafe(u))
	}
	return users
}

// OnPasswordChange registers fn, called with a user's name once the user's
// password has changed. Every cache of Basic credentials registers its
// ForgetUser (HTTP, Bolt, gRPC), so the old password stops working at
// once instead of when its cache entry expires. fn runs while the
// authenticator is locked, so it must not call back into it.
func (a *Authenticator) OnPasswordChange(fn func(username string)) {
	if a == nil || fn == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.passwordListeners = append(a.passwordListeners, fn)
}

// mutateStoredUser stages one account's change through the user-record owner
// (writeUserRecords): clone, apply, persist, then publish with its audit. The
// operation supplies only its actual field transition and audit details; apply
// runs with no lock held. The optional completion runs after durable success
// and audit, under mu.
//
// ctx is the caller's lifetime and orders the boundary: the clone is published
// into the live cache, and its success audit and completion run, only after the
// durable write is accepted. A canceled ctx reports its own error and leaves both
// the live cache and the stored record unchanged.
func (a *Authenticator) mutateStoredUser(ctx context.Context, username, operation string, apply func(*User) (AuditEvent, error), complete func()) error {
	return a.mutateStoredUserWithProviders(ctx, username, operation, apply, complete, nil)
}

func (a *Authenticator) mutateStoredUserWithProviders(ctx context.Context, username, operation string, apply func(*User) (AuditEvent, error), complete func(), providers *FineGrainedProviderChange) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.writeUserRecords(ctx, func() (userRecordChange, error) {
		current, exists := a.storedUser(username)
		if !exists {
			return userRecordChange{}, ErrUserNotFound
		}
		user := cloneStoredUser(current)
		event, err := apply(user)
		if err != nil {
			return userRecordChange{}, err
		}
		user.UpdatedAt = time.Now()
		persist := a.persistUserRecord(user, operation)
		if providers != nil {
			persist = a.persistUserAndProviders(user, *providers)
		}

		return userRecordChange{
			persist: persist,
			publish: func() {
				a.publishStoredUser(username, user)
				event.Username, event.UserID, event.Success = username, user.ID, true
				a.logAudit(event)
				if complete != nil {
					complete()
				}
			},
		}, nil
	})
}

// ChangePassword updates a user's password and invalidates credential caches
// only after successful persistence. Audits and listeners run under mu.
func (a *Authenticator) ChangePassword(ctx context.Context, username, oldPassword, newPassword string) error {
	return a.mutateStoredUser(ctx, username, "password change", func(user *User) (AuditEvent, error) {
		if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(oldPassword)); err != nil {
			a.audit(AuditEvent{EventType: "password_change", Username: username, UserID: user.ID, Success: false, Details: "old password incorrect"})
			return AuditEvent{}, ErrInvalidCredentials
		}
		return a.replaceNativePassword(user, newPassword, false)
	}, func() { a.notifyPasswordChange(username) })
}

func (a *Authenticator) hashNativePassword(password string) (string, error) {
	if len(password) < a.config.MinPasswordLength {
		return "", fmt.Errorf("%w: minimum %d characters required", ErrPasswordTooShort, a.config.MinPasswordLength)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), a.config.BcryptCost)
	if err != nil {
		return "", fmt.Errorf("failed to hash password: %w", err)
	}
	return string(hash), nil
}

func (a *Authenticator) replaceNativePassword(user *User, password string, required bool) (AuditEvent, error) {
	hash, err := a.hashNativePassword(password)
	if err != nil {
		return AuditEvent{}, err
	}
	user.PasswordHash, user.PasswordChangeRequired = hash, required
	return AuditEvent{EventType: "password_change"}, nil
}

func (a *Authenticator) notifyPasswordChange(username string) {
	for _, forget := range a.passwordListeners {
		forget(username)
	}
}

// UpdateRoles changes a user's roles, persisting before live publication. An
// empty slice leaves the user without a role.
func (a *Authenticator) UpdateRoles(ctx context.Context, username string, newRoles []Role) error {
	return a.mutateStoredUser(ctx, username, "role change", func(user *User) (AuditEvent, error) {
		oldRoles := user.Roles
		user.Roles = append([]Role{}, newRoles...)
		return AuditEvent{EventType: "role_change", Details: fmt.Sprintf("roles changed from %v to %v", oldRoles, newRoles)}, nil
	}, nil)
}

// UserStateChange identifies one account state transition. The zero value is
// invalid; no action implicitly enables an account.
type UserStateChange uint8

const (
	// UserEnable clears Disabled, FailedLogins and LockedUntil.
	UserEnable UserStateChange = iota + 1
	// UserDisable sets Disabled and preserves the lockout counters/deadline.
	UserDisable
	// UserUnlock clears FailedLogins and LockedUntil, preserving Disabled.
	UserUnlock
)

// ChangeUserState applies a typed state transition and its original audit event.
// Rejection leaves both live and stored state unchanged. It replaces the former
// EnableUser, DisableUser and UnlockUser Go methods; wire/admin behavior is unchanged.
//
// Example:
//
//	err := authenticator.ChangeUserState("alice", auth.UserUnlock)
func (a *Authenticator) ChangeUserState(ctx context.Context, username string, change UserStateChange) error {
	operation, eventType, err := userStateChangeEvent(change)
	if err != nil {
		return err
	}
	return a.mutateStoredUser(ctx, username, operation, func(user *User) (AuditEvent, error) {
		applyUserState(user, change)
		return AuditEvent{EventType: eventType}, nil
	}, nil)
}

// userStateChangeEvent is the operation and audit event of one typed login
// state transition.
func userStateChangeEvent(change UserStateChange) (string, string, error) {
	switch change {
	case UserEnable:
		return "user enable", "user_enable", nil
	case UserDisable:
		return "user disable", "user_disable", nil
	case UserUnlock:
		return "user unlock", "user_unlock", nil
	default:
		return "", "", fmt.Errorf("invalid user state change %d", change)
	}
}

// applyUserState is the one user login-state transition: disable marks the
// account suspended, while enable and unlock clear the failed-login lockout.
func applyUserState(user *User, change UserStateChange) {
	switch change {
	case UserDisable:
		user.Disabled = true
	case UserEnable:
		user.Disabled = false
		user.FailedLogins, user.LockedUntil = 0, time.Time{}
	case UserUnlock:
		user.FailedLogins, user.LockedUntil = 0, time.Time{}
	}
}

// UpdateUser updates profile information. Empty email preserves the current
// value; a nonnil metadata map merges its entries into the existing metadata.
func (a *Authenticator) UpdateUser(ctx context.Context, username string, email string, metadata map[string]string) error {
	return a.mutateStoredUser(ctx, username, "user update", func(user *User) (AuditEvent, error) {
		if email != "" {
			user.Email = email
		}
		if metadata != nil {
			if user.Metadata == nil {
				user.Metadata = make(map[string]string)
			}
			for key, value := range metadata {
				user.Metadata[key] = value
			}
		}
		return AuditEvent{EventType: "user_update", Details: "profile updated"}, nil
	}, nil)
}

// DeleteUser removes a user under the caller's lifetime. The live user is
// forgotten, and its success audit recorded, only after the stored delete is
// accepted; a canceled ctx reports its own error and leaves the user intact.
func (a *Authenticator) DeleteUser(ctx context.Context, username string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.writeUserRecords(ctx, func() (userRecordChange, error) {
		user, exists := a.storedUser(username)
		if !exists {
			return userRecordChange{}, ErrUserNotFound
		}
		userID := user.ID
		return userRecordChange{
			// Delete from storage
			persist: func(ctx context.Context) error {
				if err := a.deleteUserNode(ctx, username); err != nil {
					return fmt.Errorf("failed to delete user from storage: %w", err)
				}
				return nil
			},
			// Delete from in-memory cache
			publish: func() {
				a.forgetStoredUser(username)
				a.logAudit(AuditEvent{
					EventType: "user_delete",
					Username:  username,
					UserID:    userID,
					Success:   true,
				})
			},
		}, nil
	})
}

// UserCount returns the number of registered users.
func (a *Authenticator) UserCount() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return len(a.users)
}

// IsSecurityEnabled returns whether security is enabled.
func (a *Authenticator) IsSecurityEnabled() bool {
	return a.config.SecurityEnabled
}

// AuthenticationDisabled is the one definition of "authentication is
// disabled", which HTTP and Bolt both read: no authenticator, or one with
// security disabled. Then every request runs with full access, and
// immutable privileges can be administered, as in Neo4j with
// authentication disabled.
func AuthenticationDisabled(a *Authenticator) bool {
	return a == nil || !a.IsSecurityEnabled()
}

// GenerateClusterToken creates a JWT token for cluster inter-node authentication.
// This token can be used by cluster nodes to authenticate with each other
// using the same shared JWT secret.
//
// The token contains:
//   - Sub: node identifier (e.g., "cluster-node-2")
//   - Username: same as nodeID for identification
//   - Roles: specified role (typically "admin" for cluster nodes)
//   - Iat: issued at timestamp
//   - Exp: expiration (if TokenExpiry is configured, otherwise never expires)
//
// Usage:
//
//  1. Generate the secret (must be same on all nodes):
//     openssl rand -base64 48
//
//  2. Configure all cluster nodes with the same secret:
//     NORNICDB_JWT_SECRET=<your-generated-secret>
//
//  3. Generate a cluster token (from admin API or code):
//     token, _ := authenticator.GenerateClusterToken("node-2", auth.RoleAdmin)
//
//  4. Use the token to connect from other nodes:
//     driver = GraphDatabase.driver("bolt://node1:7687",
//     basic_auth("", token))  # Empty principal triggers bearer/JWT auth
//
// Example:
//
//	// On cluster setup, generate tokens for each node
//	token, err := authenticator.GenerateClusterToken("cluster-node-west", auth.RoleAdmin)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Distribute token securely to node-west
//	// Node-west uses it to connect:
//	driver, _ := neo4j.NewDriverWithContext(
//		"bolt://node-east:7687",
//		neo4j.BasicAuth("", token, ""),  // Empty username = bearer auth
//	)
//
// Security considerations:
//   - Tokens are signed with HMAC-SHA256 using the shared JWT secret
//   - All cluster nodes MUST use the same JWT secret
//   - Store the secret securely (e.g., HashiCorp Vault, K8s Secrets)
//   - Rotate secrets periodically by generating new tokens
func (a *Authenticator) GenerateClusterToken(nodeID string, role Role) (string, error) {
	return a.issueClusterToken(nodeID, role, a.config.TokenExpiry, clusterTokenPurposeDefault)
}

// GenerateClusterTokenWithExpiry creates a JWT token with a custom expiration time.
// Useful for short-lived tokens during initial cluster setup or testing.
//
// Parameters:
//   - nodeID: identifier for the cluster node (e.g., "node-2", "replica-west")
//   - role: role to assign (typically RoleAdmin for cluster nodes)
//   - expiry: token lifetime (e.g., 24*time.Hour, 0 for never expires)
//
// Example:
//
//	// Generate a token that expires in 7 days
//	token, _ := auth.GenerateClusterTokenWithExpiry("node-2", auth.RoleAdmin, 7*24*time.Hour)
func (a *Authenticator) GenerateClusterTokenWithExpiry(nodeID string, role Role, expiry time.Duration) (string, error) {
	return a.issueClusterToken(nodeID, role, expiry, clusterTokenPurposeExplicit)
}

// GenerateAPIToken creates a stateless API token for the given user.
// These tokens are for MCP servers and other API integrations.
// The token is not stored; it's generated on-demand and validated by signature.
//
// Parameters:
//   - user: The authenticated user requesting the token
//   - subject: A descriptive label for the token (e.g., "my-mcp-server")
//   - expiry: Token lifetime (0 = never expires)
//
// Returns the raw JWT token string.
func (a *Authenticator) GenerateAPIToken(user *User, subject string, expiry time.Duration) (string, error) {
	if len(a.config.JWTSecret) == 0 {
		return "", ErrMissingSecret
	}
	token, err := a.issueUserJWT(user, expiry)
	if err != nil {
		return "", err
	}

	a.audit(AuditEvent{
		Timestamp: time.Now(),
		EventType: "api_token_generated",
		Username:  user.Username,
		UserID:    user.ID,
		Success:   true,
		Details:   fmt.Sprintf("API token generated for subject '%s', expiry=%v", subject, expiry),
	})

	return token, nil
}

// GenerateAPITokenForClaims issues a token using the current account record
// only while the requesting identity is still authorized.
func (a *Authenticator) GenerateAPITokenForClaims(claims *JWTClaims, subject string, expiry time.Duration) (string, error) {
	user, _ := a.storedUser(claims.Username)
	if !accountMatchesClaims(user, claims) || (claims.Exp > 0 && claims.Exp <= time.Now().Unix()) {
		return "", ErrInvalidToken
	}
	return a.GenerateAPIToken(user, subject, expiry)
}

// JWT Generation and Validation

func signedJWTMessage(key []byte, message string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(message))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// copyUserSafe returns a copy of user without sensitive data.
// Internal IDs are not included for security reasons.
func (a *Authenticator) copyUserSafe(u *User) *User {
	roles := make([]Role, len(u.Roles))
	copy(roles, u.Roles)

	metadata := make(map[string]string)
	for k, v := range u.Metadata {
		if k == "oauth_access_token" || k == "oauth_refresh_token" || k == linkedOAuthAccessToken || k == linkedOAuthTokenDigest || k == oauthSessionPerson {
			continue
		}
		metadata[k] = v
	}

	return &User{
		ID:                     "", // Don't expose internal database IDs
		jwtKeyID:               u.jwtKeyID,
		Username:               u.Username,
		Email:                  u.Email,
		Roles:                  roles,
		CreatedAt:              u.CreatedAt,
		UpdatedAt:              u.UpdatedAt,
		LastLogin:              u.LastLogin,
		Disabled:               u.Disabled,
		HomeDatabase:           u.HomeDatabase,
		PasswordChangeRequired: u.PasswordChangeRequired,
		Metadata:               metadata,
	}
}

// copyUserForToken is copyUserSafe with the stable ID, which a token's claims
// need.
func (a *Authenticator) copyUserForToken(u *User) *User {
	user := a.copyUserSafe(u)
	user.ID = u.ID
	return user
}

// Helper functions

func generateID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// SecureCompare performs a constant-time string comparison.
// Prevents timing attacks on token validation.
func SecureCompare(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// ValidRole checks if a role is valid.
func ValidRole(r Role) bool {
	switch r {
	case RoleAdmin, RoleEditor, RoleViewer, RoleNone:
		return true
	default:
		return false
	}
}

// RoleFromString converts a string to a Role.
func RoleFromString(s string) (Role, error) {
	r := Role(s)
	if !ValidRole(r) {
		return RoleNone, fmt.Errorf("invalid role: %s", s)
	}
	return r, nil
}

// HasCredentials checks if a request has any form of authentication credentials.
// Checks: Authorization header, X-API-Key header, cookie, query params.
func HasCredentials(authHeader, apiKeyHeader, cookie, queryToken, queryAPIKey string) bool {
	return authHeader != "" ||
		apiKeyHeader != "" ||
		cookie != "" ||
		queryToken != "" ||
		queryAPIKey != ""
}

// ExtractToken extracts the token from various sources.
// Priority: Authorization header > X-API-Key > Cookie > Query param

func ExtractToken(authHeader, apiKeyHeader, cookie, queryToken, queryAPIKey string) string {
	// 1. Authorization: Bearer header (OAuth 2.0 RFC 6750 standard)
	if authHeader != "" {
		return strings.TrimPrefix(authHeader, "Bearer ")
	}

	// 2. X-API-Key header (common alternative)
	if apiKeyHeader != "" {
		return apiKeyHeader
	}

	// 3. Cookie (browser sessions)
	if cookie != "" {
		return cookie
	}

	// 4. Query parameter (SSE connections that can't send headers)
	if queryToken != "" {
		return queryToken
	}
	if queryAPIKey != "" {
		return queryAPIKey
	}

	return ""
}

// cloneStoredUser stages changes without changing the published user on error.
func cloneStoredUser(user *User) *User {
	copy := *user
	copy.Roles = append([]Role(nil), user.Roles...)
	copy.Metadata = make(map[string]string, len(user.Metadata))
	for key, value := range user.Metadata {
		copy.Metadata[key] = value
	}
	return &copy
}
