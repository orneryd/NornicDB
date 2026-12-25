package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/jsontext"
	"golang.org/x/crypto/bcrypt"
)

const accountJWTType = "nornicdb-account+jwt"

// User records are single stored values with a 64 KiB Badger value limit.
// Keep the revocation map well below that limit even for non-expiring tokens.
const maxAccountRevocations = 128

var (
	// ErrInvalidJWTKey reports a public key outside the account JWT policy.
	ErrInvalidJWTKey     = errors.New("JWT public key must be an allowed base64url-encoded public key")
	errNoRevocationWrite = errors.New("no token revocation write needed")
)

type jwtHeader struct {
	Algorithm string `json:"alg"`
	Type      string `json:"typ"`
	KeyID     string `json:"kid,omitempty"`
}

func newTokenID() string {
	var value [32]byte
	rand.Read(value[:])
	return base64.RawURLEncoding.EncodeToString(value[:])
}

func (a *Authenticator) accountSigningKey(subject, keyID string) []byte {
	mac := hmac.New(sha256.New, a.config.JWTSecret)
	mac.Write([]byte("nornicdb-account-jwt-v1\x00"))
	mac.Write([]byte(subject))
	mac.Write([]byte{0})
	mac.Write([]byte(keyID))
	return mac.Sum(nil)
}

// issueUserJWT shares the native and cluster claim projection. The cluster
// signer uses the existing wire contract and account signers use their own keys.
func (a *Authenticator) issueUserJWT(user *User, expiry time.Duration) (string, error) {
	if len(a.config.JWTSecret) == 0 {
		return "", ErrMissingSecret
	}
	key := a.config.JWTSecret
	header := jwtHeader{Algorithm: "HS256", Type: "JWT"}
	claims := JWTClaims{
		Sub: user.ID, Username: user.Username, Email: user.Email,
		Roles: make([]string, len(user.Roles)), Iat: time.Now().Unix(),
	}
	for i, role := range user.Roles {
		claims.Roles[i] = string(role)
	}
	if expiry > 0 {
		claims.Exp = claims.Iat + int64(expiry.Seconds())
	}
	if !strings.HasPrefix(user.ID, clusterSubjectPrefix) {
		header.Type = accountJWTType
		header.KeyID = user.jwtKeyID
		key = a.accountSigningKey(user.ID, header.KeyID)
		claims.JTI = newTokenID()
	}
	headerJSON, err := jsontext.Marshal(header)
	if err != nil {
		return "", err
	}
	claimsJSON, err := jsontext.Marshal(claims)
	if err != nil {
		return "", err
	}
	message := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	return message + "." + signedJWTMessage(key, message), nil
}

func (a *Authenticator) verifyJWT(ctx context.Context, token string) (*JWTClaims, error) {
	if len(a.config.JWTSecret) == 0 {
		return nil, ErrMissingSecret
	}
	message, signature, ok := strings.Cut(token, ".")
	payload, signature, okSignature := strings.Cut(signature, ".")
	if !ok || !okSignature {
		return nil, ErrInvalidToken
	}
	headerJSON, err := base64.RawURLEncoding.DecodeString(message)
	if err != nil {
		return nil, ErrInvalidToken
	}
	var header jwtHeader
	if jsontext.Unmarshal(headerJSON, &header) != nil {
		return nil, ErrInvalidToken
	}
	claimsJSON, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {
		return nil, ErrInvalidToken
	}
	var claims JWTClaims
	if jsontext.Unmarshal(claimsJSON, &claims) != nil {
		return nil, ErrInvalidToken
	}

	switch {
	case header.Algorithm == "HS256" && header.Type == "JWT" && header.KeyID == "":
		if !SecureCompare(signature, signedJWTMessage(a.config.JWTSecret, message+"."+payload)) {
			return nil, ErrInvalidToken
		}
	case header.Type == accountJWTType && claims.Sub != "" && claims.Username != "" && claims.JTI != "" &&
		!strings.HasPrefix(claims.Sub, clusterSubjectPrefix):
		switch header.Algorithm {
		case "HS256":
			if !SecureCompare(signature, signedJWTMessage(a.accountSigningKey(claims.Sub, header.KeyID), message+"."+payload)) {
				return nil, ErrInvalidToken
			}
		case "ML-DSA-44", "ML-DSA-65", "ML-DSA-87", "Ed25519", "EdDSA", "ES256", "PS256", "RS256":
			if claims.Exp <= 0 || header.KeyID == "" {
				return nil, ErrInvalidToken
			}
			if a.fgacUsers != nil {
				if err := a.refreshFineGrainedUsers(ctx); err != nil {
					return nil, err
				}
			}
			user, exists := a.storedUser(claims.Username)
			if !exists || user.ID != claims.Sub || user.jwtKeyID != header.KeyID {
				return nil, ErrInvalidToken
			}
			key := a.accountJWTPublicKey(user.jwtPublicKey)
			rawSig, err := base64.RawURLEncoding.Strict().DecodeString(signature)
			if key == nil || err != nil || base64.RawURLEncoding.EncodeToString(rawSig) != signature ||
				!verifyAccountJWTSignature(key, header.Algorithm, []byte(message+"."+payload), rawSig) {
				return nil, ErrInvalidToken
			}
		default:
			return nil, ErrInvalidToken
		}
	default:
		return nil, ErrInvalidToken
	}

	if claims.Exp != 0 && time.Now().Unix() >= claims.Exp {
		return nil, ErrSessionExpired
	}
	claims.tokenKeyID = header.KeyID
	claims.tokenDigest = tokenFingerprint(token)
	return &claims, nil
}

func tokenFingerprint(token string) string {
	digest := sha256.Sum256([]byte(token))
	return base64.RawURLEncoding.EncodeToString(digest[:])
}

func normalizeToken(token string) string {
	return strings.TrimSpace(strings.TrimPrefix(token, "Bearer "))
}

func accountMatchesClaims(user *User, claims *JWTClaims) bool {
	if user == nil || user.Disabled || (claims.Sub != "" && user.ID != claims.Sub) {
		return false
	}
	if claims.tokenDigest == "" {
		return true
	}
	_, revoked := user.revokedTokens[claims.tokenDigest]
	return !revoked && user.jwtKeyID == claims.tokenKeyID
}

// endAccountSessions ends every token signed for the account so far, for good,
// with the provider credentials that sign-ins stored to check them. It is the
// one rule for every change of who an account belongs to: a change of its
// providers (persistUserAndProviders), a new name, a native login into an
// account that a sign-in had taken over, and a sign-in of another person than
// the last one. The caller stores it in the transaction of that change.
//
// Refusing the tokens only while the account's present link doesn't fit them is
// not enough: the next sign-in stores credentials that do.
func endAccountSessions(user *User) {
	for _, key := range oauthSessionKeys {
		delete(user.Metadata, key)
	}
	user.jwtKeyID = newTokenID()
	user.revokedTokens = nil
}

// RevocationReceipt identifies a committed revocation without carrying a credential.
type RevocationReceipt struct {
	ID             string    `json:"id"`
	Scope          string    `json:"scope"`
	RevokedAt      time.Time `json:"revoked_at"`
	TokenExpiresAt int64     `json:"token_expires_at,omitempty"`
}

// RevokeToken invalidates one presented account JWT. Repeating a successful
// request returns the original receipt while the record is retained. The returned
// claims and optional provider binding identify the subject for authorization
// of the receipt only. The caller must not use them to authorize a session.
func (a *Authenticator) RevokeToken(ctx context.Context, token string) (*RevocationReceipt, *JWTClaims, *FineGrainedProviderSession, error) {
	token = normalizeToken(token)
	if token == "" || !a.config.SecurityEnabled {
		return nil, nil, nil, nil
	}

	var claims *JWTClaims
	var provider *FineGrainedProviderSession
	var err error
	if a.fgacUsers != nil && strings.HasPrefix(token, fineGrainedProviderTokenHeader+".") {
		provider, claims, err = a.verifyFineGrainedProviderToken(ctx, token)
	} else {
		claims, err = a.verifyJWT(ctx, token)
	}
	if errors.Is(err, ErrInvalidToken) || errors.Is(err, ErrSessionExpired) || errors.Is(err, ErrUserNotFound) {
		return nil, nil, nil, nil
	}
	if err != nil {
		return nil, nil, nil, err
	}
	if strings.HasPrefix(claims.Sub, clusterSubjectPrefix) {
		return nil, nil, nil, nil
	}

	var receipt RevocationReceipt
	err = a.mutateStoredUser(ctx, claims.Username, "token revocation", func(user *User) (AuditEvent, error) {
		now := time.Now().UTC()
		if user.ID != claims.Sub || user.Disabled ||
			(claims.Exp > 0 && claims.Exp <= now.Unix()) {
			return AuditEvent{}, errNoRevocationWrite
		}
		if previous, ok := user.revokedTokens[claims.tokenDigest]; ok {
			receipt = previous
			return AuditEvent{}, errNoRevocationWrite
		}
		if user.jwtKeyID != claims.tokenKeyID {
			return AuditEvent{}, errNoRevocationWrite
		}
		revoked := make(map[string]RevocationReceipt, len(user.revokedTokens)+1)
		for digest, entry := range user.revokedTokens {
			if entry.TokenExpiresAt == 0 || entry.TokenExpiresAt > now.Unix() {
				revoked[digest] = entry
			}
		}
		if len(revoked) >= maxAccountRevocations {
			// A full map cannot safely retain another permanent tombstone in
			// the bounded user record. Rotate the account generation so every
			// prior token is invalid. The response advertises the wider scope;
			// repeated logout cannot return a receipt because the old token no
			// longer verifies against the new generation.
			receipt = RevocationReceipt{ID: newTokenID(), Scope: "account", RevokedAt: now}
			user.jwtKeyID = newTokenID()
			user.jwtPublicKey = ""
			user.revokedTokens = nil
			return AuditEvent{EventType: "account_jwt_rotated", Details: "revocation capacity reached; receipt " + receipt.ID}, nil
		}
		receipt = RevocationReceipt{ID: newTokenID(), Scope: "token", RevokedAt: now, TokenExpiresAt: claims.Exp}
		revoked[claims.tokenDigest] = receipt
		user.revokedTokens = revoked
		return AuditEvent{EventType: "token_revoked", Details: "receipt " + receipt.ID}, nil
	}, nil)
	if err != nil && !errors.Is(err, errNoRevocationWrite) && !errors.Is(err, ErrUserNotFound) {
		return nil, nil, nil, err
	}
	if receipt.ID == "" {
		return nil, nil, nil, nil
	}
	return &receipt, claims, provider, nil
}

// RotateAccountJWT changes one account's signing key and invalidates its old JWTs.
// The caller authorizes access to the target account; actor must still be valid
// when the change is staged.
func (a *Authenticator) RotateAccountJWT(ctx context.Context, actor *JWTClaims, username, publicKey, password string) (RevocationReceipt, string, error) {
	if publicKey != "" && a.accountJWTPublicKey(publicKey) == nil {
		return RevocationReceipt{}, "", ErrInvalidJWTKey
	}
	var receipt RevocationReceipt
	var keyID string
	err := a.mutateStoredUser(ctx, username, "account JWT rotation", func(user *User) (AuditEvent, error) {
		if actor == nil || actor.Username == "" {
			return AuditEvent{}, ErrInvalidCredentials
		}
		current, _ := a.storedUser(actor.Username)
		now := time.Now().UTC()
		if !accountMatchesClaims(current, actor) || (actor.Exp > 0 && actor.Exp <= now.Unix()) {
			return AuditEvent{}, ErrInvalidCredentials
		}
		if publicKey != "" && actor.Username == username &&
			bcrypt.CompareHashAndPassword([]byte(current.PasswordHash), []byte(password)) != nil {
			return AuditEvent{}, ErrInvalidCredentials
		}
		keyID = newTokenID()
		user.jwtKeyID = keyID
		user.jwtPublicKey = publicKey
		user.revokedTokens = nil
		receipt = RevocationReceipt{ID: newTokenID(), Scope: "account", RevokedAt: now}
		return AuditEvent{EventType: "account_jwt_rotated", Details: fmt.Sprintf("actor %s, receipt %s", current.ID, receipt.ID)}, nil
	}, nil)
	if err != nil {
		return RevocationReceipt{}, "", err
	}
	return receipt, keyID, nil
}
