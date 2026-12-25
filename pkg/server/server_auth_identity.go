package server

import (
	"context"
	"errors"
	"net/http"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// selfServiceClaims preserves the guard order before a request body is decoded.
func (s *Server) selfServiceClaims(w http.ResponseWriter, r *http.Request, method string, methodMessage localization.Message) *auth.JWTClaims {
	if r.Method != method {
		s.writeLocalizedError(w, r, http.StatusMethodNotAllowed, methodMessage, ErrMethodNotAllowed)
		return nil
	}
	if s.auth == nil {
		s.writeAuthenticationNotConfigured(w, r)
		return nil
	}
	claims := getClaims(r)
	if claims == nil {
		s.writeNotAuthenticated(w, r)
	}
	return claims
}

// readSelfServiceActor decodes first, then resolves the authenticated username.
// Missing usernames retain the established subject-ID lookup and error shape.
func (s *Server) readSelfServiceActor(w http.ResponseWriter, r *http.Request, body any, claims *auth.JWTClaims) (string, bool) {
	if err := s.readJSON(r, body); err != nil {
		s.writeInvalidRequestBody(w, r)
		return "", false
	}
	username := claims.Username
	if username == "" {
		user, err := s.auth.GetUserByID(claims.Sub)
		if err != nil {
			s.writeUserNotFound(w, r)
			return "", false
		}
		username = user.Username
	}
	return username, true
}

// authRoleValues preserves the exact role names and the old non-nil empty
// projection. Optional updates retain their nil-as-no-change policy at the caller.
// authRoleValues keeps the difference between no roles field (nil), which
// leaves an account's roles as they are, and an empty list, which takes them.
func authRoleValues(names []string) []auth.Role {
	if names == nil {
		return nil
	}
	roles := make([]auth.Role, len(names))
	for i, name := range names {
		roles[i] = auth.Role(name)
	}
	return roles
}

// linkedUser is an account in the user administration's answers, with the
// person at the OAuth provider it is linked to.
type linkedUser struct {
	*auth.User
	OAuthSubject string `json:"oauth_subject,omitempty"`
}

func (s *Server) withOAuthSubject(ctx context.Context, user *auth.User) (linkedUser, error) {
	subject, err := s.auth.OAuthSubject(ctx, user.Username)
	if errors.Is(err, auth.ErrUserNotFound) {
		err = nil // deleted since it was listed
	}
	return linkedUser{User: user, OAuthSubject: subject}, err
}
