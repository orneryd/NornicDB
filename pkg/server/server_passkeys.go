package server

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/orneryd/nornicdb/internal/httpresponse"
	"github.com/orneryd/nornicdb/pkg/auth"
)

func (s *Server) passkeysEnabled() bool {
	return s.isRBACEnforced() && s.auth.PasskeysEnabled()
}

func (s *Server) requirePasskeyOrigin(w http.ResponseWriter, r *http.Request) bool {
	if !s.passkeysEnabled() {
		http.NotFound(w, r)
		return false
	}
	if !s.auth.AllowsPasskeyOrigin(r.Header.Get("Origin")) {
		http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
		return false
	}
	return true
}

type passkeyChallengeResponse struct {
	ID      string `json:"id"`
	Options any    `json:"options"`
}

type passkeyFinishRequest struct {
	ID         string          `json:"id"`
	Credential json.RawMessage `json:"credential"`
}

func (s *Server) writePasskeyError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, auth.ErrInvalidCredentials), errors.Is(err, auth.ErrInvalidPasskey):
		s.writeBoundaryError(w, r, http.StatusUnauthorized, err, ErrUnauthorized)
	case errors.Is(err, auth.ErrPasskeyLimit):
		s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
	case errors.Is(err, auth.ErrPasskeyBusy):
		s.writeBoundaryError(w, r, http.StatusTooManyRequests, err, ErrBadRequest)
	default:
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
	}
}

func (s *Server) handlePasskeyLogin(w http.ResponseWriter, r *http.Request) {
	if !s.requirePasskeyOrigin(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}
	switch r.PathValue("phase") {
	case "begin":
		id, options, err := s.auth.BeginPasskeyLoginForPeer(r.RemoteAddr)
		if err != nil {
			s.writePasskeyError(w, r, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		httpresponse.WriteJSON(w, http.StatusOK, passkeyChallengeResponse{id, options})
	case "finish":
		var req passkeyFinishRequest
		if err := s.readJSON(r, &req); err != nil {
			s.writeInvalidRequestBody(w, r)
			return
		}
		token, err := s.auth.FinishPasskeyLogin(r.Context(), req.ID, req.Credential, getClientIP(r), r.UserAgent())
		if err != nil {
			s.writePasskeyError(w, r, err)
			return
		}
		writeLoginSession(w, r, token)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handlePasskeyRegistration(w http.ResponseWriter, r *http.Request) {
	if !s.requirePasskeyOrigin(w, r) {
		return
	}
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}
	if !accountFieldAllowed(r, auth.FGACSelfPasskeysManage, "") {
		s.writeNeo4jInsufficientPermissions(w, r)
		return
	}
	claims := getClaims(r)
	switch r.PathValue("phase") {
	case "begin":
		var req struct {
			Password string `json:"password"`
		}
		if err := s.readJSON(r, &req); err != nil {
			s.writeInvalidRequestBody(w, r)
			return
		}
		id, options, err := s.auth.BeginPasskeyRegistration(r.Context(), claims, req.Password)
		if err != nil {
			s.writePasskeyError(w, r, err)
			return
		}
		if !accountFieldAllowed(r, auth.FGACSelfPasskeysRead, "") {
			options.Response.CredentialExcludeList = nil
		}
		w.Header().Set("Cache-Control", "no-store")
		httpresponse.WriteJSON(w, http.StatusOK, passkeyChallengeResponse{id, options})
	case "finish":
		var req passkeyFinishRequest
		if err := s.readJSON(r, &req); err != nil {
			s.writeInvalidRequestBody(w, r)
			return
		}
		if err := s.auth.FinishPasskeyRegistration(r.Context(), claims, req.ID, req.Credential); err != nil {
			s.writePasskeyError(w, r, err)
			return
		}
		s.logAudit(r, claims.Sub, "PASSKEY_ENROLLED", true, "")
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handlePasskeys(w http.ResponseWriter, r *http.Request) {
	if !s.requirePasskeyOrigin(w, r) {
		return
	}
	claims := getClaims(r)
	switch r.Method {
	case http.MethodGet:
		if !accountFieldAllowed(r, auth.FGACSelfPasskeysRead, "") {
			s.writeNeo4jInsufficientPermissions(w, r)
			return
		}
		passkeys, err := s.auth.ListPasskeys(r.Context(), claims)
		if err != nil {
			s.writePasskeyError(w, r, err)
			return
		}
		httpresponse.WritePropertyJSON(w, http.StatusOK, passkeys)
	case http.MethodDelete:
		if !accountFieldAllowed(r, auth.FGACSelfPasskeysManage, "") {
			s.writeNeo4jInsufficientPermissions(w, r)
			return
		}
		var req struct {
			ID       string `json:"id"`
			Password string `json:"password"`
		}
		if err := s.readJSON(r, &req); err != nil {
			s.writeInvalidRequestBody(w, r)
			return
		}
		if err := s.auth.RemovePasskey(r.Context(), claims, req.ID, req.Password); err != nil {
			s.writePasskeyError(w, r, err)
			return
		}
		s.logAudit(r, claims.Sub, "PASSKEY_REMOVED", true, "")
		w.WriteHeader(http.StatusNoContent)
	default:
		s.writeMethodNotAllowed(w, r)
	}
}
