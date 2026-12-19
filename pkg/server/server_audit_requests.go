package server

import (
	"net/http"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
)

// logAuthenticatedRequest records admission to an HTTP route. Its Success
// field describes authorization at this boundary, not the handler's outcome;
// statement attempts have their own outcome records.
func (s *Server) logAuthenticatedRequest(r *http.Request, claims *auth.JWTClaims, admitted bool) {
	logger := s.auditLogger()
	if logger == nil {
		return
	}
	userID, username := "anonymous", "anonymous"
	if claims != nil {
		userID, username = auth.PrincipalID(claims), claims.Username
	}
	path := r.Pattern
	if path == "" {
		path = r.URL.Path
	}
	eventType := audit.EventType("HTTP_ACCESS")
	if !admitted {
		eventType = audit.EventAccessDenied
	}
	s.shutdown.work.RecordError("", logger.Log(audit.Event{
		Type:        eventType,
		UserID:      userID,
		Username:    username,
		IPAddress:   getClientIP(r),
		UserAgent:   r.UserAgent(),
		Resource:    "http_route",
		ResourceID:  path,
		Action:      r.Method,
		Success:     admitted,
		RequestPath: path,
	}))
}
