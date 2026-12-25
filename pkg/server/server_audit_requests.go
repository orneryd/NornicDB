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
	eventType, changes := audit.EventType("HTTP_ACCESS"), routeChanges(r.Context())
	if !admitted {
		eventType, changes = audit.EventAccessDenied, audit.Unclassified
	}
	s.recordAuditError(logger.Log(audit.Event{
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
		Change:      changes,
	}))
}

// recordAuditError keeps the first audit failure as an outcome of the server's
// shutdown. The audit logger itself reports a failing log, counts every lost
// event and names their number when it is closed, so keeping one error for each
// refused request on a full disk would only fill the memory.
func (s *Server) recordAuditError(err error) {
	s.auditFailure.Record(s.shutdown.work.RecordError, "audit log", err)
}
