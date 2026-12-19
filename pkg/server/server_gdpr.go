package server

import (
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/httpresponse"
	"net/http"
	"time"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/retention"
)

// =============================================================================
// GDPR Compliance Handlers
// =============================================================================

func (s *Server) handleGDPRExport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}
	if s.processConfig != nil && (!s.processConfig.Compliance.DataExportEnabled || !s.processConfig.Compliance.DataAccessEnabled) {
		s.writeNeo4jError(w, http.StatusForbidden, "Neo.ClientError.Security.Forbidden", "data export is disabled by configuration")
		return
	}

	var req struct {
		UserID string `json:"user_id"`
		Format string `json:"format"` // "json" or "csv"
	}

	if err := s.readJSON(r, &req); err != nil {
		s.writeInvalidRequestBody(w, r)
		return
	}

	// User can only export own data unless admin
	claims := getClaims(r)
	if request := auth.FineGrainedRequestFromContext(r.Context()); request != nil {
		if !s.fineGrainedGDPRAllowed(r, request, req.UserID, "export") {
			s.writeGDPROwnDataExportOnly(w, r)
			return
		}
	} else if claims != nil && claims.Sub != req.UserID && !hasPermission(s, claims.Roles, auth.PermAdmin) {
		s.writeGDPROwnDataExportOnly(w, r)
		return
	}
	defaultDatabase := "nornic"
	if s.dbManager != nil {
		defaultDatabase = s.dbManager.DefaultDatabaseName()
	}
	if auth.FineGrainedRequestFromContext(r.Context()) == nil && !s.authorizeDatabaseRead(w, r, defaultDatabase) {
		return
	}

	data, err := s.db.ExportUserData(r.Context(), req.UserID, req.Format)
	if err != nil {
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return
	}

	actorID := "anonymous"
	if claims != nil {
		actorID = auth.PrincipalID(claims)
	}
	s.logAudit(r, actorID, string(audit.EventDataExport), true, fmt.Sprintf("target_user_id=%s format=%s", req.UserID, req.Format))

	if req.Format == "csv" {
		w.Header().Set("Content-Type", "text/csv")
		w.Header().Set("Content-Disposition", "attachment; filename=user_data.csv")
		w.Write(data)
	} else {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Disposition", "attachment; filename=user_data.json")
		w.Write(data)
	}
}

func (s *Server) handleGDPRDelete(w http.ResponseWriter, r *http.Request) {
	if auth.FineGrainedRequestFromContext(r.Context()) == nil && !s.authorizeDatabaseOperation(w, r, s.dbManager.DefaultDatabaseName(), auth.PermRead, auth.PermWrite) {
		return
	}

	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}
	if s.processConfig != nil && !s.processConfig.Compliance.DataErasureEnabled {
		s.writeNeo4jError(w, http.StatusForbidden, "Neo.ClientError.Security.Forbidden", "data erasure is disabled by configuration")
		return
	}

	var req struct {
		UserID    string `json:"user_id"`
		Anonymize bool   `json:"anonymize"` // Anonymize instead of hard delete
		Confirm   bool   `json:"confirm"`   // Confirmation required
	}

	if err := s.readJSON(r, &req); err != nil {
		s.writeInvalidRequestBody(w, r)
		return
	}
	if req.Anonymize && s.processConfig != nil && !s.processConfig.Compliance.AnonymizationEnabled {
		s.writeNeo4jError(w, http.StatusForbidden, "Neo.ClientError.Security.Forbidden", "anonymization is disabled by configuration")
		return
	}

	if !req.Confirm {
		s.writeGDPRConfirmationRequired(w, r)
		return
	}

	// User can only delete own data unless admin
	claims := getClaims(r)
	if request := auth.FineGrainedRequestFromContext(r.Context()); request != nil {
		if !s.fineGrainedGDPRAllowed(r, request, req.UserID, "delete") {
			s.writeGDPROwnDataDeleteOnly(w, r)
			return
		}
	} else if claims != nil && claims.Sub != req.UserID && !hasPermission(s, claims.Roles, auth.PermAdmin) {
		s.writeGDPROwnDataDeleteOnly(w, r)
		return
	}

	if rm := s.db.GetRetentionManager(); rm != nil {
		if rm.IsUnderLegalHold(req.UserID, "") {
			s.writeGDPRLegalHoldPreventsDeletion(w, r)
			return
		}

		erasureReq, err := rm.CreateErasureRequest(req.UserID, "")
		if err != nil && !errors.Is(err, retention.ErrErasureInProgress) {
			s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
			return
		}
		if erasureReq != nil {
			s.logAudit(r, req.UserID, "gdpr_erasure_created", true,
				fmt.Sprintf("request_id: %s, deadline: %s", erasureReq.ID, erasureReq.Deadline.Format(time.RFC3339)))
		}
	}

	var err error
	if req.Anonymize {
		err = s.db.AnonymizeUserData(r.Context(), req.UserID)
	} else {
		err = s.db.DeleteUserData(r.Context(), req.UserID)
	}

	if err != nil {
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return
	}

	action := "deleted"
	if req.Anonymize {
		action = "anonymized"
	}

	s.logAudit(r, req.UserID, "gdpr_delete", true, fmt.Sprintf("action: %s", action))

	httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{
		"status":  action,
		"user_id": req.UserID,
	})
}

func (s *Server) fineGrainedGDPRAllowed(r *http.Request, request *auth.FineGrainedRequest, subject, operation string) bool {
	if !request.CanAccessDatabase(s.dbManager.DefaultDatabaseName()) {
		return false
	}
	claims := getClaims(r)
	if claims == nil || subject == "" {
		return false
	}
	if !request.AllowsDBMS("dbms.gdpr.user."+operation, "") {
		return claims.Sub == subject && request.AllowsDBMS("dbms.gdpr.self."+operation, "")
	}
	return true
}
