package server

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/httpresponse"
	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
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
		Database string `json:"database"`
		UserID   string `json:"user_id"`
		Format   string `json:"format"` // "json" or "csv"
	}

	if err := s.readJSON(r, &req); err != nil {
		s.writeInvalidRequestBody(w, r)
		return
	}

	// User can only export own data unless admin
	claims := getClaims(r)
	target, ok := s.gdprDatabase(w, r, req.Database, req.UserID, "export")
	if !ok {
		return
	}

	data, err := s.db.ExportUserDataInDatabase(r.Context(), target, req.UserID, req.Format)
	if err != nil {
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return
	}

	w.Header().Set("X-NornicDB-Database", target.Name)
	actorID := "anonymous"
	if claims != nil {
		actorID = auth.PrincipalID(claims)
	}
	s.logAudit(r, actorID, string(audit.EventDataExport), true, fmt.Sprintf("database=%s target_user_id=%s format=%s", target.Name, req.UserID, req.Format))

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
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}
	if s.processConfig != nil && !s.processConfig.Compliance.DataErasureEnabled {
		s.writeNeo4jError(w, http.StatusForbidden, "Neo.ClientError.Security.Forbidden", "data erasure is disabled by configuration")
		return
	}

	var req struct {
		Database  string `json:"database"`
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

	target, ok := s.gdprDatabase(w, r, req.Database, req.UserID, "delete")
	if !ok {
		return
	}

	if rm := s.db.GetRetentionManager(); rm != nil {
		if rm.IsUnderLegalHold(req.UserID, "") {
			s.writeGDPRLegalHoldPreventsDeletion(w, r)
			return
		}

		// The pending retention queue is processed against the default store.
		// Never schedule a second deletion there for a different database.
		if target.Name == s.dbManager.DefaultDatabaseName() {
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
	}

	var err error
	if req.Anonymize {
		err = s.db.AnonymizeUserDataInDatabase(r.Context(), target, req.UserID)
	} else {
		err = s.db.DeleteUserDataInDatabase(r.Context(), target, req.UserID)
	}

	if err != nil {
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return
	}

	w.Header().Set("X-NornicDB-Database", target.Name)
	action := "deleted"
	if req.Anonymize {
		action = "anonymized"
	}

	s.logAudit(r, req.UserID, "gdpr_delete", true, fmt.Sprintf("database=%s action: %s", target.Name, action))

	httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{
		"database": target.Name,
		"status":   action,
		"user_id":  req.UserID,
	})
}

func (s *Server) gdprDatabase(w http.ResponseWriter, r *http.Request, name, subject, operation string) (nornicdb.DatabaseAndStorage, bool) {
	var target nornicdb.DatabaseAndStorage
	if strings.TrimSpace(subject) == "" {
		s.writeRequestFieldRequired(w, r, "user_id")
		return target, false
	}
	if slug := r.PathValue("database"); slug != "" {
		if name != "" && name != slug {
			s.writeInvalidRequestBody(w, r)
			return target, false
		}
		name = slug
	}
	if name == "" {
		name = s.dbManager.DefaultDatabaseName()
	}
	if strings.Contains(name, ".") {
		mode := s.getDatabaseAccessMode(getClaims(r))
		if principal := auth.FineGrainedRequestFromContext(r.Context()); principal != nil {
			mode = principal
		}
		local, remote, allowed := s.graphSelectionTarget(name, mode)
		if !allowed || remote {
			s.writeNeo4jDatabaseAccessDenied(w, r, name)
			return target, false
		}
		name = local
	}
	database, err := s.dbManager.ResolveDatabase(name)
	if err != nil || database == "system" || s.dbManager.IsCompositeDatabase(database) {
		s.writeNeo4jDatabaseNotFound(w, r, name)
		return target, false
	}
	claims := getClaims(r)
	allowed := claims == nil || claims.Sub == subject || hasPermission(s, claims.Roles, auth.PermAdmin)
	if request := auth.FineGrainedRequestFromContext(r.Context()); request != nil {
		allowed = s.fineGrainedGDPRAllowed(r, request, database, subject, operation)
	} else if operation == "delete" {
		if !s.authorizeDatabaseOperation(w, r, database, auth.PermRead, auth.PermWrite, auth.PermDelete) {
			return target, false
		}
	} else if !s.authorizeDatabaseRead(w, r, database) {
		return target, false
	}
	if !allowed {
		if operation == "delete" {
			s.writeGDPROwnDataDeleteOnly(w, r)
		} else {
			s.writeGDPROwnDataExportOnly(w, r)
		}
		return target, false
	}
	target.Name = database
	target.Storage, err = s.dbManager.GetStorage(database)
	if err != nil {
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
		return target, false
	}
	return target, true
}

func (s *Server) fineGrainedGDPRAllowed(r *http.Request, request *auth.FineGrainedRequest, database, subject, operation string) bool {
	if !request.CanAccessDatabase(database) {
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
