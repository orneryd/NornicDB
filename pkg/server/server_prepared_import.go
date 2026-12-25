package server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"slices"

	"github.com/orneryd/nornicdb/internal/httpresponse"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const publishPreparedDatabaseAction = "dbms.database.create"

func (s *Server) handlePublishPreparedDatabase(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writePostRequired(w, r)
		return
	}
	var req struct {
		Database string `json:"database"`
		ImportID string `json:"import_id"`
	}
	bodyErr := s.readJSON(r, &req)
	if request := auth.FineGrainedRequestFromContext(r.Context()); request != nil {
		if !request.AllowsDBMS(publishPreparedDatabaseAction, "") {
			s.writeBoundaryError(w, r, http.StatusForbidden, auth.ErrFineGrainedForbidden, auth.ErrFineGrainedForbidden)
			return
		}
	} else {
		// A database whose publication died before it was opened to its roles is
		// on nobody's list. That must not refuse the creator's own repetition,
		// which completes it. Nobody else gains by it: the creator's roles get it.
		databases := s.dbManager.ListDatabaseNames()
		if bodyErr == nil && s.dbManager.PreparedGrantPending(req.Database, req.ImportID) {
			databases = slices.DeleteFunc(databases, func(name string) bool { return name == req.Database })
		}
		if !s.authorizeDatabasesOperation(w, r, databases) {
			return
		}
	}
	if bodyErr != nil || req.Database == "" || req.ImportID == "" {
		s.writeInvalidRequestBody(w, r)
		return
	}
	var roles []string
	if claims := getClaims(r); claims != nil {
		roles = claims.Roles
	}
	err := s.dbManager.PublishPreparedDatabase(r.Context(), req.Database, req.ImportID, roles, func(ctx context.Context, creatorRoles []string) error {
		if s.fineGrainedRuntime != nil || s.allowlistStore == nil || s.privilegesStore == nil {
			return nil
		}
		return s.allowlistStore.GrantPreparedDatabase(ctx, s.privilegesStore, s.databaseCreatorRoles(creatorRoles), req.Database, req.ImportID)
	})
	var notOpened *multidb.PreparedGrantError
	switch {
	case errors.As(err, &notOpened):
		s.writeLocalizedNeo4jError(w, r, http.StatusInternalServerError, "Neo.DatabaseError.General.UnknownError", localization.NewDatabaseGrantFailed(req.Database))
	case err == nil:
		httpresponse.WritePropertyJSON(w, http.StatusOK, map[string]string{"database": req.Database, "status": "online"})
	case errors.Is(err, multidb.ErrDatabaseExists):
		s.writeBoundaryError(w, r, http.StatusConflict, err, err)
	case errors.Is(err, storage.ErrInvalidData), errors.Is(err, multidb.ErrInvalidDatabaseName), errors.Is(err, os.ErrNotExist):
		s.writeBoundaryError(w, r, http.StatusBadRequest, err, ErrBadRequest)
	case errors.Is(err, multidb.ErrPreparedImportDisabled), errors.Is(err, storage.ErrNotImplemented):
		s.writeBoundaryError(w, r, http.StatusNotImplemented, err, err)
	default:
		s.writeBoundaryError(w, r, http.StatusInternalServerError, err, ErrInternalError)
	}
}
