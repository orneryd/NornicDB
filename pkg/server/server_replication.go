package server

import (
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/httpresponse"
	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/replication"
)

// readyStandbyPeer is the configured primary endpoint eligible for an
// observation on this server. It is not a fencing status.
func readyStandbyPeer(status *replication.HealthStatus) string {
	if status.Mode != replication.ModeHAStandby || status.Role != "standby" ||
		status.State != "ready" || len(status.Peers) != 1 {
		return ""
	}
	return status.Peers[0].Address
}

func (s *Server) handleReplicationStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		s.writeMethodNotAllowed(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")

	status := &replication.HealthStatus{
		Mode: replication.ModeStandalone, Role: "standalone", State: "ready",
		Healthy: true, IsLeader: true,
	}
	if replicator := s.db.GetReplicator(); replicator != nil {
		status = replicator.Health()
	}

	logger := s.auditLogger()
	httpresponse.WriteJSON(w, http.StatusOK, struct {
		*replication.HealthStatus
		SampledAt      time.Time `json:"sampled_at"`
		CanRecordFence bool      `json:"can_record_fence"`
	}{
		HealthStatus: status,
		SampledAt:    time.Now().UTC(),
		CanRecordFence: readyStandbyPeer(status) != "" && getClaims(r) != nil &&
			logger != nil && logger.Path() != "",
	})
}

// handleFenceObservation records what an authenticated operator observed in
// their infrastructure. An audit entry does not confer write authority.
func (s *Server) handleFenceObservation(w http.ResponseWriter, r *http.Request) {
	s.handleFenceAction(w, r, false)
}

// handleStandbyPromotion uses an explicit authenticated operator confirmation
// and the standby's verified local graph and schema to publish the primary role.
func (s *Server) handleStandbyPromotion(w http.ResponseWriter, r *http.Request) {
	s.handleFenceAction(w, r, true)
}

func (s *Server) handleFenceAction(w http.ResponseWriter, r *http.Request, requestPromotion bool) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		s.writeMethodNotAllowed(w, r)
		return
	}
	claims := getClaims(r)
	if claims == nil {
		s.writeNeo4jNoAuthenticationProvided(w, r)
		return
	}

	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		httpresponse.WriteJSON(w, http.StatusUnsupportedMediaType, map[string]string{"reason": "json_required"})
		return
	}

	var input struct {
		Peer       string `json:"peer"`
		Resource   string `json:"resource"`
		Reference  string `json:"reference"`
		PoweredOff bool   `json:"powered_off"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || decoder.Decode(new(any)) != io.EOF {
		s.writeNeo4jInvalidRequestBody(w, r, "Neo.ClientError.Request.InvalidFormat")
		return
	}
	input.Resource = strings.TrimSpace(input.Resource)
	input.Reference = strings.TrimSpace(input.Reference)
	if !input.PoweredOff || input.Resource == "" || len(input.Resource) > 256 ||
		input.Reference == "" || len(input.Reference) > 256 {
		s.writeNeo4jInvalidRequestBody(w, r, "Neo.ClientError.Request.InvalidFormat")
		return
	}
	replicator := s.db.GetReplicator()
	if replicator == nil {
		httpresponse.WriteJSON(w, http.StatusConflict, map[string]string{"reason": "standby_required"})
		return
	}
	status := replicator.Health()
	if peer := readyStandbyPeer(status); peer == "" || input.Peer != peer {
		httpresponse.WriteJSON(w, http.StatusConflict, map[string]string{"reason": "standby_or_target_changed"})
		return
	}
	logger := s.auditLogger()
	if logger == nil || logger.Path() == "" {
		httpresponse.WriteJSON(w, http.StatusServiceUnavailable, map[string]string{"reason": "audit_log_required"})
		return
	}
	recordedAt := time.Now().UTC()
	err = logger.Log(audit.Event{
		Type:       audit.EventType("REPLICATION_FENCE_OBSERVATION"),
		Timestamp:  recordedAt,
		UserID:     auth.PrincipalID(claims),
		Username:   claims.Username,
		Resource:   "replication_peer",
		ResourceID: input.Peer,
		Action:     "record_primary_power_off",
		Success:    true,
		Change:     audit.AdministrationChange,
		Metadata: map[string]string{
			"standby_node": status.NodeID,
			"resource_id":  input.Resource,
			"external_ref": input.Reference,
		},
	})
	if err != nil {
		s.recordAuditError(err)
		s.writeInternalServerError(w, r)
		return
	}
	if requestPromotion {
		ha, ok := replicator.(*replication.HAStandbyReplicator)
		if !ok {
			httpresponse.WriteJSON(w, http.StatusConflict, map[string]string{"reason": "native_standby_required"})
			return
		}
		err := ha.PromoteFenced(r.Context(), replication.HAFenceConfirmation{
			Peer: input.Peer, Resource: input.Resource, Reference: input.Reference, Operator: auth.PrincipalID(claims),
		})
		if err != nil {
			httpresponse.WriteJSON(w, http.StatusConflict, map[string]string{"reason": "promotion_refused", "message": err.Error()})
			return
		}
		httpresponse.WriteJSON(w, http.StatusOK, map[string]string{"role": "primary"})
		return
	}
	httpresponse.WriteJSON(w, http.StatusCreated, map[string]time.Time{"recorded_at": recordedAt})
}

// handleStandbyReseed is an explicit administrative request to replace the
// returning standby's data with the live primary's verified checkpoint.
func (s *Server) handleStandbyReseed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		s.writeMethodNotAllowed(w, r)
		return
	}
	if getClaims(r) == nil {
		s.writeNeo4jNoAuthenticationProvided(w, r)
		return
	}
	ha, ok := s.db.GetReplicator().(*replication.HAStandbyReplicator)
	if !ok {
		httpresponse.WriteJSON(w, http.StatusConflict, map[string]string{"reason": "native_standby_required"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()
	if err := ha.ReseedStandby(ctx); err != nil {
		httpresponse.WriteJSON(w, http.StatusConflict, map[string]string{"reason": "reseed_failed", "message": err.Error()})
		return
	}
	httpresponse.WriteJSON(w, http.StatusOK, map[string]string{"role": "standby"})
}
