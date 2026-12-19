package main

import (
	"fmt"
	"log"
	"strings"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/config"
)

// newServeAuditLogger gives the native server the same logger described by
// compliance configuration. The command lifetime owns the returned file.
func newServeAuditLogger(cfg *config.Config) (*audit.Logger, error) {
	if cfg == nil || !cfg.Compliance.AuditEnabled {
		return nil, nil
	}
	auditConfig := audit.DefaultConfig()
	auditConfig.LogPath = cfg.Compliance.AuditLogPath
	if auditConfig.LogPath == "" {
		return nil, fmt.Errorf("audit logging is enabled without a log path")
	}
	return audit.NewLogger(auditConfig)
}

func attachServeAuthAudit(authenticator *auth.Authenticator, logger *audit.Logger) {
	if authenticator == nil || logger == nil {
		return
	}
	authenticator.SetAuditLogger(func(event auth.AuditEvent) {
		eventType := audit.EventType(strings.ToUpper(event.EventType))
		if eventType == audit.EventLogin && !event.Success {
			eventType = audit.EventLoginFailed
		}
		if err := logger.Log(audit.Event{
			Timestamp:   event.Timestamp,
			Type:        eventType,
			UserID:      event.UserID,
			Username:    event.Username,
			IPAddress:   event.IPAddress,
			UserAgent:   event.UserAgent,
			Success:     event.Success,
			Reason:      event.Details,
			RequestPath: event.RequestPath,
		}); err != nil {
			log.Printf("audit event write failed: %v", err)
		}
	})
}
