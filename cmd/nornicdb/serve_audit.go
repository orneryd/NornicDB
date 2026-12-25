package main

import (
	"fmt"
	"log"
	"log/slog"
	"path/filepath"
	"strings"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/prometheus/client_golang/prometheus"
)

// newServeAuditLogger gives the native server the same logger described by
// compliance configuration. The command lifetime owns the returned file. logger is
// the server's own, for what the audit log has to say about itself.
func newServeAuditLogger(cfg *config.Config, logger *slog.Logger) (*audit.Logger, error) {
	if cfg == nil || !cfg.Compliance.AuditEnabled {
		return nil, nil
	}
	auditConfig := serveAuditConfig(cfg, logger)
	auditLogger, err := audit.NewLogger(auditConfig)
	if err != nil {
		return nil, fmt.Errorf("%s cannot be opened for writing; set NORNICDB_AUDIT_LOG_PATH or compliance.audit_log_path to a file the server may write, or NORNICDB_AUDIT_ENABLED=false to run without an audit log: %w", auditConfig.LogPath, err)
	}
	logger.Info("audit log opened", "path", auditLogger.Path(), "retention_days", auditConfig.RetentionDays)
	return auditLogger, nil
}

// serveAuditConfig translates the server's settings into the audit log's.
func serveAuditConfig(cfg *config.Config, logger *slog.Logger) audit.Config {
	auditConfig := audit.DefaultConfig()
	auditConfig.Logger = logger
	auditConfig.RetentionDays = cfg.Compliance.AuditRetentionDays
	auditConfig.LogPath = cfg.Compliance.AuditLogPath
	if auditConfig.LogPath == "" {
		auditConfig.LogPath = defaultAuditPath(cfg.Database.DataDir, logger)
	}
	// Where a COMMIT is on the disk before its answer, the line of a change is too.
	auditConfig.SyncChanges = cfg.Database.StrictDurability ||
		strings.EqualFold(strings.TrimSpace(cfg.Database.WALSyncMode), "immediate")
	return auditConfig
}

// formerAuditPath is where the audit log lay before it moved to the data
// directory: relative to the folder the server is started in.
const formerAuditPath = "logs/audit.log"

// defaultAuditPath returns the audit log's place if none is set: the data
// directory. Only an installation that has a log at the former default place,
// even if just closed files of it, and can still write there goes on there, so
// that its log stays in one piece and a collector that follows the file loses
// nothing. Once there is a log in the data directory, it is the log.
func defaultAuditPath(dataDir string, logger *slog.Logger) string {
	path := audit.DefaultPath(dataDir)
	if !audit.Exists(formerAuditPath) {
		return path
	}
	if !audit.Exists(path) && audit.Writable(formerAuditPath) {
		return formerAuditPath
	}
	older, err := filepath.Abs(formerAuditPath)
	if err != nil {
		older = formerAuditPath
	}
	logger.Warn("audit log lies in the data directory; its older events are at the former default place", "path", path, "former_path", older)
	return path
}

// attachAuditMetrics counts lost audit events, also those lost before the
// registry existed. Without an audit log there is no such metric.
func attachAuditMetrics(registry *prometheus.Registry, logger *audit.Logger) {
	if logger == nil {
		return
	}
	lost := observability.NewAuditMetrics(registry).EventsLost
	logger.SetLostCounter(func(events int) { lost.Add(float64(events)) })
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
