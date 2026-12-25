// Package observability — Audit metric bag.
//
// Owns one family per ADR §2.3:
//
//	nornicdb_audit_events_lost_total
//
// A statement does not wait for its line in the audit log, so a line that
// cannot be written is no error of the statement. This counter tells the
// operator instead. It has no labels: a user or a database would be tenant data.
//
// D-02d leaf-package boundary: pkg/observability never imports pkg/audit. The
// bag is constructed at cmd/nornicdb startup and attached to audit.Logger.
package observability

import (
	"github.com/prometheus/client_golang/prometheus"
)

// AuditMetrics is the typed handle-bag for the Audit subsystem.
type AuditMetrics struct {
	// EventsLost counts the events that are not in the audit log although they
	// were logged, because the file could not be written or flushed.
	EventsLost prometheus.Counter
}

// NewAuditMetrics constructs the audit bag against reg.
func NewAuditMetrics(reg *prometheus.Registry) *AuditMetrics {
	return &AuditMetrics{
		EventsLost: NewCounterVec(reg,
			MetricOpts{
				Subsystem: "audit",
				Name:      "events_lost_total",
				Help: "Audit events that are not in the audit log because the file " +
					"could not be written or flushed, for example on a full disk. " +
					"Anything above 0 is a gap in the audit trail.",
			},
			nil).WithLabelValues(),
	}
}
