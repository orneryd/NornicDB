package server

import (
	"net/http"
	"testing"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/auth"
)

// BenchmarkServerRouteTableRegistration pins the startup cost of wiring the
// authenticated route tables through registerRouteTable. Registration happens
// once per server start, so this is informational rather than a hot path.
func BenchmarkServerRouteTableRegistration(b *testing.B) {
	s := &Server{}
	routes := []routeSpec{
		{"/nornicdb/search", auth.PermRead, s.handleSearch, audit.NoChange},
		{"/nornicdb/decay", auth.PermRead, s.handleDecay, audit.NoChange},
		{"/admin/stats", auth.PermAdmin, s.handleAdminStats, audit.NoChange},
		{"/gdpr/export", auth.PermRead, s.handleGDPRExport, audit.AdministrationChange},
		{"/auth/me", auth.PermRead, s.handleMe, audit.NoChange},
		{"/admin/retention/policies", auth.PermAdmin, func(w http.ResponseWriter, r *http.Request) { s.handleRetention(w, r, retentionPoliciesRoute) }, audit.AdministrationChange},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mux := http.NewServeMux()
		s.registerRouteTable(mux, routes)
	}
}
