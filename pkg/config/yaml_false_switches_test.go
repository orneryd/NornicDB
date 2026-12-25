package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestYAMLExplicitFalseOverridesEnabledDefaults(t *testing.T) {
	for _, key := range []string{
		"NORNICDB_BOLT_ENABLED", "NORNICDB_HTTP_ENABLED",
		"NORNICDB_AUTO_LINKS_ENABLED", "NORNICDB_ACCESS_CONTROL_ENABLED",
		"NORNICDB_ENCRYPTION_IN_TRANSIT", "NORNICDB_CONSENT_VERSIONING",
		"NORNICDB_CONSENT_AUDIT_TRAIL",
	} {
		t.Setenv(key, "")
	}
	for _, tc := range []struct {
		name string
		yaml string
		want bool
	}{
		{"explicit false", "server:\n  bolt_enabled: false\n  http_enabled: false\nmemory:\n  auto_links_enabled: false\ncompliance:\n  access_control_enabled: false\n  encryption_in_transit: false\n  consent_versioning: false\n  consent_audit_trail: false\n", false},
		{"omitted", "{}\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0600))
			cfg, err := LoadFromFile(path)
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.Server.BoltEnabled, "server.bolt_enabled")
			require.Equal(t, tc.want, cfg.Server.HTTPEnabled, "server.http_enabled")
			require.Equal(t, tc.want, cfg.Memory.AutoLinksEnabled, "memory.auto_links_enabled")
			require.Equal(t, tc.want, cfg.Compliance.AccessControlEnabled, "compliance.access_control_enabled")
			require.Equal(t, tc.want, cfg.Compliance.EncryptionInTransit, "compliance.encryption_in_transit")
			require.Equal(t, tc.want, cfg.Compliance.ConsentVersioning, "compliance.consent_versioning")
			require.Equal(t, tc.want, cfg.Compliance.ConsentAuditTrail, "compliance.consent_audit_trail")
		})
	}
}

func TestYAMLHTTPSFalseOverridesSharedTLS(t *testing.T) {
	t.Setenv("NORNICDB_HTTPS_ENABLED", "")
	for _, tc := range []struct {
		name      string
		yaml      string
		wantHTTPS bool
	}{
		{"explicit false", "server:\n  tls:\n    enabled: true\n  https:\n    enabled: false\n", false},
		{"omitted", "server:\n  tls:\n    enabled: true\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0600))
			cfg, err := LoadFromFile(path)
			require.NoError(t, err)
			require.True(t, cfg.Server.BoltTLSEnabled)
			require.Equal(t, tc.wantHTTPS, cfg.Server.HTTPSEnabled)
		})
	}
}
