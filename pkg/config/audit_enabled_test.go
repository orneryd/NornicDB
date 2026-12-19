package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadFromFileAuditEnabledExplicitBoolean(t *testing.T) {
	t.Setenv("NORNICDB_AUDIT_ENABLED", "")
	for _, test := range []struct {
		name, source string
		want         bool
	}{
		{"default", "{}\n", true},
		{"disabled", "compliance:\n  audit_enabled: false\n", false},
		{"enabled", "compliance:\n  audit_enabled: true\n", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(test.source), 0600))
			cfg, err := LoadFromFile(path)
			require.NoError(t, err)
			require.Equal(t, test.want, cfg.Compliance.AuditEnabled)
		})
	}
}
