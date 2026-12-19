package server

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
)

func TestGDPRSwitchesGatePublicRoutes(t *testing.T) {
	for _, source := range []string{"environment", "yaml"} {
		t.Run(source, func(t *testing.T) {
			var cfg *config.Config
			if source == "environment" {
				for _, name := range []string{"NORNICDB_DATA_EXPORT_ENABLED", "NORNICDB_DATA_ERASURE_ENABLED", "NORNICDB_DATA_ACCESS_ENABLED", "NORNICDB_ANONYMIZATION_ENABLED"} {
					t.Setenv(name, "false")
				}
				cfg = config.LoadFromEnv()
			} else {
				path := filepath.Join(t.TempDir(), "config.yaml")
				body := "compliance:\n  data_export_enabled: false\n  data_erasure_enabled: false\n  data_access_enabled: false\n  anonymization_enabled: false\n"
				if err := os.WriteFile(path, []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
				var err error
				cfg, err = config.LoadFromFile(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			if cfg.Compliance.DataExportEnabled || cfg.Compliance.DataErasureEnabled || cfg.Compliance.DataAccessEnabled || cfg.Compliance.AnonymizationEnabled {
				t.Fatalf("disabled switches were not loaded: %+v", cfg.Compliance)
			}
			server, authenticator := setupTestServerWithConfig(t, func(serverCfg *Config) { serverCfg.ProcessConfig = cfg })
			token := getAuthToken(t, authenticator, "admin")
			for _, tc := range []struct {
				path string
				body map[string]any
			}{
				{"/gdpr/export", map[string]any{"user_id": "admin", "format": "json"}},
				{"/gdpr/delete", map[string]any{"user_id": "admin", "confirm": true}},
				{"/gdpr/delete", map[string]any{"user_id": "admin", "confirm": true, "anonymize": true}},
			} {
				response := makeRequest(t, server, http.MethodPost, tc.path, tc.body, "Bearer "+token)
				if response.Code != http.StatusForbidden {
					t.Fatalf("%s disabled policy returned %d: %s", tc.path, response.Code, response.Body.String())
				}
			}
		})
	}
}

func TestGDPRSwitchesAreIndependent(t *testing.T) {
	cfg := config.LoadDefaults()
	server, authenticator := setupTestServerWithConfig(t, func(serverCfg *Config) { serverCfg.ProcessConfig = cfg })
	token := getAuthToken(t, authenticator, "admin")
	for _, tc := range []struct {
		name string
		path string
		body map[string]any
		set  func()
	}{
		{"export", "/gdpr/export", map[string]any{"user_id": "nobody", "format": "json"}, func() { cfg.Compliance.DataExportEnabled = false }},
		{"access", "/gdpr/export", map[string]any{"user_id": "nobody", "format": "json"}, func() { cfg.Compliance.DataAccessEnabled = false }},
		{"erasure", "/gdpr/delete", map[string]any{"user_id": "nobody", "confirm": true}, func() { cfg.Compliance.DataErasureEnabled = false }},
		{"anonymization", "/gdpr/delete", map[string]any{"user_id": "nobody", "confirm": true, "anonymize": true}, func() { cfg.Compliance.AnonymizationEnabled = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg.Compliance.DataExportEnabled = true
			cfg.Compliance.DataAccessEnabled = true
			cfg.Compliance.DataErasureEnabled = true
			cfg.Compliance.AnonymizationEnabled = true
			if response := makeRequest(t, server, http.MethodPost, tc.path, tc.body, "Bearer "+token); response.Code == http.StatusForbidden {
				t.Fatalf("default-enabled route forbidden: %s", response.Body.String())
			}
			tc.set()
			if response := makeRequest(t, server, http.MethodPost, tc.path, tc.body, "Bearer "+token); response.Code != http.StatusForbidden {
				t.Fatalf("disabled %s returned %d: %s", tc.name, response.Code, response.Body.String())
			}
		})
	}
}
