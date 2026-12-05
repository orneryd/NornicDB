package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEncryptionModeFromConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name, source, want string
	}{
		{"explicit legacy false", "database:\n  encryption_enabled: false\n", "plaintext"},
		{"explicit mode", "database:\n  encryption_mode: encrypted\n", "encrypted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "nornicdb.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.source), 0600))
			cfg, err := LoadFromFile(path)
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.Database.EncryptionMode)
		})
	}
	suitePath := filepath.Join(t.TempDir(), "suite.yaml")
	require.NoError(t, os.WriteFile(suitePath, []byte("database:\n  encryption_suite: xchacha20-poly1305\n"), 0600))
	suiteConfig, err := LoadFromFile(suitePath)
	require.NoError(t, err)
	require.Equal(t, "xchacha20-poly1305", suiteConfig.Database.EncryptionSuite)
	t.Setenv("NORNICDB_ENCRYPTION_SUITE", "aes-256")
	suiteConfig, err = LoadFromFile(suitePath)
	require.NoError(t, err)
	require.Equal(t, "aes-256", suiteConfig.Database.EncryptionSuite, "external environment takes precedence over YAML")
	invalid := LoadDefaults()
	invalid.Database.EncryptionMode = "weak-cipher"
	require.ErrorContains(t, invalid.Validate(), "invalid database encryption mode")
	contradictory := LoadDefaults()
	contradictory.Database.EncryptionMode = "plaintext"
	contradictory.Database.EncryptionPassword = "externally-supplied-secret"
	require.ErrorContains(t, contradictory.Validate(), "conflicts")
	invalidSuite := LoadDefaults()
	invalidSuite.Database.EncryptionSuite = "aes-128"
	require.ErrorContains(t, invalidSuite.Validate(), "invalid live-store encryption suite")
}

func TestExternalDatabaseCredentialReferencesLoadWithoutSerialization(t *testing.T) {
	t.Setenv("NORNICDB_ENCRYPTION_CREDENTIAL_REFS_JSON", `{"tenant_a":"external-password-for-tenant-a-0001","tenant_b":"example-test-key-do-not-use-0002"}`)
	cfg := LoadDefaults()
	require.NoError(t, applyEnvVars(cfg))
	require.Equal(t, "external-password-for-tenant-a-0001", cfg.Database.EncryptionCredentialRefs["tenant_a"])
	encoded, err := json.Marshal(cfg.Database)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "external-password-for-tenant-a-0001")
	t.Setenv("NORNICDB_ENCRYPTION_CREDENTIAL_REFS_JSON", "invalid JSON")
	require.ErrorContains(t, applyEnvVars(LoadDefaults()), "expected a JSON object")
}

func TestValidate_EncryptionProviderRequirements(t *testing.T) {
	t.Parallel()

	t.Run("local provider requires master key", func(t *testing.T) {
		cfg := LoadDefaults()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionProvider = "local"
		require.ErrorContains(t, cfg.Validate(), "encryption_master_key")
	})

	t.Run("aws provider requires region and key id", func(t *testing.T) {
		cfg := LoadDefaults()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionProvider = "aws-kms"
		require.ErrorContains(t, cfg.Validate(), "encryption_aws_region")
	})

	t.Run("audit signing requires key", func(t *testing.T) {
		cfg := LoadDefaults()
		cfg.Database.EncryptionAuditSignEvents = true
		require.ErrorContains(t, cfg.Validate(), "signing key")
	})

	t.Run("negative rotation interval rejected", func(t *testing.T) {
		cfg := LoadDefaults()
		cfg.Database.EncryptionRotationInterval = -time.Hour
		require.ErrorContains(t, cfg.Validate(), "rotation interval")
	})

	t.Run("valid local provider config passes", func(t *testing.T) {
		cfg := LoadDefaults()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionProvider = "local"
		cfg.Database.EncryptionMasterKey = "example-test-key-do-not-use-0001"
		cfg.Database.EncryptionAuditSignEvents = true
		cfg.Database.EncryptionAuditSignKey = "audit-sign-key"
		require.NoError(t, cfg.Validate())
	})
}
