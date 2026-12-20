package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadFromEnvCheckedRejectsInvalidValues(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  string
	}{
		{"NORNICDB_BACKUP_ENCRYPTION_KEY", "not-base64", "NORNICDB_BACKUP_ENCRYPTION_KEY"},
		{"NORNICDB_ENCRYPTION", "rot13", "invalid database encryption selector"},
		{"NORNICDB_ENCRYPTION_ENABLED", "maybe", "NORNICDB_ENCRYPTION_ENABLED"},
		{"NORNICDB_ENCRYPTION_CREDENTIAL_REFS_JSON", "[]", "NORNICDB_ENCRYPTION_CREDENTIAL_REFS_JSON"},
		{"NORNICDB_TRANSACTION_TIMEOUT", "not-a-duration", "NORNICDB_TRANSACTION_TIMEOUT"},
		{"NORNICDB_TLS_DENY_RSA", "yes-please", "NORNICDB_TLS_DENY_RSA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.name, tc.value)
			_, err := LoadFromEnvChecked()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %s error, got %v", tc.want, err)
			}
		})
	}
}

func TestLoadFromEnvCheckedAcceptsValidValue(t *testing.T) {
	t.Setenv("NORNICDB_TRANSACTION_TIMEOUT", "30s")
	cfg, err := LoadFromEnvChecked()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.TransactionTimeout != 30*time.Second {
		t.Fatalf("transaction timeout = %v, want 30s", cfg.Database.TransactionTimeout)
	}
}
