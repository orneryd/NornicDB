package config

import (
	"errors"
	"os"
	"strings"
)

// applyStoreEncryption translates the single operator setting at the input
// boundary. Keep the existing Go fields for embedded callers and for recording
// the effective policy after the physical store is inspected.
func (db *DatabaseConfig) applyStoreEncryption(selector *string, enabled *bool, mode, suite string) error {
	if selector != nil {
		if enabled != nil || mode != "" || suite != "" {
			return errors.New("database encryption cannot combine the selector with legacy enabled, mode or suite settings")
		}
		switch cipher := strings.ToLower(strings.TrimSpace(*selector)); cipher {
		case "default":
			db.EncryptionMode, db.EncryptionEnabled, db.EncryptionSuite = "auto", false, ""
		case "aes-256", "xchacha20-poly1305":
			db.EncryptionMode, db.EncryptionEnabled, db.EncryptionSuite = "encrypted", true, cipher
		default:
			return errors.New("invalid database encryption selector: use default, aes-256 or xchacha20-poly1305")
		}
		return nil
	}
	// Accept pre-upgrade configurations with their original precedence.
	if enabled != nil {
		db.EncryptionEnabled = *enabled
		db.EncryptionMode = "plaintext"
		if *enabled {
			db.EncryptionMode = "encrypted"
		}
	}
	if mode != "" {
		db.EncryptionMode = strings.ToLower(strings.TrimSpace(mode))
	}
	if suite != "" {
		db.EncryptionSuite = strings.ToLower(strings.TrimSpace(suite))
	}
	return nil
}

func (db *DatabaseConfig) loadStoreEncryptionEnv() error {
	selector, set := os.LookupEnv("NORNICDB_ENCRYPTION")
	mode := os.Getenv("NORNICDB_ENCRYPTION_MODE")
	suite := os.Getenv("NORNICDB_ENCRYPTION_SUITE")
	var enabled *bool
	if raw, ok := os.LookupEnv("NORNICDB_ENCRYPTION_ENABLED"); ok {
		var value bool
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "true", "1", "yes", "on":
			value = true
		case "false", "0", "no", "off":
		default:
			return errors.New("invalid NORNICDB_ENCRYPTION_ENABLED value")
		}
		enabled = &value
	}
	if set {
		return db.applyStoreEncryption(&selector, enabled, mode, suite)
	}
	return db.applyStoreEncryption(nil, enabled, mode, suite)
}
