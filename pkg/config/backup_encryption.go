package config

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
)

// ValidateBackupEncryption checks the native backup format and key.
func (c DatabaseConfig) ValidateBackupEncryption() error {
	if len(c.BackupEncryptionKey) != 0 && len(c.BackupEncryptionKey) != 32 {
		return errors.New("native backup encryption key must contain 32 bytes")
	}
	switch c.BackupEncryptionSuite {
	case "":
		return nil
	case "xchacha20-poly1305":
		if len(c.BackupEncryptionKey) == 0 {
			return errors.New("native backup encryption requires NORNICDB_BACKUP_ENCRYPTION_KEY")
		}
		return nil
	default:
		return fmt.Errorf("unknown native backup encryption suite %q", c.BackupEncryptionSuite)
	}
}

func (c *DatabaseConfig) loadBackupEncryptionEnv() error {
	if raw, ok := os.LookupEnv("NORNICDB_BACKUP_ENCRYPTION_SUITE"); ok {
		c.BackupEncryptionSuite = strings.TrimSpace(raw)
	}
	if raw, ok := os.LookupEnv("NORNICDB_BACKUP_ENCRYPTION_KEY"); ok {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			c.BackupEncryptionKey = nil
			return nil
		}
		key, err := base64.StdEncoding.DecodeString(raw)
		if err != nil || len(key) != 32 {
			return errors.New("NORNICDB_BACKUP_ENCRYPTION_KEY must be a base64-encoded 32-byte key")
		}
		c.BackupEncryptionKey = key
	}
	return nil
}
