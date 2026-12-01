package config

import (
	"errors"
	"fmt"
)

// ValidateRecoverySnapshotEncryption checks the suite and its key requirement.
func (c DatabaseConfig) ValidateRecoverySnapshotEncryption() error {
	switch c.RecoverySnapshotEncryptionSuite {
	case "":
		return nil
	case "aes-256-gcm", "xchacha20-poly1305":
		if !c.EncryptionEnabled {
			return errors.New("recovery snapshot encryption suite requires database encryption")
		}
		return nil
	default:
		return fmt.Errorf("unknown recovery snapshot encryption suite %q", c.RecoverySnapshotEncryptionSuite)
	}
}
