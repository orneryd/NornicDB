package nornicdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// The default password provider without a password does not select encryption.
// Backup keys and named credentials for other databases are independent.
func hasStorageKeySettings(cfg *Config) bool {
	db := &cfg.Database
	return db.EncryptionPassword != "" || db.EncryptionMasterKey != "" || db.EncryptionKeyURI != "" ||
		db.EncryptionAWSKMSKeyID != "" || db.EncryptionAzureKeyName != "" || db.EncryptionGCPKeyName != "" ||
		(strings.TrimSpace(db.EncryptionProvider) != "" && db.EncryptionProvider != "password")
}

// resolveStorageEncryptionPolicy distinguishes a new persistent store from a
// legacy plaintext one before any key metadata or Badger files are created.
func resolveStorageEncryptionPolicy(dataDir string, cfg *Config) error {
	mode := strings.ToLower(strings.TrimSpace(cfg.Database.EncryptionMode))
	if mode == "" {
		mode = "auto"
	}
	if mode != "auto" && mode != "encrypted" && mode != "plaintext" {
		return fmt.Errorf("invalid database encryption mode %q", mode)
	}
	if cfg.Database.EncryptionSuite != "" && cfg.Database.EncryptionSuite != storage.BadgerEncryptionAES256 &&
		cfg.Database.EncryptionSuite != storage.BadgerEncryptionXChaCha20Poly1305 {
		return fmt.Errorf("invalid live-store encryption suite %q", cfg.Database.EncryptionSuite)
	}
	if dataDir == "" {
		return nil
	}
	legacy, encrypted, err := inspectExistingStorage(dataDir)
	if err != nil {
		return err
	}
	if mode == "plaintext" {
		if cfg.Database.EncryptionSuite != "" {
			return errors.New("plaintext encryption mode conflicts with a live-store encryption suite")
		}
		if hasStorageKeySettings(cfg) {
			return errors.New("plaintext encryption mode conflicts with supplied database key settings")
		}
		if encrypted {
			return errors.New("existing encrypted store cannot be opened as plaintext")
		}
		cfg.Database.EncryptionEnabled = false
		return nil
	}
	if legacy && !encrypted && (mode == "encrypted" || cfg.Database.EncryptionEnabled) {
		return errors.New("existing plaintext store requires an authorized encryption migration before encrypted mode can open it")
	}
	// Auto follows existing storage. Only a new directory can infer encryption
	// from operator-supplied settings. An incomplete opt-in must still fail.
	cfg.Database.EncryptionEnabled = encrypted || mode == "encrypted" || cfg.Database.EncryptionEnabled ||
		(!legacy && (hasStorageKeySettings(cfg) || cfg.Database.EncryptionSuite != "" || cfg.Database.RecoverySnapshotEncryptionSuite != ""))
	if !cfg.Database.EncryptionEnabled && cfg.Database.EncryptionSuite != "" {
		return errors.New("live-store encryption suite cannot apply to an existing plaintext store")
	}
	if cfg.Database.EncryptionEnabled && !legacy &&
		(cfg.Database.EncryptionProvider == "" || cfg.Database.EncryptionProvider == "password") &&
		cfg.Database.EncryptionPassword != "" && len(cfg.Database.EncryptionPassword) < 16 {
		return errors.New("new encrypted store requires an external password of at least 16 bytes")
	}
	if cfg.Database.EncryptionEnabled && !legacy {
		switch cfg.Database.EncryptionProvider {
		case "", "password":
			// The initializer reports a missing password without creating a directory.
		case "local":
			if _, err := decodeNewProviderMasterKey(cfg.Database.EncryptionMasterKey); err != nil {
				return fmt.Errorf("new encrypted store requires a valid external 32-byte local master key: %w", err)
			}
		case "aws-kms":
			if cfg.Database.EncryptionAWSRegion == "" || cfg.Database.EncryptionAWSKMSKeyID == "" {
				return errors.New("new encrypted store requires an AWS KMS region and key ID")
			}
		case "azure-keyvault":
			if cfg.Database.EncryptionAzureVaultName == "" || cfg.Database.EncryptionAzureKeyName == "" {
				return errors.New("new encrypted store requires an Azure vault and key name")
			}
		case "gcp-cloudkms":
			if cfg.Database.EncryptionGCPProject == "" || cfg.Database.EncryptionGCPLocation == "" ||
				cfg.Database.EncryptionGCPKeyRing == "" || cfg.Database.EncryptionGCPKeyName == "" {
				return errors.New("new encrypted store requires a complete GCP KMS key reference")
			}
		default:
			return fmt.Errorf("unsupported database encryption provider %q", cfg.Database.EncryptionProvider)
		}
	}
	if cfg.Database.EncryptionEnabled && cfg.Database.EncryptionProvider == "local" {
		if _, err := decodeProviderMasterKey(cfg.Database.EncryptionMasterKey); err != nil {
			return fmt.Errorf("encrypted store requires a valid external 32-byte local master key: %w", err)
		}
	}
	return nil
}

// InitializeNewStorageEncryption applies the same creation policy as Open to
// an offline restore destination before any store bodies are written.
func InitializeNewStorageEncryption(dataDir string, cfg *Config) ([]byte, error) {
	if cfg == nil {
		cfg = DefaultConfig()
	}
	resolved := *cfg
	if err := resolveStorageEncryptionPolicy(dataDir, &resolved); err != nil {
		return nil, err
	}
	key, err := InitializeStorageEncryption(dataDir, &resolved)
	if err != nil || len(key) == 0 {
		return key, err
	}
	_, err = storage.EnsureBadgerEncryptionSuite(dataDir, resolved.Database.EncryptionSuite, key)
	return key, err
}

// inspectExistingStorage treats damaged but recognizable durable artifacts as
// an existing store, so a missing MANIFEST never changes its key policy.
func inspectExistingStorage(dataDir string) (legacy, encrypted bool, err error) {
	entries, err := os.ReadDir(dataDir)
	if errors.Is(err, os.ErrNotExist) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	for _, entry := range entries {
		name := entry.Name()
		switch name {
		case passwordSaltFile, providerKeyFile, storage.BadgerEncryptionSuiteFile:
			return true, true, nil
		case "MANIFEST", "KEYREGISTRY":
			legacy = true
		case "wal", "snapshots":
			if entry.IsDir() {
				populated, readErr := directoryHasDurableFiles(filepath.Join(dataDir, name))
				if readErr != nil {
					return false, false, readErr
				}
				legacy = legacy || populated
			}
		default:
			if strings.HasSuffix(name, ".sst") || strings.HasSuffix(name, ".vlog") {
				legacy = true
			}
		}
	}
	// Badger may have placed its manifest in a nested path in a legacy layout.
	if !legacy {
		_, statErr := os.Stat(filepath.Join(dataDir, "badger", "MANIFEST"))
		legacy = statErr == nil
	}
	return legacy, false, nil
}

func directoryHasDurableFiles(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			return true, nil
		}
		if entry.Name() == "segments" {
			segments, err := os.ReadDir(filepath.Join(dir, "segments"))
			if err != nil {
				return false, err
			}
			if len(segments) > 0 {
				return true, nil
			}
		}
	}
	return false, nil
}
