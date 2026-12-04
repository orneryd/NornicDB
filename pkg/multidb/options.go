package multidb

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

func isEncryptionCreateOption(key string) bool {
	switch key {
	case OptionEncryption, OptionEncryptionProvider, OptionEncryptionKeyURI, OptionEncryptionCredentialRef, OptionRecoverySnapshotEncryptionSuite:
		return true
	default:
		return false
	}
}

func hasEncryptionCreateOptions(options map[string]string) bool {
	for key := range options {
		if isEncryptionCreateOption(key) {
			return true
		}
	}
	return false
}

func validateEncryptionCreateOptions(options map[string]string) error {
	for key, value := range options {
		switch key {
		case OptionEncryption:
			if value != EncryptionAES256 && value != EncryptionXChaCha20Poly1305 && value != EncryptionPlaintext {
				return fmt.Errorf("invalid encryption mode %q: %w", value, storage.ErrInvalidData)
			}
		case OptionEncryptionProvider:
			switch value {
			case "password", "local", "aws-kms", "azure-keyvault", "gcp-cloudkms":
			default:
				return fmt.Errorf("invalid encryption provider %q: %w", value, storage.ErrInvalidData)
			}
		case OptionEncryptionKeyURI:
			parsed, err := url.Parse(value)
			if err != nil || strings.TrimSpace(value) != value || value == "" || len(value) > 2048 ||
				parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
				return fmt.Errorf("invalid encryption key reference: %w", storage.ErrInvalidData)
			}
		case OptionEncryptionCredentialRef:
			if len(value) == 0 || len(value) > 128 || strings.Trim(value, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") != "" {
				return fmt.Errorf("invalid encryption credential reference: %w", storage.ErrInvalidData)
			}
		case OptionRecoverySnapshotEncryptionSuite:
			if value != "aes-256-gcm" && value != "xchacha20-poly1305" {
				return fmt.Errorf("invalid recovery snapshot encryption suite %q: %w", value, storage.ErrInvalidData)
			}
		}
	}
	if options[OptionEncryption] == EncryptionPlaintext &&
		(options[OptionEncryptionProvider] != "" || options[OptionEncryptionKeyURI] != "" || options[OptionEncryptionCredentialRef] != "" || options[OptionRecoverySnapshotEncryptionSuite] != "") {
		return fmt.Errorf("plaintext database cannot select encryption provider, key, or snapshot suite: %w", storage.ErrInvalidData)
	}
	return nil
}

// OptionTxLogEnrichment is Neo4j's change data capture option: OFF (the
// default), DIFF or FULL (#937).
const OptionTxLogEnrichment = "txLogEnrichment"

// Storage layout is chosen at catalog creation; it cannot be altered in place.
const (
	OptionStorageLayout  = "storage"
	StorageShared        = "shared"
	StorageIsolated      = "isolated"
	OptionPhysicalLayout = "layout"
	LayoutStandard       = "standard"
	LayoutExperimental   = "experimental"
	// OptionProjected selects the opt-in physical projection format for a new
	// isolated store. An absent option means false.
	OptionProjected = "projected"
	// Encryption options are non-secret catalog metadata. Credentials remain in
	// the server's external configuration and are never stored in the catalog.
	OptionEncryption                      = "encryption"
	EncryptionAES256                      = "aes-256"
	EncryptionXChaCha20Poly1305           = "xchacha20-poly1305"
	EncryptionPlaintext                   = "plaintext"
	OptionEncryptionProvider              = "encryptionProvider"
	OptionEncryptionKeyURI                = "encryptionKeyURI"
	OptionEncryptionCredentialRef         = "encryptionCredentialRef"
	OptionRecoverySnapshotEncryptionSuite = "recoverySnapshotEncryptionSuite"
)

// DatabaseOptions returns a copy of a database's options.
func (m *DatabaseManager) DatabaseOptions(databaseName string) (map[string]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info, exists := m.databases[databaseName]
	if !exists {
		return nil, ErrDatabaseNotFound
	}
	options := make(map[string]string, len(info.Options))
	for key, value := range info.Options {
		options[key] = value
	}
	if info.IsolatedStoreID != "" {
		options[OptionStorageLayout] = StorageIsolated
	}
	return options, nil
}

// SetDatabaseOption sets a database option, or removes it when value is
// empty, and persists the database metadata. The caller validates the
// option.
func (m *DatabaseManager) SetDatabaseOption(ctx context.Context, databaseName, key, value string) error {
	if key == OptionStorageLayout || key == OptionPhysicalLayout || key == OptionProjected || key == OptionEncryption || key == OptionEncryptionProvider || key == OptionEncryptionKeyURI || key == OptionEncryptionCredentialRef || key == OptionRecoverySnapshotEncryptionSuite {
		return storage.ErrInvalidData
	}
	return m.transitionCatalog(ctx, catalogTransitionPolicy{}, func(m *DatabaseManager) error {
		info, exists := m.databases[databaseName]
		if !exists {
			return ErrDatabaseNotFound
		}
		previous := info.Options
		options := make(map[string]string, len(previous)+1)
		for existing, existingValue := range previous {
			options[existing] = existingValue
		}
		if value == "" {
			delete(options, key)
		} else {
			options[key] = value
		}
		if len(options) == 0 {
			options = nil
		}
		info.Options = options
		info.UpdatedAt = time.Now()
		return nil

	})
}

// applyChangeCapture tells the storage engine a database's change capture
// mode, its txLogEnrichment option (#937): at load, when the option is set,
// and off when the database is dropped.
func (m *DatabaseManager) applyChangeCapture(databaseName string, info *DatabaseInfo, options map[string]string) {
	owner, err := m.storeForDatabaseInfoLocked(info)
	if err != nil {
		return
	}
	if capture, ok := storage.ChangeCaptureOf(owner); ok {
		capture.SetChangeCapture(databaseName, storage.ParseChangeCaptureMode(options[OptionTxLogEnrichment]))
	}
}

// LoadChangeCaptureModes sets every persisted database's change capture mode
// (its txLogEnrichment option) on engine before journal recovery. A journaled
// commit that start-up applies publishes the change events its database
// captures, and it is applied before the database manager exists: the manager,
// created by the server after nornicdb.Open returns, loads this same catalog
// record and settles the same modes again. A store that holds no catalog
// metadata yet has no persisted option and sets none.
//
// It reads only the catalog record; it neither writes nor validates metadata,
// so a store whose manager will be created later is unchanged.
func LoadChangeCaptureModes(ctx context.Context, engine storage.Engine, systemDatabase string) error {
	if _, ok := storage.ChangeCaptureOf(engine); !ok {
		return nil
	}
	node, err := readCatalogMetadataNode(ctx, engine, systemDatabase)
	if errors.Is(err, storage.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	databases, err := decodeCatalogDatabases(node)
	if err != nil {
		return err
	}
	capture, ok := storage.ChangeCaptureOf(engine)
	if !ok {
		return nil
	}
	for name, info := range databases {
		if err := ctx.Err(); err != nil {
			return err
		}
		if info != nil && info.IsolatedStoreID == "" {
			capture.SetChangeCapture(name, storage.ParseChangeCaptureMode(info.Options[OptionTxLogEnrichment]))
		}
	}
	return nil
}
