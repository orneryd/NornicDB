package storage

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha512"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	badger "github.com/dgraph-io/badger/v4"
)

const (
	BadgerEncryptionAES256              = "aes-256"
	BadgerEncryptionXChaCha20Poly1305   = "xchacha20-poly1305"
	BadgerEncryptionSuiteFile           = "db.cipher"
	badgerEncryptionSuiteMarkerVersion  = "NDC1"
	badgerEncryptionSuiteMarkerMaxBytes = 128
	badgerEncryptionSuiteStoreIDSize    = 16
)

// EnsureBadgerEncryptionSuite persists the cipher selected for a new physical
// store before its first Badger write. Existing unmarked stores are legacy AES
// and cannot be silently changed to XChaCha on reopen. The marker is bound to
// the external store key; it contains no key material.
func EnsureBadgerEncryptionSuite(dataDir, requested string, key []byte) (string, error) {
	if requested == "" {
		requested = BadgerEncryptionAES256
	}
	if requested != BadgerEncryptionAES256 && requested != BadgerEncryptionXChaCha20Poly1305 {
		return "", fmt.Errorf("unsupported live-store encryption suite %q: %w", requested, ErrInvalidData)
	}
	if len(key) != 32 {
		return "", fmt.Errorf("live-store encryption requires a 32-byte key: %w", ErrInvalidData)
	}
	path := filepath.Join(dataDir, BadgerEncryptionSuiteFile)
	if _, err := os.Lstat(path); err == nil {
		stored, err := ReadBadgerEncryptionSuite(dataDir, key)
		if err != nil {
			return "", err
		}
		if stored != requested {
			return "", fmt.Errorf("live-store encryption suite %q conflicts with configured %q: %w", stored, requested, ErrInvalidData)
		}
		return stored, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// A Badger registry without our marker predates selectable live ciphers.
	if _, err := os.Lstat(filepath.Join(dataDir, badger.KeyRegistryFileName)); err == nil {
		stored, readErr := ReadBadgerEncryptionSuite(dataDir, key)
		if readErr != nil {
			return "", readErr
		}
		if stored != requested {
			return "", fmt.Errorf("unmarked existing Badger store uses %q; requested %q: %w", stored, requested, ErrInvalidData)
		}
		return stored, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if _, err := os.Lstat(filepath.Join(dataDir, "MANIFEST")); err == nil {
		return "", fmt.Errorf("existing Badger store has no cipher marker or key registry: %w", ErrInvalidData)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	for _, name := range []string{"wal", "snapshots"} {
		entries, err := os.ReadDir(filepath.Join(dataDir, name))
		if err == nil && len(entries) != 0 {
			return "", fmt.Errorf("existing recovery artifacts have no cipher marker or key registry: %w", ErrInvalidData)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	storeID := make([]byte, badgerEncryptionSuiteStoreIDSize)
	if _, err := rand.Read(storeID); err != nil {
		return "", err
	}
	data := badgerEncryptionSuiteMarker(requested, storeID, key)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		return EnsureBadgerEncryptionSuite(dataDir, requested, key)
	}
	if err != nil {
		return "", err
	}
	_, writeErr := file.Write(data)
	if err := errors.Join(writeErr, file.Sync(), file.Close(), SyncDir(dataDir)); err != nil {
		return "", err
	}
	return requested, nil
}

// ReadBadgerEncryptionSuite validates a store's persisted cipher choice. An
// unmarked encrypted store predates the marker and retains AES-256 behavior.
func ReadBadgerEncryptionSuite(dataDir string, key []byte) (string, error) {
	path := filepath.Join(dataDir, BadgerEncryptionSuiteFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		registryPath := filepath.Join(dataDir, badger.KeyRegistryFileName)
		if _, statErr := os.Lstat(registryPath); errors.Is(statErr, os.ErrNotExist) {
			return BadgerEncryptionAES256, nil
		} else if statErr != nil {
			return "", statErr
		}
		registry, openErr := badger.OpenKeyRegistry(badger.KeyRegistryOptions{Dir: dataDir, ReadOnly: true, EncryptionKey: key})
		if openErr != nil {
			return "", openErr
		}
		hasX := registry.HasEncryptionAlgorithm(badger.EncryptionXChaCha20Poly1305)
		if closeErr := registry.Close(); closeErr != nil {
			return "", closeErr
		}
		if hasX {
			return "", fmt.Errorf("live-store cipher marker is missing from an XChaCha store: %w", ErrInvalidData)
		}
		return BadgerEncryptionAES256, nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() < int64(len(badgerEncryptionSuiteMarkerVersion)+badgerEncryptionSuiteStoreIDSize+1+sha512.Size384) || info.Size() > badgerEncryptionSuiteMarkerMaxBytes {
		return "", fmt.Errorf("invalid live-store cipher marker: %w", ErrInvalidData)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if !strings.HasPrefix(string(data), badgerEncryptionSuiteMarkerVersion) || len(data) < len(badgerEncryptionSuiteMarkerVersion)+badgerEncryptionSuiteStoreIDSize+1+sha512.Size384 {
		return "", fmt.Errorf("invalid live-store cipher marker: %w", ErrInvalidData)
	}
	storeIDStart := len(badgerEncryptionSuiteMarkerVersion)
	storeIDEnd := storeIDStart + badgerEncryptionSuiteStoreIDSize
	storeID := data[storeIDStart:storeIDEnd]
	suite := string(data[storeIDEnd : len(data)-sha512.Size384])
	if suite != BadgerEncryptionAES256 && suite != BadgerEncryptionXChaCha20Poly1305 ||
		!hmac.Equal(data[len(data)-sha512.Size384:], badgerEncryptionSuiteMarker(suite, storeID, key)[storeIDEnd+len(suite):]) {
		return "", fmt.Errorf("live-store cipher marker authentication failed: %w", ErrInvalidData)
	}
	return suite, nil
}

func badgerEncryptionSuiteMarker(suite string, storeID, key []byte) []byte {
	message := append([]byte(badgerEncryptionSuiteMarkerVersion), storeID...)
	message = append(message, suite...)
	derive := hmac.New(sha512.New384, key)
	_, _ = derive.Write([]byte("NornicDB live cipher marker MAC key v1"))
	mac := hmac.New(sha512.New384, derive.Sum(nil))
	_, _ = mac.Write(message)
	return append(message, mac.Sum(nil)...)
}
