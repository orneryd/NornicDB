package storage

import (
	"bufio"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
)

const (
	sealedNativeBackupMagic  = "NORNICDB-BACKUP-XCHACHA\n"
	sealedBackupArchiveMagic = "NORNICDB-SEALED\n"
)

// ErrBackupEncryptionKey reports a missing or incorrectly sized backup key.
var ErrBackupEncryptionKey = errors.New("encrypted backup requires a 32-byte backup key")

// IsSealedNativeBackup reports whether a backup carries the native encrypted
// backup marker. It does not consume bytes from the opened file.
func IsSealedNativeBackup(input io.ReaderAt) (bool, error) {
	var header [len(sealedNativeBackupMagic)]byte
	if _, err := input.ReadAt(header[:], 0); err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	return string(header[:]) == sealedNativeBackupMagic, nil
}

func backupSubkey(key []byte, identity string) ([]byte, error) {
	if len(key) != 32 {
		return nil, ErrBackupEncryptionKey
	}
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, "nornicdb/backup/xchacha20-poly1305/v1\x00")
	_, _ = io.WriteString(mac, identity)
	return mac.Sum(nil), nil
}

func writeSealedBackup(writer io.Writer, key []byte, identity string, write func(io.Writer) error) error {
	derived, err := backupSubkey(key, identity)
	if err != nil {
		return err
	}
	envelope, err := newSnapshotEnvelopeWriterForSuite(writer, derived, snapshotEnvelopeSuiteXChaCha20Poly1305)
	if err != nil {
		return err
	}
	if err := write(envelope); err != nil {
		return err
	}
	return envelope.Finish()
}

// OpenSealedNativeBackup opens an encrypted single-store native backup.
func OpenSealedNativeBackup(input io.Reader, key []byte) (io.Reader, error) {
	var header [len(sealedNativeBackupMagic)]byte
	if _, err := io.ReadFull(input, header[:]); err != nil {
		return nil, err
	}
	if string(header[:]) != sealedNativeBackupMagic {
		return nil, fmt.Errorf("invalid encrypted native backup marker: %w", ErrInvalidData)
	}
	return openSealedBackup(input, key, "native")
}

func openSealedBackup(input io.Reader, key []byte, identity string) (io.Reader, error) {
	derived, err := backupSubkey(key, identity)
	if err != nil {
		return nil, err
	}
	buffer := bufio.NewReader(input)
	prefix, err := buffer.Peek(len(encryptedSnapshotMagic) + 1)
	if err != nil {
		return nil, err
	}
	if string(prefix[:len(encryptedSnapshotMagic)]) != encryptedSnapshotMagic || prefix[len(encryptedSnapshotMagic)] != encryptedSnapshotVersionXChaCha {
		return nil, fmt.Errorf("invalid encrypted backup envelope: %w", ErrInvalidData)
	}
	return NewSnapshotDecryptingReader(buffer, derived)
}
