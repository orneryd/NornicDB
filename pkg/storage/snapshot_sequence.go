package storage

import (
	"bufio"
	"context"
	"fmt"
	"os"
)

// ReadSnapshotSequenceWithKey reads the recovery sequence without decoding
// entity bodies. Encrypted snapshots authenticate the header chunk; recovery
// still verifies the selected snapshot's complete stream before using it.
// Plaintext legacy JSON snapshots remain readable through their existing
// compatibility decoder.
func ReadSnapshotSequenceWithKey(ctx context.Context, path string, key []byte) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(key) != 0 && len(key) != SnapshotEncryptionKeySize {
		return 0, ErrSnapshotEncryptionKeyInvalid
	}
	file, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("wal: failed to open snapshot: %w", err)
	}
	defer file.Close()
	buffered := bufio.NewReader(file)
	magic, err := buffered.Peek(len(streamSnapshotMagic))
	if err != nil {
		if len(key) == 0 {
			legacy, legacyErr := LoadSnapshot(ctx, path)
			if legacyErr != nil {
				return 0, legacyErr
			}
			return legacy.Sequence, nil
		}
		return 0, fmt.Errorf("wal: failed to inspect snapshot header: %w", err)
	}
	if string(magic) == encryptedSnapshotMagic {
		if len(key) == 0 {
			return 0, ErrSnapshotEncryptionRequired
		}
		decrypted, err := NewSnapshotDecryptingReader(buffered, key)
		if err != nil {
			return 0, err
		}
		buffered = bufio.NewReader(decrypted)
	} else if len(key) != 0 {
		return 0, ErrSnapshotEncryptionNotEncrypted
	} else if string(magic) != streamSnapshotMagic {
		legacy, err := LoadSnapshot(ctx, path)
		if err != nil {
			return 0, err
		}
		return legacy.Sequence, nil
	}
	metadata, err := readSnapshotHeader(buffered)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return metadata.Sequence, nil
}
