package storage

import (
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"golang.org/x/crypto/chacha20poly1305"
)

// Encrypted WAL frames carry a 192-bit random nonce followed by an
// authenticated ciphertext. The distinct frame versions prevent old readers
// from interpreting ciphertext as a damaged plaintext record.
const (
	walFormatVersionEncrypted        uint8 = 8
	walFormatVersionEncryptedSpanned uint8 = 9
	walEncryptedFrameOverhead              = chacha20poly1305.NonceSizeX + chacha20poly1305.Overhead
)

var ErrWALKeyRequired = errors.New("wal: encryption key required")

type walFrameCipher struct {
	aead cipher.AEAD
}

func newWALFrameCipher(master []byte) (*walFrameCipher, error) {
	if len(master) != 32 {
		return nil, fmt.Errorf("wal: expected 32-byte encryption key, got %d", len(master))
	}
	mac := hmac.New(sha256.New, master)
	_, _ = mac.Write([]byte("nornicdb/wal/frame-encryption/v1"))
	derived := mac.Sum(nil)
	aead, err := chacha20poly1305.NewX(derived)
	if err != nil {
		return nil, err
	}
	return &walFrameCipher{aead: aead}, nil
}

func walFrameEncrypted(version uint8) bool {
	return version == walFormatVersionEncrypted || version == walFormatVersionEncryptedSpanned
}

func walPlaintextFrameVersion(version uint8) uint8 {
	switch version {
	case walFormatVersionEncrypted:
		return walFormatVersionCurrent
	case walFormatVersionEncryptedSpanned:
		return walFormatVersionSpanned
	default:
		return version
	}
}

func walEncryptedFrameVersion(version uint8) (uint8, error) {
	switch version {
	case walFormatVersionCurrent:
		return walFormatVersionEncrypted, nil
	case walFormatVersionSpanned:
		return walFormatVersionEncryptedSpanned, nil
	default:
		return 0, unsupportedWALVersion(version)
	}
}

func walFramePayloadLimit(version uint8) uint32 {
	if walFrameEncrypted(version) {
		return walMaxEntrySize + walEncryptedFrameOverhead
	}
	return walMaxEntrySize
}

func (c *walFrameCipher) seal(plaintext []byte, version uint8) ([]byte, uint8, error) {
	return c.sealFramePayload(plaintext, nil, version)
}

// sealFramePayload seals a contiguous source directly, or assembles a layout
// in private ciphertext storage before sealing it in place. Neither route
// copies or overwrites caller-owned input unnecessarily.
func (c *walFrameCipher) sealFramePayload(plaintext []byte, layout *walEntryPayload, version uint8) ([]byte, uint8, error) {
	if c == nil {
		return nil, 0, ErrWALKeyRequired
	}
	size, newVersion, err := encryptedWALFrameSize(plaintext, layout, version)
	if err != nil {
		return nil, 0, err
	}
	payload := make([]byte, size)
	var header [9]byte
	setWALFrameHeader(header[:], newVersion, size)
	if err := c.sealFrameInto(payload, header[:], plaintext, layout); err != nil {
		return nil, 0, err
	}
	return payload, newVersion, nil
}

func encryptedWALFrameSize(plaintext []byte, layout *walEntryPayload, version uint8) (int, uint8, error) {
	size := len(plaintext)
	if layout != nil {
		size = layout.size()
	}
	if size < 0 || size > int(walMaxEntrySize) {
		return 0, 0, fmt.Errorf("wal: frame plaintext exceeds maximum")
	}
	newVersion, err := walEncryptedFrameVersion(version)
	return size + walEncryptedFrameOverhead, newVersion, err
}

// sealFrameInto fills a validated, exclusively owned frame payload. A layout
// can be assembled directly where the AEAD permits exact in-place encryption.
func (c *walFrameCipher) sealFrameInto(payload, header, plaintext []byte, layout *walEntryPayload) error {
	nonce := payload[:chacha20poly1305.NonceSizeX]
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return fmt.Errorf("wal: nonce generation failed: %w", err)
	}
	if layout != nil {
		plaintext = payload[len(nonce) : len(payload)-chacha20poly1305.Overhead]
		layout.copyTo(plaintext)
	}
	// Limit capacity to this payload so the seal cannot use trailer storage.
	c.aead.Seal(payload[:len(nonce):len(payload)], nonce, plaintext, header)
	return nil
}

func (c *walFrameCipher) open(payload []byte, version uint8) ([]byte, error) {
	return c.openFrame(payload, version, false)
}

func (c *walFrameCipher) openFrame(payload []byte, version uint8, inPlace bool) ([]byte, error) {
	if c == nil {
		return nil, ErrWALKeyRequired
	}
	if !walFrameEncrypted(version) || len(payload) < walEncryptedFrameOverhead || len(payload) > int(walFramePayloadLimit(version)) {
		return nil, ErrWALCorrupted
	}
	var header [9]byte
	setWALFrameHeader(header[:], version, len(payload))
	sealed := payload[chacha20poly1305.NonceSizeX:]
	var dst []byte
	if inPlace {
		// AEAD.Open permits exact overlap with ciphertext. The nonce and
		// authenticated header must remain separate.
		dst = sealed[:0]
	}
	plaintext, err := c.aead.Open(dst, payload[:chacha20poly1305.NonceSizeX], sealed, header[:])
	if err != nil {
		return nil, fmt.Errorf("%w: frame authentication failed", ErrWALCorrupted)
	}
	return plaintext, nil
}
