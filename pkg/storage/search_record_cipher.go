package storage

import (
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
)

// ErrSearchRecord reports a sealed record that is not the one written at its
// place with this file's key.
var ErrSearchRecord = errors.New("search record authentication failed")

// maxSearchRecords bounds the records sealed with one file key. A record's
// nonce is random, and AES-GCM allows 2^32 random 96-bit nonces for one key.
const maxSearchRecords = uint64(1) << 32

// SearchRecordCipher seals the records of one search file that is read in
// place and appended to. Each record can be opened alone.
//
// A sealed record is a random nonce, the ciphertext and a 16-byte tag, with the
// record's ordinal as additional data. The nonce is not derived from the
// ordinal: after a kill the ordinals behind the last saved one are written
// again with other content, which would repeat such a nonce.
type SearchRecordCipher struct {
	aead cipher.AEAD
}

// RecordOverhead is the number of bytes a sealed record is longer than its
// content; 0 for the nil cipher of a plaintext store.
func (c *SearchCheckpointCipher) RecordOverhead() int {
	if c == nil {
		return 0
	}
	if c.suite == snapshotEnvelopeSuiteXChaCha20Poly1305 {
		return snapshotXChaChaNonceSize + 16
	}
	return snapshotNonceSize + 16
}

// Records returns the cipher for the records of the file that begins with
// header. The key is derived from the whole header, which must contain random
// bytes chosen for this file: a changed header opens no record, and two files
// never share a key.
func (c *SearchCheckpointCipher) Records(header []byte) (*SearchRecordCipher, error) {
	if len(c.key) != SnapshotEncryptionKeySize {
		return nil, ErrSnapshotEncryptionKeyInvalid
	}
	format, err := snapshotEnvelopeFormatForSuite(c.suite)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, c.key)
	_, _ = mac.Write([]byte("nornicdb/search-records/v1\x00"))
	_, _ = mac.Write(header)
	aead, err := snapshotEnvelopeAEAD(format, mac.Sum(nil))
	if err != nil {
		return nil, err
	}
	return &SearchRecordCipher{aead: aead}, nil
}

// Seal appends the sealed record of plaintext at ordinal to dst.
func (r *SearchRecordCipher) Seal(dst, plaintext []byte, ordinal int64) ([]byte, error) {
	if ordinal < 0 || uint64(ordinal) >= maxSearchRecords {
		return nil, fmt.Errorf("search record %d is outside the %d records of one file key", ordinal, maxSearchRecords)
	}
	start, size := len(dst), r.aead.NonceSize()
	dst = append(dst, make([]byte, size)...)
	if _, err := rand.Read(dst[start:]); err != nil {
		return nil, fmt.Errorf("search record nonce: %w", err)
	}
	var place [8]byte
	binary.LittleEndian.PutUint64(place[:], uint64(ordinal))
	return r.aead.Seal(dst, dst[start:start+size:start+size], plaintext, place[:]), nil
}

// Open decrypts the sealed record at ordinal into dst's capacity and returns
// it. record is only read, so it may be a file mapping; dst must not overlap it.
func (r *SearchRecordCipher) Open(dst, record []byte, ordinal int64) ([]byte, error) {
	size := r.aead.NonceSize()
	if len(record) < size+r.aead.Overhead() {
		return nil, ErrSearchRecord
	}
	var place [8]byte
	binary.LittleEndian.PutUint64(place[:], uint64(ordinal))
	opened, err := r.aead.Open(dst[:0], record[:size], record[size:], place[:])
	if err != nil {
		return nil, ErrSearchRecord
	}
	return opened, nil
}
