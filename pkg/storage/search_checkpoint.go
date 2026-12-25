package storage

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/dgraph-io/badger/v4"
)

// SearchCheckpointCipher protects a derived search file using the physical
// store's encryption suite. Hold only its domain-specific key, never the
// database key or an engine lease, across asynchronous saves.
type SearchCheckpointCipher struct {
	key   []byte
	suite snapshotEnvelopeSuite
}

// NewSearchCheckpointCipher binds a checkpoint to its physical store, its
// database and its format. For example, a service uses separate "saved-files"
// and "vector-metadata" contexts, and two stores opened with the same key do
// not read each other's files. A plaintext store has no cipher.
func NewSearchCheckpointCipher(engine Engine, database, format string) *SearchCheckpointCipher {
	if database == "" {
		// Offline importers may supply a scoped engine without service options.
		if scoped, ok := engine.(interface{ Namespace() string }); ok {
			database = scoped.Namespace()
		}
	}
	b, ok := UnwrapEngine(engine).(*BadgerEngine)
	if !ok || b == nil {
		return nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.db == nil {
		// Never grant a closed store permission to write plaintext.
		return &SearchCheckpointCipher{}
	}
	opts := b.db.Opts()
	if len(opts.EncryptionKey) == 0 {
		return nil
	}
	suite := snapshotEnvelopeSuiteAES256GCM
	if opts.EncryptionAlgorithm == badger.EncryptionXChaCha20Poly1305 {
		suite = snapshotEnvelopeSuiteXChaCha20Poly1305
	}
	// openBadgerEngine returns no engine without an identity. A key without one
	// would be that of every store with this encryption key.
	identity := b.propKeyDict.walIdentity.Load()
	if identity == nil || *identity == "" {
		return &SearchCheckpointCipher{}
	}
	mac := hmac.New(sha256.New, opts.EncryptionKey)
	_, _ = io.WriteString(mac, "nornicdb/search-checkpoint/v2\x00"+format+"\x00"+database+"\x00"+*identity)
	return &SearchCheckpointCipher{key: mac.Sum(nil), suite: suite}
}

// For returns the cipher of one place below c's context, such as one file of a
// bundle: what is sealed for one place does not open at another. A plaintext
// store's nil cipher stays nil, and a closed store's cipher keeps refusing.
func (c *SearchCheckpointCipher) For(place string) *SearchCheckpointCipher {
	if c == nil || len(c.key) == 0 {
		return c
	}
	mac := hmac.New(sha256.New, c.key)
	_, _ = io.WriteString(mac, "place\x00"+place)
	return &SearchCheckpointCipher{key: mac.Sum(nil), suite: c.suite}
}

// Seal writes a bounded authenticated stream, including its completion frame
// only when encode succeeds. The caller owns sync and atomic publication. The
// nil cipher of a plaintext store writes encode's output as it is.
func (c *SearchCheckpointCipher) Seal(dst io.Writer, encode func(io.Writer) error) error {
	if c == nil {
		return encode(dst)
	}
	if len(c.key) != SnapshotEncryptionKeySize {
		return ErrSnapshotEncryptionKeyInvalid
	}
	w, err := newSnapshotEnvelopeWriterForSuite(dst, c.key, c.suite)
	if err != nil {
		return err
	}
	if err := encode(w); err != nil {
		return err
	}
	return w.Finish()
}

// Open refuses plaintext. Consumers must read to the End before publishing the
// decoded checkpoint so the completion frame has been authenticated. The nil
// cipher of a plaintext store reads src as it is.
func (c *SearchCheckpointCipher) Open(src io.Reader) (io.Reader, error) {
	if c == nil {
		return src, nil
	}
	return NewSnapshotDecryptingReader(src, c.key)
}

// End is called when everything expected was read from what Open returned. A
// decoded object alone cannot certify a sealed stream: a truncated final tag or
// an extra byte must invalidate the checkpoint. A plaintext file has no such end.
func (c *SearchCheckpointCipher) End(reader io.ByteReader) error {
	if c == nil {
		return nil
	}
	_, err := reader.ReadByte()
	if err == io.EOF {
		return nil
	}
	if err == nil {
		return ErrSnapshotEncryptionFormat
	}
	return err
}

// ID identifies the sealed file src; a plaintext file has no identity.
func (c *SearchCheckpointCipher) ID(src io.ReaderAt) (string, error) {
	if c == nil {
		return "", nil
	}
	return SearchCheckpointID(src)
}

// SearchCheckpointID identifies one sealed file by its envelope header. The
// header holds the file's random nonce prefix and every frame authenticates
// it, so two files never share an identity and a file whose frames open cannot
// carry another file's.
func SearchCheckpointID(src io.ReaderAt) (string, error) {
	header := make([]byte, max(encryptedSnapshotHeaderSize, encryptedSnapshotXChaChaHeaderSize))
	n, err := src.ReadAt(header, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	preamble := len(encryptedSnapshotMagic) + 1
	if n < preamble || string(header[:len(encryptedSnapshotMagic)]) != encryptedSnapshotMagic {
		return "", ErrSnapshotEncryptionNotEncrypted
	}
	format, err := snapshotEnvelopeFormatForVersion(header[preamble-1])
	if err != nil {
		return "", err
	}
	if n < format.headerSize {
		return "", fmt.Errorf("%w: incomplete header", ErrSnapshotEncryptionFormat)
	}
	return hex.EncodeToString(header[:format.headerSize]), nil
}
