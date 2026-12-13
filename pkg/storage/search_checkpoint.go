package storage

import (
	"crypto/hmac"
	"crypto/sha256"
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

// NewSearchCheckpointCipher binds a checkpoint to its database and format.
// For example, a service uses separate "bm25" and "vector-metadata" contexts.
// A plaintext store has no cipher.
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
	mac := hmac.New(sha256.New, opts.EncryptionKey)
	_, _ = io.WriteString(mac, "nornicdb/search-checkpoint/v1\x00"+format+"\x00"+database)
	return &SearchCheckpointCipher{key: mac.Sum(nil), suite: suite}
}

// Seal writes a bounded authenticated stream, including its completion frame
// only when encode succeeds. The caller owns sync and atomic publication.
func (c *SearchCheckpointCipher) Seal(dst io.Writer, encode func(io.Writer) error) error {
	w, err := newSnapshotEnvelopeWriterForSuite(dst, c.key, c.suite)
	if err != nil {
		return err
	}
	if err := encode(w); err != nil {
		return err
	}
	return w.Finish()
}

// Open refuses plaintext. Consumers must read through EOF before publishing
// the decoded checkpoint so the completion frame has been authenticated.
func (c *SearchCheckpointCipher) Open(src io.Reader) (io.Reader, error) {
	return NewSnapshotDecryptingReader(src, c.key)
}
