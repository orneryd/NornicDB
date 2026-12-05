package storage

// Snapshot-at-rest encryption for NDS2 streaming snapshots. The envelope is a
// chunked authenticated stream written directly to the snapshot's temporary
// file: the plaintext NDS2 frames pass through this writer as they are
// produced, so no plaintext snapshot file exists on disk at any point.
//
// Envelope layout (all integers little endian):
//
//	magic "NDSE" (4) | version (1) | random nonce prefix | chunk size (4)
//	frame*            data chunks and one final completion chunk
//
// The version selects the cipher and the nonce prefix size. Version 1 uses
// AES-256-GCM with an 8-byte prefix and 12-byte nonces; version 2 uses
// XChaCha20-Poly1305 with a 20-byte prefix and 24-byte nonces. Both versions
// share one frame framing: a frame is a uint32 ciphertext length followed by
// that many ciphertext bytes. The tag is 16 bytes, so a data frame carries
// 1..chunkSize plaintext bytes and the completion frame carries an empty
// plaintext. Every frame's nonce is the per-file random prefix followed by the
// 4-byte big-endian chunk counter, and every frame authenticates the header,
// which carries the version, plus its counter and its kind as additional data.
// A wrong key, a tampered header or chunk, a reordered, replayed, dropped or
// truncated chunk, and a stream without the final completion frame all fail the
// read instead of returning partial data. The writer's caller chooses the
// version; a reader dispatches on the version the file records and never falls
// back to another version's cipher, so an unknown version fails. A caller that
// supplies a key never reads an older plaintext snapshot: the envelope magic is
// absent, so the key-aware readers refuse it.

import (
	"bufio"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"golang.org/x/crypto/chacha20poly1305"
)

const (
	// SnapshotEncryptionKeySize is the size of the snapshot-at-rest key
	// SnapshotOptions accepts. A non-empty key of any other size is refused
	// before a snapshot is written or read.
	SnapshotEncryptionKeySize = 32

	encryptedSnapshotMagic = "NDSE"

	// encryptedSnapshotVersion is the AES-256-GCM envelope version every
	// encrypted snapshot written before the cipher extension uses.
	encryptedSnapshotVersion = byte(1)
	// encryptedSnapshotVersionXChaCha is the XChaCha20-Poly1305 envelope
	// version.
	encryptedSnapshotVersionXChaCha = byte(2)

	// AES-256-GCM envelope layout (version 1).
	snapshotNoncePrefixSize         = 8
	snapshotNonceSize               = 12
	snapshotChunkKindData           = byte(0)
	snapshotChunkKindFinal          = byte(1)
	snapshotEncryptionChunkSize     = 64 << 10
	maxSnapshotEncryptionChunkSize  = 1 << 20
	encryptedSnapshotHeaderSize     = len(encryptedSnapshotMagic) + 1 + snapshotNoncePrefixSize + 4
	encryptedSnapshotAADSize        = encryptedSnapshotHeaderSize + 4 + 1
	encryptedSnapshotChunkSizeField = encryptedSnapshotHeaderSize - 4
	encryptedSnapshotPrefixField    = len(encryptedSnapshotMagic) + 1

	// XChaCha20-Poly1305 envelope layout (version 2). Its 24-byte nonce is the
	// 20-byte random prefix followed by the 4-byte chunk counter, so the
	// counter cannot wrap into the prefix.
	snapshotXChaChaNoncePrefixSize         = 20
	snapshotXChaChaNonceSize               = chacha20poly1305.NonceSizeX
	encryptedSnapshotXChaChaHeaderSize     = len(encryptedSnapshotMagic) + 1 + snapshotXChaChaNoncePrefixSize + 4
	encryptedSnapshotXChaChaAADSize        = encryptedSnapshotXChaChaHeaderSize + 4 + 1
	encryptedSnapshotXChaChaChunkSizeField = encryptedSnapshotXChaChaHeaderSize - 4
	encryptedSnapshotXChaChaPrefixField    = len(encryptedSnapshotMagic) + 1
)

var (
	// ErrSnapshotEncryptionKeyInvalid reports a key that is not exactly
	// SnapshotEncryptionKeySize bytes.
	ErrSnapshotEncryptionKeyInvalid = errors.New("snapshot encryption key must be 32 bytes")
	// ErrSnapshotEncryptionRequired reports an encrypted snapshot read without
	// a key.
	ErrSnapshotEncryptionRequired = errors.New("encrypted snapshot requires a snapshot encryption key")
	// ErrSnapshotEncryptionNotEncrypted reports a plaintext snapshot presented
	// to a key-aware reader (or an envelope without its magic).
	ErrSnapshotEncryptionNotEncrypted = errors.New("snapshot is not an encrypted NDS2 stream")
	// ErrSnapshotEncryptionFormat reports an envelope that cannot be framed:
	// a short or invalid header, an unsupported version, an invalid chunk
	// length, a missing completion frame or trailing data.
	ErrSnapshotEncryptionFormat = errors.New("invalid encrypted snapshot envelope")
	// ErrSnapshotEncryptionAuthentication reports a chunk that does not
	// authenticate under the supplied key and its header, counter and kind.
	ErrSnapshotEncryptionAuthentication = errors.New("encrypted snapshot authentication failed")

	errSnapshotNonceExhausted = errors.New("encrypted snapshot nonce space exhausted")
)

// IsEncryptedSnapshot reports whether the snapshot file at path carries the
// encrypted envelope. A missing file returns the open error, like
// IsStreamingSnapshot; a file too short to hold the magic is not encrypted.
func IsEncryptedSnapshot(path string) (bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	header := make([]byte, len(encryptedSnapshotMagic))
	if _, err := io.ReadFull(file, header); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, err
	}
	return string(header) == encryptedSnapshotMagic, nil
}

// NewSnapshotDecryptingReader authenticates and decrypts a chunked snapshot
// envelope, returning the plaintext NDS2 stream. The reader fails closed: the
// key must be SnapshotEncryptionKeySize bytes, the envelope header must be
// present, every chunk must authenticate in order, and the final completion
// frame must be present before io.EOF is returned. A plaintext snapshot is
// refused rather than read, and the first chunk is authenticated before the
// reader is returned so a wrong key is reported as such.
func NewSnapshotDecryptingReader(reader io.Reader, key []byte) (io.Reader, error) {
	if len(key) == 0 {
		return nil, ErrSnapshotEncryptionRequired
	}
	return newSnapshotEnvelopeReader(reader, key)
}

// ReadSnapshotWithKey reads a framed snapshot with the snapshot-at-rest key
// contract. With no key it reads the plaintext NDS2 stream exactly as
// ReadSnapshot does. With a key it reads only an encrypted envelope and
// refuses a plaintext snapshot, so switching a database to encryption never
// silently recovers an older plaintext snapshot. Either envelope version is
// read; the version in the file selects the cipher.
func ReadSnapshotWithKey(ctx context.Context, reader io.Reader, visitor SnapshotVisitor, key []byte) (SnapshotMetadata, error) {
	buffered := bufio.NewReader(reader)
	magic, peekErr := buffered.Peek(len(encryptedSnapshotMagic))
	if peekErr != nil && !errors.Is(peekErr, io.EOF) {
		return SnapshotMetadata{}, peekErr
	}
	encrypted := peekErr == nil && string(magic) == encryptedSnapshotMagic
	if len(key) == 0 {
		if encrypted {
			return SnapshotMetadata{}, ErrSnapshotEncryptionRequired
		}
		return readSnapshot(ctx, buffered, visitor, nil, materializedSnapshotRecordSize)
	}
	if len(key) != SnapshotEncryptionKeySize {
		return SnapshotMetadata{}, ErrSnapshotEncryptionKeyInvalid
	}
	if !encrypted {
		return SnapshotMetadata{}, fmt.Errorf("%w: refusing to read a plaintext snapshot with an encryption key", ErrSnapshotEncryptionNotEncrypted)
	}
	decrypted, err := newSnapshotEnvelopeReader(buffered, key)
	if err != nil {
		return SnapshotMetadata{}, err
	}
	return readSnapshot(ctx, decrypted, visitor, nil, materializedSnapshotRecordSize)
}

// snapshotEnvelopeSuite names one authenticated cipher an envelope version can
// use. The writer's owner selects it; a reader never selects one, it reads the
// version the file records.
type snapshotEnvelopeSuite byte

const (
	// snapshotEnvelopeSuiteAES256GCM is version 1's cipher, the format every
	// encrypted snapshot written before the cipher extension uses.
	snapshotEnvelopeSuiteAES256GCM snapshotEnvelopeSuite = iota + 1
	// snapshotEnvelopeSuiteXChaCha20Poly1305 is version 2's cipher.
	snapshotEnvelopeSuiteXChaCha20Poly1305
)

// snapshotEnvelopeFormat is the complete framing and key derivation of one
// envelope version: the version byte it records in the header, the cipher, the
// derivation label, and the header, nonce and AAD offsets that framing uses.
type snapshotEnvelopeFormat struct {
	version         byte
	suite           snapshotEnvelopeSuite
	keyLabel        string
	noncePrefixSize int
	nonceSize       int
	headerSize      int
	aadSize         int
	chunkSizeField  int
	prefixField     int
}

var (
	// snapshotEnvelopeFormatV1 is the AES-256-GCM envelope. Its label, nonce
	// size and framing are fixed: existing snapshot files must keep reading.
	snapshotEnvelopeFormatV1 = snapshotEnvelopeFormat{
		version:         encryptedSnapshotVersion,
		suite:           snapshotEnvelopeSuiteAES256GCM,
		keyLabel:        "nornicdb/snapshot/encryption/v1",
		noncePrefixSize: snapshotNoncePrefixSize,
		nonceSize:       snapshotNonceSize,
		headerSize:      encryptedSnapshotHeaderSize,
		aadSize:         encryptedSnapshotAADSize,
		chunkSizeField:  encryptedSnapshotChunkSizeField,
		prefixField:     encryptedSnapshotPrefixField,
	}
	// snapshotEnvelopeFormatV2 is the XChaCha20-Poly1305 envelope. Its key
	// label is independent of version 1's, so one installation secret never
	// derives the same subkey for the two versions.
	snapshotEnvelopeFormatV2 = snapshotEnvelopeFormat{
		version:         encryptedSnapshotVersionXChaCha,
		suite:           snapshotEnvelopeSuiteXChaCha20Poly1305,
		keyLabel:        "nornicdb/snapshot/encryption/v2",
		noncePrefixSize: snapshotXChaChaNoncePrefixSize,
		nonceSize:       snapshotXChaChaNonceSize,
		headerSize:      encryptedSnapshotXChaChaHeaderSize,
		aadSize:         encryptedSnapshotXChaChaAADSize,
		chunkSizeField:  encryptedSnapshotXChaChaChunkSizeField,
		prefixField:     encryptedSnapshotXChaChaPrefixField,
	}
)

// snapshotEnvelopeFormatForSuite returns the envelope format a writer uses for
// suite.
func snapshotEnvelopeFormatForSuite(suite snapshotEnvelopeSuite) (snapshotEnvelopeFormat, error) {
	switch suite {
	case snapshotEnvelopeSuiteAES256GCM:
		return snapshotEnvelopeFormatV1, nil
	case snapshotEnvelopeSuiteXChaCha20Poly1305:
		return snapshotEnvelopeFormatV2, nil
	default:
		return snapshotEnvelopeFormat{}, fmt.Errorf("encrypted snapshot: unknown encryption suite %d", suite)
	}
}

// snapshotEnvelopeFormatForVersion returns the envelope format version names.
// An unknown version is an envelope error: a reader never guesses a cipher.
func snapshotEnvelopeFormatForVersion(version byte) (snapshotEnvelopeFormat, error) {
	switch version {
	case encryptedSnapshotVersion:
		return snapshotEnvelopeFormatV1, nil
	case encryptedSnapshotVersionXChaCha:
		return snapshotEnvelopeFormatV2, nil
	default:
		return snapshotEnvelopeFormat{}, fmt.Errorf("%w: unsupported version %d", ErrSnapshotEncryptionFormat, version)
	}
}

// snapshotEnvelopeAEAD derives the envelope's authenticated cipher from the
// snapshot key. Each version uses its own derivation label, so one installation
// secret produces independent subkeys and the two versions never share a nonce
// domain.
func snapshotEnvelopeAEAD(format snapshotEnvelopeFormat, key []byte) (cipher.AEAD, error) {
	if len(key) != SnapshotEncryptionKeySize {
		return nil, ErrSnapshotEncryptionKeyInvalid
	}
	// Badger and WAL use the same installation secret. A separate snapshot
	// subkey keeps their nonce domains independent of this envelope.
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(format.keyLabel))
	derived := mac.Sum(nil)
	switch format.suite {
	case snapshotEnvelopeSuiteAES256GCM:
		block, err := aes.NewCipher(derived)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrSnapshotEncryptionKeyInvalid, err)
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrSnapshotEncryptionKeyInvalid, err)
		}
		return gcm, nil
	case snapshotEnvelopeSuiteXChaCha20Poly1305:
		aead, err := chacha20poly1305.NewX(derived)
		if err != nil {
			return nil, fmt.Errorf("encrypted snapshot XChaCha20-Poly1305: %w", err)
		}
		return aead, nil
	default:
		return nil, fmt.Errorf("encrypted snapshot: unknown encryption suite %d", format.suite)
	}
}

// snapshotEnvelopeWriter encrypts one plaintext snapshot stream. It buffers at
// most one chunk of plaintext and seals at most one chunk of ciphertext at a
// time, so memory use is bounded independently of the snapshot size.
type snapshotEnvelopeWriter struct {
	dst       io.Writer
	format    snapshotEnvelopeFormat
	aead      cipher.AEAD
	aad       []byte
	nonce     []byte
	chunkSize int
	plaintext []byte
	sealed    []byte
	counter   uint32
	finished  bool
	err       error
}

// newSnapshotEnvelopeWriter starts an encrypted snapshot envelope in the
// AES-256-GCM version, the format every existing encrypted snapshot uses.
func newSnapshotEnvelopeWriter(dst io.Writer, key []byte) (*snapshotEnvelopeWriter, error) {
	return newSnapshotEnvelopeWriterForSuite(dst, key, snapshotEnvelopeSuiteAES256GCM)
}

// newSnapshotEnvelopeWriterForSuite starts an encrypted snapshot envelope in
// the version whose cipher suite names. The product's encryption configuration
// owns the choice; because a reader dispatches on the version this writer
// records, no read path needs the suite.
func newSnapshotEnvelopeWriterForSuite(dst io.Writer, key []byte, suite snapshotEnvelopeSuite) (*snapshotEnvelopeWriter, error) {
	format, err := snapshotEnvelopeFormatForSuite(suite)
	if err != nil {
		return nil, err
	}
	aead, err := snapshotEnvelopeAEAD(format, key)
	if err != nil {
		return nil, err
	}
	writer := &snapshotEnvelopeWriter{
		dst:       dst,
		format:    format,
		aead:      aead,
		aad:       make([]byte, format.aadSize),
		nonce:     make([]byte, format.nonceSize),
		chunkSize: snapshotEncryptionChunkSize,
		plaintext: make([]byte, 0, snapshotEncryptionChunkSize),
		sealed:    make([]byte, 0, snapshotEncryptionChunkSize+aead.Overhead()),
	}
	// The AAD is the header followed by the counter and the chunk kind, so the
	// header is written in place and authenticated with every frame.
	header := writer.aad[:format.headerSize]
	copy(header, encryptedSnapshotMagic)
	header[len(encryptedSnapshotMagic)] = format.version
	if _, err := rand.Read(header[format.prefixField : format.prefixField+format.noncePrefixSize]); err != nil {
		return nil, fmt.Errorf("encrypted snapshot nonce prefix: %w", err)
	}
	binary.LittleEndian.PutUint32(header[format.chunkSizeField:], uint32(writer.chunkSize))
	copy(writer.nonce[:format.noncePrefixSize], header[format.prefixField:])
	if _, err := writer.dst.Write(header); err != nil {
		return nil, fmt.Errorf("encrypted snapshot header: %w", err)
	}
	return writer, nil
}

func (w *snapshotEnvelopeWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	written := 0
	for len(p) > 0 {
		if len(w.plaintext) == w.chunkSize {
			if err := w.flushData(); err != nil {
				w.err = err
				return written, err
			}
			continue
		}
		n := copy(w.plaintext[len(w.plaintext):w.chunkSize], p)
		w.plaintext = w.plaintext[:len(w.plaintext)+n]
		p = p[n:]
		written += n
	}
	return written, nil
}

func (w *snapshotEnvelopeWriter) flushData() error {
	if len(w.plaintext) == 0 {
		return nil
	}
	if err := w.writeChunk(w.plaintext, snapshotChunkKindData); err != nil {
		return err
	}
	w.plaintext = w.plaintext[:0]
	return nil
}

// Finish writes the remaining plaintext chunk and the authenticated completion
// frame. It is the snapshot stream's end-of-file; a reader that does not see it
// fails instead of returning a truncated snapshot.
func (w *snapshotEnvelopeWriter) Finish() error {
	if w.err != nil {
		return w.err
	}
	if w.finished {
		return nil
	}
	if err := w.flushData(); err != nil {
		w.err = err
		return err
	}
	if err := w.writeChunk(nil, snapshotChunkKindFinal); err != nil {
		w.err = err
		return err
	}
	w.finished = true
	return nil
}

func (w *snapshotEnvelopeWriter) writeChunk(plaintext []byte, kind byte) error {
	if w.counter == math.MaxUint32 {
		return errSnapshotNonceExhausted
	}
	binary.BigEndian.PutUint32(w.nonce[w.format.noncePrefixSize:], w.counter)
	binary.BigEndian.PutUint32(w.aad[w.format.headerSize:], w.counter)
	w.aad[w.format.headerSize+4] = kind
	sealed := w.aead.Seal(w.sealed[:0], w.nonce, plaintext, w.aad)
	w.sealed = sealed
	var length [4]byte
	binary.LittleEndian.PutUint32(length[:], uint32(len(sealed)))
	if _, err := w.dst.Write(length[:]); err != nil {
		return err
	}
	if _, err := w.dst.Write(sealed); err != nil {
		return err
	}
	w.counter++
	return nil
}

// snapshotEnvelopeReader decrypts one envelope with at most one frame of
// ciphertext and one frame of plaintext resident.
type snapshotEnvelopeReader struct {
	src       *bufio.Reader
	format    snapshotEnvelopeFormat
	aead      cipher.AEAD
	aad       []byte
	nonce     []byte
	chunkSize int
	plaintext []byte
	frame     []byte
	counter   uint32
	offset    int
	partial   bool
	done      bool
}

func newSnapshotEnvelopeReader(reader io.Reader, key []byte) (*snapshotEnvelopeReader, error) {
	if len(key) != SnapshotEncryptionKeySize {
		return nil, ErrSnapshotEncryptionKeyInvalid
	}
	src := bufio.NewReader(reader)
	preamble := make([]byte, len(encryptedSnapshotMagic)+1)
	if _, err := io.ReadFull(src, preamble); err != nil {
		return nil, fmt.Errorf("%w: incomplete header: %v", ErrSnapshotEncryptionFormat, err)
	}
	if string(preamble[:len(encryptedSnapshotMagic)]) != encryptedSnapshotMagic {
		return nil, fmt.Errorf("%w: envelope magic is absent", ErrSnapshotEncryptionNotEncrypted)
	}
	// The recorded version selects the cipher and the header layout. A reader
	// never tries a second version: an unknown version is an envelope failure.
	format, err := snapshotEnvelopeFormatForVersion(preamble[len(encryptedSnapshotMagic)])
	if err != nil {
		return nil, err
	}
	aead, err := snapshotEnvelopeAEAD(format, key)
	if err != nil {
		return nil, err
	}
	decrypting := &snapshotEnvelopeReader{
		src:    src,
		format: format,
		aead:   aead,
		aad:    make([]byte, format.aadSize),
		nonce:  make([]byte, format.nonceSize),
	}
	// The AAD is the header followed by the counter and the chunk kind, so the
	// header is read in place and authenticated with every frame.
	copy(decrypting.aad, preamble)
	if _, err := io.ReadFull(src, decrypting.aad[len(preamble):format.headerSize]); err != nil {
		return nil, fmt.Errorf("%w: incomplete header: %v", ErrSnapshotEncryptionFormat, err)
	}
	chunkSize := int(binary.LittleEndian.Uint32(decrypting.aad[format.chunkSizeField:]))
	if chunkSize <= 0 || chunkSize > maxSnapshotEncryptionChunkSize {
		return nil, fmt.Errorf("%w: invalid chunk size %d", ErrSnapshotEncryptionFormat, chunkSize)
	}
	decrypting.chunkSize = chunkSize
	copy(decrypting.nonce[:format.noncePrefixSize], decrypting.aad[format.prefixField:format.prefixField+format.noncePrefixSize])
	// Authenticate the first chunk here, before a caller can read any plaintext:
	// a wrong key or a malformed first frame is reported as an envelope failure
	// instead of a generic NDS2 header error.
	if err := decrypting.readChunk(); err != nil {
		return nil, err
	}
	return decrypting, nil
}

func (r *snapshotEnvelopeReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if r.offset < len(r.plaintext) {
			n := copy(p, r.plaintext[r.offset:])
			r.offset += n
			return n, nil
		}
		if r.done {
			return 0, io.EOF
		}
		if err := r.readChunk(); err != nil {
			return 0, err
		}
	}
}

func (r *snapshotEnvelopeReader) readChunk() error {
	var lengthBytes [4]byte
	if _, err := io.ReadFull(r.src, lengthBytes[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: stream ended before the completion frame", ErrSnapshotEncryptionFormat)
		}
		return fmt.Errorf("%w: chunk length: %v", ErrSnapshotEncryptionFormat, err)
	}
	length := int(binary.LittleEndian.Uint32(lengthBytes[:]))
	overhead := r.aead.Overhead()
	if length < overhead || length > r.chunkSize+overhead {
		return fmt.Errorf("%w: invalid chunk length %d", ErrSnapshotEncryptionFormat, length)
	}
	if r.counter == math.MaxUint32 {
		return errSnapshotNonceExhausted
	}
	if cap(r.frame) < length {
		r.frame = make([]byte, length)
	}
	r.frame = r.frame[:length]
	if _, err := io.ReadFull(r.src, r.frame); err != nil {
		return fmt.Errorf("%w: truncated chunk: %v", ErrSnapshotEncryptionFormat, err)
	}
	kind := snapshotChunkKindData
	if length == overhead {
		kind = snapshotChunkKindFinal
	}
	binary.BigEndian.PutUint32(r.nonce[r.format.noncePrefixSize:], r.counter)
	binary.BigEndian.PutUint32(r.aad[r.format.headerSize:], r.counter)
	r.aad[r.format.headerSize+4] = kind
	plaintext, err := r.aead.Open(r.plaintext[:0], r.nonce, r.frame, r.aad)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSnapshotEncryptionAuthentication, err)
	}
	r.counter++
	r.offset = 0
	r.plaintext = plaintext
	if kind == snapshotChunkKindFinal {
		if len(plaintext) != 0 {
			return fmt.Errorf("%w: completion frame is not empty", ErrSnapshotEncryptionFormat)
		}
		if _, err := r.src.Peek(1); err != io.EOF {
			if err != nil {
				return fmt.Errorf("%w: after completion frame: %v", ErrSnapshotEncryptionFormat, err)
			}
			return fmt.Errorf("%w: trailing data after completion frame", ErrSnapshotEncryptionFormat)
		}
		r.done = true
		return nil
	}
	if len(plaintext) == 0 {
		return fmt.Errorf("%w: empty data chunk", ErrSnapshotEncryptionFormat)
	}
	if r.partial {
		return fmt.Errorf("%w: data chunk after a short chunk", ErrSnapshotEncryptionFormat)
	}
	if len(plaintext) < r.chunkSize {
		r.partial = true
	}
	return nil
}
