package storage

// Tests for the snapshot envelope cipher extension: a version-1 artifact
// encoded independently of the writer still reads, the version-2
// XChaCha20-Poly1305 envelope round-trips in bounded chunks, both versions
// authenticate their header, and a wrong key, an unknown or changed version, a
// tampered frame and a truncated or incomplete stream all fail.

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// plaintextSnapshotBytes is the plaintext NDS2 stream an unencrypted snapshot
// write produces for engine. The envelope tests seal it themselves so they can
// compare the plaintext byte for byte.
func plaintextSnapshotBytes(t *testing.T, engine Engine, sequence uint64) []byte {
	t.Helper()
	var output bytes.Buffer
	require.NoError(t, WriteSnapshot(t.Context(), engine, &output, SnapshotOptions{Sequence: sequence}))
	return append([]byte(nil), output.Bytes()...)
}

// parseSnapshotEnvelopeVersion decomposes an envelope of the given version,
// asserting the header fields that version records.
func parseSnapshotEnvelopeVersion(t *testing.T, data []byte, format snapshotEnvelopeFormat) snapshotEnvelopeLayout {
	t.Helper()
	require.GreaterOrEqual(t, len(data), format.headerSize, "envelope header")
	header := append([]byte(nil), data[:format.headerSize]...)
	require.Equal(t, encryptedSnapshotMagic, string(header[:len(encryptedSnapshotMagic)]))
	require.Equal(t, format.version, header[len(encryptedSnapshotMagic)])
	chunkSize := int(binary.LittleEndian.Uint32(header[format.chunkSizeField:]))
	require.Equal(t, snapshotEncryptionChunkSize, chunkSize)
	prefix := append([]byte(nil), header[format.prefixField:format.prefixField+format.noncePrefixSize]...)
	var frames [][]byte
	for rest := data[format.headerSize:]; len(rest) > 0; {
		require.GreaterOrEqual(t, len(rest), 4, "frame length prefix")
		length := int(binary.LittleEndian.Uint32(rest[:4]))
		require.GreaterOrEqual(t, len(rest), 4+length, "frame body")
		frames = append(frames, append([]byte(nil), rest[:4+length]...))
		rest = rest[4+length:]
	}
	require.NotEmpty(t, frames)
	return snapshotEnvelopeLayout{header: header, chunkSize: chunkSize, noncePrefix: prefix, frames: frames}
}

// suiteEnvelopeBytes seals plaintext with one cipher suite, exactly as the
// product write path will, without interpreting the plaintext as NDS2 frames.
func suiteEnvelopeBytes(t *testing.T, plaintext, key []byte, suite snapshotEnvelopeSuite) []byte {
	t.Helper()
	var output bytes.Buffer
	writer, err := newSnapshotEnvelopeWriterForSuite(&output, key, suite)
	require.NoError(t, err)
	_, err = writer.Write(plaintext)
	require.NoError(t, err)
	require.NoError(t, writer.Finish())
	return output.Bytes()
}

// replaceVersion returns data with the envelope version byte set to version.
func replaceVersion(t *testing.T, data []byte, version byte) []byte {
	t.Helper()
	require.Greater(t, len(data), len(encryptedSnapshotMagic))
	replaced := append([]byte(nil), data...)
	replaced[len(encryptedSnapshotMagic)] = version
	return replaced
}

// legacyV1GCM derives the version-1 AEAD from the version-1 label. It is the
// reference codec's own derivation, not the writer's.
func legacyV1GCM(t *testing.T, key []byte) cipher.AEAD {
	t.Helper()
	mac := hmac.New(sha256.New, key)
	_, err := mac.Write([]byte("nornicdb/snapshot/encryption/v1"))
	require.NoError(t, err)
	block, err := aes.NewCipher(mac.Sum(nil))
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	return gcm
}

// legacyV1FrameAAD is the version-1 additional data: the header, the chunk
// counter and the chunk kind.
func legacyV1FrameAAD(header []byte, counter uint32, kind byte) []byte {
	aad := append(append([]byte(nil), header...), 0, 0, 0, 0, kind)
	binary.BigEndian.PutUint32(aad[len(header):], counter)
	return aad
}

// legacyV1FrameNonce is the version-1 nonce: the random prefix and the chunk
// counter.
func legacyV1FrameNonce(prefix []byte, counter uint32) []byte {
	nonce := make([]byte, snapshotNonceSize)
	copy(nonce, prefix)
	binary.BigEndian.PutUint32(nonce[snapshotNoncePrefixSize:], counter)
	return nonce
}

// legacyV1Envelope encodes plaintext as a version-1 envelope with a fixed nonce
// prefix, using the published version-1 layout rather than the writer under
// test. It is the artifact an older installation left on disk.
func legacyV1Envelope(t *testing.T, plaintext, key, prefix []byte) []byte {
	t.Helper()
	require.Len(t, prefix, snapshotNoncePrefixSize)
	gcm := legacyV1GCM(t, key)

	header := make([]byte, encryptedSnapshotHeaderSize)
	copy(header, encryptedSnapshotMagic)
	header[len(encryptedSnapshotMagic)] = encryptedSnapshotVersion
	copy(header[encryptedSnapshotPrefixField:], prefix)
	binary.LittleEndian.PutUint32(header[encryptedSnapshotChunkSizeField:], uint32(snapshotEncryptionChunkSize))

	out := append([]byte(nil), header...)
	seal := func(chunk []byte, kind byte, counter uint32) {
		sealed := gcm.Seal(nil, legacyV1FrameNonce(prefix, counter), chunk, legacyV1FrameAAD(header, counter, kind))
		var length [4]byte
		binary.LittleEndian.PutUint32(length[:], uint32(len(sealed)))
		out = append(append(out, length[:]...), sealed...)
	}
	var counter uint32
	for rest := plaintext; len(rest) > 0; {
		n := snapshotEncryptionChunkSize
		if len(rest) < n {
			n = len(rest)
		}
		seal(rest[:n], snapshotChunkKindData, counter)
		counter++
		rest = rest[n:]
	}
	seal(nil, snapshotChunkKindFinal, counter)
	return out
}

// openLegacyV1Envelope decodes an envelope with the published version-1 layout,
// so the current writer is checked against the version-1 wire format instead of
// against its own reader.
func openLegacyV1Envelope(t *testing.T, data, key []byte) []byte {
	t.Helper()
	require.GreaterOrEqual(t, len(data), encryptedSnapshotHeaderSize, "version-1 header")
	header := data[:encryptedSnapshotHeaderSize]
	require.Equal(t, encryptedSnapshotMagic, string(header[:len(encryptedSnapshotMagic)]))
	require.Equal(t, encryptedSnapshotVersion, header[len(encryptedSnapshotMagic)])
	require.Equal(t, snapshotEncryptionChunkSize, int(binary.LittleEndian.Uint32(header[encryptedSnapshotChunkSizeField:])), "version-1 chunk size")
	prefix := header[encryptedSnapshotPrefixField : encryptedSnapshotPrefixField+snapshotNoncePrefixSize]
	gcm := legacyV1GCM(t, key)

	var out []byte
	var counter uint32
	for rest := data[encryptedSnapshotHeaderSize:]; len(rest) > 0; {
		require.GreaterOrEqual(t, len(rest), 4, "version-1 frame length prefix")
		length := int(binary.LittleEndian.Uint32(rest[:4]))
		require.GreaterOrEqual(t, length, gcm.Overhead(), "version-1 frame carries a tag")
		require.GreaterOrEqual(t, len(rest), 4+length, "version-1 frame body")
		kind := snapshotChunkKindData
		if length == gcm.Overhead() {
			kind = snapshotChunkKindFinal
		}
		plaintext, err := gcm.Open(nil, legacyV1FrameNonce(prefix, counter), rest[4:4+length], legacyV1FrameAAD(header, counter, kind))
		require.NoError(t, err, "version-1 frame %d authenticates under the version-1 layout", counter)
		out = append(out, plaintext...)
		counter++
		rest = rest[4+length:]
	}
	return out
}

func TestSnapshotEnvelopeLegacyV1ArtifactStillReads(t *testing.T) {
	engine := newSmallEncryptedSnapshotEngine(t)
	key := testSnapshotEncryptionKey()
	plaintext := plaintextSnapshotBytes(t, engine, 11)

	// A version-1 file with a fixed nonce prefix, framed by the published
	// version-1 layout rather than by the writer under test.
	legacy := legacyV1Envelope(t, plaintext, key, []byte{0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17})
	require.Equal(t, encryptedSnapshotVersion, legacy[len(encryptedSnapshotMagic)], "legacy artifact is version 1")
	require.Equal(t, 17, encryptedSnapshotHeaderSize, "the version-1 header stays 17 bytes")

	decrypted, err := NewSnapshotDecryptingReader(bytes.NewReader(legacy), key)
	require.NoError(t, err)
	got, err := io.ReadAll(decrypted)
	require.NoError(t, err)
	require.Equal(t, plaintext, got, "the version-1 artifact decrypts to its plaintext stream")

	visitor := &collectingSnapshotVisitor{}
	metadata, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(legacy), visitor, key)
	require.NoError(t, err)
	require.Equal(t, uint64(11), metadata.Sequence)
	require.Equal(t, uint64(2), metadata.NodeCount)
	require.Equal(t, uint64(1), metadata.EdgeCount)
	require.Len(t, visitor.nodes, 2)

	// The default product write path still emits version 1, and its bytes open
	// under the published version-1 layout: the extension added no byte to that
	// format.
	written := encryptedSnapshotBytes(t, engine, 11)
	layout := parseSnapshotEnvelope(t, written)
	requireSnapshotEnvelopeFormat(t, layout)
	require.Equal(t, encryptedSnapshotVersion, layout.header[len(encryptedSnapshotMagic)])
	require.Len(t, layout.noncePrefix, snapshotNoncePrefixSize)
	require.Equal(t, plaintextSnapshotSignature(), openLegacyV1Envelope(t, written, key)[:len(plaintextSnapshotSignature())],
		"the default writer still emits the version-1 wire format")

	// The suite-aware writer's version-1 selection produces that same wire
	// format, byte for byte, for the same plaintext.
	v1FromSuite := suiteEnvelopeBytes(t, plaintext, key, snapshotEnvelopeSuiteAES256GCM)
	require.Equal(t, plaintext, openLegacyV1Envelope(t, v1FromSuite, key))
	require.Equal(t, layout.ciphertextLengths(), parseSnapshotEnvelope(t, v1FromSuite).ciphertextLengths())
	require.Equal(t, layout.ciphertextLengths(), parseSnapshotEnvelope(t, legacy).ciphertextLengths(),
		"the version-1 frame layout is unchanged")
}

func TestSnapshotEnvelopeXChaChaRoundTripAndFormat(t *testing.T) {
	engine := newMultiChunkEncryptedSnapshotEngine(t)
	key := testSnapshotEncryptionKey()
	plaintext := plaintextSnapshotBytes(t, engine, 21)

	data := suiteEnvelopeBytes(t, plaintext, key, snapshotEnvelopeSuiteXChaCha20Poly1305)
	require.True(t, bytes.HasPrefix(data, []byte(encryptedSnapshotMagic)))
	require.False(t, bytes.Contains(data, plaintextSnapshotSignature()), "the version-2 envelope holds no plaintext NDS2 marker")
	require.False(t, bytes.Contains(data, []byte(strings.Repeat("a", 4096))), "the version-2 envelope holds no plaintext run")

	layout := parseSnapshotEnvelopeVersion(t, data, snapshotEnvelopeFormatV2)
	require.Equal(t, encryptedSnapshotVersionXChaCha, layout.header[len(encryptedSnapshotMagic)])
	require.Len(t, layout.noncePrefix, snapshotXChaChaNoncePrefixSize, "a version-2 nonce prefix is 20 random bytes")
	require.Equal(t, encryptedSnapshotXChaChaHeaderSize, len(layout.header))
	requireSnapshotEnvelopeFormat(t, layout)
	require.Greater(t, len(layout.frames), 2, "a multi-chunk population spans several data chunks")
	require.Equal(t, len(plaintext), layout.plaintextLength())

	// The same random-prefix rule as version 1, with the wider prefix.
	prefixes := make(map[string]bool)
	for i := 0; i < 8; i++ {
		repeated := suiteEnvelopeBytes(t, plaintext, key, snapshotEnvelopeSuiteXChaCha20Poly1305)
		repeatedLayout := parseSnapshotEnvelopeVersion(t, repeated, snapshotEnvelopeFormatV2)
		require.Equal(t, layout.ciphertextLengths(), repeatedLayout.ciphertextLengths(), "the frame layout is deterministic")
		require.Len(t, repeatedLayout.noncePrefix, snapshotXChaChaNoncePrefixSize)
		prefixes[string(repeatedLayout.noncePrefix)] = true
	}
	require.Len(t, prefixes, 8, "each version-2 file has its own random nonce prefix")

	decrypted, err := NewSnapshotDecryptingReader(bytes.NewReader(data), key)
	require.NoError(t, err)
	got, err := io.ReadAll(decrypted)
	require.NoError(t, err)
	require.Equal(t, plaintext, got, "the version-2 stream decrypts to its plaintext stream")

	visitor := &collectingSnapshotVisitor{}
	metadata, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(data), visitor, key)
	require.NoError(t, err)
	require.Equal(t, uint64(21), metadata.Sequence)
	require.Equal(t, uint64(1), metadata.NodeCount)
	require.Equal(t, uint64(0), metadata.EdgeCount)
	require.Len(t, visitor.nodes, 1)
	require.Empty(t, visitor.edges)
	require.Equal(t, strings.Repeat("a", 200<<10), visitor.nodes[0].Properties["filler"],
		"the multi-chunk node round-trips through the version-2 envelope")
}

func TestSnapshotEnvelopeXChaChaStaysBoundedAndCompletes(t *testing.T) {
	key := testSnapshotEncryptionKey()
	plaintext := bytes.Repeat([]byte("nornicdb-snapshot-stream-"), 1<<14)
	require.Greater(t, len(plaintext), 3*snapshotEncryptionChunkSize)

	// One frame is the largest single write, exactly as for version 1.
	recorder := &snapshotWriteRecorder{}
	writer, err := newSnapshotEnvelopeWriterForSuite(recorder, key, snapshotEnvelopeSuiteXChaCha20Poly1305)
	require.NoError(t, err)
	written, err := writer.Write(plaintext)
	require.NoError(t, err)
	require.Equal(t, len(plaintext), written)
	require.NoError(t, writer.Finish())
	require.LessOrEqual(t, recorder.maxWrite, 4+snapshotEncryptionChunkSize+16, "one frame is the largest single write")

	layout := parseSnapshotEnvelopeVersion(t, recorder.buffer.Bytes(), snapshotEnvelopeFormatV2)
	requireSnapshotEnvelopeFormat(t, layout)
	require.Greater(t, len(layout.frames), 3, "the stream spans several chunks")

	// Finish is the stream's end-of-file: repeating it appends nothing, and the
	// stream reads only because the completion frame is present.
	finished := append([]byte(nil), recorder.buffer.Bytes()...)
	require.NoError(t, writer.Finish())
	require.Equal(t, finished, recorder.buffer.Bytes(), "a repeated Finish appends no second completion frame")

	decrypted, err := NewSnapshotDecryptingReader(bytes.NewReader(finished), key)
	require.NoError(t, err)
	got, err := io.ReadAll(decrypted)
	require.NoError(t, err)
	require.Equal(t, plaintext, got)

	// A stream of data frames without its completion frame is not a complete
	// snapshot and must not read as one.
	withoutCompletion := &snapshotWriteRecorder{}
	unfinished, err := newSnapshotEnvelopeWriterForSuite(withoutCompletion, key, snapshotEnvelopeSuiteXChaCha20Poly1305)
	require.NoError(t, err)
	_, err = unfinished.Write(bytes.Repeat([]byte("x"), snapshotEncryptionChunkSize+1))
	require.NoError(t, err)
	require.NotEmpty(t, withoutCompletion.buffer.Bytes())
	truncated, err := NewSnapshotDecryptingReader(bytes.NewReader(withoutCompletion.buffer.Bytes()), key)
	require.NoError(t, err, "the first chunk authenticates")
	_, err = io.ReadAll(truncated)
	require.ErrorIs(t, err, ErrSnapshotEncryptionFormat, "the completion frame is missing")
}

func TestSnapshotEnvelopeXChaChaRejectsWrongKeyAndHeaderTampering(t *testing.T) {
	key := testSnapshotEncryptionKey()
	plaintext := plaintextSnapshotBytes(t, newSmallEncryptedSnapshotEngine(t), 22)
	data := suiteEnvelopeBytes(t, plaintext, key, snapshotEnvelopeSuiteXChaCha20Poly1305)
	format := snapshotEnvelopeFormatV2

	var visitor collectingSnapshotVisitor
	_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(data), &visitor, testSnapshotEncryptionWrongKey())
	require.ErrorIs(t, err, ErrSnapshotEncryptionAuthentication)
	require.Empty(t, visitor.nodes, "a wrong key returns no plaintext")

	_, err = NewSnapshotDecryptingReader(bytes.NewReader(data), testSnapshotEncryptionWrongKey())
	require.ErrorIs(t, err, ErrSnapshotEncryptionAuthentication)

	_, err = ReadSnapshotWithKey(t.Context(), bytes.NewReader(data), &collectingSnapshotVisitor{}, nil)
	require.ErrorIs(t, err, ErrSnapshotEncryptionRequired)
	_, err = NewSnapshotDecryptingReader(bytes.NewReader(data), nil)
	require.ErrorIs(t, err, ErrSnapshotEncryptionRequired)

	flip := func(offset int) []byte {
		damaged := append([]byte(nil), data...)
		damaged[offset] ^= 0xff
		return damaged
	}
	t.Run("header magic", func(t *testing.T) {
		_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(flip(0)), &collectingSnapshotVisitor{}, key)
		require.ErrorIs(t, err, ErrSnapshotEncryptionNotEncrypted)
	})
	for _, version := range []byte{0, encryptedSnapshotVersion, 3, 0xff} {
		t.Run("version "+strconv.Itoa(int(version)), func(t *testing.T) {
			// The version is authenticated and it selects the cipher. A changed
			// version is never retried as another cipher, so no plaintext is
			// produced.
			var visitor collectingSnapshotVisitor
			_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(replaceVersion(t, data, version)), &visitor, key)
			require.Error(t, err, "a changed version is refused")
			require.Empty(t, visitor.nodes)
			if version != encryptedSnapshotVersion {
				require.ErrorIs(t, err, ErrSnapshotEncryptionFormat, "an unknown version is a format failure")
			}
		})
	}
	t.Run("nonce prefix", func(t *testing.T) {
		_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(flip(format.prefixField+2)), &collectingSnapshotVisitor{}, key)
		require.ErrorIs(t, err, ErrSnapshotEncryptionAuthentication)
	})
	t.Run("declared chunk size", func(t *testing.T) {
		_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(flip(format.chunkSizeField)), &collectingSnapshotVisitor{}, key)
		require.Error(t, err, "a changed chunk size is refused")
	})
	t.Run("ciphertext bit", func(t *testing.T) {
		_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(flip(format.headerSize+4+3)), &collectingSnapshotVisitor{}, key)
		require.ErrorIs(t, err, ErrSnapshotEncryptionAuthentication)
	})
	t.Run("reordered chunks", func(t *testing.T) {
		reordered := parseSnapshotEnvelopeVersion(t, data, format)
		frames := make([][]byte, len(reordered.frames))
		for i := range reordered.frames {
			frames[i] = append([]byte(nil), reordered.frames[i]...)
		}
		frames[0], frames[1] = frames[1], frames[0]
		_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(reordered.file(frames)), &collectingSnapshotVisitor{}, key)
		require.ErrorIs(t, err, ErrSnapshotEncryptionAuthentication)
	})
}

func TestSnapshotEnvelopeXChaChaDetectsTruncationAndTrailingData(t *testing.T) {
	key := testSnapshotEncryptionKey()
	plaintext := plaintextSnapshotBytes(t, newSmallEncryptedSnapshotEngine(t), 23)
	data := suiteEnvelopeBytes(t, plaintext, key, snapshotEnvelopeSuiteXChaCha20Poly1305)
	layout := parseSnapshotEnvelopeVersion(t, data, snapshotEnvelopeFormatV2)
	completion := len(layout.frames[len(layout.frames)-1])

	damaged := map[string][]byte{
		"incomplete header":       append([]byte(nil), data[:encryptedSnapshotXChaChaHeaderSize-1]...),
		"inside first chunk":      append([]byte(nil), data[:encryptedSnapshotXChaChaHeaderSize+6]...),
		"missing completion":      append([]byte(nil), data[:len(data)-completion]...),
		"half a completion frame": append([]byte(nil), data[:len(data)-8]...),
		"trailing data":           append(append([]byte(nil), data...), 0),
	}
	for name, damagedData := range damaged {
		t.Run(name, func(t *testing.T) {
			_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(damagedData), &collectingSnapshotVisitor{}, key)
			require.ErrorIs(t, err, ErrSnapshotEncryptionFormat, "an incomplete version-2 envelope fails instead of returning a partial snapshot")
		})
	}

	metadata, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(data), &collectingSnapshotVisitor{}, key)
	require.NoError(t, err)
	require.Equal(t, uint64(23), metadata.Sequence)
}

func TestSnapshotEnvelopeVersionsUseIndependentKeyDerivation(t *testing.T) {
	key := testSnapshotEncryptionKey()
	v1, err := snapshotEnvelopeFormatForSuite(snapshotEnvelopeSuiteAES256GCM)
	require.NoError(t, err)
	v2, err := snapshotEnvelopeFormatForSuite(snapshotEnvelopeSuiteXChaCha20Poly1305)
	require.NoError(t, err)
	require.Equal(t, snapshotEnvelopeFormatV1, v1)
	require.Equal(t, snapshotEnvelopeFormatV2, v2)
	require.NotEqual(t, v1.suite, v2.suite)
	require.NotEqual(t, v1.keyLabel, v2.keyLabel, "the versions derive independent subkeys")
	require.NotEqual(t, v1.version, v2.version)
	require.NotEqual(t, v1.noncePrefixSize, v2.noncePrefixSize)
	require.NotEqual(t, v1.nonceSize, v2.nonceSize)

	derive := func(label string) []byte {
		mac := hmac.New(sha256.New, key)
		_, err := mac.Write([]byte(label))
		require.NoError(t, err)
		return mac.Sum(nil)
	}
	require.NotEqual(t, derive(v1.keyLabel), derive(v2.keyLabel))

	// Neither version's envelope decrypts as the other, in either direction.
	plaintext := plaintextSnapshotBytes(t, newSmallEncryptedSnapshotEngine(t), 24)
	v1Envelope := encryptedSnapshotBytes(t, newSmallEncryptedSnapshotEngine(t), 24)
	v2Envelope := suiteEnvelopeBytes(t, plaintext, key, snapshotEnvelopeSuiteXChaCha20Poly1305)
	for _, misread := range []struct {
		name   string
		data   []byte
		format snapshotEnvelopeFormat
	}{
		{"version 1 read as version 2", v1Envelope, v2},
		{"version 2 read as version 1", v2Envelope, v1},
	} {
		t.Run(misread.name, func(t *testing.T) {
			data := misread.data
			for len(data) < misread.format.headerSize {
				data = append(append([]byte(nil), data...), 0)
			}
			var visitor collectingSnapshotVisitor
			_, err := ReadSnapshotWithKey(t.Context(), bytes.NewReader(replaceVersion(t, data, misread.format.version)), &visitor, key)
			require.Error(t, err, "a version never decrypts with another version's cipher")
			require.Empty(t, visitor.nodes)
		})
	}

	for _, suite := range []snapshotEnvelopeSuite{0, 3, 0xff} {
		_, err := snapshotEnvelopeFormatForSuite(suite)
		require.Error(t, err, "an unknown suite is refused")
		_, err = newSnapshotEnvelopeWriterForSuite(&bytes.Buffer{}, key, suite)
		require.Error(t, err)
	}
	_, err = newSnapshotEnvelopeWriterForSuite(&bytes.Buffer{}, bytes.Repeat([]byte{1}, SnapshotEncryptionKeySize-1), snapshotEnvelopeSuiteXChaCha20Poly1305)
	require.ErrorIs(t, err, ErrSnapshotEncryptionKeyInvalid)
}
