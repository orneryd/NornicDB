package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/dgraph-io/badger/v4"
)

// stagedNativeBackup owns an encrypted temporary copy of the input. The
// scratch Badger database is encrypted with the same ephemeral key.
type stagedNativeBackup struct {
	file        *os.File
	key         [SnapshotEncryptionKeySize]byte
	plainSize   int64
	payloadSize int64
	version2    bool
}

func (stage *stagedNativeBackup) close() {
	_ = stage.file.Close()
	_ = os.Remove(stage.file.Name())
	clear(stage.key[:])
}

func (stage *stagedNativeBackup) reader() (io.Reader, error) {
	if _, err := stage.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	reader, err := NewSnapshotDecryptingReader(stage.file, stage.key[:])
	if err != nil {
		return nil, err
	}
	return io.LimitReader(reader, stage.payloadSize), nil
}

// stageNativeBackup validates the entire legacy native stream in an isolated
// encrypted Badger store before the caller replaces any live data.
func stageNativeBackup(ctx context.Context, source io.Reader, allowLegacy bool) (_ *stagedNativeBackup, err error) {
	buffered := bufio.NewReaderSize(source, 16*1024)
	prefix, peekErr := buffered.Peek(len(nativeBackupV2Prefix))
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if peekErr != nil && !errors.Is(peekErr, io.EOF) {
		return nil, peekErr
	}
	version2 := peekErr == nil && string(prefix) == nativeBackupV2Prefix
	if version2 {
		_, _ = buffered.Discard(len(nativeBackupV2Prefix))
	} else if !allowLegacy {
		return nil, fmt.Errorf("legacy native backup has no completion proof; restore it offline into a new data directory: %w", ErrInvalidData)
	}
	file, err := os.CreateTemp("", "nornicdb-native-restore-*.backup")
	if err != nil {
		return nil, err
	}
	stage := &stagedNativeBackup{file: file, version2: version2}
	defer func() {
		if err != nil {
			stage.close()
		}
	}()
	if _, err = rand.Read(stage.key[:]); err != nil {
		return nil, err
	}
	w, err := newSnapshotEnvelopeWriterForSuite(file, stage.key[:], snapshotEnvelopeSuiteXChaCha20Poly1305)
	if err != nil {
		return nil, err
	}
	stage.plainSize, err = io.Copy(w, restoreContextReader{ctx: ctx, source: buffered})
	if err != nil {
		return nil, err
	}
	if err = w.Finish(); err != nil {
		return nil, err
	}
	if err = file.Sync(); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if err = stage.validateFrameBounds(); err != nil {
		return nil, err
	}
	if err = stage.validateInScratch(); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return stage, nil
}

// validateInScratch owns both the temporary encrypted Badger database and
// its load. No caller can pass the live database into this preflight path.
func (stage *stagedNativeBackup) validateInScratch() (err error) {
	stageDir, err := os.MkdirTemp("", "nornicdb-native-restore-stage-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stageDir)) }()
	preflight, err := badger.Open(badger.DefaultOptions(stageDir).WithLogger(nil).WithEncryptionKey(stage.key[:]).WithIndexCacheSize(8 << 20))
	if err != nil {
		return err
	}
	reader, err := stage.reader()
	if err != nil {
		_ = preflight.Close()
		return err
	}
	loadErr := func() (loadErr error) {
		defer func() {
			if value := recover(); value != nil {
				loadErr = fmt.Errorf("malformed native backup frame: %v", value)
			}
		}()
		return preflight.Load(reader, 1000)
	}()
	closeErr := preflight.Close()
	if err = errors.Join(loadErr, closeErr); err != nil {
		return fmt.Errorf("invalid native backup: %w", err)
	}
	return nil
}

// validateFrameBounds limits Badger's declared frame lengths to the actual
// authenticated stream before its loader allocates from them.
func (stage *stagedNativeBackup) validateFrameBounds() error {
	if _, err := stage.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	reader, err := NewSnapshotDecryptingReader(stage.file, stage.key[:])
	if err != nil {
		return err
	}
	remaining := stage.plainSize
	digest := sha512.New384()
	sawFooter := false
	for remaining > 0 {
		if remaining < 8 {
			return fmt.Errorf("truncated native backup frame length: %w", io.ErrUnexpectedEOF)
		}
		var lengthBytes [8]byte
		if _, err := io.ReadFull(reader, lengthBytes[:]); err != nil {
			return err
		}
		remaining -= 8
		if stage.version2 && bytes.Equal(lengthBytes[:], nativeBackupV2FooterMagic[:]) {
			if remaining != nativeBackupV2FooterSize-8 {
				return fmt.Errorf("invalid native backup completion footer: %w", ErrInvalidData)
			}
			var recordedSize uint64
			if err := binary.Read(reader, binary.LittleEndian, &recordedSize); err != nil {
				return err
			}
			var recordedDigest [sha512.Size384]byte
			if _, err := io.ReadFull(reader, recordedDigest[:]); err != nil {
				return err
			}
			stage.payloadSize = stage.plainSize - nativeBackupV2FooterSize
			if recordedSize != uint64(stage.payloadSize) || !bytes.Equal(recordedDigest[:], digest.Sum(nil)) {
				return fmt.Errorf("native backup completion proof does not match payload: %w", ErrInvalidData)
			}
			remaining = 0
			sawFooter = true
			break
		}
		_, _ = digest.Write(lengthBytes[:])
		length := binary.LittleEndian.Uint64(lengthBytes[:])
		if length > uint64(remaining) {
			return fmt.Errorf("truncated native backup frame payload: %w", io.ErrUnexpectedEOF)
		}
		if _, err := io.CopyN(digest, reader, int64(length)); err != nil {
			return err
		}
		remaining -= int64(length)
	}
	if stage.version2 && !sawFooter {
		return fmt.Errorf("native backup completion footer is missing: %w", io.ErrUnexpectedEOF)
	}
	if !stage.version2 {
		stage.payloadSize = stage.plainSize
	}
	var extra [1]byte
	if _, err := reader.Read(extra[:]); err != io.EOF {
		if err == nil {
			return fmt.Errorf("native backup exceeds expected length: %w", ErrInvalidData)
		}
		return err
	}
	return nil
}

type restoreContextReader struct {
	ctx    context.Context
	source io.Reader
}

func (reader restoreContextReader) Read(data []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.source.Read(data)
}
