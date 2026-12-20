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

	"github.com/dgraph-io/badger/v4/pb"
	"google.golang.org/protobuf/proto"
)

// stagedNativeBackup owns an encrypted temporary copy of the input.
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

// stageNativeBackup validates the entire legacy native stream before the
// caller replaces any live data.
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
	if err = stage.validateStagedCopy(); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return stage, nil
}

// decodeNativeBackupFrame applies the content check Badger's loader performs
// on each serialized frame: the payload must parse as a KVList.
func decodeNativeBackupFrame(payload []byte, list *pb.KVList) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("malformed native backup frame: %v", value)
		}
	}()
	list.Reset()
	if err := proto.Unmarshal(payload, list); err != nil {
		return fmt.Errorf("invalid native backup: %w", err)
	}
	return nil
}

// validateStagedCopy reads the authenticated staged copy once: it checks the
// frame bounds and completion proof, then decodes every frame as the Badger
// KVList stream that DB.Load consumes. It opens no database, so validation
// writes and compacts no second store before the live replacement.
func (stage *stagedNativeBackup) validateStagedCopy() error {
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
	var frame []byte
	var list pb.KVList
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
		if uint64(len(frame)) < length {
			frame = make([]byte, length)
		}
		payload := frame[:length]
		if _, err := io.ReadFull(reader, payload); err != nil {
			return err
		}
		_, _ = digest.Write(payload)
		if err := decodeNativeBackupFrame(payload, &list); err != nil {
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
