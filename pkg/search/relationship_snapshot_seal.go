package search

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/vmihailenco/msgpack/v5"
)

// The relationship vectors of an encrypted store are saved as one authenticated
// stream inside a MessagePack snapshot of format 1:
//
//	{"Format": 1, "Entries": {<chunk>: nil, <chunk>: nil, ...}}
//
// A chunk is a string of its 8-byte number and up to 1 MiB of the sealed
// stream. The frame is there for earlier versions: they read this file at every
// start, also with relationship search off, and do not open a database whose
// file is neither MessagePack nor gob. A snapshot of format 1 is one they accept
// and ignore, so they embed the relationships again.
const (
	sealedRelationshipChunk      = 1 << 20
	sealedRelationshipHead       = "\x82\xa6Format\x01\xa7Entries\xdf" // then the 32-bit chunk count
	sealedRelationshipStringCode = 0xdb                                // string with a 32-bit length
	sealedRelationshipNilCode    = 0xc0
)

// isSealedRelationshipSnapshot reports whether file holds sealed vectors.
func isSealedRelationshipSnapshot(file io.ReaderAt) (bool, error) {
	// Head, count, string code and length, chunk number, envelope magic.
	head := make([]byte, len(sealedRelationshipHead)+4+1+4+8+4)
	n, err := file.ReadAt(head, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	if n < len(head) || string(head[:len(sealedRelationshipHead)]) != sealedRelationshipHead {
		return false, nil
	}
	_, err = storage.SearchCheckpointID(io.NewSectionReader(file, int64(len(head)-4), 64))
	return err == nil, nil
}

// writeRelationshipFile writes the snapshot in the form of its store.
func writeRelationshipFile(file *os.File, snapshot *relationshipVectorsFile, cipher *storage.SearchCheckpointCipher) error {
	if cipher != nil {
		return sealRelationshipSnapshot(file, snapshot, cipher)
	}
	writer := bufio.NewWriterSize(file, 64*1024)
	if err := encodeRelationshipSnapshot(writer, snapshot); err != nil {
		return err
	}
	return writer.Flush()
}

func sealRelationshipSnapshot(file *os.File, snapshot *relationshipVectorsFile, cipher *storage.SearchCheckpointCipher) error {
	frame := &sealedRelationshipWriter{dst: file, chunk: make([]byte, 0, sealedRelationshipChunk)}
	if _, err := file.WriteString(sealedRelationshipHead + "\x00\x00\x00\x00"); err != nil {
		return err
	}
	err := cipher.Seal(frame, func(dst io.Writer) error {
		writer := bufio.NewWriterSize(dst, 64*1024)
		if err := encodeRelationshipSnapshot(writer, snapshot); err != nil {
			return err
		}
		return writer.Flush()
	})
	if err == nil {
		err = frame.flush()
	}
	if err != nil {
		return err
	}
	// The number of chunks is known only now.
	var count [4]byte
	binary.BigEndian.PutUint32(count[:], uint32(frame.count))
	_, err = file.WriteAt(count[:], int64(len(sealedRelationshipHead)))
	return err
}

type sealedRelationshipWriter struct {
	dst   io.Writer
	chunk []byte
	count uint64
}

func (w *sealedRelationshipWriter) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		n := min(len(p), cap(w.chunk)-len(w.chunk))
		w.chunk = append(w.chunk, p[:n]...)
		p = p[n:]
		if len(w.chunk) == cap(w.chunk) {
			if err := w.flush(); err != nil {
				return 0, err
			}
		}
	}
	return written, nil
}

func (w *sealedRelationshipWriter) flush() error {
	if len(w.chunk) == 0 {
		return nil
	}
	if w.count == 1<<32-1 {
		return errors.New("relationship snapshot is too large")
	}
	var head [13]byte
	head[0] = sealedRelationshipStringCode
	binary.BigEndian.PutUint32(head[1:], uint32(8+len(w.chunk)))
	binary.BigEndian.PutUint64(head[5:], w.count)
	for _, part := range [][]byte{head[:], w.chunk, {sealedRelationshipNilCode}} {
		if _, err := w.dst.Write(part); err != nil {
			return err
		}
	}
	w.count++
	w.chunk = w.chunk[:0]
	return nil
}

// openRelationshipSnapshot reads what sealRelationshipSnapshot wrote. Whatever
// was changed in the frame or the stream, or cut off, is an error.
func openRelationshipSnapshot(file *os.File, cipher *storage.SearchCheckpointCipher) (relationshipVectorsFile, error) {
	var stored relationshipVectorsFile
	src := bufio.NewReaderSize(file, 64*1024)
	head := make([]byte, len(sealedRelationshipHead)+4)
	if _, err := io.ReadFull(src, head); err != nil {
		return stored, sealedRelationshipReadError(err)
	}
	if string(head[:len(sealedRelationshipHead)]) != sealedRelationshipHead {
		return stored, storage.ErrSnapshotEncryptionNotEncrypted
	}
	frame := &sealedRelationshipReader{src: src, chunks: uint64(binary.BigEndian.Uint32(head[len(sealedRelationshipHead):]))}
	sealed, err := cipher.Open(frame)
	if err != nil {
		return stored, err
	}
	reader := bufio.NewReaderSize(sealed, 64*1024)
	decoder := msgpack.NewDecoder(reader)
	decoder.DisallowUnknownFields(true)
	if err := decoder.Decode(&stored); err != nil {
		return relationshipVectorsFile{}, err
	}
	if err := cipher.End(reader); err != nil {
		return relationshipVectorsFile{}, err
	}
	if stored.Format != relationshipVectorsFormat {
		return relationshipVectorsFile{}, fmt.Errorf("unsupported relationship snapshot format %d", stored.Format)
	}
	return stored, nil
}

type sealedRelationshipReader struct {
	src     *bufio.Reader
	chunks  uint64
	next    uint64
	pending int
}

func (r *sealedRelationshipReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.pending == 0 {
		if r.next == r.chunks {
			if _, err := r.src.ReadByte(); err == nil {
				return 0, fmt.Errorf("%w: trailing data", storage.ErrSnapshotEncryptionFormat)
			} else {
				return 0, err
			}
		}
		var head [13]byte
		if _, err := io.ReadFull(r.src, head[:]); err != nil {
			return 0, sealedRelationshipReadError(err)
		}
		size := binary.BigEndian.Uint32(head[1:])
		if head[0] != sealedRelationshipStringCode || size <= 8 || size > 8+sealedRelationshipChunk ||
			binary.BigEndian.Uint64(head[5:]) != r.next {
			return 0, fmt.Errorf("%w: invalid chunk %d", storage.ErrSnapshotEncryptionFormat, r.next)
		}
		r.pending = int(size) - 8
		r.next++
	}
	n, err := r.src.Read(p[:min(len(p), r.pending)])
	r.pending -= n
	if err != nil {
		return n, sealedRelationshipReadError(err)
	}
	if r.pending == 0 {
		if code, err := r.src.ReadByte(); err != nil {
			return n, sealedRelationshipReadError(err)
		} else if code != sealedRelationshipNilCode {
			return n, fmt.Errorf("%w: invalid end of chunk %d", storage.ErrSnapshotEncryptionFormat, r.next-1)
		}
	}
	return n, nil
}

func sealedRelationshipReadError(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: the file is cut off", storage.ErrSnapshotEncryptionFormat)
	}
	return err
}
