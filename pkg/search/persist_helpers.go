package search

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
	"github.com/vmihailenco/msgpack/v5"
)

const msgpackSnapshotBufferBytes = 1 << 20

// checkpointStreamDigest hashes checkpoint bytes with bounded working memory.
// Range/format admission belongs to the caller; this helper decodes nothing.
func checkpointStreamDigest(reader io.Reader) (string, int64, error) {
	hash := sha256.New()
	n, err := io.Copy(hash, reader)
	if err != nil {
		return "", n, err
	}
	return hex.EncodeToString(hash.Sum(nil)), n, nil
}

var msgpackSnapshotWriterPool = sync.Pool{
	New: func() any {
		return bufio.NewWriterSize(io.Discard, msgpackSnapshotBufferBytes)
	},
}

// encodeMsgpackBuffered coalesces the encoder's many small writes into large
// sequential writes. This is shared by every large search snapshot format.
func encodeMsgpackBuffered(writer io.Writer, snapshot any) error {
	buffered := msgpackSnapshotWriterPool.Get().(*bufio.Writer)
	buffered.Reset(writer)
	defer func() {
		buffered.Reset(io.Discard)
		msgpackSnapshotWriterPool.Put(buffered)
	}()
	if err := msgpack.NewEncoder(buffered).Encode(snapshot); err != nil {
		return err
	}
	return buffered.Flush()
}

// writeMsgpackSnapshot atomically replaces a snapshot after buffered encoding
// and fsync. An interrupted or failed save leaves the prior snapshot intact.
func writeMsgpackSnapshot(path string, snapshot any) error {
	return writeSearchCheckpoint(path, snapshot, nil)
}

func writeSearchCheckpoint(path string, snapshot any, cipher *storage.SearchCheckpointCipher) error {
	_, err := writeSavedFile(path, func(dst io.Writer) error { return encodeMsgpackBuffered(dst, snapshot) }, cipher, nil)
	return err
}

// writeSavedFile is the one writer of a saved search file: encode's output goes
// to a temporary file, sealed when there is a cipher, is synced and replaces
// path. current, when set, is told the sealed file's identity just before the
// replacement and is undone when that fails. The identity is returned.
func writeSavedFile(path string, encode func(io.Writer) error, cipher *storage.SearchCheckpointCipher, current func(id string) (undo func() error, err error)) (id string, err error) {
	if err := security.EnsureRootedParent(path, 0o755); err != nil {
		return "", err
	}
	tmpPath := path + ".tmp"
	file, err := security.CreateRootedFile(tmpPath, 0o644)
	if err != nil {
		return "", err
	}
	defer func() {
		_ = file.Close()
		_ = security.RemoveRootedPath(tmpPath)
	}()
	if cipher != nil {
		if err = cipher.Seal(file, encode); err == nil {
			id, err = storage.SearchCheckpointID(file.File)
		}
	} else {
		err = encode(file)
	}
	if err != nil {
		return "", err
	}
	if err := file.Sync(); err != nil {
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	if cipher == nil || current == nil {
		return id, security.RenameRootedFile(tmpPath, path)
	}
	undo, err := current(id)
	if err != nil {
		return "", err
	}
	if err := security.RenameRootedFile(tmpPath, path); err != nil {
		return "", errors.Join(err, undo())
	}
	return id, nil
}

// decodeSearchCheckpoint reads what writeSearchCheckpoint wrote. A sealed file
// is read to its authenticated end, so nothing of a cut file is accepted.
func decodeSearchCheckpoint(file *os.File, dst any, cipher *storage.SearchCheckpointCipher) error {
	if cipher == nil {
		return util.DecodeMsgpackFile(file, dst)
	}
	src, err := cipher.Open(file)
	if err != nil {
		return err
	}
	reader := bufio.NewReader(src)
	if err := decodeMsgpackFrom(reader, dst); err != nil {
		return err
	}
	return checkpointEnd(reader)
}

func decodeMsgpackFrom(reader *bufio.Reader, dst any) error {
	return msgpack.NewDecoder(reader).Decode(dst)
}

// writeMsgpackSnapshots writes multiple msgpack snapshots under one directory,
// sealed for their places in the bundle directory they are moved to. It returns
// the identities of sealed files by place.
// Filenames are deterministic (sorted keys) to keep persistence behavior stable.
func writeMsgpackSnapshots(dir, bundle string, snapshots map[string]any, files *savedFiles) (map[string]string, error) {
	if err := security.EnsureRootedParent(filepath.Join(dir, ".snapshot"), 0o755); err != nil {
		return nil, err
	}
	ids := make(map[string]string, len(snapshots))
	names := make([]string, 0, len(snapshots))
	for name := range snapshots {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		final := filepath.Join(bundle, name)
		id, err := writeSavedFile(filepath.Join(dir, name), func(dst io.Writer) error {
			return encodeMsgpackBuffered(dst, snapshots[name])
		}, files.cipherFor(final), nil)
		if err != nil {
			return nil, err
		}
		_, place := savedFilePlace(final)
		ids[place] = id
	}
	return ids, nil
}

// writeMsgpackSnapshotsAtomic swaps a full snapshot bundle into place using
// directory rename operations. This is intended for multipart snapshot sets
// (e.g. codebooks + postings + metadata) that must move together.
func writeMsgpackSnapshotsAtomic(dir string, snapshots map[string]any, files *savedFiles) (resultErr error) {
	parent := filepath.Dir(dir)
	if err := security.EnsureRootedParent(filepath.Join(parent, ".snapshot"), 0o755); err != nil {
		return err
	}
	tmpDir := filepath.Join(parent, fmt.Sprintf(".tmp-%d", time.Now().UnixNano()))
	backupDir := filepath.Join(parent, fmt.Sprintf(".bak-%d", time.Now().UnixNano()))

	ids, err := writeMsgpackSnapshots(tmpDir, dir, snapshots, files)
	if err != nil {
		_ = security.RemoveAllRootedPath(tmpDir)
		return err
	}
	undo, err := files.record(parent, filepath.Base(dir), ids)
	if err != nil {
		_ = security.RemoveAllRootedPath(tmpDir)
		return err
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, undo())
		}
	}()

	if _, err := security.RootedStat(dir); err == nil {
		if err := security.RenameRootedFile(dir, backupDir); err != nil {
			_ = security.RemoveAllRootedPath(tmpDir)
			return err
		}
	}
	if err := security.RenameRootedFile(tmpDir, dir); err != nil {
		_ = security.RenameRootedFile(backupDir, dir)
		_ = security.RemoveAllRootedPath(tmpDir)
		return err
	}
	if _, err := security.RootedStat(backupDir); err == nil {
		_ = security.RemoveAllRootedPath(backupDir)
	}
	return nil
}

// A decoded object alone cannot certify an encrypted stream. A truncated final
// tag or an extra plaintext byte must invalidate the derived checkpoint.
func checkpointEnd(r *bufio.Reader) error {
	_, err := r.ReadByte()
	if err == io.EOF {
		return nil
	}
	if err == nil {
		return storage.ErrSnapshotEncryptionFormat
	}
	return err
}
