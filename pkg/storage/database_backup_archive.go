package storage

import (
	"archive/zip"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/orneryd/nornicdb/pkg/security"
)

const backupArchivePrefix = "nornicdb-backup-v1/"
const backupSharedMember = backupArchivePrefix + "root.badger"
const backupArchiveMagic = "NORNICDB-BACKUP\n"

// The original sealed archive authenticated each member, but not its ZIP headers.
// V2 also authenticates the archive bytes and uses a distinct member identity
// so removing the trailer cannot turn a new backup into a legacy backup.
const sealedBackupArchiveV2 = "NORNICDB-SEALV2\n"

const backupArchiveEncryptedSource = "encrypted-source"

// ErrOfflineDatabaseRestore identifies a restore that requires a new data directory.
var ErrOfflineDatabaseRestore = errors.New("restore this backup into a new data directory with nornicdb-admin database restore")

// WriteDatabaseBackupArchive writes a versioned collection of native Badger
// streams. The empty key identifies the root, which includes the catalog and
// all shared databases. Other keys are the catalog's physical store IDs.
func WriteDatabaseBackupArchive(ctx context.Context, path string, stores map[string]Engine) error {
	return WriteDatabaseBackupArchiveWithKey(ctx, path, stores, nil)
}

// WriteDatabaseBackupArchiveWithKey optionally seals each store stream with
// the supplied independent backup key. Archive member identifiers are visible.
func WriteDatabaseBackupArchiveWithKey(ctx context.Context, path string, stores map[string]Engine, key []byte) error {
	if stores[""] == nil {
		return fmt.Errorf("database backup has no root store: %w", ErrInvalidData)
	}
	return writeDatabaseBackupFile(ctx, path, func(file io.Writer) error {
		return writeDatabaseBackupMembers(ctx, file, stores, key)
	})
}

// NativeBackupStreamer writes a complete native storage snapshot.
type NativeBackupStreamer interface {
	BackupTo(context.Context, io.Writer) error
}

// WriteNativeDatabaseBackup publishes one native stream in the single-store format.
func WriteNativeDatabaseBackup(ctx context.Context, path string, store NativeBackupStreamer) error {
	return WriteNativeDatabaseBackupWithKey(ctx, path, store, nil)
}

// WriteNativeDatabaseBackupWithKey publishes a single native backup. With a
// key, it encrypts before any database content reaches the temporary file.
func WriteNativeDatabaseBackupWithKey(ctx context.Context, path string, store NativeBackupStreamer, key []byte) error {
	return writeDatabaseBackupFile(ctx, path, func(file io.Writer) error {
		if len(key) == 0 {
			return store.BackupTo(ctx, file)
		}
		if _, err := io.WriteString(file, sealedNativeBackupMagic); err != nil {
			return err
		}
		return writeSealedBackup(file, key, "native", func(writer io.Writer) error {
			return store.BackupTo(ctx, writer)
		})
	})
}

func writeDatabaseBackupFile(ctx context.Context, path string, write func(io.Writer) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path, err := security.AbsCanonicalFilePath(path)
	if err != nil {
		return err
	}
	temporary := filepath.Join(filepath.Dir(path), ".nornicdb-backup-"+uuid.NewString())
	file, err := security.OpenRootedFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer security.RemoveRootedPath(temporary)
	if err := write(file); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := errors.Join(file.Sync(), file.Close(), ctx.Err()); err != nil {
		return err
	}
	if err := security.RenameRootedFile(temporary, path); err != nil {
		return err
	}
	return SyncDir(filepath.Dir(path))
}

func writeDatabaseBackupMembers(ctx context.Context, file io.Writer, stores map[string]Engine, key []byte) error {
	magic := backupArchiveMagic
	if len(key) != 0 {
		magic = sealedBackupArchiveV2
	}
	if _, err := io.WriteString(file, magic); err != nil {
		return err
	}
	var archiveID [32]byte
	if len(key) != 0 {
		if _, err := rand.Read(archiveID[:]); err != nil {
			return err
		}
		if _, err := file.Write(archiveID[:]); err != nil {
			return err
		}
	}
	zipOutput := file
	var digest hash.Hash
	if len(key) != 0 {
		digest = sha256.New()
		zipOutput = io.MultiWriter(file, digest)
	}
	archive := zip.NewWriter(zipOutput)
	var comment string
	if root, ok := UnwrapEngine(stores[""]).(*BadgerEngine); ok && root.encryptedStorage() {
		comment = backupArchiveEncryptedSource
		if err := archive.SetComment(comment); err != nil {
			return errors.Join(err, archive.Close())
		}
	}
	ids := slices.Sorted(maps.Keys(stores)) // the root is ""
	members := make([]Engine, len(ids))
	for i, id := range ids {
		members[i] = stores[id]
	}
	views, err := takeDatabaseBackupMoment(ctx, members)
	if err != nil {
		return errors.Join(err, archive.Close())
	}
	defer views.release()
	for i, id := range ids {
		if err = ctx.Err(); err != nil {
			break
		}
		name, nameErr := backupMemberName(id)
		if nameErr != nil {
			err = nameErr
			break
		}
		writer, createErr := archive.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
		if createErr != nil {
			err = createErr
			break
		}
		write := func(dst io.Writer) error { return views[i].writeTo(ctx, dst) }
		var backupErr error
		if len(key) == 0 {
			backupErr = write(writer)
		} else {
			backupErr = writeSealedBackup(writer, key, backupMemberIdentity(magic, archiveID, comment, name), write)
		}
		if backupErr != nil {
			err = fmt.Errorf("backing up %s: %w", name, backupErr)
			break
		}
		views[i].release() // the store may drop the old versions now
	}
	if err = errors.Join(err, archive.Close()); err != nil || digest == nil {
		return err
	}
	_, err = file.Write(backupArchiveTag(key, archiveID, digest.Sum(nil)))
	return err
}

func backupMemberIdentity(magic string, id [32]byte, comment, name string) string {
	prefix := ""
	if magic == sealedBackupArchiveV2 {
		prefix = sealedBackupArchiveV2
	}
	return prefix + string(id[:]) + comment + "\x00" + name
}

func backupArchiveTag(key []byte, id [32]byte, digest []byte) []byte {
	// Separate the archive MAC from the per-member key derivation domain.
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, sealedBackupArchiveV2)
	_, _ = mac.Write(id[:])
	_, _ = mac.Write(digest)
	return mac.Sum(nil)
}

// DatabaseBackupArchive holds native streams keyed by physical store ID.
// The empty ID identifies the root store.
type DatabaseBackupArchive struct {
	Stores             map[string]*zip.File
	RequiresEncryption bool
	Sealed             bool
	archiveID          [32]byte
	comment            string
	magic              string
	verify             func([]byte) error
}

// OpenMember opens and authenticates a store stream with its archive identity.
func (archive *DatabaseBackupArchive) OpenMember(id string, key []byte) (io.ReadCloser, error) {
	member := archive.Stores[id]
	if member == nil {
		return nil, fmt.Errorf("database backup member %q is missing: %w", id, ErrInvalidData)
	}
	if archive.verify != nil {
		if err := archive.verify(key); err != nil {
			return nil, err
		}
	}
	source, err := member.Open()
	if err != nil || !archive.Sealed {
		return source, err
	}
	decrypted, err := openSealedBackup(source, key, backupMemberIdentity(archive.magic, archive.archiveID, archive.comment, member.Name))
	if err != nil {
		return nil, errors.Join(err, source.Close())
	}
	return backupReadCloser{Reader: decrypted, Closer: source}, nil
}

type backupReadCloser struct {
	io.Reader
	io.Closer
}

// ReadDatabaseBackupArchive opens the archive. A nil result identifies a legacy file.
func ReadDatabaseBackupArchive(file *os.File) (*DatabaseBackupArchive, error) {
	var header [len(backupArchiveMagic)]byte
	if _, err := file.ReadAt(header[:], 0); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, err
	}
	magic := string(header[:])
	sealed := magic == sealedBackupArchiveMagic || magic == sealedBackupArchiveV2
	if !sealed && string(header[:]) != backupArchiveMagic {
		return nil, nil
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	offset := int64(len(header))
	var archiveID [32]byte
	if sealed {
		if _, err := file.ReadAt(archiveID[:], offset); err != nil {
			return nil, err
		}
		offset += int64(len(archiveID))
	}
	size := info.Size() - offset
	var verify func([]byte) error
	if magic == sealedBackupArchiveV2 {
		size -= sha256.Size
		if size <= 0 {
			return nil, ErrInvalidData
		}
		var tag [sha256.Size]byte
		if _, err := file.ReadAt(tag[:], offset+size); err != nil {
			return nil, err
		}
		// A restore opens each store separately. Read the ZIP once, without
		// caching the backup key or poisoning retries after a wrong key.
		digest := sync.OnceValues(func() ([]byte, error) {
			h := sha256.New()
			if _, err := io.CopyN(h, io.NewSectionReader(file, offset, size), size); err != nil {
				return nil, err
			}
			return h.Sum(nil), nil
		})
		verify = func(key []byte) error {
			if len(key) != 32 {
				return ErrBackupEncryptionKey
			}
			sum, err := digest()
			if err != nil {
				return err
			}
			expected := backupArchiveTag(key, archiveID, sum)
			if !hmac.Equal(tag[:], expected) {
				return fmt.Errorf("database backup archive authentication failed: %w", ErrInvalidData)
			}
			return nil
		}
	}
	archive, err := zip.NewReader(io.NewSectionReader(file, offset, size), size)
	if err != nil {
		return nil, err
	}
	stores := make(map[string]*zip.File, len(archive.File))
	for _, member := range archive.File {
		id := ""
		if member.Name != backupSharedMember {
			id = strings.TrimSuffix(strings.TrimPrefix(member.Name, backupArchivePrefix), ".badger")
		}
		name, err := backupMemberName(id)
		if err != nil || name != member.Name || stores[id] != nil || !member.Mode().IsRegular() {
			return nil, fmt.Errorf("invalid database backup member %q: %w", member.Name, ErrInvalidData)
		}
		stores[id] = member
	}
	if stores[""] == nil {
		return nil, fmt.Errorf("database backup is missing the root store: %w", ErrInvalidData)
	}
	return &DatabaseBackupArchive{Stores: stores, RequiresEncryption: archive.Comment == backupArchiveEncryptedSource, Sealed: sealed, archiveID: archiveID, comment: archive.Comment, magic: magic, verify: verify}, nil
}

func (b *BadgerEngine) encryptedStorage() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.db != nil && len(b.db.Opts().EncryptionKey) != 0
}

func backupMemberName(id string) (string, error) {
	if id == "" {
		return backupSharedMember, nil
	}
	if _, err := PreparedDatabaseDirectory("", id); err != nil {
		return "", err
	}
	return backupArchivePrefix + id + ".badger", nil
}
