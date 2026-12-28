package storage

import (
	"context"
	"io"
)

// Backup delegates to the wrapped storage engine while preserving the
// namespace view used by query execution. The native Badger backup contains
// the complete physical store, including system and user databases.
func (n *NamespacedEngine) Backup(path string) error {
	if n == nil || n.inner == nil {
		return ErrStorageClosed
	}
	return backupEngine(n.inner, path)
}

// Restore delegates native restore to the wrapped storage engine.
func (n *NamespacedEngine) Restore(path string) error {
	if n == nil || n.inner == nil {
		return ErrStorageClosed
	}
	return restoreEngine(n.inner, path)
}

// Backup takes no share of the mutation barrier. It streams a view that Badger
// has pinned, on a large store for minutes. A snapshot cut waits for every share,
// and while it waits no new write gets one, so a share held that long would stop
// all writes. Backup and cut each read a view of their own and need no order.
// Badger keeps a restore out: it waits for the pinned view, or refuses.
func (w *WALEngine) Backup(path string) error {
	if w == nil || w.engine == nil {
		return ErrStorageClosed
	}
	return backupEngine(w.engine, path)
}

// BackupTo is Backup for a streamed native backup.
func (w *WALEngine) BackupTo(ctx context.Context, dst io.Writer) error {
	if w == nil || w.engine == nil {
		return ErrStorageClosed
	}
	if backup, ok := w.engine.(NativeBackupStreamer); ok {
		return backup.BackupTo(ctx, dst)
	}
	return ErrNotImplemented
}

// Restore holds the WAL mutation barrier while Badger loads the backup.
func (w *WALEngine) Restore(path string) error {
	if w == nil || w.engine == nil {
		return ErrStorageClosed
	}
	if err := w.lockExclusiveMutation(context.Background()); err != nil {
		return err
	}
	defer w.mutationMu.Unlock()
	return restoreEngine(w.engine, path)
}
