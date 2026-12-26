package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const historicalRecoveryBaselinePending = ".historical-recovery-baseline-pending"

// needsSchemaRecoveryBaseline detects an old recovery population before the
// primary store is opened. A durable guard created before a migration
// prevents unsafe rebuilds. A healthy store publishes a fresh
// schema-capable snapshot before it serves traffic.
func needsSchemaRecoveryBaseline(ctx context.Context, dataDir string, key []byte) (bool, error) {
	snapshotDir := filepath.Join(dataDir, "snapshots")
	entries, err := os.ReadDir(snapshotDir)
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		return true, nil
	}
	// Use the same sequence-based selection as the rebuild. File times can
	// change when a store is copied, so they cannot establish this boundary.
	point, err := recoveryPoint(ctx, dataDir, key)
	if err != nil || point.Path == "" {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return true, nil // no eligible complete snapshot
	}
	current, err := storage.SnapshotCarriesSchemaFormat(point.Path, key)
	return err != nil || !current, nil
}

type schemaSnapshotDiscardVisitor struct{}

func (schemaSnapshotDiscardVisitor) VisitNode(ctx context.Context, _ *storage.Node) error {
	return ctx.Err()
}
func (schemaSnapshotDiscardVisitor) VisitEdge(ctx context.Context, _ *storage.Edge) error {
	return ctx.Err()
}
func (schemaSnapshotDiscardVisitor) VisitSchema(ctx context.Context, _ storage.SnapshotSchema) error {
	return ctx.Err()
}

// requireSchemaRecoverySnapshot authenticates the exact candidate that the
// automatic rebuild will use. An older or incomplete file cannot silently
// restore entities without their schema even if another v3 header exists.
func requireSchemaRecoverySnapshot(ctx context.Context, dataDir string, key []byte) error {
	point, err := recoveryPoint(ctx, dataDir, key)
	if err == nil {
		err = point.Refused
	}
	if err == nil && point.Path == "" {
		err = fmt.Errorf("no snapshots found in %s", filepath.Join(dataDir, "snapshots"))
	}
	if err != nil {
		return fmt.Errorf("schema-capable recovery snapshot unavailable: %w", err)
	}
	path := point.Path
	current, err := storage.SnapshotCarriesSchemaFormat(path, key)
	if err != nil {
		return fmt.Errorf("schema-capable recovery snapshot %s unreadable: %w", path, err)
	}
	if !current {
		return fmt.Errorf("schema-capable recovery snapshot unavailable: %s is not NDS2 v3", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := storage.ReadSnapshotWithKey(ctx, file, schemaSnapshotDiscardVisitor{}, key); err != nil {
		return fmt.Errorf("schema-capable recovery snapshot unavailable: %w", err)
	}
	return nil
}

// requireRecoverySchemaSource accepts either the authenticated schema-capable
// snapshot that the rebuild will use or, only when no snapshot candidate
// exists, a complete current journal starting at sequence 1. A present old or
// damaged snapshot is never skipped for a WAL-only rebuild, and historical
// journals that do not carry self-contained schema-bearing records fail
// checkInitialJournal.
func requireRecoverySchemaSource(ctx context.Context, dataDir string, key []byte) error {
	snapshotErr := requireSchemaRecoverySnapshot(ctx, dataDir, key)
	if snapshotErr == nil {
		return nil
	}
	files, err := storage.RecoverySnapshotFiles(filepath.Join(dataDir, "snapshots"))
	if errors.Is(err, os.ErrNotExist) {
		files, err = nil, nil
	}
	if err != nil {
		return errors.Join(snapshotErr, fmt.Errorf("inspect recovery snapshots: %w", err))
	}
	if len(files) != 0 {
		return snapshotErr
	}
	if journalErr := checkInitialJournal(ctx, filepath.Join(dataDir, "wal"), key); journalErr != nil {
		return errors.Join(snapshotErr, fmt.Errorf("complete initial journal unavailable: %w", journalErr))
	}
	return nil
}

func historicalRecoveryBaselinePath(dataDir string) string {
	return filepath.Join(dataDir, historicalRecoveryBaselinePending)
}

func historicalRecoveryBaselineIsPending(dataDir string) (bool, error) {
	if dataDir == "" {
		return false, nil
	}
	path := historicalRecoveryBaselinePath(dataDir)
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("historical recovery baseline marker is not a regular file: %s", path)
	}
	return true, nil
}

// markHistoricalRecoveryBaselinePending is durable before storage migration.
// A crash after migration but before the new snapshot must retry this work.
func markHistoricalRecoveryBaselinePending(dataDir string) error {
	path := historicalRecoveryBaselinePath(dataDir)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if os.IsExist(err) {
		info, statErr := os.Lstat(path)
		if statErr != nil {
			return statErr
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("historical recovery baseline marker is not a regular file: %s", path)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("create historical recovery baseline marker: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync historical recovery baseline marker: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close historical recovery baseline marker: %w", err)
	}
	return storage.SyncDir(dataDir)
}

func completeHistoricalRecoveryBaseline(ctx context.Context, dataDir string, walEngine *storage.WALEngine, needed bool) error {
	path := historicalRecoveryBaselinePath(dataDir)
	pending, err := historicalRecoveryBaselineIsPending(dataDir)
	if err != nil {
		return err
	}
	if !pending && !needed {
		return nil
	}
	if err := walEngine.CreateRecoveryBaseline(ctx, filepath.Join(dataDir, "snapshots")); err != nil {
		if storage.IsStoredBodyDecodeError(err) {
			return recoveryUnavailable(inspectRecoveryStatus(dataDir), fmt.Errorf("cannot publish a complete schema recovery snapshot. Preserve the original directory and restore a complete verified backup into a separate directory. Replaying the journal alone can omit earlier writes, indexes and constraints: %w", err))
		}
		return err
	}
	if !pending {
		return nil
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove historical recovery baseline marker: %w", err)
	}
	return storage.SyncDir(dataDir)
}

// Keep the historical guard even when Badger itself is damaged and cannot
// enter migration. Missing or unreadable files alone do not establish age.
func hasLegacyRecoverySource(ctx context.Context, dir string, key []byte) bool {
	if errors.Is(storage.ValidateWALFormatWithKey(filepath.Join(dir, "wal"), storage.WALValidateCurrent, key), storage.ErrWALUnsupportedVersion) {
		return true
	}
	point, err := recoveryPoint(ctx, dir, key)
	if err != nil || point.Path == "" {
		return false
	}
	current, err := storage.SnapshotCarriesSchemaFormat(point.Path, key)
	return err == nil && !current
}

// A native open need not read every body. After a failed compaction, give
// confirmed structural damage the same guarded recovery as an open failure.
func checkPriorSnapshotFailure(ctx context.Context, dir string, native *storage.BadgerEngine) (*storage.BadgerEngine, error) {
	if err := storage.RecheckSnapshotSource(ctx, native, filepath.Join(dir, "snapshots")); err != nil {
		return nil, errors.Join(err, native.Close())
	}
	return native, nil
}
