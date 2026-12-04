package nornicdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const historicalRecoveryBaselinePending = ".historical-recovery-baseline-pending"

// needsSchemaRecoveryBaseline detects an old recovery population before the
// primary store is opened. If it is corrupt, the pre-existing baseline marker
// makes automatic rebuild fail closed; a healthy store publishes a fresh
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
	selected, err := newestRecoverySnapshotPath(ctx, snapshotDir, key)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return true, nil // no eligible complete snapshot
	}
	current, err := storage.SnapshotCarriesSchemaFormat(selected, key)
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
	path, err := newestRecoverySnapshotPath(ctx, filepath.Join(dataDir, "snapshots"), key)
	if err != nil {
		return fmt.Errorf("schema-capable recovery snapshot unavailable: %w", err)
	}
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

func completeHistoricalRecoveryBaseline(ctx context.Context, dataDir string, walEngine *storage.WALEngine) error {
	path := historicalRecoveryBaselinePath(dataDir)
	pending, err := historicalRecoveryBaselineIsPending(dataDir)
	if err != nil {
		return err
	}
	if !pending {
		return nil
	}
	if err := walEngine.CreateRecoveryBaseline(ctx, filepath.Join(dataDir, "snapshots")); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove historical recovery baseline marker: %w", err)
	}
	return storage.SyncDir(dataDir)
}
