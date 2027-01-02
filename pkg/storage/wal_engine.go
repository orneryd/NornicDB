// Package storage provides write-ahead logging for NornicDB durability.
package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/errors/compose"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
)

// logger returns a non-nil *slog.Logger for WALEngine emissions. If the
// wrapped *WAL was constructed without a SlogLogger, a discard logger is
// returned. Calls are O(1); the underlying walLog is set once at NewWAL.
func (w *WALEngine) logger() *slog.Logger {
	if w == nil || w.wal == nil || w.wal.walLog == nil {
		return discardWALSlog()
	}
	return w.wal.walLog
}

// WALEngine wraps a storage engine with write-ahead logging.
//
// Native mutating operations are appended to the WAL before they are applied to
// the wrapped engine. This provides crash recovery via snapshot + replay while
// keeping the underlying Engine implementations simple and fast.
//
// Design notes:
//   - Issued views: statement-owned routers and remote views delegate writes to
//     their participants. A WAL decorator on such a view does not journal its
//     pending operations; the participant retains sole publication authority.
//   - Database routing: WALEngine supports multi-database usage by recording the
//     database/namespace in each WAL entry and by normalizing IDs when needed.
//   - Embedding updates: embedding-only updates are logged using OpUpdateEmbedding,
//     which names the node but not its new embedding. Replay leaves the node
//     without managed embeddings, so it is embedded again.
//   - Auto-compaction: optional snapshots when enough has changed + WAL
//     truncation to prevent unbounded WAL growth.
type WALEngine struct {
	pendingEntityCommits sync.Map
	engine               Engine
	// keyRegistry is engine's PropertyKeyRegistry, nil when it keeps none.
	keyRegistry       PropertyKeyRegistry
	wal               *WAL
	schemaReplication atomic.Pointer[SchemaReplication] // configured by the HA runtime
	// mutationMu joins the snapshot cut and pinned read view to settled
	// mutations. Native snapshot serialization runs outside this barrier.
	mutationMu   trackedRWMutex
	compactionMu trackedRWMutex // serializes snapshot files without holding up entity writes

	// Automatic snapshot and compaction
	snapshotDir    string
	snapshotMu     sync.RWMutex // Protects snapshotTicker and snapshot
	snapshotTicker *time.Ticker
	snapshot       *engineWorker // the running auto-compaction loop, accepted work of work
	// work is the WAL engine's one owner: the auto-compaction loop is its
	// accepted work and Close is its one stop.
	work             lifecycle.WorkLifetime
	lastSnapshotTime atomic.Int64
	totalSnapshots   atomic.Int64
	recovery         RecoverySource // guarded by compactionMu
	damageSnapshots  [2]time.Time   // when a damaged journal last led to a snapshot; guarded by compactionMu
	stoppedUncleanly atomic.Bool    // and no snapshot since
}

// ListNamespaces returns known namespaces from the wrapped engine, if supported.
func (w *WALEngine) ListNamespaces() []string {
	if lister, ok := w.engine.(NamespaceLister); ok {
		return lister.ListNamespaces()
	}
	return nil
}

// IsCurrentTemporalNode delegates current-version checks to the wrapped engine when supported.
func (w *WALEngine) IsCurrentTemporalNode(ctx context.Context, node *Node, asOf time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if provider, ok := w.engine.(TemporalCurrentNodeEngine); ok {
		return provider.IsCurrentTemporalNode(ctx, node, asOf)
	}
	return true, nil
}

// RebuildTemporalIndexes delegates temporal index rebuild to the wrapped engine when supported.
func (w *WALEngine) RebuildTemporalIndexes(ctx context.Context) error {
	if maint, ok := w.engine.(TemporalMaintenanceEngine); ok {
		return maint.RebuildTemporalIndexes(ctx)
	}
	return nil
}

// ConsumeCleanShutdownMarker delegates startup recovery state to storage. After a
// crash the store can hold writes whose journal records never reached the disk,
// so the next snapshot is due whatever the journal says (snapshotDue).
func (w *WALEngine) ConsumeCleanShutdownMarker(ctx context.Context) (bool, error) {
	if provider, ok := w.engine.(StartupMaintenanceStateEngine); ok {
		clean, err := provider.ConsumeCleanShutdownMarker(ctx)
		w.stoppedUncleanly.Store(err == nil && !clean)
		return clean, err
	}
	return false, ErrNotImplemented
}

// MarkCleanShutdown delegates the durable shutdown boundary to storage.
func (w *WALEngine) MarkCleanShutdown(ctx context.Context) error {
	if provider, ok := w.engine.(StartupMaintenanceStateEngine); ok {
		return provider.MarkCleanShutdown(ctx)
	}
	return ErrNotImplemented
}

// PruneTemporalHistory delegates temporal pruning to the wrapped engine when supported.
func (w *WALEngine) PruneTemporalHistory(ctx context.Context, opts TemporalPruneOptions) (int64, error) {
	if maint, ok := w.engine.(TemporalMaintenanceEngine); ok {
		return maint.PruneTemporalHistory(ctx, opts)
	}
	return 0, nil
}

// RebuildMVCCHeads delegates MVCC head rebuild to the wrapped engine when supported.
func (w *WALEngine) RebuildMVCCHeads(ctx context.Context) error {
	if maint, ok := w.engine.(MVCCMaintenanceEngine); ok {
		return maint.RebuildMVCCHeads(ctx)
	}
	return ErrNotImplemented
}

// PruneMVCCVersions delegates MVCC pruning to the wrapped engine when supported.
func (w *WALEngine) PruneMVCCVersions(ctx context.Context, opts MVCCPruneOptions) (int64, error) {
	if maint, ok := w.engine.(MVCCMaintenanceEngine); ok {
		return maint.PruneMVCCVersions(ctx, opts)
	}
	return 0, ErrNotImplemented
}

// GetNodeLatestEffective delegates MVCC latest-effective reads to the wrapped
// engine when supported. Both the capability read and the plain fallback run on
// the caller's context.
func (w *WALEngine) GetNodeLatestEffective(ctx context.Context, id NodeID) (*Node, error) {
	if provider, ok := w.engine.(MVCCLatestEffectiveEngine); ok {
		return provider.GetNodeLatestEffective(ctx, id)
	}
	return w.engine.GetNode(ctx, id)
}

// GetEdgeLatestEffective delegates MVCC latest-effective edge reads to the
// wrapped engine when supported, on the caller's context.
func (w *WALEngine) GetEdgeLatestEffective(ctx context.Context, id EdgeID) (*Edge, error) {
	if provider, ok := w.engine.(MVCCLatestEffectiveEngine); ok {
		return provider.GetEdgeLatestEffective(ctx, id)
	}
	return w.engine.GetEdge(ctx, id)
}

// GetNodeLatestVisible delegates latest-visible node reads when supported.
func (w *WALEngine) GetNodeLatestVisible(ctx context.Context, id NodeID) (*Node, error) {
	if provider, ok := w.engine.(MVCCVisibilityEngine); ok {
		return provider.GetNodeLatestVisible(ctx, id)
	}
	return w.GetNodeLatestEffective(ctx, id)
}

// GetEdgeLatestVisible delegates latest-visible edge reads when supported.
func (w *WALEngine) GetEdgeLatestVisible(ctx context.Context, id EdgeID) (*Edge, error) {
	if provider, ok := w.engine.(MVCCVisibilityEngine); ok {
		return provider.GetEdgeLatestVisible(ctx, id)
	}
	return w.GetEdgeLatestEffective(ctx, id)
}

// GetNodeVisibleAt delegates snapshot-visible node reads when supported.
func (w *WALEngine) GetNodeVisibleAt(ctx context.Context, id NodeID, version MVCCVersion) (*Node, error) {
	if provider, ok := w.engine.(MVCCVisibilityEngine); ok {
		return provider.GetNodeVisibleAt(ctx, id, version)
	}
	return nil, ErrNotImplemented
}

// GetEdgeVisibleAt delegates snapshot-visible edge reads when supported.
func (w *WALEngine) GetEdgeVisibleAt(ctx context.Context, id EdgeID, version MVCCVersion) (*Edge, error) {
	if provider, ok := w.engine.(MVCCVisibilityEngine); ok {
		return provider.GetEdgeVisibleAt(ctx, id, version)
	}
	return nil, ErrNotImplemented
}

// GetNodesByLabelVisibleAt delegates snapshot-visible label queries when supported.
func (w *WALEngine) GetNodesByLabelVisibleAt(ctx context.Context, label string, version MVCCVersion) ([]*Node, error) {
	if provider, ok := w.engine.(MVCCIndexedVisibilityEngine); ok {
		return provider.GetNodesByLabelVisibleAt(ctx, label, version)
	}
	return nil, ErrNotImplemented
}

// ReadAdjacentEdgesVisibleAt delegates one snapshot-visible adjacent-edge
// request when the wrapped engine can answer it.
func (w *WALEngine) ReadAdjacentEdgesVisibleAt(ctx context.Context, request AdjacentEdgeRead, version MVCCVersion) ([]*Edge, error) {
	if provider, ok := w.engine.(MVCCIndexedVisibilityEngine); ok {
		return provider.ReadAdjacentEdgesVisibleAt(ctx, request, version)
	}
	return nil, ErrNotImplemented
}

// GetEdgesByTypeVisibleAt delegates snapshot-visible edge-type queries when supported.
func (w *WALEngine) GetEdgesByTypeVisibleAt(ctx context.Context, edgeType string, version MVCCVersion) ([]*Edge, error) {
	if provider, ok := w.engine.(MVCCIndexedVisibilityEngine); ok {
		return provider.GetEdgesByTypeVisibleAt(ctx, edgeType, version)
	}
	return nil, ErrNotImplemented
}

// RegisterSnapshotReader delegates snapshot-reader registration when supported.
func (w *WALEngine) RegisterSnapshotReader(info SnapshotReaderInfo) func() {
	if lce, ok := w.engine.(MVCCLifecycleEngine); ok {
		return lce.RegisterSnapshotReader(info)
	}
	return func() {}
}

// LifecycleStatus delegates lifecycle status when supported.
func (w *WALEngine) LifecycleStatus() map[string]interface{} {
	if lce, ok := w.engine.(MVCCLifecycleEngine); ok {
		return lce.LifecycleStatus()
	}
	return map[string]interface{}{"enabled": false}
}

// TriggerPruneNow delegates lifecycle prune-now when supported.
func (w *WALEngine) TriggerPruneNow(ctx context.Context) error {
	if lce, ok := w.engine.(interface{ TriggerPruneNow(context.Context) error }); ok {
		return lce.TriggerPruneNow(ctx)
	}
	return nil
}

// PauseLifecycle delegates lifecycle pause when supported.
func (w *WALEngine) PauseLifecycle() {
	if lce, ok := w.engine.(MVCCLifecycleEngine); ok {
		lce.PauseLifecycle()
	}
}

// ResumeLifecycle delegates lifecycle resume when supported.
func (w *WALEngine) ResumeLifecycle() {
	if lce, ok := w.engine.(MVCCLifecycleEngine); ok {
		lce.ResumeLifecycle()
	}
}

// SetLifecycleSchedule delegates lifecycle cadence updates when supported.
func (w *WALEngine) SetLifecycleSchedule(interval time.Duration) error {
	if scheduler, ok := w.engine.(MVCCLifecycleScheduleEngine); ok {
		return scheduler.SetLifecycleSchedule(interval)
	}
	return nil
}

// TopLifecycleDebtKeys delegates lifecycle debt inspection when supported.
func (w *WALEngine) TopLifecycleDebtKeys(limit int) []MVCCLifecycleDebtKey {
	if provider, ok := w.engine.(MVCCLifecycleDebtEngine); ok {
		return provider.TopLifecycleDebtKeys(limit)
	}
	return nil
}

// GetNodeCurrentHead delegates node head lookup when supported, on the caller's
// context.
func (w *WALEngine) GetNodeCurrentHead(ctx context.Context, id NodeID) (MVCCHead, error) {
	if provider, ok := w.engine.(MVCCHeadEngine); ok {
		return provider.GetNodeCurrentHead(ctx, id)
	}
	return MVCCHead{}, ErrNotImplemented
}

// GetEdgeCurrentHead delegates edge head lookup when supported, on the caller's
// context.
func (w *WALEngine) GetEdgeCurrentHead(ctx context.Context, id EdgeID) (MVCCHead, error) {
	if provider, ok := w.engine.(MVCCHeadEngine); ok {
		return provider.GetEdgeCurrentHead(ctx, id)
	}
	return MVCCHead{}, ErrNotImplemented
}

// NewWALEngine creates a WAL-backed storage engine.
func NewWALEngine(engine Engine, wal *WAL) *WALEngine {
	w := &WALEngine{
		mutationMu: trackedRWMutex{crossGoroutine: true},
		engine:     engine,
		wal:        wal,
	}
	w.keyRegistry, _ = engine.(PropertyKeyRegistry)
	// Give write-behind enabled engines the WAL so buffered commits can be
	// logged durably before their ACK (OpBufferedCommit replay on crash).
	if wal != nil {
		if setter, ok := engine.(interface{ SetBufferedCommitWAL(*WAL) }); ok {
			setter.SetBufferedCommitWAL(wal)
		}
		if native, ok := UnwrapEngine(engine).(*BadgerEngine); ok {
			native.schemaWAL = w
		}
	}
	return w
}

// GetInnerEngine returns the wrapped storage engine.
func (w *WALEngine) GetInnerEngine() Engine {
	if w == nil {
		return nil
	}
	return w.engine
}

// RecordMaterializedAccess delegates result-materialization access recording to
// the underlying engine, if supported.
func (w *WALEngine) RecordMaterializedAccess(entityID string) {
	if recorder, ok := w.engine.(interface{ RecordMaterializedAccess(string) }); ok {
		recorder.RecordMaterializedAccess(entityID)
	}
}

// EnableAutoCompaction starts automatic snapshot creation and WAL truncation.
// Every SnapshotInterval it checks whether enough has changed for a new
// snapshot (snapshotDue), and the WAL is truncated after each successful
// snapshot to prevent unbounded growth.
//
// Snapshots are saved to snapshotDir/snapshot-<timestamp>.json
//
// This solves the "WAL grows forever" problem by automatically removing old
// entries that are already captured in snapshots.
//
// Example:
//
//	walEngine.EnableAutoCompaction("data/snapshots")
//	// WAL will now be automatically truncated when a snapshot has covered it
func (w *WALEngine) EnableAutoCompaction(snapshotDir string) error {
	w.snapshotMu.Lock()
	defer w.snapshotMu.Unlock()

	if w.snapshot != nil {
		return fmt.Errorf("wal: auto-compaction already enabled")
	}

	// Create snapshot directory
	if err := os.MkdirAll(snapshotDir, 0755); err != nil {
		return fmt.Errorf("wal: failed to create snapshot directory: %w", err)
	}
	if err := removeInterruptedSnapshotFiles(snapshotDir); err != nil {
		return err
	}

	w.snapshotDir = snapshotDir
	// Reopened journals recover the optional snapshot proof only after its
	// named artifact and sequence have been checked.
	w.wal.activateManagedVectorSnapshot(w.work.Context(), snapshotDir)

	interval := w.wal.config.SnapshotInterval
	if interval <= 0 {
		interval = 1 * time.Hour // Default if not configured
	}

	// Create the ticker BEFORE starting the loop: it reads it under the lock.
	ticker := time.NewTicker(interval)
	loop := startOwnedWorker(&w.work, w.work.Context(), func(ctx context.Context) { w.autoSnapshotLoop(ctx, ticker) })
	if loop == nil {
		ticker.Stop()
		return ErrWALClosed
	}
	w.snapshotTicker = ticker
	w.snapshot = loop
	return nil
}

// DisableAutoCompaction stops automatic snapshot creation and WAL truncation.
// Waits for the auto-compaction goroutine to finish before returning to prevent
// race conditions when the engine is closed.
func (w *WALEngine) DisableAutoCompaction() {
	w.snapshotMu.Lock()
	loop := w.snapshot
	w.snapshot = nil
	if w.snapshotTicker != nil {
		w.snapshotTicker.Stop()
		w.snapshotTicker = nil
	}
	w.snapshotMu.Unlock()

	// Join the loop's actual return outside the lock to avoid deadlock.
	loop.stopAndJoin()
}

// autoSnapshotLoop runs in background, creating periodic snapshots and
// truncating the WAL, until its worker context ends.
func (w *WALEngine) autoSnapshotLoop(ctx context.Context, ticker *time.Ticker) {
	for {
		select {
		case <-ticker.C:
			if err := w.createSnapshotAndCompact(ctx, saveCompactionSnapshot); err != nil {
				// Log error but continue - don't crash on snapshot failure.
				// Pre-bound subsystem=wal logger from the WAL config keeps
				// per-failure emission allocation-free in the steady path.
				w.logger().Warn("wal auto-compaction failed",
					"subsystem", "wal_compaction",
					slog.Any("error", err),
				)
			}
		case <-ctx.Done():
			return
		}
	}
}

// createSnapshotAndCompact creates a snapshot and truncates the WAL.
// The auto-compaction loop calls it with its worker context, rooted at the
// engine owner: the snapshot stops when the owner closes or compaction is
// disabled.
func (w *WALEngine) createSnapshotAndCompact(ctx context.Context, save compactionSnapshotWriter) error {
	return w.createSnapshotAndCompactAt(ctx, save, w.snapshotDir, false)
}

// CreateRecoveryBaseline publishes a fresh snapshot before an upgraded store
// can serve traffic. Historical journals may contain transaction boundaries
// without enough entity images to rebuild the migrated Badger state, so this
// snapshot is required even when no new WAL sequence has been appended and
// automatic compaction is disabled.
func (w *WALEngine) CreateRecoveryBaseline(ctx context.Context, snapshotDir string) error {
	if snapshotDir == "" {
		return fmt.Errorf("wal: recovery baseline requires a snapshot directory")
	}
	if err := os.MkdirAll(snapshotDir, 0755); err != nil {
		return fmt.Errorf("wal: create recovery baseline directory: %w", err)
	}
	defer BeginStartStep(w.logger(), "writing a recovery snapshot of the store", nil, "folder", snapshotDir).End()
	return w.createSnapshotAndCompactAt(ctx, saveCompactionSnapshot, snapshotDir, true)
}

// lockExclusiveMutation serializes recovery cuts with active attempts. A
// parked receipt stays pending until recovery settles it from the journal
// (recoverPendingEntityCommits). While it is pending it must prevent replacing
// the store or truncating its journal without blocking unrelated writes.
// The caller releases mutationMu on success.
func (w *WALEngine) lockExclusiveMutation(ctx context.Context) error {
	if err := w.mutationMu.LockContext(ctx); err != nil {
		return err
	}
	var pending bool
	w.pendingEntityCommits.Range(func(_, _ any) bool {
		pending = true
		return false
	})
	if pending {
		w.mutationMu.Unlock()
		return fmt.Errorf("wal: accepted write awaiting recovery: %w", ErrConflict)
	}
	return nil
}

// admitSnapshotCut admits one snapshot cut and returns with mutationMu held
// for that cut. An accepted entity command whose journal acknowledgement
// failed keeps a pending receipt, and a pending receipt refuses the cut until
// the journal settles it, so the cut recovers those commands first, the way
// an engine restart would. A command recovery cannot settle still refuses the
// cut with ErrConflict, promptly, and the recovery's own failure is reported
// beside that refusal rather than hidden behind it.
func (w *WALEngine) admitSnapshotCut(ctx context.Context) error {
	_, recoveryErr := w.recoverPendingEntityCommits(ctx)
	err := w.lockExclusiveMutation(ctx)
	if err == nil {
		if recoveryErr == nil {
			return nil
		}
		w.mutationMu.Unlock()
		return fmt.Errorf("wal: recover accepted entity commands before snapshot: %w", recoveryErr)
	}
	// Owner shutdown or a sealed journal is terminal regardless of whether
	// cancellation or barrier admission wakes the snapshot.
	if w.work.Closing() || w.wal.work.Closing() {
		return ErrWALClosed
	}
	if recoveryErr != nil {
		return errors.Join(fmt.Errorf("wal: recover accepted entity commands before snapshot: %w", recoveryErr), err)
	}
	return err
}

func (w *WALEngine) createSnapshotAndCompactAt(ctx context.Context, save compactionSnapshotWriter, snapshotDir string, force bool) error {
	if err := w.compactionMu.LockContext(ctx); err != nil {
		if w.work.Closing() || w.wal.work.Closing() {
			return ErrWALClosed
		}
		return err
	}
	defer w.compactionMu.Unlock()
	var point RecoveryPoint
	var pointErr, leftover error
	if !force {
		point, leftover, pointErr = w.checkedPoint(ctx, snapshotDir)
	}
	// Whatever follows, every check settles the parked commands here.
	if err := w.admitSnapshotCut(ctx); err != nil {
		return errors.Join(pointErr, leftover, err)
	}
	mutationLocked := true
	defer func() {
		if mutationLocked {
			w.mutationMu.Unlock()
		}
	}()

	if w.work.Closing() || w.wal.work.Closing() {
		return ErrWALClosed
	}
	if err := checkNativeSnapshotPublication(w.engine); err != nil {
		return err
	}
	if err := removeInterruptedSnapshotFiles(snapshotDir); err != nil {
		return err
	}
	if !force {
		if pointErr != nil {
			return pointErr
		}
		if due, err := w.snapshotDue(ctx, point, leftover); err != nil || !due {
			return errors.Join(leftover, err)
		}
	}
	snapshotSequence, err := w.wal.cutForSnapshot()
	if err != nil {
		return fmt.Errorf("failed to seal the journal for a snapshot: %w", err)
	}
	if err := w.wal.Checkpoint(); err != nil {
		return fmt.Errorf("failed to create snapshot checkpoint: %w", err)
	}

	// Save snapshot with high-resolution timestamp to avoid filename collisions
	// when snapshots happen multiple times within the same second.
	snapshotPath := filepath.Join(snapshotDir, time.Now().Format(autoSnapshotNameLayout))

	// Flush any acknowledged write-behind commits into Badger before the
	// snapshot and WAL truncation. A snapshot must never truncate
	// OpBufferedCommit entries while their data still lives only in the
	// in-memory buffer: the snapshot reads committed Badger state, and the
	// truncation would otherwise delete the only durable copy.
	if flusher, ok := w.engine.(interface{ FlushWriteBehind(context.Context) error }); ok {
		if err := flusher.FlushWriteBehind(ctx); err != nil {
			return fmt.Errorf("failed to flush write-behind before snapshot: %w", err)
		}
	}

	// A healthy reopen serves native files, not the recovery snapshot. Do
	// not replace the journal's coverage until the flushed native cut is
	// durable. Stay under mutation admission so the cut cannot advance.
	if native, ok := w.engine.(interface{ Sync() error }); ok {
		if err := native.Sync(); err != nil {
			return fmt.Errorf("sync native state before snapshot: %w", err)
		}
	}

	source, err := openStoredSnapshotSource(ctx, w.engine)
	if err != nil && !errors.Is(err, errStoredSnapshotUnsupported) {
		return err
	}
	if source != nil {
		defer source.view.Close()
		// The pin fixes every stored entity and sidecar at this cut. File
		// encoding and fsync no longer need to exclude accepted mutations.
		mutationLocked = false
		w.mutationMu.Unlock()
	}
	if err := save(ctx, compactionSnapshot{engine: w.engine, source: source, sequence: snapshotSequence, encryptionKey: w.wal.snapshotKey, encryptionSuite: w.wal.recoverySnapshotEncryptionSuite}, snapshotPath); err != nil {
		return fmt.Errorf("failed to save snapshot: %w", recordSnapshotSourceFailure(snapshotDir, err))
	}

	// The snapshot is the store's recovery point now. The journal before it can
	// go, and so can older snapshots, whether the retirement succeeds or not:
	// failed ones must not pile up copies of the store.
	if w.recovery.SnapshotDir != snapshotDir {
		w.recovery = RecoverySource{SnapshotDir: snapshotDir, JournalDir: w.wal.config.Dir, Key: w.wal.snapshotKey}
	}
	published, err := w.recovery.published(snapshotPath, snapshotSequence)
	if err != nil {
		return fmt.Errorf("failed to save snapshot: %w", err)
	}
	w.stoppedUncleanly.Store(false)
	retireErr := w.retireBehind(ctx, published)
	if err := pruneSnapshots(snapshotDir, w.wal.config, published); err != nil {
		// Log but don't fail the compaction.
		w.logger().Warn("wal snapshot pruning failed",
			"subsystem", "wal_compaction",
			slog.Any("error", err),
		)
	}
	if retireErr != nil {
		return retireErr
	}

	// Update stats
	w.totalSnapshots.Add(1)
	w.lastSnapshotTime.Store(time.Now().UnixNano())

	return nil
}

// GetSnapshotStats returns statistics about automatic snapshots.
func (w *WALEngine) GetSnapshotStats() (totalSnapshots int64, lastSnapshotTime time.Time) {
	total := w.totalSnapshots.Load()
	lastTS := w.lastSnapshotTime.Load()

	var lastTime time.Time
	if lastTS > 0 {
		lastTime = time.Unix(0, lastTS)
	}

	return total, lastTime
}

// LastWriteTime returns the last WAL entry timestamp (best-effort).
func (w *WALEngine) LastWriteTime() time.Time {
	if w == nil || w.wal == nil {
		return time.Time{}
	}
	stats := w.wal.Stats()
	return stats.LastEntryTime
}

// getDatabaseName extracts the database name from the wrapped engine if it's a NamespacedEngine.
func (w *WALEngine) getDatabaseName() string {
	if namespacedEngine, ok := w.engine.(*NamespacedEngine); ok {
		return namespacedEngine.Namespace()
	}
	// Fallback to default if engine is not namespaced
	globalConfig := config.LoadFromEnv()
	dbName := globalConfig.Database.DefaultDatabase
	if dbName == "" {
		return "nornic"
	}
	return dbName
}

func (w *WALEngine) databaseFromNode(node *Node) string {
	if node != nil {
		// A database-scoped Engine exposes local IDs to its callers, including
		// local IDs containing a colon. Resolve its actual physical scope before
		// interpreting an ID as database-qualified.
		if db, _, ok := ParseDatabasePrefix(QualifiedEntityID(w.engine, string(node.ID))); ok {
			return db
		}
	}
	return w.getDatabaseName()
}

func (w *WALEngine) databaseFromEdge(edge *Edge) (string, error) {
	if edge == nil {
		return w.getDatabaseName(), nil
	}

	dbCandidates := make([]string, 0, 3)
	if db, _, ok := ParseDatabasePrefix(string(edge.ID)); ok {
		dbCandidates = append(dbCandidates, db)
	}
	if db, _, ok := ParseDatabasePrefix(string(edge.StartNode)); ok {
		dbCandidates = append(dbCandidates, db)
	}
	if db, _, ok := ParseDatabasePrefix(string(edge.EndNode)); ok {
		dbCandidates = append(dbCandidates, db)
	}

	if len(dbCandidates) == 0 {
		return w.getDatabaseName(), nil
	}

	dbName := dbCandidates[0]
	for _, candidate := range dbCandidates[1:] {
		if candidate != dbName {
			return "", fmt.Errorf("wal: inconsistent database prefixes in edge IDs (id=%q start=%q end=%q)", edge.ID, edge.StartNode, edge.EndNode)
		}
	}
	return dbName, nil
}

func embeddingAuditNodeForWAL(dbName string, node *Node) *Node {
	if node == nil {
		return nil
	}
	// OpUpdateEmbedding names the node whose managed embedding changed; replay
	// uses only its ID (replayEmbeddingOutcome). Copy only fixed scalar
	// outcome fields so vectors, body and chunk texts cannot make either an
	// embedding save or its failure marker exceed the reader/writer frame
	// limit. Keep the node-shaped payload for db.txlog.
	dimensions := 0
	if len(node.ChunkEmbeddings) > 0 {
		dimensions = len(node.ChunkEmbeddings[0])
	}
	return &Node{
		ID: NodeID(StripDatabasePrefix(dbName, string(node.ID))),
		EmbedMeta: map[string]any{
			"chunk_count":          len(node.ChunkEmbeddings),
			"embedding_dimensions": dimensions,
			"has_embedding":        node.EmbedMeta["has_embedding"] == true,
			"embedding_failed":     node.EmbedMeta["embedding_failed"] == true,
		},
	}
}

// UpdateNodeEmbeddingSidecar logs the OpUpdateEmbedding audit record and
// executes the sidecar embedding-only write (embedding key space, never the
// node record) on the wrapped engine. Every production inner engine implements
// EmbeddingSidecarUpdater (compile-time asserted); anything else is an
// invariant violation, reported as an error rather than silently degraded.
func (w *WALEngine) UpdateNodeEmbeddingSidecar(ctx context.Context, node *Node) error {
	return PersistEmbeddingOutcome(ctx, node, func(ctx context.Context) error {
		return w.persistEmbeddingOutcome(ctx, node)
	})
}

func (w *WALEngine) persistEmbeddingOutcome(ctx context.Context, node *Node) error {
	if err := w.mutationMu.RLockContext(ctx); err != nil {
		return err
	}
	defer w.mutationMu.RUnlock()
	sidecar, ok := w.engine.(EmbeddingSidecarUpdater)
	if !ok {
		return fmt.Errorf("storage engine %T does not support embedding sidecar writes", w.engine)
	}
	if !config.IsWALEnabled() {
		return sidecar.UpdateNodeEmbeddingSidecar(ctx, node)
	}
	var anchorErr error
	publication := WithPublicationDecision(ctx, func(_ context.Context, _ PublicationIdentity, action func() error) error {
		// Compose the original semantic decision once. Native preparation and
		// source validation precede this action; cancellation cannot reject the
		// physical action after its journal record was accepted.
		return DecidePublication(ctx, func() error {
			dbName := w.databaseFromNode(node)
			if err := w.wal.AppendWithDatabase(OpUpdateEmbedding, WALNodeData{Node: embeddingAuditNodeForWAL(dbName, node)}, dbName); err != nil {
				return fmt.Errorf("wal: failed to log update_embedding: %w", err)
			}
			if err := action(); err != nil {
				return err
			}
			// The native owner has now published and source-validated node while
			// retaining its entity lock. Journal its acknowledged vector image
			// at this boundary, before an unrelated first edit can need it as a
			// predecessor. Use the same anchor owner as transaction commits.
			if len(node.ChunkEmbeddings) != 0 {
				anchorCtx := context.WithoutCancel(ctx)
				digest, err := managedVectorFingerprint(anchorCtx, node.ChunkEmbeddings)
				if err == nil {
					// Namespaced views hand their caller a local ID while the
					// journal's proof and replay use the physical qualified ID.
					// Keep the source body itself unchanged; the anchor record
					// owner strips only this prefix for the WAL payload.
					source := *node
					qualifiedID := QualifiedEntityID(w.engine, string(node.ID))
					if _, _, qualified := ParseDatabasePrefix(qualifiedID); !qualified {
						qualifiedID = qualifyEntityID(dbName+":", qualifiedID)
					}
					source.ID = NodeID(qualifiedID)
					anchors := w.wal.newManagedVectorAnchorBatch()
					_, err = anchors.anchored(anchorCtx, &source, sha256.Sum256([]byte(source.ID)), digest)
					if err == nil {
						err = anchors.flush(anchorCtx)
					} else {
						anchors.discard()
					}
				}
				// The sidecar commit has already applied. Preserve that outcome
				// and its ordered notification; a failed anchor leaves the audit
				// as the recovery signal and later writes can retry the anchor.
				anchorErr = err
			}
			return nil
		})
	})
	// The native owner supplies the actual outcome; no semantic receipt or
	// recovery-pending promise is synthesized for an embedding attempt.
	if err := sidecar.UpdateNodeEmbeddingSidecar(publication, node); err != nil {
		return err
	}
	if anchorErr != nil {
		return AcceptedOutcome(CommitApplied, "", fmt.Errorf("wal: failed to anchor acknowledged embedding: %w", anchorErr))
	}
	return nil
}

// replayEmbeddingOutcome replays an OpUpdateEmbedding record. The record says
// that the node's managed embedding (chunk vectors and their metadata) was
// replaced at this point, by the embedding worker, an embedding reset or
// "regenerate embeddings", without carrying the new one. Whatever managed
// embedding replay restored for the node before it is therefore older than
// the node's, so it is removed and the node is left to be embedded again. A
// later record that carries the node's vectors restores them. Named vectors
// are not managed and stay.
func replayEmbeddingOutcome(ctx context.Context, engine Engine, entry WALEntry) error {
	if string(entry.Data) == walOversizedAuditOmission {
		return nil // a historical audit that does not name its node
	}
	var data WALNodeData
	if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
		return fmt.Errorf("wal: failed to unmarshal embedding update: %w", err)
	}
	if data.Node == nil {
		return fmt.Errorf("wal: embedding update without a node: %w", ErrInvalidData)
	}
	// A stored read: a node the visibility layer hides is replaced too, as
	// "regenerate embeddings" clears hidden nodes.
	node, err := GetStoredNode(ctx, engine, data.Node.ID)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(node.ChunkEmbeddings) == 0 && len(node.EmbedMeta) == 0 {
		return nil
	}
	node = CopyNode(node)
	node.ChunkEmbeddings = nil
	node.EmbedMeta = nil
	return engine.UpdateNode(ctx, NodeUpdateRequest{After: node, Policy: StoredNodeImages})
}

// ClearAllEmbeddingsForPrefix removes the managed embeddings of every node
// whose ID starts with idPrefix (all nodes when empty), as the wrapped
// engine's ClearAllEmbeddingsForPrefix does, and journals each node's removal
// with the OpUpdateEmbedding record of an embedding reset. Without that
// record a rebuild from an earlier snapshot would restore the removed vectors
// as current. The store appends the record inside that node's transaction,
// under the node's write authority and before its removal
// (BadgerEngine.clearEmbeddingsForPrefix), so the record and the removal it
// describes keep the order the store applied them in against ordinary writes
// of the node.
func (w *WALEngine) ClearAllEmbeddingsForPrefix(idPrefix string) (int, error) {
	clearer, ok := w.engine.(interface {
		clearEmbeddingsForPrefix(string, func(NodeID, func() error) error) (int, error)
	})
	if !ok {
		return 0, fmt.Errorf("storage engine %T does not support clearing embeddings", w.engine)
	}
	return clearer.clearEmbeddingsForPrefix(idPrefix, func(id NodeID, clear func() error) error {
		// Held across the record and the removal, as for an embedding
		// save, so a snapshot holds both or neither.
		if err := w.mutationMu.RLockContext(context.Background()); err != nil {
			return err
		}
		defer w.mutationMu.RUnlock()
		if config.IsWALEnabled() {
			node := &Node{ID: id}
			dbName := w.databaseFromNode(node)
			reset := embeddingAuditNodeForWAL(dbName, node)
			if err := w.wal.AppendWithDatabase(OpUpdateEmbedding, WALNodeData{Node: reset}, dbName); err != nil {
				return fmt.Errorf("wal: failed to log update_embedding: %w", err)
			}
		}
		return clear()
	})
}

// StreamParkedEmbeddingFailures forwards the sidecar failure scan to the
// wrapped engine.
func (w *WALEngine) StreamParkedEmbeddingFailures(ctx context.Context, visit func(nodeID NodeID, meta map[string]any) error) (int, error) {
	if streamer, ok := w.engine.(EmbeddingFailureStreamer); ok {
		return streamer.StreamParkedEmbeddingFailures(ctx, visit)
	}
	return 0, nil
}

// Delegate read operations directly to underlying engine

// GetNode delegates to underlying engine.
func (w *WALEngine) GetNode(ctx context.Context, id NodeID) (*Node, error) {
	return w.engine.GetNode(ctx, id)
}

// GetQueryNode delegates the query-row node read (QueryNodeReader) when the
// wrapped engine supports it, else reads the full node.
func (w *WALEngine) GetQueryNode(ctx context.Context, id NodeID) (*Node, error) {
	if reader, ok := w.engine.(QueryNodeReader); ok {
		return reader.GetQueryNode(ctx, id)
	}
	return w.engine.GetNode(ctx, id)
}

// GetNodeWithoutEmbeddings delegates an embedding-free node read when the
// wrapped engine supports it. The full read fallback preserves compatibility
// for engines that do not expose the optional projection contract.
func (w *WALEngine) GetNodeWithoutEmbeddings(ctx context.Context, id NodeID) (*Node, error) {
	if reader, ok := w.engine.(NodeWithoutEmbeddingsReader); ok {
		return reader.GetNodeWithoutEmbeddings(ctx, id)
	}
	node, err := w.engine.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	return copyNodeForStrippedRead(node, nil), nil
}

// GetEdge delegates to underlying engine.
func (w *WALEngine) GetEdge(ctx context.Context, id EdgeID) (*Edge, error) {
	return w.engine.GetEdge(ctx, id)
}

// GetNodesByLabel delegates to underlying engine.
func (w *WALEngine) GetNodesByLabel(ctx context.Context, label string) ([]*Node, error) {
	return w.engine.GetNodesByLabel(ctx, label)
}

// StreamNodesByLabelProjected delegates projected label scans to the underlying engine.
func (w *WALEngine) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*Node) error) error {
	if reader, ok := w.engine.(ProjectedLabelNodeReader); ok {
		return reader.StreamNodesByLabelProjected(ctx, label, properties, visit)
	}
	return ErrNotImplemented
}

// ForEachNodeIDByLabel delegates label-to-nodeID iteration to the underlying
// engine when available. This keeps LIMIT + label paths fast without forcing
// full node materialization.
func (w *WALEngine) ForEachNodeIDByLabel(ctx context.Context, label string, visit func(NodeID) bool) error {
	if lookup, ok := w.engine.(LabelNodeIDLookupEngine); ok {
		return lookup.ForEachNodeIDByLabel(ctx, label, visit)
	}
	ids, err := NodeIDsByLabel(ctx, w.engine, label, 0)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if visit != nil && !visit(id) {
			return nil
		}
	}
	return nil
}

// GetFirstNodeByLabel delegates to underlying engine.
func (w *WALEngine) GetFirstNodeByLabel(ctx context.Context, label string) (*Node, error) {
	return w.engine.GetFirstNodeByLabel(ctx, label)
}

// GetNodesByLabelInScope delegates a scoped label read (ScopedLabelNodeReader).
func (w *WALEngine) GetNodesByLabelInScope(ctx context.Context, scope, label string) ([]*Node, error) {
	return getNodesByLabelInScope(ctx, w.engine, scope, label)
}

// GetFirstNodeByLabelInScope delegates a scoped first-node read (ScopedLabelNodeReader).
func (w *WALEngine) GetFirstNodeByLabelInScope(ctx context.Context, scope, label string) (*Node, error) {
	return getFirstNodeByLabelInScope(ctx, w.engine, scope, label)
}

// StreamNodesByLabelProjectedInScope delegates a scoped projected label scan (ScopedLabelNodeReader).
func (w *WALEngine) StreamNodesByLabelProjectedInScope(ctx context.Context, scope, label string, properties []string, visit func(*Node) error) error {
	return streamNodesByLabelProjectedInScope(ctx, w.engine, scope, label, properties, visit)
}

// GetNodesByLabelVisibleAtInScope delegates a scoped snapshot label read (ScopedLabelNodeReader).
func (w *WALEngine) GetNodesByLabelVisibleAtInScope(ctx context.Context, scope, label string, version MVCCVersion) ([]*Node, error) {
	return getNodesByLabelVisibleAtInScope(ctx, w.engine, scope, label, version)
}

// BatchGetNodes delegates to underlying engine.
func (w *WALEngine) BatchGetNodes(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error) {
	return w.engine.BatchGetNodes(ctx, ids)
}

// BatchGetNodesWithoutEmbeddings forwards a batched embedding-free read
// without materializing vectors in the WAL wrapper.
func (w *WALEngine) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error) {
	reader, ok := w.engine.(BatchNodeWithoutEmbeddingsReader)
	if !ok {
		return nil, ErrNotImplemented
	}
	return reader.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

// BatchGetNodesWithoutEmbeddingsSupported reports the wrapped engine's real
// capability rather than the presence of this forwarding method.
func (w *WALEngine) BatchGetNodesWithoutEmbeddingsSupported() bool {
	return batchNodeWithoutEmbeddingsSupported(w.engine)
}

// ReadAdjacentEdges delegates to the underlying engine. WAL writes are never
// reflected in reads (it only logs), so a forwarded request sees the same data.
func (w *WALEngine) ReadAdjacentEdges(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error) {
	return w.engine.ReadAdjacentEdges(ctx, request)
}

// GetEdgeBetween delegates to underlying engine.
func (w *WALEngine) GetEdgeBetween(ctx context.Context, startID, endID NodeID, edgeType string) (*Edge, error) {
	return w.engine.GetEdgeBetween(ctx, startID, endID, edgeType)
}

// AllNodes delegates to underlying engine.
func (w *WALEngine) AllNodes(ctx context.Context) ([]*Node, error) {
	return w.engine.AllNodes(ctx)
}

// AllEdges delegates to underlying engine.
func (w *WALEngine) AllEdges(ctx context.Context) ([]*Edge, error) {
	return w.engine.AllEdges(ctx)
}

// GetEdgesByType delegates to underlying engine.
func (w *WALEngine) GetEdgesByType(ctx context.Context, edgeType string) ([]*Edge, error) {
	return w.engine.GetEdgesByType(ctx, edgeType)
}

// GetInDegree delegates to underlying engine.
func (w *WALEngine) GetInDegree(ctx context.Context, nodeID NodeID) (int, error) {
	return w.engine.GetInDegree(ctx, nodeID)
}

// GetOutDegree delegates to underlying engine.
func (w *WALEngine) GetOutDegree(ctx context.Context, nodeID NodeID) (int, error) {
	return w.engine.GetOutDegree(ctx, nodeID)
}

// GetSchema delegates to underlying engine.
func (w *WALEngine) GetSchema() *SchemaManager {
	return w.engine.GetSchema()
}

// GetSchemaForNamespace implements NamespaceSchemaProvider when the underlying engine supports it.
func (w *WALEngine) GetSchemaForNamespace(namespace string) *SchemaManager {
	if p, ok := w.engine.(NamespaceSchemaProvider); ok {
		return p.GetSchemaForNamespace(namespace)
	}
	return w.engine.GetSchema()
}

// NodeCount delegates to underlying engine.
func (w *WALEngine) NodeCount(ctx context.Context) (int64, error) {
	return w.engine.NodeCount(ctx)
}

// NodeCountByPrefix counts the nodes whose ID begins with prefix: the prefix
// counter, the streaming enumeration and the whole-collection read are the same
// three sources for nodes and edges, and countByPrefix chooses among them once.
func (w *WALEngine) NodeCountByPrefix(ctx context.Context, prefix string) (int64, error) {
	return w.countByPrefix(ctx, prefix, countPrefixNodes)
}

// NodeCountByLabel preserves the caller context through counter or scan dispatch.
func (w *WALEngine) NodeCountByLabel(ctx context.Context, label string) (int64, error) {
	if stats, ok := w.engine.(LabelStatsEngine); ok {
		return stats.NodeCountByLabel(ctx, label)
	}
	nodes, err := w.engine.GetNodesByLabel(ctx, label)
	if err != nil {
		return 0, err
	}
	return int64(len(nodes)), nil
}

// EdgeCountByType delegates to the inner engine's per-type counter
// (issue #638). No edge materialization on this path.
func (w *WALEngine) EdgeCountByType(ctx context.Context, edgeType string) (int64, error) {
	return w.engine.EdgeCountByType(ctx, edgeType)
}

func (w *WALEngine) EdgeCountByStartLabel(ctx context.Context, label, edgeType string) (int64, error) {
	return w.engine.EdgeCountByStartLabel(ctx, label, edgeType)
}

func (w *WALEngine) EdgeCountByEndLabel(ctx context.Context, label, edgeType string) (int64, error) {
	return w.engine.EdgeCountByEndLabel(ctx, label, edgeType)
}

// NotePropertyKeysInNamespace forwards to the wrapped engine
// (PropertyKeyRegistry); the WAL applies each write to it as it logs it.
func (w *WALEngine) NotePropertyKeysInNamespace(namespace string, properties map[string]interface{}) {
	if w.keyRegistry != nil {
		w.keyRegistry.NotePropertyKeysInNamespace(namespace, properties)
	}
}

// PropertyKeyKnownInNamespace forwards the property-key lookup
// (PropertyKeyRegistry).
func (w *WALEngine) PropertyKeyKnownInNamespace(namespace, name string) bool {
	return w.keyRegistry != nil && w.keyRegistry.PropertyKeyKnownInNamespace(namespace, name)
}

func (w *WALEngine) NodeCountByLabelInNamespace(ctx context.Context, namespace, label string) (int64, error) {
	return namespaceLabelCount(ctx, w.engine, namespace, label)
}

// ReadCountStore forwards a count-store read to the inner engine, where the
// counters and the visibility proof live, so the answer is one consistent read.
func (w *WALEngine) ReadCountStore(ctx context.Context, request CountStoreReadRequest) (CountStoreRead, error) {
	if reader, ok := w.engine.(CountStoreReadEngine); ok {
		return reader.ReadCountStore(ctx, request)
	}
	return CountStoreRead{}, nil
}

// EdgeCount delegates to underlying engine.
func (w *WALEngine) EdgeCount(ctx context.Context) (int64, error) {
	return w.engine.EdgeCount(ctx)
}

// EdgeCountByPrefix is NodeCountByPrefix for relationships.
func (w *WALEngine) EdgeCountByPrefix(ctx context.Context, prefix string) (int64, error) {
	return w.countByPrefix(ctx, prefix, countPrefixEdges)
}

// prefixCountKind selects the collection a prefix count covers.
type prefixCountKind uint8

const (
	countPrefixNodes prefixCountKind = iota
	countPrefixEdges
)

// countByPrefix counts the records whose ID begins with prefix through the
// cheapest capability the wrapped engine offers: its prefix counter, else its
// streaming enumeration, else a whole-collection read. ctx is the caller's count
// context: the counter read, the streamed enumeration and the whole-collection
// read all run on it, so a canceled request reports its own error instead of a
// total. A streaming read that fails returns the count it reached together with
// its own error; a whole-collection read that fails returns no count.
func (w *WALEngine) countByPrefix(ctx context.Context, prefix string, kind prefixCountKind) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if stats, ok := w.engine.(PrefixStatsEngine); ok {
		if kind == countPrefixEdges {
			return stats.EdgeCountByPrefix(ctx, prefix)
		}
		return stats.NodeCountByPrefix(ctx, prefix)
	}

	// Correctness fallback (slower).
	if streamer, ok := ResolveStreamingEngine(w.engine); ok {
		var count int64
		var err error
		if kind == countPrefixEdges {
			err = streamer.StreamEdges(ctx, func(edge *Edge) error {
				if strings.HasPrefix(string(edge.ID), prefix) {
					count++
				}
				return nil
			})
		} else {
			err = streamer.StreamNodes(ctx, func(node *Node) error {
				if strings.HasPrefix(string(node.ID), prefix) {
					count++
				}
				return nil
			})
		}
		return count, err
	}

	if kind == countPrefixEdges {
		edges, err := w.engine.AllEdges(ctx)
		if err != nil {
			return 0, err
		}
		return countWithPrefix(edges, prefix, func(edge *Edge) string { return string(edge.ID) }), nil
	}
	nodes, err := w.engine.AllNodes(ctx)
	if err != nil {
		return 0, err
	}
	return countWithPrefix(nodes, prefix, func(node *Node) string { return string(node.ID) }), nil
}

// countWithPrefix counts the records whose ID begins with prefix.
func countWithPrefix[T any](records []T, prefix string, idOf func(T) string) int64 {
	var count int64
	for _, record := range records {
		if strings.HasPrefix(idOf(record), prefix) {
			count++
		}
	}
	return count
}

// Close closes both the WAL and underlying engine.
func (w *WALEngine) Close() error {
	// The first caller's stop signal runs as accepted work, so retirement
	// cannot overtake it; every caller joins the same stop and outcome.
	if w.work.Enter() {
		if w.work.CloseAdmission() {
			w.signalStop()
		}
		w.work.Leave()
	}
	oracle, _ := nativePublicationOracle(w.engine)
	w.work.BeginStop(func() error {
		err := w.engine.Close()
		if oracle != nil {
			return compose.Outcomes(err, oracle.failure())
		}
		return err
	})
	return w.work.JoinStopped()
}

// signalStop seals the WAL and drains registered native frames. Registration
// uses the same WAL mutex, so no pending frame can appear after this cut. A
// snapshot loop waiting behind an accepted mutation lease is released here;
// the owner's stop then cancels it and joins its return before the engine
// underneath closes.
func (w *WALEngine) signalStop() {
	w.work.RecordError("", w.wal.Close())
	w.pendingEntityCommits.Range(func(_, value any) bool {
		accepted := value.(*walAcceptedEntityCommit)
		accepted.releaseMutation()
		// Author: NOR-288 lane (Codex), 2026-10-27. Closing staging cannot
		// certify rejection of a command already recorded in this WAL; its
		// accepted owner releases its staging and keeps it pending.
		accepted.handle.Close(accepted.resolve, ErrStorageClosed)
		return true
	})
	w.DisableAutoCompaction()
}

// GetWAL returns the underlying WAL for direct access.
func (w *WALEngine) GetWAL() *WAL {
	return w.wal
}

// FindNodeNeedingEmbedding delegates to underlying engine if it supports it.
func (w *WALEngine) FindNodeNeedingEmbedding(ctx context.Context) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if finder, ok := w.engine.(interface {
		FindNodeNeedingEmbedding(context.Context) (*Node, error)
	}); ok {
		return finder.FindNodeNeedingEmbedding(ctx)
	}
	return nil, nil
}

// RefreshPendingEmbeddingsIndex delegates to underlying engine if it supports it.
func (w *WALEngine) RefreshPendingEmbeddingsIndex() int {
	if mgr, ok := w.engine.(interface{ RefreshPendingEmbeddingsIndex() int }); ok {
		return mgr.RefreshPendingEmbeddingsIndex()
	}
	return 0
}

// MarkNodeEmbedded delegates to underlying engine if it supports it.
func (w *WALEngine) MarkNodeEmbedded(nodeID NodeID) {
	if mgr, ok := w.engine.(interface{ MarkNodeEmbedded(NodeID) }); ok {
		mgr.MarkNodeEmbedded(nodeID)
	}
}

// AddToPendingEmbeddings delegates to underlying engine if it supports it.
func (w *WALEngine) AddToPendingEmbeddings(nodeID NodeID) {
	if mgr, ok := w.engine.(interface{ AddToPendingEmbeddings(NodeID) }); ok {
		mgr.AddToPendingEmbeddings(nodeID)
	}
}

// PendingEmbeddingsCount delegates to underlying engine if it supports it.
func (w *WALEngine) PendingEmbeddingsCount() int {
	if mgr, ok := w.engine.(interface{ PendingEmbeddingsCount() int }); ok {
		return mgr.PendingEmbeddingsCount()
	}
	return 0
}

// IterateNodes delegates to underlying engine if it supports streaming iteration.
func (w *WALEngine) IterateNodes(fn func(*Node) bool) error {
	if iterator, ok := w.engine.(interface{ IterateNodes(func(*Node) bool) error }); ok {
		return iterator.IterateNodes(fn)
	}
	return fmt.Errorf("underlying engine does not support IterateNodes")
}

// ============================================================================
// StreamingEngine Implementation
// ============================================================================

// StreamNodes implements StreamingEngine.StreamNodes by delegating to the underlying engine.
// StreamNodesWithOptions streams nodes through the options-driven kernel.
// The kernel is part of the Engine contract, so the delegation is direct.
func (w *WALEngine) StreamNodesWithOptions(ctx context.Context, opts StreamNodesOptions, fn func(node *Node) error) error {
	return w.engine.StreamNodesWithOptions(ctx, opts, fn)
}

func (w *WALEngine) StreamNodes(ctx context.Context, fn func(node *Node) error) error {
	return w.StreamNodesWithOptions(ctx, fullNodeStreamOptions(""), fn)
}

// StreamNodesWithoutEmbeddings preserves embedding-free snapshot scans through
// the WAL decorator.
func (w *WALEngine) StreamNodesWithoutEmbeddings(ctx context.Context, fn func(node *Node) error) error {
	return w.StreamNodesWithOptions(ctx, StreamNodesOptions{}, fn)
}

// StreamNodesByPrefix implements PrefixStreamingEngine by delegating prefix-scoped
// iteration to the wrapped engine when available. This preserves namespace-aware
// early termination behavior for MATCH ... LIMIT hot paths.
func (w *WALEngine) StreamNodesByPrefix(ctx context.Context, prefix string, fn func(node *Node) error) error {
	return w.StreamNodesWithOptions(ctx, fullNodeStreamOptions(prefix), fn)
}

// StreamNodesByPrefixProjected preserves embedding-free projected scans
// through the WAL decorator.
func (w *WALEngine) StreamNodesByPrefixProjected(ctx context.Context, prefix string, properties []string, fn func(node *Node) error) error {
	if properties == nil {
		return w.StreamNodesByPrefix(ctx, prefix, fn)
	}
	return w.StreamNodesWithOptions(ctx, StreamNodesOptions{Prefix: prefix, Projection: properties}, fn)
}

// StreamNodesByPrefixWithoutEmbeddings preserves lightweight scans through
// the WAL decorator.
func (w *WALEngine) StreamNodesByPrefixWithoutEmbeddings(ctx context.Context, prefix string, fn func(node *Node) error) error {
	return w.StreamNodesWithOptions(ctx, StreamNodesOptions{Prefix: prefix, Projection: []string{}, StripEmbeddings: true}, fn)
}

// StreamEdges implements StreamingEngine.StreamEdges by delegating to the underlying engine.
func (w *WALEngine) StreamEdges(ctx context.Context, fn func(edge *Edge) error) error {
	if streamer, ok := ResolveStreamingEngine(w.engine); ok {
		return streamer.StreamEdges(ctx, fn)
	}
	// Fallback: load all edges
	edges, err := w.engine.AllEdges(ctx)
	if err != nil {
		return err
	}
	for _, edge := range edges {
		if err := fn(edge); err != nil {
			if err == ErrIterationStopped {
				return nil
			}
			return err
		}
	}
	return nil
}

// StreamNodeChunks implements StreamingEngine.StreamNodeChunks by delegating to the underlying engine.
func (w *WALEngine) StreamNodeChunks(ctx context.Context, chunkSize int, fn func(nodes []*Node) error) error {
	if streamer, ok := ResolveStreamingEngine(w.engine); ok {
		return streamer.StreamNodeChunks(ctx, chunkSize, fn)
	}
	// Fallback: use StreamNodes to build chunks
	chunk := make([]*Node, 0, chunkSize)
	err := w.StreamNodes(ctx, func(node *Node) error {
		chunk = append(chunk, node)
		if len(chunk) >= chunkSize {
			if err := fn(chunk); err != nil {
				return err
			}
			chunk = make([]*Node, 0, chunkSize)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(chunk) > 0 {
		return fn(chunk)
	}
	return nil
}

// DeleteByPrefix uses the WAL owner's lifetime for the context-free Engine
// contract. Calls with an existing request or accepted-work lifetime should
// use DeleteByPrefixContext instead.
func (w *WALEngine) DeleteByPrefix(prefix string) (nodesDeleted int64, edgesDeleted int64, err error) {
	return w.DeleteByPrefixContext(w.work.Context(), prefix)
}

// DeleteByPrefixContext admits a native namespace retirement before taking its
// lifecycle barrier, so its final tombstone and WAL record share one commit.
// The context also bounds waits on the fallback mutation barrier.
func (w *WALEngine) DeleteByPrefixContext(ctx context.Context, prefix string) (nodesDeleted int64, edgesDeleted int64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if !w.work.Enter() {
		return 0, 0, ErrStorageClosed
	}
	defer w.work.Leave()
	if _, whole := wholeNamespaceFromPrefix(prefix); whole {
		if native, ok := w.engine.(interface {
			deleteByPrefixContext(context.Context, string) (int64, int64, error)
		}); ok {
			selected, admission, err := w.beginNativeMutation(ctx)
			if err != nil {
				return 0, 0, err
			}
			defer w.finishNativeMutation(admission)
			return native.deleteByPrefixContext(selected, prefix)
		}
	}
	if err := w.mutationMu.RLockContext(ctx); err != nil {
		if w.work.Context().Err() != nil {
			return 0, 0, ErrStorageClosed
		}
		return 0, 0, err
	}
	defer w.mutationMu.RUnlock()
	// Partial-prefix deletions must dispatch through the wrapped Engine. A
	// concrete Badger shortcut would bypass wrapper admission and behavior.
	return w.engine.DeleteByPrefix(prefix)
}

// Verify WALEngine implements Engine interface
var _ Engine = (*WALEngine)(nil)

// Verify WALEngine implements StreamingEngine interface
var _ StreamingEngine = (*WALEngine)(nil)

// Verify WALEngine implements PrefixStreamingEngine interface
var _ PrefixStreamingEngine = (*WALEngine)(nil)
