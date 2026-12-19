package nornicdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// RecoveryPhase identifies the current corruption-recovery step.
type RecoveryPhase string

const (
	RecoveryPhaseInspect  RecoveryPhase = "inspect"
	RecoveryPhasePreserve RecoveryPhase = "preserve"
	RecoveryPhaseOpen     RecoveryPhase = "open_destination"
	RecoveryPhaseReplay   RecoveryPhase = "replay"
	RecoveryPhaseComplete RecoveryPhase = "complete"
)

// RecoveryStatus is persisted beside preserved data for operator diagnostics.
type RecoveryStatus struct {
	Phase             RecoveryPhase `json:"phase"`
	StartedAt         time.Time     `json:"started_at"`
	CompletedAt       time.Time     `json:"completed_at,omitempty"`
	SourceDataDir     string        `json:"source_data_dir"`
	PreservedDataDir  string        `json:"preserved_data_dir,omitempty"`
	SnapshotPath      string        `json:"snapshot_path,omitempty"`
	SnapshotStreaming bool          `json:"snapshot_streaming"`
	SnapshotNodes     uint64        `json:"snapshot_nodes"`
	SnapshotEdges     uint64        `json:"snapshot_edges"`
	WALEntries        uint64        `json:"wal_entries"`
	Applied           int           `json:"applied"`
	Skipped           int           `json:"skipped"`
	Failed            int           `json:"failed"`
	Error             string        `json:"error,omitempty"`
}

// StoreUnavailableError reports that the store could not safely complete recovery.
type StoreUnavailableError struct {
	Status RecoveryStatus
	Cause  error
}

func (e *StoreUnavailableError) Error() string {
	return fmt.Sprintf("store unavailable: recovery failed during %s: %v", e.Status.Phase, e.Cause)
}

func (e *StoreUnavailableError) Unwrap() error { return e.Cause }

// autoRecoverOnCorruptionEnabled controls whether NornicDB should attempt to recover
// from WAL snapshots when the primary Badger store fails to open.
//
// The original data directory is always preserved via rename before rebuilding a fresh store.
func autoRecoverOnCorruptionEnabled() bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION")))
	if v == "" {
		// Default to enabled: it matches the "Neo4j behavior" expectation that an unclean
		// shutdown should not require manual deletion to restart.
		return true
	}
	return v == "1" || v == "true" || v == "yes" || v == "on"
}

func looksLikeCorruption(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	// Heuristics: prefer catching real corruption/format issues, not permissions.
	return strings.Contains(s, "corrupt") ||
		strings.Contains(s, "checksum") ||
		strings.Contains(s, "verify()") ||
		strings.Contains(s, "verify") ||
		strings.Contains(s, "manifest") ||
		strings.Contains(s, "log truncate required") ||
		strings.Contains(s, "badger") && strings.Contains(s, "truncate") ||
		strings.Contains(s, "property key id") && strings.Contains(s, "not in dictionary") ||
		strings.Contains(s, "value log") ||
		encryptedMemtableReplayFailed(err.Error())
}

// The pinned Badger wraps these failures as text without a typed cause.
// Match only its memtable replay chain. Never treat a general authentication
// error as corruption or skip a failed record. Rebuild still requires the
// independently verified snapshot, schema and journal.
func encryptedMemtableReplayFailed(message string) bool {
	rest, ok := strings.CutPrefix(message, "failed to open BadgerDB: while opening memtables err: while opening fid: ")
	if !ok {
		return false
	}
	id, rest, ok := strings.Cut(rest, " err: while updating skiplist err: while iterating wal: ")
	if !ok {
		return false
	}
	fid, err := strconv.ParseUint(id, 10, 32)
	if err != nil {
		return false
	}
	path, cause, ok := strings.Cut(rest, " err: ")
	if !ok || filepath.Base(path) != fmt.Sprintf("%05d.mem", fid) {
		return false
	}
	return cause == "invalid XChaCha20-Poly1305 log padding" ||
		cause == "chacha20poly1305: message authentication failed"
}

const nativeRestoreMarker = "native-restore.marker"

// nativeRestoreBoundary records which accepted WAL entries belong to the store
// that a successful native restore replaced. The marker's modification time
// also keeps pre-restore snapshots out of corruption recovery.
type nativeRestoreBoundary struct {
	RestoredAt  time.Time `json:"restored_at"`
	WALSequence uint64    `json:"wal_sequence"`
}

func nativeRestoreWALFloor(dataDir string) (uint64, error) {
	data, err := os.ReadFile(filepath.Join(dataDir, nativeRestoreMarker))
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read native restore boundary: %w", err)
	}
	var boundary struct {
		RestoredAt  time.Time `json:"restored_at"`
		WALSequence *uint64   `json:"wal_sequence"`
	}
	if err := valueconvert.PropertyJSON.Unmarshal(data, &boundary); err != nil {
		// Older markers held only a timestamp. They did not record a safe WAL
		// floor, so retain their existing replay behavior rather than guess.
		if _, legacyErr := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(data))); legacyErr == nil {
			return 0, nil
		}
		return 0, fmt.Errorf("decode native restore boundary: %w", err)
	}
	if boundary.WALSequence == nil {
		return 0, errors.New("native restore boundary has no WAL sequence")
	}
	if boundary.RestoredAt.IsZero() {
		return 0, errors.New("native restore boundary has no restore time")
	}
	return *boundary.WALSequence, nil
}

func hasPostRestoreSnapshot(dataDir string) bool {
	marker, err := os.Stat(filepath.Join(dataDir, nativeRestoreMarker))
	if err != nil {
		return os.IsNotExist(err)
	}
	snapshot, err := latestSnapshotPath(filepath.Join(dataDir, "snapshots"))
	if err != nil {
		return false
	}
	info, err := os.Stat(snapshot)
	return err == nil && info.ModTime().After(marker.ModTime())
}

// hasRecoverableArtifacts returns true if the data directory appears to contain recovery inputs:
// snapshots and/or a WAL (active wal.log or sealed segments).
//
// This is used to avoid "recovering" into an empty database when there is nothing to replay.
func hasRecoverableArtifacts(dataDir string) bool {
	if !hasPostRestoreSnapshot(dataDir) {
		return false
	}
	// Snapshots.
	if _, err := latestSnapshotPath(filepath.Join(dataDir, "snapshots")); err == nil {
		return true
	}

	// WAL: active file.
	walDir := filepath.Join(dataDir, "wal")
	activeWAL := filepath.Join(walDir, "wal.log")
	if st, err := os.Stat(activeWAL); err == nil && st.Size() > 0 {
		return true
	}

	// WAL: sealed segments (seg-*-*.wal).
	segmentsDir := filepath.Join(walDir, "segments")
	if entries, err := os.ReadDir(segmentsDir); err == nil {
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			name := e.Name()
			if strings.HasPrefix(name, "seg-") && strings.HasSuffix(name, ".wal") {
				return true
			}
		}
	}

	return false
}

func latestSnapshotPath(snapshotDir string) (string, error) {
	entries, err := recoverySnapshotEntries(snapshotDir)
	if err != nil {
		return "", err
	}

	type cand struct {
		path    string
		modTime time.Time
	}
	candidates := make([]cand, 0, len(entries))
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			continue
		}
		candidates = append(candidates, cand{
			path:    filepath.Join(snapshotDir, entry.Name()),
			modTime: info.ModTime(),
		})
	}

	if len(candidates) == 0 {
		return "", fmt.Errorf("no snapshots found in %s", snapshotDir)
	}

	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].modTime.After(candidates[j].modTime)
	})
	return candidates[0].path, nil
}

func recoverySnapshotEntries(snapshotDir string) ([]os.DirEntry, error) {
	entries, err := os.ReadDir(snapshotDir)
	if err != nil {
		return nil, err
	}
	candidates := make([]os.DirEntry, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), "snapshot-") && strings.HasSuffix(entry.Name(), ".json") {
			candidates = append(candidates, entry)
		}
	}
	return candidates, nil
}

// newestRecoverySnapshotPath chooses by the journal sequence carried inside
// each snapshot. File times can change when a data directory is copied or a
// clock moves, so they cannot order the acknowledged recovery boundary.
func newestRecoverySnapshotPath(ctx context.Context, snapshotDir string, key []byte) (string, error) {
	entries, err := recoverySnapshotEntries(snapshotDir)
	if err != nil {
		return "", err
	}
	var selected string
	var selectedSeq uint64
	var rejected error
	for _, entry := range entries {
		path := filepath.Join(snapshotDir, entry.Name())
		seq, err := storage.ReadSnapshotSequenceWithKey(ctx, path, key)
		if err != nil {
			rejected = errors.Join(rejected, fmt.Errorf("inspect recovery snapshot %s: %w", path, err))
			continue
		}
		if selected == "" || seq > selectedSeq || (seq == selectedSeq && path > selected) {
			selected, selectedSeq = path, seq
		}
	}
	if selected == "" {
		if rejected != nil {
			return "", rejected
		}
		return "", fmt.Errorf("no snapshots found in %s", snapshotDir)
	}
	return selected, nil
}

// recoverBadgerFromSnapshotAndWAL rebuilds a new Badger store in-place from the latest
// snapshot + WAL replay, preserving the original store before rebuilding it.
func recoverBadgerFromSnapshotAndWAL(ctx context.Context, dataDir string, badgerOpts storage.BadgerOptions) (*storage.BadgerEngine, string, error) {
	return recoverBadgerStore(ctx, dataDir, badgerOpts, nil)
}

func inspectRecoveryStatus(dataDir string) RecoveryStatus {
	return RecoveryStatus{
		Phase:         RecoveryPhaseInspect,
		StartedAt:     time.Now().UTC(),
		SourceDataDir: dataDir,
	}
}

func recoverBadgerStore(ctx context.Context, dataDir string, badgerOpts storage.BadgerOptions, seal *storage.PreparedDatabase) (*storage.BadgerEngine, string, error) {
	status := inspectRecoveryStatus(dataDir)
	info, err := os.Stat(dataDir)
	if err != nil || !info.IsDir() {
		if err == nil {
			err = fmt.Errorf("data path is not a directory")
		}
		return nil, "", recoveryUnavailable(status, err)
	}
	if !hasPostRestoreSnapshot(dataDir) {
		return nil, "", recoveryUnavailable(status, fmt.Errorf("native restore has no post-restore snapshot; refusing stale WAL recovery"))
	}
	if err := storage.ValidateWALFormatWithKey(filepath.Join(dataDir, "wal"), storage.WALValidateCurrent, badgerOpts.EncryptionKey); err != nil {
		return nil, "", recoveryUnavailable(status, err)
	}
	_, priorStoreErr := os.Stat(filepath.Join(dataDir, "MANIFEST"))
	priorStore := priorStoreErr == nil || seal != nil

	snapshotDir := filepath.Join(dataDir, "snapshots")
	snapPath, snapErr := latestSnapshotPath(snapshotDir)
	if snapErr == nil {
		snapPath, snapErr = newestRecoverySnapshotPath(ctx, snapshotDir, badgerOpts.EncryptionKey)
		if snapErr != nil {
			return nil, "", recoveryUnavailable(status, fmt.Errorf("inspect recovery snapshots: %w", snapErr))
		}
	} else {
		if seal != nil {
			return nil, "", recoveryUnavailable(status, fmt.Errorf("isolated store requires a recovery snapshot: %w", snapErr))
		}
		// No snapshots yet (e.g., new DB) or snapshot directory missing — attempt WAL-only recovery.
		// This can fully recover data when WAL still contains the full history (pre-compaction),
		// and is still better than "delete the data directory" when snapshots haven't been created.
		fmt.Printf("⚠️  Auto-recover: no snapshots found (%v); attempting WAL-only recovery\n", snapErr)
		snapPath = ""
	}
	if seal != nil {
		// Isolated stores can carry schema that does not exist in the root
		// catalog. Verify the exact sequence-selected snapshot before moving
		// the damaged primary store aside for a rebuild.
		if err := requireSchemaRecoverySnapshot(ctx, dataDir, badgerOpts.EncryptionKey); err != nil {
			return nil, "", recoveryUnavailable(status, err)
		}
	}
	status.SnapshotPath = snapPath
	var snapshotSeq uint64
	if snapPath != "" {
		file, err := os.Open(snapPath)
		if err != nil {
			return nil, "", recoveryUnavailable(status, err)
		}
		metadata, readErr := storage.ReadSnapshotWithKey(ctx, file, discardRecoverySnapshotVisitor{}, badgerOpts.EncryptionKey)
		snapshotSeq = metadata.Sequence
		if err := errors.Join(readErr, file.Close()); err != nil {
			return nil, "", recoveryUnavailable(status, fmt.Errorf("validate recovery snapshot before preserving store: %w", err))
		}
	}

	// Reject a gap while the original files and any isolated store seal
	// are still in place. Restoring the missing snapshot must allow retry.
	if err := storage.ValidateRecoveryBoundary(filepath.Join(dataDir, "wal"), snapshotSeq); err != nil {
		return nil, "", recoveryUnavailable(status, err)
	}

	// Preserve original directory for forensics/manual recovery.
	ts := time.Now().Format("20060102-150405")
	backupDir := fmt.Sprintf("%s.corrupted-%s", strings.TrimRight(dataDir, string(os.PathSeparator)), ts)
	for i := 1; ; i++ {
		if _, err := os.Stat(backupDir); os.IsNotExist(err) {
			break
		}
		backupDir = fmt.Sprintf("%s.corrupted-%s-%d", strings.TrimRight(dataDir, string(os.PathSeparator)), ts, i)
	}

	status.Phase = RecoveryPhasePreserve
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	preservedDir, err := preserveCorruptedDataDir(dataDir, backupDir, os.Rename)
	if err != nil {
		return nil, "", recoveryUnavailable(status, fmt.Errorf("failed to preserve corrupted data dir (%s → %s): %w", dataDir, backupDir, err))
	}
	backupDir = preservedDir
	status.PreservedDataDir = backupDir
	walDir := filepath.Join(backupDir, "wal")
	if snapPath != "" {
		relativeSnapshot, relErr := filepath.Rel(dataDir, snapPath)
		if relErr != nil {
			return nil, backupDir, finishRecoveryFailure(status, backupDir, relErr)
		}
		snapPath = filepath.Join(backupDir, relativeSnapshot)
		status.SnapshotPath = snapPath
	}

	// Recreate data directory and a fresh Badger store.
	status.Phase = RecoveryPhaseOpen
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("failed to recreate data dir %s: %w", dataDir, err))
	}
	if err := preserveRecoveryKeyMetadata(backupDir, dataDir); err != nil {
		return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("restore encryption metadata: %w", err))
	}

	badgerOpts.DataDir = dataDir
	newStore, err := storage.NewBadgerEngineWithOptions(badgerOpts)
	if err != nil {
		return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("failed to open fresh badger store: %w", err))
	}

	status.Phase = RecoveryPhaseReplay
	// The old store has moved. Finish recovery under that ownership so request
	// cancellation cannot leave a partially rebuilt store at the catalog path.
	replay, streamStatus, err := storage.RecoverIntoEngineWithKey(context.WithoutCancel(ctx), newStore, walDir, snapPath, badgerOpts.EncryptionKey)
	status.SnapshotStreaming = streamStatus.SnapshotStreaming
	status.SnapshotNodes = streamStatus.SnapshotNodes
	status.SnapshotEdges = streamStatus.SnapshotEdges
	status.WALEntries = streamStatus.WALEntries
	status.Applied = replay.Applied
	status.Skipped = replay.Skipped
	status.Failed = replay.Failed
	if err != nil {
		_ = newStore.Close()
		return nil, backupDir, finishRecoveryFailure(status, backupDir, err)
	}
	if replay.Failed > 0 || (priorStore && streamStatus.SnapshotNodes == 0 && streamStatus.SnapshotEdges == 0 && replay.Applied == 0) {
		_ = newStore.Close()
		return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("recovery cannot replace an existing store with incomplete or empty replay: %s", replay.Summary()))
	}
	if seal != nil {
		if err := newStore.Sync(); err != nil {
			_ = newStore.Close()
			return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("sync recovered database: %w", err))
		}
		if err := storage.SealPreparedDatabase(dataDir, *seal); err != nil {
			_ = newStore.Close()
			return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("seal recovered database: %w", err))
		}
	}
	// Root replay does not rebuild independently owned Badger stores.
	// Preserve their exact catalog locations with the recovered root.
	isolated := storage.PreparedDatabasesDirectory(backupDir)
	if _, err := os.Lstat(isolated); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.Rename(isolated, storage.PreparedDatabasesDirectory(dataDir))
		}
		if err == nil {
			err = errors.Join(storage.SyncDir(backupDir), storage.SyncDir(dataDir))
		}
		if err != nil {
			_ = newStore.Close()
			return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("preserve isolated database stores: %w", err))
		}
	}

	status.Phase = RecoveryPhaseComplete
	status.CompletedAt = time.Now().UTC()
	if err := writeRecoveryManifest(backupDir, status); err != nil {
		_ = newStore.Close()
		return nil, backupDir, recoveryUnavailable(status, fmt.Errorf("write recovery manifest: %w", err))
	}

	return newStore, backupDir, nil
}

// discardRecoverySnapshotVisitor validates every framed entity and the final
// authenticated envelope without materializing the graph during preflight.
type discardRecoverySnapshotVisitor struct{}

func (discardRecoverySnapshotVisitor) VisitNode(context.Context, *storage.Node) error { return nil }
func (discardRecoverySnapshotVisitor) VisitEdge(context.Context, *storage.Edge) error { return nil }

// preserveRecoveryKeyMetadata retains the same external-key identity when a
// corrupted Badger directory is rebuilt. The wrapped DEK or password salt is
// needed to reopen the new store; it is not regenerated during recovery.
func preserveRecoveryKeyMetadata(sourceDir, destinationDir string) error {
	for _, name := range []string{passwordSaltFile, providerKeyFile, storage.BadgerEncryptionSuiteFile} {
		source := filepath.Join(sourceDir, name)
		info, err := os.Lstat(source)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() > 64<<10 {
			return fmt.Errorf("invalid encryption metadata file %s: %w", name, storage.ErrInvalidData)
		}
		data, err := os.ReadFile(source)
		if err != nil {
			return err
		}
		destination := filepath.Join(destinationDir, name)
		file, err := os.OpenFile(destination, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		_, writeErr := file.Write(data)
		if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
			return err
		}
	}
	return storage.SyncDir(destinationDir)
}

func recoveryUnavailable(status RecoveryStatus, err error) error {
	status.Error = err.Error()
	status.CompletedAt = time.Now().UTC()
	return &StoreUnavailableError{Status: status, Cause: err}
}

func finishRecoveryFailure(status RecoveryStatus, backupDir string, err error) error {
	unavailable := recoveryUnavailable(status, err)
	failedStatus := unavailable.(*StoreUnavailableError).Status
	if manifestErr := writeRecoveryManifest(backupDir, failedStatus); manifestErr != nil {
		return &StoreUnavailableError{Status: status, Cause: fmt.Errorf("%w (write recovery manifest: %v)", err, manifestErr)}
	}
	if manifestErr := writeRecoveryManifest(status.SourceDataDir, failedStatus); manifestErr != nil {
		return &StoreUnavailableError{Status: status, Cause: fmt.Errorf("%w (write unavailable marker: %v)", err, manifestErr)}
	}
	return unavailable
}

func readRecoveryManifest(dataDir string) (RecoveryStatus, error) {
	var status RecoveryStatus
	file, err := os.Open(filepath.Join(dataDir, "recovery-manifest.json"))
	if err != nil {
		return status, err
	}
	defer file.Close()
	if err := json.NewDecoder(file).Decode(&status); err != nil {
		return status, err
	}
	return status, nil
}

func writeRecoveryManifest(backupDir string, status RecoveryStatus) error {
	if backupDir == "" {
		return nil
	}
	path := filepath.Join(backupDir, "recovery-manifest.json")
	tempPath := path + ".tmp"
	file, err := os.Create(tempPath)
	if err != nil {
		return err
	}
	removeTemp := true
	defer func() {
		_ = file.Close()
		if removeTemp {
			_ = os.Remove(tempPath)
		}
	}()
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(status); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return err
	}
	removeTemp = false
	return storage.SyncDir(backupDir)
}

type renamePathFunc func(oldPath, newPath string) error

// preserveCorruptedDataDir first attempts to move the complete data directory.
// Bind-mount roots cannot be renamed on Linux, so EBUSY falls back to moving the
// directory's children into a hidden preservation directory within the mount.
func preserveCorruptedDataDir(dataDir, backupDir string, rename renamePathFunc) (string, error) {
	if err := rename(dataDir, backupDir); err == nil {
		return backupDir, nil
	} else if !errors.Is(err, syscall.EBUSY) {
		return "", err
	}

	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return "", fmt.Errorf("read mount-root data dir: %w", err)
	}

	base := "." + filepath.Base(backupDir)
	mountBackupDir := filepath.Join(dataDir, base)
	for i := 1; ; i++ {
		if _, statErr := os.Stat(mountBackupDir); os.IsNotExist(statErr) {
			break
		} else if statErr != nil {
			return "", fmt.Errorf("inspect mount-root preserve dir %s: %w", mountBackupDir, statErr)
		}
		mountBackupDir = filepath.Join(dataDir, fmt.Sprintf("%s-%d", base, i))
	}
	if err := os.Mkdir(mountBackupDir, 0755); err != nil {
		return "", fmt.Errorf("create mount-root preserve dir %s: %w", mountBackupDir, err)
	}

	moved := make([]string, 0, len(entries))
	for _, entry := range entries {
		source := filepath.Join(dataDir, entry.Name())
		destination := filepath.Join(mountBackupDir, entry.Name())
		if err := rename(source, destination); err != nil {
			rollbackErr := rollbackPreservedChildren(dataDir, mountBackupDir, moved, rename)
			if rollbackErr != nil {
				return "", fmt.Errorf("move %s into mount-root preserve dir: %w (rollback failed: %v)", source, err, rollbackErr)
			}
			return "", fmt.Errorf("move %s into mount-root preserve dir: %w", source, err)
		}
		moved = append(moved, entry.Name())
	}

	return mountBackupDir, nil
}

func rollbackPreservedChildren(dataDir, backupDir string, moved []string, rename renamePathFunc) error {
	for i := len(moved) - 1; i >= 0; i-- {
		name := moved[i]
		if err := rename(filepath.Join(backupDir, name), filepath.Join(dataDir, name)); err != nil {
			return err
		}
	}
	return os.Remove(backupDir)
}
