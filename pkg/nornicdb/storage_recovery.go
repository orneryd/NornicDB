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

	"github.com/orneryd/nornicdb/pkg/audit"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// RecoveryPhase identifies the current corruption-recovery step.
type RecoveryPhase string

const (
	RecoveryPhaseInspect       RecoveryPhase = "inspect"
	RecoveryPhaseNativeRestore RecoveryPhase = "native_restore"
	RecoveryPhasePreserve      RecoveryPhase = "preserve"
	RecoveryPhaseOpen          RecoveryPhase = "open_destination"
	RecoveryPhaseReplay        RecoveryPhase = "replay"
	RecoveryPhaseComplete      RecoveryPhase = "complete"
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

// An explicit opt-in bypasses the error-text heuristic for both layouts.
// It cannot authorize moving another process's live store or bypass the
// subsequent key, schema, snapshot and WAL checks.
func shouldRecoverBadgerOpen(dir string, err error, missingManifest bool) bool {
	if err == nil || !autoRecoverOnCorruptionEnabled() || errors.Is(err, os.ErrPermission) ||
		strings.Contains(err.Error(), "Another process is using this Badger database") {
		return false
	}
	explicit := strings.TrimSpace(os.Getenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION")) != ""
	return (explicit || missingManifest || looksLikeCorruption(err)) && hasRecoverableArtifacts(dir)
}

func looksLikeCorruption(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	// Heuristics: prefer catching real corruption/format issues, not permissions.
	return strings.Contains(s, "failed to open badgerdb: file does not exist for table ") ||
		storage.IsStoredBodyDecodeError(err) ||
		strings.Contains(s, "corrupt") ||
		strings.Contains(s, "checksum") ||
		strings.Contains(s, "verify()") ||
		strings.Contains(s, "verify") ||
		strings.Contains(s, "manifest") ||
		strings.Contains(s, "log truncate required") ||
		strings.Contains(s, "badger") && strings.Contains(s, "truncate") ||
		strings.Contains(s, "property key id") && strings.Contains(s, "not in dictionary") ||
		strings.Contains(s, "value log") ||
		encryptedLogReplayFailed(err.Error())
}

// The pinned Badger wraps these failures as text without a typed cause.
// Match only its encrypted log replay chains: a memtable WAL or the value
// log tail iterated during open. Never treat a general authentication error
// or invalid key as corruption or skip a failed record. Rebuild still
// requires the independently verified snapshot, schema and journal.
func encryptedLogReplayFailed(message string) bool {
	rest, ok := strings.CutPrefix(message, "failed to open BadgerDB: ")
	if !ok {
		return false
	}
	if memRest, ok := strings.CutPrefix(rest, "while opening memtables err: while opening fid: "); ok {
		id, rest, ok := strings.Cut(memRest, " err: while updating skiplist err: while iterating wal: ")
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
		return encryptedLogReplayCause(cause)
	}
	rest, ok = strings.CutPrefix(rest, "During db.vlog.open err: while iterating over: ")
	if !ok {
		return false
	}
	path, cause, ok := strings.Cut(rest, " err: ")
	if !ok || !encryptedVlogTailPath(path) {
		return false
	}
	return encryptedLogReplayCause(cause)
}

// A value log file iterated at open is Badger's canonical tail file name.
func encryptedVlogTailPath(path string) bool {
	base := filepath.Base(path)
	stem, ok := strings.CutSuffix(base, ".vlog")
	if !ok {
		return false
	}
	fid, err := strconv.ParseUint(stem, 10, 32)
	return err == nil && base == fmt.Sprintf("%06d.vlog", fid)
}

func encryptedLogReplayCause(cause string) bool {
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
		if _, err := os.Lstat(backupDir); os.IsNotExist(err) {
			break
		} else if err != nil {
			return nil, "", recoveryUnavailable(status, err)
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

	// The destination now has a durable guard against an interrupted rebuild.
	status.Phase = RecoveryPhaseOpen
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
	if err := newStore.Sync(); err != nil {
		_ = newStore.Close()
		return nil, backupDir, finishRecoveryFailure(status, backupDir, fmt.Errorf("sync recovered database: %w", err))
	}
	if seal != nil {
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
	// The audit log lies in the data directory by default and is no part of the
	// damaged store. It stays the log of this server, closed files included.
	if err := returnAuditLog(backupDir, dataDir); err != nil && badgerOpts.Logger != nil {
		badgerOpts.Logger.Warn("the older audit log files stay in the preserved data directory", "path", filepath.Dir(audit.DefaultPath(backupDir)), "error", err)
	}

	status.Phase = RecoveryPhaseComplete
	status.CompletedAt = time.Now().UTC()
	if err := writeRecoveryManifest(backupDir, status); err != nil {
		_ = newStore.Close()
		return nil, backupDir, recoveryUnavailable(status, fmt.Errorf("write recovery manifest: %w", err))
	}

	if err := clearRecoveryIntent(dataDir); err != nil {
		_ = newStore.Close()
		return nil, backupDir, recoveryUnavailable(status, fmt.Errorf("finish recovery: %w", err))
	}
	return newStore, backupDir, nil
}

// returnAuditLog moves the default audit log from a preserved data directory to
// the one that replaces it. The server has it closed until its first event.
func returnAuditLog(preservedDir, dataDir string) error {
	from, to := filepath.Dir(audit.DefaultPath(preservedDir)), filepath.Dir(audit.DefaultPath(dataDir))
	if _, err := os.Lstat(from); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err := os.Rename(from, to); err != nil {
		return err
	}
	return errors.Join(storage.SyncDir(preservedDir), storage.SyncDir(dataDir))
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

const recoveryManifestName = "recovery-manifest.json"

func checkRecoveryIntent(dataDir string) error {
	if dataDir == "" {
		return nil
	}
	status, err := readRecoveryManifest(dataDir)
	if os.IsNotExist(err) || (err == nil && status.Phase == RecoveryPhaseComplete) {
		return nil
	}
	if err != nil {
		return recoveryUnavailable(inspectRecoveryStatus(dataDir), fmt.Errorf("read recovery status: %w", err))
	}
	reason := status.Error
	if status.Phase == RecoveryPhaseNativeRestore {
		reason = "unfinished native restore"
	} else if reason == "" {
		reason = "previous recovery did not complete"
	}
	paths := fmt.Sprintf("%q", dataDir)
	if status.PreservedDataDir != "" {
		paths += fmt.Sprintf(" and %q", status.PreservedDataDir)
	}
	return &StoreUnavailableError{Status: status, Cause: fmt.Errorf("%s. Preserve %s, then restore a verified backup into a separate directory", reason, paths)}
}

func clearRecoveryIntent(dataDir string) error {
	if err := os.Remove(filepath.Join(dataDir, recoveryManifestName)); err != nil {
		return err
	}
	return storage.SyncDir(dataDir)
}

func readRecoveryManifest(dataDir string) (RecoveryStatus, error) {
	var status RecoveryStatus
	// The sibling spans the interval when the original directory has
	// moved but the replacement directory has no durable manifest yet.
	file, err := os.Open(filepath.Clean(dataDir) + ".recovery-pending")
	if errors.Is(err, os.ErrNotExist) {
		file, err = os.Open(filepath.Join(dataDir, recoveryManifestName))
	}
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
	file, err := os.CreateTemp(backupDir, ".recovery-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := syncRecoveryStatus(file, status); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(backupDir, recoveryManifestName)); err != nil {
		return err
	}
	return storage.SyncDir(backupDir)
}

func syncRecoveryStatus(file *os.File, status RecoveryStatus) error {
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return errors.Join(encoder.Encode(status), file.Sync(), file.Close())
}

type renamePathFunc func(oldPath, newPath string) error

// preservationParentUnwritable reports whether the data directory's parent
// refused a preservation operation before any data was moved. A writable
// directory can sit below a mount root, a read-only filesystem, or a parent
// where the service may not write entries.
func preservationParentUnwritable(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EROFS)
}

// preserveCorruptedDataDir first attempts to move the complete data directory.
// Bind-mount roots cannot be renamed on Linux, and a directory below an
// unwritable parent cannot be renamed or have its sibling intent published, so
// those answers fall back to moving the directory's children into a hidden
// preservation directory within the writable data directory.
func preserveCorruptedDataDir(dataDir, backupDir string, rename renamePathFunc) (string, error) {
	status := inspectRecoveryStatus(dataDir)
	status.Phase = RecoveryPhasePreserve
	status.PreservedDataDir = backupDir
	pending := filepath.Clean(dataDir) + ".recovery-pending"
	parent := filepath.Dir(pending)
	file, err := os.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if preservationParentUnwritable(err) {
		// A writable mount can have a read-only parent.
		return preserveMountChildren(status, rename)
	}
	if err != nil {
		return "", fmt.Errorf("reserve preservation intent: %w", err)
	}
	if err := errors.Join(syncRecoveryStatus(file, status), storage.SyncDir(parent)); err != nil {
		return "", errors.Join(err, os.Remove(pending))
	}
	if err := rename(dataDir, backupDir); err == nil {
		if err := os.Mkdir(dataDir, 0755); err != nil {
			return "", err
		}
		if err := storage.SyncDir(parent); err != nil {
			return "", err
		}
		if err := writeRecoveryManifest(dataDir, status); err != nil {
			return "", err
		}
		if err := os.Remove(pending); err != nil {
			return "", err
		}
		return backupDir, storage.SyncDir(parent)
	} else if !errors.Is(err, syscall.EBUSY) && !preservationParentUnwritable(err) {
		return "", errors.Join(err, os.Remove(pending))
	}

	// No data moved. The sibling may not be on persistent storage for
	// a mount root, so replace it with a guard inside the mount.
	if err := errors.Join(os.Remove(pending), storage.SyncDir(parent)); err != nil {
		return "", err
	}
	return preserveMountChildren(status, rename)
}

func preserveMountChildren(status RecoveryStatus, rename renamePathFunc) (string, error) {
	dataDir, backupDir := status.SourceDataDir, status.PreservedDataDir
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return "", fmt.Errorf("read mount-root data dir: %w", err)
	}

	base := "." + filepath.Base(backupDir)
	mountBackupDir := filepath.Join(dataDir, base)
	for i := 1; ; i++ {
		if _, statErr := os.Lstat(mountBackupDir); os.IsNotExist(statErr) {
			break
		} else if statErr != nil {
			return "", fmt.Errorf("inspect mount-root preserve dir %s: %w", mountBackupDir, statErr)
		}
		mountBackupDir = filepath.Join(dataDir, fmt.Sprintf("%s-%d", base, i))
	}
	if err := os.Mkdir(mountBackupDir, 0755); err != nil {
		return "", fmt.Errorf("create mount-root preserve dir %s: %w", mountBackupDir, err)
	}

	status.PreservedDataDir = mountBackupDir
	if err := writeRecoveryManifest(dataDir, status); err != nil {
		return "", err
	}
	moved := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.Name() == recoveryManifestName {
			continue
		}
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

	return mountBackupDir, errors.Join(storage.SyncDir(dataDir), storage.SyncDir(mountBackupDir))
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
