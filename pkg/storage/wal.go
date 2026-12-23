// Package storage provides write-ahead logging for NornicDB durability.
//
// WAL (Write-Ahead Logging) ensures crash recovery by logging all mutations
// before they are applied to the storage engine. Combined with periodic
// snapshots, this provides:
//   - Durability: No data loss on crash
//   - Recovery: Restore state from snapshot + WAL replay
//   - Audit trail: Complete history of all mutations
//
// Feature flag: NORNICDB_WAL_ENABLED (enabled by default)
//
// Usage:
//
//	// Create WAL-backed storage
//	engine := NewMemoryEngine()
//	wal, err := NewWAL("/path/to/wal", nil)
//	walEngine := NewWALEngine(engine, wal)
//
//	// Operations are logged before execution
//	walEngine.CreateNode(&Node{ID: "n1", ...})
//
//	// Create periodic snapshots
//	snapshot, err := wal.CreateSnapshot(engine)
//	wal.SaveSnapshot(snapshot, "/path/to/snapshot.json")
//
//	// Recovery after crash
//	engine, err = RecoverFromWAL(ctx, "/path/to/wal", "/path/to/snapshot.json")
package storage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/errors/compose"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// Additional WAL operation types (extends OperationType from transaction.go)
const (
	OpBulkNodes       OperationType = "bulk_create_nodes"
	OpBulkEdges       OperationType = "bulk_create_edges"
	OpBulkDeleteNodes OperationType = "bulk_delete_nodes"
	OpBulkDeleteEdges OperationType = "bulk_delete_edges"
	OpCheckpoint      OperationType = "checkpoint" // Marks snapshot boundaries

	// Transaction boundary markers for ACID compliance
	OpTxBegin  OperationType = "tx_begin"  // Marks transaction start
	OpTxCommit OperationType = "tx_commit" // Marks successful transaction completion
	OpTxAbort  OperationType = "tx_abort"  // Marks explicit transaction rollback

	// OpBufferedCommit records the full payload of an acknowledged
	// write-behind commit. It is appended to the WAL before the ACK so a
	// process crash that loses the in-memory buffer can be recovered by
	// replaying these entries into Badger at open (see
	// RecoverBufferedCommits). The entry is written to the kernel page
	// cache before the ACK (write(2)), so it survives kill -9; power-loss
	// durability still requires the durable synchronous commit path.
	OpBufferedCommit OperationType = "buffered_commit"
)

// Common WAL errors
var (
	ErrWALClosed         = errors.New("wal: closed")
	ErrWALCorrupted      = errors.New("wal: corrupted entry")
	ErrWALPartialWrite   = errors.New("wal: partial write detected")
	ErrWALChecksumFailed = errors.New("wal: checksum verification failed")
	ErrWALMissingTrailer = errors.New("wal: missing or invalid trailer (incomplete write)")
	ErrSnapshotFailed    = errors.New("wal: snapshot creation failed")
	ErrRecoveryFailed    = errors.New("wal: recovery failed")
)

// errBufferedPayloadTooLarge refuses a buffered-commit record whose encoded
// payload exceeds maxBufferedWALPayloadBytes.
var errBufferedPayloadTooLarge = errors.New("wal: buffered commit exceeds decoded payload limit")

// errLargeRecordHeld is appendWithDatabase's answer for a record that needs
// more than one frame and was not written because its caller asked to decide
// first (appendDecidingLargeRecord).
var errLargeRecordHeld = errors.New("wal: record needs more than one frame")

// CorruptionDiagnostics captures detailed information about WAL corruption
// to help diagnose root causes (disk failure, split-brain, bugs, etc.)
type CorruptionDiagnostics struct {
	Timestamp      time.Time `json:"timestamp"`
	WALPath        string    `json:"wal_path"`
	CorruptedSeq   uint64    `json:"corrupted_seq"`
	Operation      string    `json:"operation"`
	ExpectedCRC    uint32    `json:"expected_crc"`
	ActualCRC      uint32    `json:"actual_crc"`
	FileSize       int64     `json:"file_size"`
	LastGoodSeq    uint64    `json:"last_good_seq"`
	SuspectedCause string    `json:"suspected_cause"`
	BackupPath     string    `json:"backup_path,omitempty"`
	RecoveryAction string    `json:"recovery_action"`
}

// diagnoseCause analyzes corruption patterns to suggest likely causes
func (d *CorruptionDiagnostics) diagnoseCause() {
	// Heuristics for common corruption causes:
	// 1. Seq 1 corruption often indicates stale WAL from previous run or split-brain
	// 2. High-sequence corruption usually indicates crash during write
	// 3. CRC mismatch with valid JSON suggests bit-flip (disk/memory error)
	// 4. Multiple corrupted entries suggest catastrophic failure

	if d.CorruptedSeq == 1 {
		d.SuspectedCause = "stale_wal_or_split_brain: corruption at seq 1 suggests " +
			"either a leftover WAL from a previous instance, or split-brain " +
			"where two nodes wrote to the same WAL. Check for duplicate primaries."
	} else if d.CorruptedSeq > 0 && d.LastGoodSeq == d.CorruptedSeq-1 {
		d.SuspectedCause = "crash_during_write: corruption at entry boundary suggests " +
			"crash or power loss during write. This is expected and recoverable."
	} else {
		d.SuspectedCause = "unknown: possible disk error, memory corruption, or bug. " +
			"Check system logs for I/O errors. Backup preserved for forensics."
	}
}

// WAL format constants for atomic writes
const (
	// walMagic identifies the start of an atomic WAL entry (length-prefixed format)
	// "WALE" = WAL Entry
	walMagic uint32 = 0x454C4157 // "WALE" in little-endian

	// walFormatVersionCurrent identifies the v1.4.4 WAL record contract.
	// Older frames are converted only by the authorized V4 startup migration.
	walFormatVersionCurrent uint8 = 6

	// walTrailer is written after every record to detect incomplete writes.
	// If a crash occurs mid-write, the trailer will be missing or corrupted.
	// This pattern (0xDEADBEEFFEEDFACE) is:
	// - Unlikely to appear in real data
	// - Easy to spot in hex dumps
	// - A well-known debug/sentinel pattern
	// Inspired by etcd bug #6191 where torn writes corrupted the WAL.
	walTrailer uint64 = 0xDEADBEEFFEEDFACE

	// walAlignment ensures record headers never straddle sector boundaries.
	// Since disk sectors (512B) and pages (4KB) are multiples of 8,
	// an 8-byte aligned header cannot be torn across physical boundaries.
	// This makes "torn headers" mathematically impossible.
	walAlignment int64 = 8

	// Maximum entry size (16MB) to prevent memory exhaustion on corrupt data
	walMaxEntrySize uint32 = 16 * 1024 * 1024
)

// WALEntry represents a single write-ahead log entry.
// Each mutating operation is recorded as an entry before execution.
type WALEntry struct {
	Sequence  uint64        `json:"seq"`                // Monotonically increasing sequence number
	Timestamp time.Time     `json:"ts"`                 // When the operation occurred
	Operation OperationType `json:"op"`                 // Operation type (create_node, update_node, etc.)
	Data      []byte        `json:"data"`               // JSON-serialized operation data
	Checksum  uint32        `json:"checksum"`           // CRC32 checksum for integrity
	Database  string        `json:"database,omitempty"` // Database/namespace name (for multi-database support)
	// Readers attach immutable file authority; JSON transport preserves it.
	// Native writers leave this nil and encode authority once at epoch boundaries.
	PropertyEpoch      *WALPropertyEpoch `json:"property_epoch,omitempty"`
	framingVersion     uint8
	recordEnd          uint64
	propertyScopeReset bool
}

// WALNodeData holds node data for WAL entries with optional undo support.
// For update/delete operations, OldNode contains the "before image" for rollback.
type WALNodeData struct {
	Node    *Node  `json:"node"`               // New state (redo)
	OldNode *Node  `json:"old_node,omitempty"` // Previous state (undo) - for updates
	TxID    string `json:"tx_id,omitempty"`    // Transaction ID for grouping
}

// WALEdgeData holds edge data for WAL entries with optional undo support.
// For update/delete operations, OldEdge contains the "before image" for rollback.
type WALEdgeData struct {
	Edge    *Edge  `json:"edge"`               // New state (redo)
	OldEdge *Edge  `json:"old_edge,omitempty"` // Previous state (undo) - for updates
	TxID    string `json:"tx_id,omitempty"`    // Transaction ID for grouping
}

// WALDeleteData holds delete operation data with undo support.
// For proper undo, we store the complete entity being deleted.
type WALDeleteData struct {
	ID      string `json:"id"`
	OldNode *Node  `json:"old_node,omitempty"` // Complete node being deleted (undo)
	OldEdge *Edge  `json:"old_edge,omitempty"` // Complete edge being deleted (undo)
	TxID    string `json:"tx_id,omitempty"`    // Transaction ID for grouping
}

// WALBulkNodesData holds bulk node creation data.
type WALBulkNodesData struct {
	Nodes []*Node `json:"nodes"`
	TxID  string  `json:"tx_id,omitempty"` // Transaction ID for grouping
}

// WALBulkEdgesData holds bulk edge creation data.
type WALBulkEdgesData struct {
	Edges []*Edge `json:"edges"`
	TxID  string  `json:"tx_id,omitempty"` // Transaction ID for grouping
}

// WALBulkDeleteNodesData holds bulk node deletion data with undo support.
type WALBulkDeleteNodesData struct {
	IDs      []string `json:"ids"`
	OldNodes []*Node  `json:"old_nodes,omitempty"` // Complete nodes being deleted (undo)
	TxID     string   `json:"tx_id,omitempty"`     // Transaction ID for grouping
}

// WALBulkDeleteEdgesData holds bulk edge deletion data with undo support.
type WALBulkDeleteEdgesData struct {
	IDs      []string `json:"ids"`
	OldEdges []*Edge  `json:"old_edges,omitempty"` // Complete edges being deleted (undo)
	TxID     string   `json:"tx_id,omitempty"`     // Transaction ID for grouping
}

// WALTxData holds transaction boundary data.
type WALTxData struct {
	TxID     string            `json:"tx_id"`              // Transaction identifier
	Metadata map[string]string `json:"metadata,omitempty"` // Optional transaction metadata
	Reason   string            `json:"reason,omitempty"`   // For abort: why was it aborted
	OpCount  int               `json:"op_count,omitempty"` // For commit: number of operations
}

// WALPropKeyEntry binds a source-store property token to its namespace and
// name. Replay resolves that name through the destination dictionary before
// applying the physical body; source numeric IDs are never installed there.
type WALPropKeyEntry struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	ID        uint64 `json:"id"`
}

// WALBufferedCommitData is the durable payload of one acknowledged
// write-behind commit. It carries everything applyBufferedCommits needs to
// replay the commit into Badger after a crash loses the in-memory buffer.
//
// The count deltas are deliberately not serialized: they are rebuilt from
// committed entities after replay (crash recovery is rare, so the full
// rebuild is acceptable).
type WALBufferedCommitData struct {
	LogicalTxID string            `json:"logical_tx_id,omitempty"`
	TxID        string            `json:"tx_id"`
	Namespace   string            `json:"namespace,omitempty"`
	Ops         []Operation       `json:"ops"`
	Writes      map[string][]byte `json:"writes,omitempty"`
	Deletes     []string          `json:"deletes,omitempty"`
	Version     MVCCVersion       `json:"version"`
	NodeMax     uint64            `json:"node_max,omitempty"`
	EdgeMax     uint64            `json:"edge_max,omitempty"`
	HasCounters bool              `json:"has_counters,omitempty"`
	// NumericBindings identifies source-local node and edge IDs used by
	// physical keys and compact bodies. Foreign replay resolves their names
	// against the destination dictionary before applying those bytes.
	NumericBindings []byte `json:"numeric_bindings,omitempty"`

	// PropertyBindings binds every property token referenced by Writes,
	// including persisted names. Import remaps tokens into the destination.
	PropertyBindings     []byte `json:"property_bindings,omitempty"`
	PropertyDictionaryID string `json:"property_dictionary_id,omitempty"`
	// PhysicalPropertyImages marks a record whose Writes and Deletes are
	// authoritative physical images while the named property values in its Ops
	// are the lossy projection an older encoding wrote. The V4 upgrade sets it
	// when it repairs a legacy record into the lossless encoding: the typed
	// encoding preserves the physical keys, and this marker keeps the
	// historical named properties from becoming authority.
	PhysicalPropertyImages bool `json:"physical_property_images,omitempty"`
	// losslessPhysicalKeys reports whether the encoding that produced the
	// payload preserved physical key bytes exactly. It is decoded, not carried.
	losslessPhysicalKeys         bool
	namedPropertiesAuthoritative bool
	propertyEpoch                *walPropertyEpochState
	// numericAliases exists only during the original store's historical WAL replay.
	numericAliases map[walNumericToken]string

	// Historical writers carried only newly staged keys and source counters.
	PropKeys        []WALPropKeyEntry `json:"prop_keys,omitempty"`
	PropKeyCounters map[string]uint64 `json:"prop_key_counters,omitempty"`
}

// WALConfig configures WAL behavior.
type WALConfig struct {
	// CompactEntityProperties enables transaction-local property references for new journal writes.
	CompactEntityProperties bool

	// Directory for WAL files
	Dir string

	// SyncMode controls when writes are synced to disk
	// "immediate": fsync after each write (safest, slowest)
	// "batch": fsync periodically (faster, some risk)
	// "none": no fsync (fastest, data loss on crash)
	SyncMode string

	// DeferAppendFlush skips the per-append userspace flush in non-immediate
	// modes: records accumulate in the bufio writer and reach the kernel
	// only when the background Sync (batchSyncLoop tick) or Close drains
	// them. Per-op appends stop paying a write(2) syscall each; in exchange
	// up to BatchSyncInterval of records are lost on process crash (power
	// loss behavior is unchanged: batch mode never fsyncs per record).
	// Intended for engines that already accept a bounded loss window per
	// commit (write-behind buffering), where per-append flush syscalls
	// otherwise dominate ingest CPU.
	DeferAppendFlush bool

	// EncryptionKey is the optional 32-byte key this WAL authenticates and
	// encrypts every frame with (XChaCha20-Poly1305, frame versions 8 and 9).
	// Nil or empty keeps the journal's plaintext format. A configured key makes
	// NewWAL write and read encrypted frames only: a journal that still holds
	// plaintext frames is refused until EncryptWALDirectory converts it.
	EncryptionKey []byte

	// RecoverySnapshotEncryptionSuite selects the cipher for new automatic
	// recovery snapshots. It has no effect on WAL frames.
	RecoverySnapshotEncryptionSuite string

	// RecordPolicy is how this WAL writes the records it creates (NOR-412).
	// The zero value, WALRecordsStandard, keeps every record in one frame and
	// refuses a larger one. NewWAL keeps the value it is given: changing this
	// field afterwards changes nothing.
	RecordPolicy WALRecordPolicy

	// BatchSyncInterval for "batch" sync mode
	BatchSyncInterval time.Duration

	// MaxFileSize triggers rotation when exceeded
	MaxFileSize int64

	// MaxEntries triggers rotation when exceeded
	MaxEntries int64

	// SnapshotInterval for automatic snapshots
	SnapshotInterval time.Duration

	// RetentionMaxSegments keeps at most N sealed segments (0 = unlimited).
	RetentionMaxSegments int

	// RetentionMaxAge keeps segments newer than this duration (0 = unlimited).
	RetentionMaxAge time.Duration

	// SnapshotRetentionMaxCount is the maximum number of snapshot files to keep in the
	// snapshot directory (0 = keep all). Oldest snapshots are deleted after each new one.
	// Recommended 3–5 so disk space stays bounded while keeping recovery options.
	SnapshotRetentionMaxCount int

	// SnapshotRetentionMaxAge is the maximum age of snapshot files to keep (0 = unlimited).
	// Snapshots older than this are deleted even if under MaxCount.
	SnapshotRetentionMaxAge time.Duration

	// Logger receives WAL diagnostics events (optional, legacy structured
	// channel implemented by pkg/storage's WALLogger interface). If nil,
	// a default slog-backed logger is installed at ctor entry — the
	// previous stdlib-printer-backed default has been removed per LOG-01.
	Logger WALLogger

	// SlogLogger is the structured *slog.Logger used by D-07 WAL recovery
	// emissions (subsystem=wal, subsystem=wal_recovery). Optional; nil
	// falls back to a discard handler at NewWAL entry per D-01a.
	SlogLogger *slog.Logger

	// OnCorruption is called when WAL corruption diagnostics are produced (optional).
	// This allows the server layer to surface "WAL degraded" health state without
	// parsing logs. The callback MUST be fast and non-blocking.
	OnCorruption func(diag *CorruptionDiagnostics, cause error)
}

// DefaultWALConfig returns sensible defaults.
func DefaultWALConfig() *WALConfig {
	return &WALConfig{
		Dir:                       "data/wal",
		SyncMode:                  "batch",
		BatchSyncInterval:         100 * time.Millisecond,
		MaxFileSize:               100 * 1024 * 1024, // 100MB
		MaxEntries:                100000,
		SnapshotInterval:          1 * time.Hour,
		SnapshotRetentionMaxCount: 3, // Keep last 3 snapshots so disk doesn't grow unbounded
		SnapshotRetentionMaxAge:   0, // No age limit by default
	}
}

type walAppendAck struct {
	done chan struct{}
	err  error
}

func (ack *walAppendAck) finish(err error) {
	if ack != nil {
		ack.err = err
		close(ack.done)
	}
}

type walAppendAcks struct {
	flush         *walAppendAck
	sync          *walAppendAck
	buffered      []*walBufferedAppend
	flushExisting bool
}

type walBufferedAppend struct {
	record       walRecordData
	database     string
	dictionaries []*propertyKeyDictionary
	sequence     uint64
	err          error
}

// WAL provides write-ahead logging for durability.
// Thread-safe for concurrent writes.
type WAL struct {
	mu                         trackedRWMutex
	propertyDictionary         *propertyKeyDictionary
	propertyEpoch              *WALPropertyEpoch
	propertyEpochRevision      uint64
	propertyEpochError         error
	propertyEpochKnown         bool // physical stream state; never writer provenance
	propertyEpochFormatChecked bool
	// The durable marker gates v4 control conversion at compaction and close.
	propertyEpochUnsealed bool
	nativeRestoreFloor    uint64 // guarded by mu, from the durable replacement marker
	// syncMu serializes fsync syscalls without blocking Append. w.mu
	// only guards Go-side state (bufio writer, encoder, segment
	// bookkeeping) — the kernel-level fsync on w.file is independent
	// once the bufio buffer has been drained. Holding w.mu across
	// fsync was the top source of mutex contention during bulk seed
	// workloads (see perf investigation notes), because batchSyncLoop
	// ticks every 100ms and fsync can take tens of ms, blocking every
	// Append waiting on w.mu for that duration.
	syncMu sync.Mutex
	config *WALConfig
	file   *os.File
	writer *bufio.Writer
	// writerTarget is the buffer's underlying destination. The active file is
	// the normal target; recovery resets a sticky bufio writer over the same
	// target so a failed device remains the one the next attempt observes.
	writerTarget   io.Writer
	writerPoisoned bool // guarded by mu; the writer holds a sticky write error
	encoder        *valueconvert.JSONEncoder
	sequence       atomic.Uint64
	entries        atomic.Int64
	bytes          atomic.Int64
	// recordPolicy is config.RecordPolicy as NewWAL received it. Writers
	// read this copy, so the policy cannot change while the WAL lives.
	recordPolicy            WALRecordPolicy
	compactEntityProperties bool
	// cipher is the frame cipher cfg.EncryptionKey selected and nil for the
	// plaintext journal format. It is fixed for the WAL's lifetime, and it is
	// the only state the frame writer and the readers consult.
	cipher *walFrameCipher
	// snapshotKey is copied at construction so a caller reusing or mutating
	// WALConfig cannot make later recovery snapshots use a different key from
	// the journal this WAL opened with.
	snapshotKey                     []byte
	recoverySnapshotEncryptionSuite string
	// work owns the batch sync loop and queued commit acknowledgments.
	// Its seal closes admission, and Close joins its accepted work.
	work lifecycle.WorkLifetime
	// handleReleased (mu) records that the owner's dispose released the
	// append handle. Admission is the owner's seal; this is only the handle.
	handleReleased   bool
	appendAcks       walAppendAcks // guarded by mu
	appendAckRunning bool          // guarded by mu

	segmentFirstSeq  uint64
	segmentEntries   int64
	segmentBytes     int64
	segmentCreatedAt time.Time
	// Per-instance fault injection for the compaction replacement boundary.
	truncateReplace func(string, string) error
	// Per-instance synchronization for the snapshot/close race regression.
	beforeSnapshotLock func()

	// Background sync goroutine
	syncTicker *time.Ticker

	// Stats
	totalWrites   atomic.Int64
	totalSyncs    atomic.Int64
	lastSyncTime  atomic.Int64
	lastEntryTime atomic.Int64

	// Degraded state (set when corruption is detected / recovery actions taken)
	degraded       atomic.Bool
	lastCorruption atomic.Value // *CorruptionDiagnostics

	// managedVectorGeneration is this journal's managed vector provenance
	// epoch (B30): it moves forward whenever the journal's managed vector
	// records change in a way that can stale what was proven from them - an
	// an OpUpdateEmbedding audit's acceptance or uncertainty,
	// an embedding reset, and journal retirement (advanceManagedVectorGeneration).
	// It only ever increases, so a reader that recorded it can tell whether a
	// conclusion about managed vector state is still current.
	managedVectorGeneration atomic.Uint64
	managedVectorAnchors    walManagedAnchorCache
	// A journal retirement invalidates every cached anchor. Ordinary
	// embedding audits invalidate only their node, so other acknowledged
	// nodes keep their durable proof across a busy embedding queue.
	managedVectorAnchorCacheEpoch uint64 // guarded by mu
	// A completed, verified snapshot can supply the predecessor of an
	// unchanged-vector semantic update without another full WAL anchor.
	// An audit dirties only its own node. The snapshot still covers other
	// nodes after an embedding worker acknowledges a different image. An
	// opaque audit or journal retirement invalidates the entire proof.
	// All fields are guarded by mu. The dirty filter has a fixed 1 MiB bound;
	// false positives only cause another full anchor, never a stale reference.
	managedVectorSnapshotSequence  uint64
	managedVectorSnapshotName      string
	managedVectorSnapshotCandidate bool
	managedVectorSnapshotReady     bool
	managedVectorSnapshotDirty     *walManagedVectorDirtyFilter

	// walLog is the pre-bound subsystem=wal *slog.Logger derived from
	// cfg.SlogLogger at NewWAL entry. D-07 single-allocation: every WAL
	// instance pays one .With(...) cost; recovery / truncate / corruption
	// paths reuse this child logger.
	walLog *slog.Logger
}

// WALStats provides observability into WAL state.
type WALStats struct {
	Sequence      uint64
	EntryCount    int64
	BytesWritten  int64
	TotalWrites   int64
	TotalSyncs    int64
	LastSyncTime  time.Time
	LastEntryTime time.Time
	Closed        bool
}

// Config returns the WAL configuration (read-only access).
func (w *WAL) Config() *WALConfig {
	if w == nil {
		return nil
	}
	return w.config
}

// NewWAL creates a new write-ahead log.
func NewWAL(dir string, cfg *WALConfig) (*WAL, error) {
	if cfg == nil {
		cfg = DefaultWALConfig()
	}
	if dir != "" {
		cfg.Dir = dir
	}

	// One key selects one journal format: a configured key writes and reads
	// encrypted frames only, and its absence keeps the plaintext format.
	cipher, err := walConfigCipher(cfg.EncryptionKey)
	if err != nil {
		return nil, err
	}
	frameReader := walFrameReader{cipher: cipher}

	// Create directory if needed
	if err := os.MkdirAll(cfg.Dir, 0755); err != nil {
		return nil, fmt.Errorf("wal: failed to create directory: %w", err)
	}
	if err := os.MkdirAll(walSegmentsDir(cfg.Dir), 0755); err != nil {
		return nil, fmt.Errorf("wal: failed to create segments directory: %w", err)
	}

	// D-01a discard fallback for the structured *slog.Logger before the
	// existing WALLogger fallback so the latter can adopt a slog backing.
	if cfg.SlogLogger == nil {
		cfg.SlogLogger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	// Ensure logger is available early (used by startup repair diagnostics).
	// The default WALLogger now writes into the structured slog channel
	// instead of stdlib log printers (LOG-01 storage clean).
	if cfg.Logger == nil {
		cfg.Logger = newSlogWALLogger(cfg.SlogLogger)
	}

	// Startup repair: if the previous process crashed mid-write, the WAL can end with a
	// partial record. If we append after that, the WAL becomes permanently unreadable.
	//
	// This truncates only the *incomplete tail* (or the first corrupted tail record)
	// back to the last known-good record boundary.
	walPath := walActivePath(cfg.Dir)
	if err := validateWALFormat(cfg.Dir, WALValidateCurrent, nil, frameReader); err != nil {
		return nil, err
	}
	if repaired, diag, err := repairWALTailWithReader(walPath, cfg.Logger, frameReader); err != nil {
		return nil, err
	} else if repaired && diag != nil {
		// Best-effort structured log; the diagnostic JSON artifact is already written.
		cfg.Logger.Log("warn", "wal startup repair applied", map[string]any{
			"wal_path":          diag.WALPath,
			"file_size":         diag.FileSize,
			"corrupted_seq":     diag.CorruptedSeq,
			"last_good_seq":     diag.LastGoodSeq,
			"recovery_action":   diag.RecoveryAction,
			"suspected_cause":   diag.SuspectedCause,
			"backup_path":       diag.BackupPath,
			"timestamp_rfc3339": diag.Timestamp.Format(time.RFC3339),
		})
	}

	// Open or create WAL file
	file, err := os.OpenFile(walPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal: failed to open file: %w", err)
	}

	// Sync directory to ensure file creation is durable
	if err := syncDir(cfg.Dir); err != nil {
		file.Close()
		return nil, err
	}

	w := &WAL{
		config:       cfg,
		file:         file,
		writer:       bufio.NewWriterSize(file, 64*1024), // 64KB buffer
		writerTarget: file,
		// D-07 subsystem-tag once: walLog inherits cfg.SlogLogger with
		// subsystem=wal. Recovery, truncation, and corruption paths reuse it.
		walLog: cfg.SlogLogger.With("subsystem", "wal"),
		// The record policy is fixed here for the WAL's lifetime.
		recordPolicy:            cfg.RecordPolicy,
		compactEntityProperties: cfg.CompactEntityProperties,
		// The frame format is fixed here for the WAL's lifetime.
		cipher:                          cipher,
		snapshotKey:                     append([]byte(nil), cfg.EncryptionKey...),
		recoverySnapshotEncryptionSuite: cfg.RecoverySnapshotEncryptionSuite,
	}
	// cfg.Logger is guaranteed non-nil above.
	w.encoder = valueconvert.PropertyJSON.NewEncoder(w.writer)
	// An unreadable marker is treated as present: conversion is then attempted.
	if _, err := os.Stat(walPropertyEpochUnsealedPath(cfg.Dir)); !os.IsNotExist(err) {
		w.propertyEpochUnsealed = true
	}

	// Load existing sequence number
	seq, err := w.loadLastSequence()
	if err != nil {
		file.Close()
		return nil, err
	}
	w.sequence.Store(seq)
	w.loadActiveSegmentState()

	// Start batch sync if configured
	if cfg.SyncMode == "batch" && cfg.BatchSyncInterval > 0 {
		w.syncTicker = time.NewTicker(cfg.BatchSyncInterval)
		if w.work.Enter() {
			go w.batchSyncLoop()
		}
	}

	return w, nil
}

// loadLastSequence reads the last sequence number from the current-format WAL.
func (w *WAL) loadLastSequence() (uint64, error) {
	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return 0, err
	}
	w.managedVectorSnapshotSequence = manifest.ManagedVectorSnapshotSequence
	w.managedVectorSnapshotName = manifest.ManagedVectorSnapshotName
	// A later WAL retirement without a replacement proof can leave the old
	// artifact on disk, but that artifact no longer covers the retained tail.
	w.managedVectorSnapshotCandidate = manifest.ManagedVectorSnapshotSequence != 0 &&
		manifest.ManagedVectorSnapshotName != "" && manifest.ManagedVectorSnapshotSequence >= manifest.RetiredThrough
	// Older writers could seal a range through a refused, unwritten number.
	// Preserve that durable range as a floor so a restart cannot reuse a
	// snapshot-covered number for a newly acknowledged record.
	last := max(manifest.RetiredThrough, manifest.SnapshotCoveredThrough)
	for _, segment := range manifest.Segments {
		last = max(last, segment.LastSeq)
	}
	// A long uncheckpointed journal can exceed available RAM. Only the
	// final sequence survives this scan, never the entries themselves.
	var tail uint64
	var incomplete bool
	scan := w.frameReader().borrowing()
	scan.incomplete = &incomplete
	err = visitWALFiles(w.work.Context(), w.config.Dir, manifest, walPayloadBorrowed, scan, func(entry WALEntry) error {
		tail = entry.Sequence
		if entry.Sequence <= max(manifest.RetiredThrough, manifest.SnapshotCoveredThrough) {
			// A retained record below the completed snapshot cut is still
			// readable for CDC, but recovery starts at the snapshot and will
			// not replay it. It cannot authorize a new vector reference.
			return nil
		}
		switch entry.Operation {
		case OpUpdateEmbedding:
			identities, count, named := managedVectorAuditIdentities(&entry)
			if !named {
				w.managedVectorAnchors = walManagedAnchorCache{}
				w.managedVectorSnapshotCandidate = false
				w.managedVectorSnapshotDirty = nil
				return nil
			}
			for i := 0; i < count; i++ {
				w.managedVectorAnchors.invalidate(identities[i])
				if entry.Sequence > w.managedVectorSnapshotSequence && w.managedVectorSnapshotCandidate {
					if w.managedVectorSnapshotDirty == nil {
						w.managedVectorSnapshotDirty = new(walManagedVectorDirtyFilter)
					}
					w.managedVectorSnapshotDirty.mark(identities[i])
				}
			}
		case opManagedVectorAnchor:
			w.managedVectorAnchors.retainProof(&entry)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	if incomplete {
		// An incomplete tail may contain an embedding audit that was not
		// delivered to the visitor. Do not certify an older anchor or
		// completed snapshot for a subsequent write after restart.
		w.managedVectorAnchors = walManagedAnchorCache{}
		w.managedVectorSnapshotCandidate = false
		w.managedVectorSnapshotDirty = nil
	}
	// The scanned audit identities remain dirty when the completed snapshot
	// is activated. Later appends update the same set under the WAL mutex.
	return max(last, tail), nil
}

func (w *WAL) loadActiveSegmentState() {
	activePath := walActivePath(w.config.Dir)
	var count int64
	var first uint64
	var created time.Time
	err := visitWALEntriesWithLogger(w.work.Context(), activePath, nil, walPayloadBorrowed, w.frameReader(), func(entry WALEntry) error {
		if count == 0 {
			first, created = entry.Sequence, entry.Timestamp
		}
		count++
		return nil
	})
	if err != nil || count == 0 {
		return
	}

	info, err := os.Stat(activePath)
	if err == nil {
		w.segmentBytes = info.Size()
	}
	w.segmentEntries = count
	w.segmentFirstSeq = first
	w.segmentCreatedAt = created
}

// batchSyncLoop periodically syncs writes to disk.
func (w *WAL) batchSyncLoop() {
	defer w.work.Leave()
	stop := w.work.Context().Done()
	for {
		select {
		case <-w.syncTicker.C:
			w.Sync()
		case <-stop:
			return
		}
	}
}

// Append writes a new entry to the WAL using atomic write format.
//
// The atomic format ensures partial writes are detectable:
//
//	[4 bytes: magic "WALE"]
//	[1 byte: format version]
//	[4 bytes: payload length]
//	[N bytes: JSON-encoded entry]
//	[4 bytes: CRC32 of payload]
//
// If crash occurs mid-write:
//   - Missing magic: entry doesn't exist
//   - Missing/truncated payload: length mismatch detected
//   - Missing checksum: CRC verification fails
func (w *WAL) Append(op OperationType, data interface{}) error {
	_, err := w.AppendWithDatabaseReturningSeq(op, data, "")
	return err
}

// AppendReturningSeq writes a new entry to the WAL and returns its sequence number.
func (w *WAL) AppendReturningSeq(op OperationType, data interface{}) (uint64, error) {
	return w.AppendWithDatabaseReturningSeq(op, data, "")
}

// AppendWithDatabase writes a new entry to the WAL with database/namespace information.
func (w *WAL) AppendWithDatabase(op OperationType, data interface{}, database string) error {
	_, err := w.AppendWithDatabaseReturningSeq(op, data, database)
	return err
}

// AppendWithDatabaseReturningSeq writes a new entry to the WAL with database/namespace information
// and returns the assigned sequence number.
func (w *WAL) AppendWithDatabaseReturningSeq(op OperationType, data interface{}, database string) (uint64, error) {
	return w.appendWithDatabase(op, data, database, nil, nil)
}

// walRecordData is one record's recovery data, serialized once by the append
// that writes it, with the timestamp and checksum its entry carries. data is
// valid while the buffer that serialized it is held (marshalWALRecoveryPayload).
type walRecordData struct {
	preferTail    bool // a compact replay loan can have a full frame of spare space
	expandedLarge bool

	data      []byte
	timestamp time.Time
	checksum  uint32
}

// appendDecidingLargeRecord is AppendWithDatabaseReturningSeq with one
// difference. When the record needs more than one frame, which the record
// encoder decides (layoutNewRecord, by the check that refuses the record
// under the standard policy), it first calls decide, with nothing of the
// record written and the WAL's lock released, and writes the record only
// when decide returns nil. decide's error is returned as a walRecordRejection,
// as the frame refusal is, and nothing of the record is written. The first
// attempt reserves no published sequence number. A record that fits one frame
// is appended at once and decide is not called (NOR-412, commit_admission.go).
//
// The record is serialized once, before the question, and the append that
// follows the decision writes those same bytes, building its frames only
// after the caller accepts the record.
func (w *WAL) appendDecidingLargeRecord(op OperationType, data interface{}, database string, decide func() error) (uint64, error) {
	return w.appendWithDatabase(op, data, database, decide, nil)
}

func (w *WAL) appendWithDatabase(op OperationType, data interface{}, database string, decide func() error, dataBuf *bytes.Buffer) (uint64, error) {
	if !config.IsWALEnabled() {
		return 0, nil
	}
	if w.work.Closing() {
		return 0, ErrWALClosed
	}

	preferTail := dataBuf != nil
	if dataBuf == nil {
		dataBuf = walJSONBufPool.Get().(*bytes.Buffer)
		defer putWALBuffer(dataBuf)
	}
	dataBytes, err := marshalWALRecoveryPayload(dataBuf, data)
	if err != nil {
		return 0, &walRecordRejection{cause: fmt.Errorf("wal: failed to marshal data: %w", err)}
	}
	serialized := walRecordData{data: dataBytes, timestamp: time.Now(), checksum: crc32Checksum(dataBytes)}
	if record, ok := data.(*walEntityCommitData); ok {
		serialized.expandedLarge = record.expandedLarge
		// compactReplayBuffers gives the appender its own writer, separate
		// from the codec input and the parked transaction's replay bytes.
		serialized.preferTail = preferTail
	}
	seq, err := w.appendSerializedRecord(op, serialized, database, decide != nil)
	if !errors.Is(err, errLargeRecordHeld) {
		return seq, err
	}
	if err := decide(); err != nil {
		return 0, &walRecordRejection{cause: err}
	}
	if !config.IsWALEnabled() {
		return 0, nil
	}
	return w.appendSerializedRecord(op, serialized, database, false)
}

// appendSerializedRecord numbers, frames and writes one record whose recovery
// data is already serialized.
//
// The entry is created under w.mu, by nextEntryLocked, which gives it its
// sequence number; the database name is stored for recovery. With holdLarge it
// returns errLargeRecordHeld for a record that needs more than one frame, having
// cut no frame of it and written nothing of it.
func (w *WAL) appendSerializedRecord(op OperationType, serialized walRecordData, database string, holdLarge bool) (uint64, error) {
	entryBuf := walJSONBufPool.Get().(*bytes.Buffer)
	defer putWALBuffer(entryBuf)

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.work.Closing() {
		return 0, ErrWALClosed
	}
	entry := w.nextEntryLocked(op, serialized, database)
	payload, err := w.layoutNewRecord(entryBuf, &entry)
	if err != nil {
		return 0, fmt.Errorf("wal: failed to serialize entry: %w", err)
	}
	seq := entry.Sequence
	if err := w.prepareUnboundWALRecordLocked(op); err != nil {
		return 0, err
	}
	if holdLarge && (serialized.expandedLarge || payload.large) {
		// The record spans frames and its caller has not allowed that yet:
		// nothing of it is written and its number is not published. A caller
		// that allows it appends the same serialized data again, which is cut
		// into frames then.
		return 0, errLargeRecordHeld
	}
	if serialized.preferTail {
		payload.frameScratch = serialized.data[len(serialized.data):]
	}
	record, err := payload.appendFrames(entryBuf, &entry)
	if err != nil {
		return 0, fmt.Errorf("wal: failed to serialize entry: %w", err)
	}

	// Both the pool checkout and the compact loan belong to this append
	// until it returns. Admission has finished, so the serialized envelope
	// can become the frames. The caller retains its separate replay image.
	if op == OpEntityCommit {
		record.reusePrivateEnvelope(w.cipher, serialized.data)
	}

	// Write atomically: each frame in one Write when using bufio so the last record
	// is never split across a buffer flush (avoids partial-write on recovery after close).
	// A spanned record's parts are all written under this hold of w.mu.
	if err := w.appendRecordLocked(&entry, record); err != nil {
		return 0, fmt.Errorf("wal: failed to write entry: %w", err)
	}

	// Immediate sync if configured
	if w.config.SyncMode == "immediate" {
		if op == OpEntityCommit {
			if err := w.awaitAppendAckLocked(true, nil); err != nil {
				return 0, err
			}
			return seq, nil
		}
		if err := w.syncLocked(); err != nil {
			return 0, err
		}
		if err := w.maybeRotateLocked(seq); err != nil {
			return 0, err
		}
		return seq, nil
	}

	// For non-immediate modes, flush the userspace buffer so the WAL is
	// readable (and crash-recovery can find entries) even when we aren't
	// fsync'ing. DeferAppendFlush skips this per-append write(2); the
	// background Sync drains the buffer on its tick instead.
	if !w.config.DeferAppendFlush {
		if err := w.flushWriterLocked(); err != nil {
			return 0, err
		}
	}

	if err := w.maybeRotateLocked(seq); err != nil {
		return 0, err
	}

	return seq, nil
}

// awaitAppendAckLocked queues the caller's flush or sync barrier and waits
// outside mu. It returns with mu held.
func (w *WAL) awaitAppendAckLocked(sync bool, buffered *walBufferedAppend) error {
	if w.work.Closing() {
		return ErrWALClosed
	}
	if !w.appendAckRunning {
		if !w.work.Enter() {
			return ErrWALClosed
		}
		w.appendAckRunning = true
		go w.ackAppendBatches()
	}
	slot := &w.appendAcks.flush
	if sync {
		slot = &w.appendAcks.sync
	}
	if *slot == nil {
		*slot = &walAppendAck{done: make(chan struct{})}
	}
	ack := *slot
	if buffered != nil {
		w.appendAcks.buffered = append(w.appendAcks.buffered, buffered)
	} else if !sync {
		w.appendAcks.flushExisting = true
	}
	w.mu.Unlock()
	<-ack.done
	w.mu.Lock()
	return ack.err
}

func (w *WAL) ackAppendBatches() {
	defer w.work.Leave()
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.appendAcks.flush != nil || w.appendAcks.sync != nil {
		batch := w.appendAcks
		w.appendAcks = walAppendAcks{}
		rotate := batch.sync != nil
		if len(batch.buffered) != 0 {
			buf := walJSONBufPool.Get().(*bytes.Buffer)
			for _, pending := range batch.buffered {
				pending.sequence, pending.err = w.appendBufferedRecordLocked(buf, pending)
				rotate = rotate || pending.err == nil
			}
			putWALBuffer(buf)
		}
		if rotate && w.shouldRotateLocked() {
			err := w.rotateSegmentLocked(w.sequence.Load())
			batch.flush.finish(err)
			batch.sync.finish(err)
			continue
		}
		var err error
		if rotate || batch.flushExisting {
			err = w.flushWriterLocked()
		}
		batch.flush.finish(err)
		if err == nil && batch.sync != nil {
			file := w.file
			w.mu.Unlock()
			err = w.syncFlushedFile(file, true)
			w.mu.Lock()
		}
		batch.sync.finish(err)
	}
	w.appendAckRunning = false
}

func (w *WAL) flushWriterLocked() error {
	if err := w.writer.Flush(); err != nil {
		w.writerPoisoned = true
		return fmt.Errorf("wal: flush failed: %w", err)
	}
	return nil
}

// AppendBufferedCommit writes the full payload of an acknowledged
// write-behind commit to the WAL and pushes it to the kernel page cache
// (write(2)) before returning, so the ACK never outruns the record that
// survives kill -9. It deliberately skips fsync: power-loss durability
// remains the durable synchronous path's contract.
func (w *WAL) AppendBufferedCommit(c *bufferedCommit, dictionary *propertyKeyDictionary) error {
	if w == nil || c == nil {
		return nil
	}
	data := walBufferedCommitPayload{
		LogicalTxID: c.logicalTxID,
		TxID:        c.txID,
		Namespace:   c.namespace,
		Ops:         c.ops,
		Writes:      c.writes,
		Version:     c.version,
		NodeMax:     c.counterNodeMax,
		EdgeMax:     c.counterEdgeMax,
		HasCounters: c.hasCounters,
	}
	if c.walIDs != nil {
		var err error
		data.NumericBindings, err = captureWALNumericBindings(c.walIDs, c.writes, c.deletes, nil)
		if err != nil {
			return fmt.Errorf("wal: failed to bind buffered numeric IDs: %w", err)
		}
	}
	if len(c.deletes) > 0 {
		data.Deletes = make([]string, 0, len(c.deletes))
		for key := range c.deletes {
			data.Deletes = append(data.Deletes, key)
		}
	}
	if !c.propKeyDrain.empty() {
		if len(c.propKeyDrain.pending) > 0 {
			data.PropKeys = make([]WALPropKeyEntry, 0, len(c.propKeyDrain.pending))
			for _, entry := range c.propKeyDrain.pending {
				data.PropKeys = append(data.PropKeys, WALPropKeyEntry{Namespace: entry.namespace, Name: entry.name, ID: entry.id})
			}
		}
		data.PropKeyCounters = c.propKeyDrain.counters
	}
	if _, err := w.appendWithDatabaseForcedFlush(OpBufferedCommit, &data, c.namespace, dictionary); err != nil {
		return fmt.Errorf("wal: failed to log buffered commit %q: %w", c.txID, err)
	}
	return nil
}

// appendWithDatabaseForcedFlush is AppendWithDatabaseReturningSeq with one
// difference: it flushes the userspace buffer to the kernel after the write,
// regardless of DeferAppendFlush, so a crash cannot lose the record from the
// userspace buffer before the ACK.
func (w *WAL) appendWithDatabaseForcedFlush(op OperationType, data interface{}, database string, dictionaries ...*propertyKeyDictionary) (uint64, error) {
	if !config.IsWALEnabled() {
		return 0, nil
	}
	if w.work.Closing() {
		return 0, ErrWALClosed
	}
	if op != OpBufferedCommit {
		return w.AppendWithDatabaseReturningSeq(op, data, database)
	}

	// Physical Badger keys are arbitrary bytes, not UTF-8 text. The typed
	// recovery codec preserves those keys and the operation images exactly.
	// Keep the encoder's buffer until the entry has been written: compression
	// can return its input unchanged for a small record.
	payload, ok := data.(*walBufferedCommitPayload)
	if !ok || payload == nil {
		return 0, fmt.Errorf("wal: buffered commit requires its recovery payload")
	}
	encoder := getValueEncoder()
	defer putValueEncoder(encoder)
	dataBytes, err := encoder.recovery(payload)
	if err != nil {
		return 0, fmt.Errorf("wal: failed to marshal data: %w", err)
	}
	if len(dataBytes) > maxBufferedWALPayloadBytes {
		return 0, errBufferedPayloadTooLarge
	}
	// The buffered-commit payload is the dominant WAL cost (it carries every
	// write for kill -9 recovery); losslessly compress it so the WAL stays
	// proportional to the data instead of several times larger.
	dataBytes = compressWALBufferedCommitPayloadWithScratch(dataBytes, &encoder.walCompressed)

	pending := walBufferedAppend{
		record:   walRecordData{data: dataBytes, timestamp: time.Now(), checksum: crc32Checksum(dataBytes)},
		database: database, dictionaries: dictionaries,
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	ackErr := w.awaitAppendAckLocked(false, &pending)
	if pending.err != nil {
		return 0, pending.err
	}
	if ackErr != nil {
		return 0, ackErr
	}
	return pending.sequence, nil
}

// appendBufferedRecordLocked is run by the WAL worker before a batch's
// acknowledgment barrier. The waiting caller retains the encoded payload.
func (w *WAL) appendBufferedRecordLocked(buf *bytes.Buffer, pending *walBufferedAppend) (uint64, error) {
	data := pending.record
	entry, record, err := w.encodeNextRecordLocked(buf, OpBufferedCommit, data.data, data.checksum, data.timestamp, pending.database)
	if err != nil {
		return 0, fmt.Errorf("wal: failed to serialize entry: %w", err)
	}
	if len(pending.dictionaries) != 0 {
		if err := w.ensurePropertyEpochLocked(pending.dictionaries[0], false); err != nil {
			return 0, err
		}
	} else if err := w.prepareUnboundWALRecordLocked(OpBufferedCommit); err != nil {
		return 0, err
	}
	if err := w.appendRecordLocked(&entry, record); err != nil {
		return 0, fmt.Errorf("wal: failed to write entry: %w", err)
	}
	return entry.Sequence, nil
}

// flushAppended writes every record appended so far out of the process's own
// buffer (write(2), no fsync), as appendWithDatabaseForcedFlush does for the
// record it appends. A buffered commit that leaves its buffered record out
// (commitBufferedLocked, NOR-412) calls it before acknowledging: the commit's
// journal record was appended by appendWithDatabase, which under
// DeferAppendFlush leaves the record, or the last part of a spanned one, in
// this process until the next sync.
func (w *WAL) flushAppended() error {
	if w == nil || !config.IsWALEnabled() {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.awaitAppendAckLocked(false, nil)
}

// Sync flushes all buffered writes to disk.
//
// Lock discipline: we acquire w.mu ONLY to drain the bufio userspace
// buffer to the kernel (a short, bounded memcpy+write), then release
// it BEFORE the kernel fsync. The fsync is serialized instead through
// syncMu so concurrent Sync() callers don't issue duplicate fsyncs
// while still letting Append() progress against w.mu in parallel.
// This eliminated the dominant mutex-contention source seen during
// bulk seed: batchSyncLoop's 100ms ticks used to block every Append
// for the duration of each fsync.
func (w *WAL) Sync() error {
	if w.work.Closing() {
		return ErrWALClosed
	}

	// Step 1: drain the userspace buffer under w.mu.
	w.mu.Lock()
	if err := w.flushWriterLocked(); err != nil {
		w.mu.Unlock()
		return err
	}
	file := w.file
	syncMode := w.config.SyncMode
	w.mu.Unlock()

	if syncMode != "none" {
		return w.syncFlushedFile(file, false)
	}
	w.totalSyncs.Add(1)
	w.lastSyncTime.Store(time.Now().UnixNano())
	return nil
}

// syncFlushedFile is called without mu after the userspace buffer is drained.
// An enrolled worker retains the WAL handle until it finishes.
func (w *WAL) syncFlushedFile(file *os.File, enrolled bool) error {
	// Step 2: fsync without w.mu, so concurrent Appends don't block.
	// syncMu serializes fsyncs themselves so we don't pile them up.
	w.syncMu.Lock()
	err := file.Sync()
	w.syncMu.Unlock()
	if err != nil {
		// Rotation fsyncs a segment before closing it. If it retired this
		// captured handle while Sync waited, its flushed prefix is durable.
		retired := false
		if errors.Is(err, os.ErrClosed) {
			w.mu.Lock()
			retired = file != w.file && (enrolled || !w.work.Closing())
			w.mu.Unlock()
		}
		if !retired {
			return fmt.Errorf("wal: sync failed: %w", err)
		}
	}

	w.totalSyncs.Add(1)
	w.lastSyncTime.Store(time.Now().UnixNano())
	return nil
}

// syncLocked performs the full flush+fsync while the caller already
// holds w.mu. Used by rotation and immediate-mode Append where write
// and fsync must be atomic relative to the writer state. Hot-path
// Sync() callers MUST go through Sync() instead so they can release
// w.mu across the fsync.
func (w *WAL) syncLocked() error {
	if err := w.flushWriterLocked(); err != nil {
		return err
	}

	if w.config.SyncMode != "none" {
		// Even under w.mu, coordinate with concurrent Sync() callers
		// on syncMu so we don't double-fsync.
		w.syncMu.Lock()
		err := w.file.Sync()
		w.syncMu.Unlock()
		if err != nil {
			return fmt.Errorf("wal: sync failed: %w", err)
		}
	}

	w.totalSyncs.Add(1)
	w.lastSyncTime.Store(time.Now().UnixNano())
	return nil
}

// encodeNextRecordLocked creates a new journal record from its fields, with
// the journal's next sequence number, and encodes it under this WAL's record
// policy. It and appendRecordLocked are
// the journal's one record order: every appender of new records (the append
// paths, the write-behind commit append and BatchWriter) numbers, writes and
// accounts its records through them, and each record's number is taken here
// while the caller holds w.mu, the lock that orders the writes to the active
// file and the segment roll-overs. After NewWAL loads w.sequence, nothing
// else advances it. The caller writes the record with
// appendRecordLocked before it releases w.mu, or not at all; a number that
// is not written stays consumed. The append paths number their record before
// they write a property-epoch control for it, so the control carries the
// number of the record it precedes.
//
// Taken under w.mu, the numbers of the records written reach the file in
// increasing order, and a roll-over after an append (maybeRotateLocked) names
// its segment up to the record that append wrote. A number taken before the
// lock let a waiting appender write a lower number after a higher one; a
// roll-over between the two sealed a segment whose range overlapped the
// previous one, the manifest refused it, the active file was left closed and
// the journal could not be reopened. The candidate number is derived here,
// but becomes observable only after appendRecordLocked writes the complete
// record. A refused candidate therefore cannot inflate a snapshot cut or a
// retained segment range. Both operations hold w.mu, so no appender can take
// the same candidate while a record is being prepared and appended.
func (w *WAL) encodeNextRecordLocked(buf *bytes.Buffer, op OperationType, data []byte, checksum uint32, timestamp time.Time, database string) (WALEntry, walRecordFrames, error) {
	entry := w.nextEntryLocked(op, walRecordData{data: data, timestamp: timestamp, checksum: checksum}, database)
	record, err := w.encodeNewRecord(buf, &entry)
	return entry, record, err
}

// nextEntryLocked is the entry one record is written as, numbered with the
// candidate number of the next record. See encodeNextRecordLocked for why the
// number is taken here and not before the caller holds the lock.
func (w *WAL) nextEntryLocked(op OperationType, serialized walRecordData, database string) WALEntry {
	return WALEntry{
		Sequence:  w.sequence.Load() + 1,
		Timestamp: serialized.timestamp,
		Operation: op,
		Data:      serialized.data,
		Checksum:  serialized.checksum,
		Database:  database,
	}
}

// appendRecordLocked writes a record numbered by encodeNextRecordLocked to the
// active file through the WAL's one frame writer (writeFrame, which applies the
// configured frame format) and accounts it to the WAL's statistics and to the
// active segment, whose roll-over limits maybeRotateLocked checks. The caller
// holds w.mu.
func (w *WAL) appendRecordLocked(entry *WALEntry, record walRecordFrames) error {
	// Every embedding audit can remove an image on replay. Invalidate proof
	// reuse at the canonical append owner, even when writing has an uncertain
	// outcome; all direct and batched producers share this WAL-mutex cut.
	if entry.Operation == OpUpdateEmbedding {
		w.advanceManagedVectorAudit(entry)
	}
	alignedRecordLen, err := record.write(w.writer, w.cipher)
	if err != nil {
		w.writerPoisoned = true
		return err
	}
	// Publish only a complete appended record. Encoding or admission refusal
	// must not advance snapshot cuts or sealed segment ranges.
	w.sequence.Store(entry.Sequence)
	w.entries.Add(1)
	w.bytes.Add(alignedRecordLen)
	w.totalWrites.Add(1)
	w.lastEntryTime.Store(time.Now().UnixNano())
	if w.segmentEntries == 0 {
		w.segmentFirstSeq = entry.Sequence
		w.segmentCreatedAt = entry.Timestamp
	}
	w.segmentEntries++
	w.segmentBytes += alignedRecordLen
	return nil
}

func (w *WAL) maybeRotateLocked(lastSeq uint64) error {
	if w.shouldRotateLocked() {
		return w.rotateSegmentLocked(lastSeq)
	}
	return nil
}

func (w *WAL) shouldRotateLocked() bool {
	return w.segmentEntries > 0 &&
		((w.config.MaxFileSize > 0 && w.segmentBytes >= w.config.MaxFileSize) ||
			(w.config.MaxEntries > 0 && w.segmentEntries >= w.config.MaxEntries))
}

func (w *WAL) rotateSegmentLocked(lastSeq uint64) error {
	if w.segmentEntries == 0 {
		return nil
	}

	if err := w.syncLocked(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}

	segmentDir := walSegmentsDir(w.config.Dir)
	if err := os.MkdirAll(segmentDir, 0755); err != nil {
		return err
	}

	segmentName := fmt.Sprintf("seg-%020d-%020d.wal", w.segmentFirstSeq, lastSeq)
	activePath := walActivePath(w.config.Dir)
	segmentPath := filepath.Join(segmentDir, segmentName)
	if err := os.Rename(activePath, segmentPath); err != nil {
		return err
	}
	_ = syncDir(segmentDir)

	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return err
	}
	info, err := os.Stat(segmentPath)
	sizeBytes := int64(0)
	if err == nil {
		sizeBytes = info.Size()
	}
	segment := WALSegment{
		FirstSeq:  w.segmentFirstSeq,
		LastSeq:   lastSeq,
		SizeBytes: sizeBytes,
		CreatedAt: w.segmentCreatedAt,
		Path:      segmentName,
	}
	listed := false
	for i := range manifest.Segments {
		if manifest.Segments[i].Path == segmentName {
			manifest.Segments[i] = segment
			listed = true
			break
		}
	}
	if !listed {
		manifest.Segments = append(manifest.Segments, segment)
	}
	sort.Slice(manifest.Segments, func(i, j int) bool {
		return manifest.Segments[i].FirstSeq < manifest.Segments[j].FirstSeq
	})
	if _, err := accessWALManifest(w.config.Dir, walPublishManifest, manifest); err != nil {
		return err
	}

	file, err := os.OpenFile(activePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if err := syncDir(w.config.Dir); err != nil {
		file.Close()
		return err
	}

	w.file = file
	w.setWriterLocked(file)
	w.segmentFirstSeq = 0
	w.segmentEntries = 0
	w.segmentBytes = 0
	w.segmentCreatedAt = time.Time{}

	w.propertyEpochKnown, w.propertyEpochFormatChecked = true, true
	if w.propertyEpoch != nil || w.propertyDictionary != nil {
		if err := w.writePropertyEpochLocked(w.propertyEpoch); err != nil {
			return err
		}
		return w.flushWriterLocked()
	}
	return nil
}

// Checkpoint creates a checkpoint marker for snapshot boundaries.
func (w *WAL) Checkpoint() error {
	return w.Append(OpCheckpoint, map[string]interface{}{
		"checkpoint_time": time.Now(),
		"sequence":        w.sequence.Load(),
	})
}

// Close closes the WAL, flushing all pending writes.
func (w *WAL) Close() error {
	// The seal and the final handle release share the file owner. Epoch
	// sealing also owns mu and must never mistake a Close waiting here for
	// an already flushed and closed handle.
	w.mu.Lock()
	if w.work.CloseAdmission() && w.syncTicker != nil {
		w.syncTicker.Stop()
	}
	w.mu.Unlock()
	// Every caller joins the stop. Accepted sync work drains before the
	// final sync and handle release.
	w.work.BeginStop(w.closeFile)
	return w.work.JoinStopped()
}

// closeFile releases the WAL after its accepted sync work has drained.
func (w *WAL) closeFile() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	syncErr := w.syncLocked()
	closeErr := w.file.Close()
	w.handleReleased = true
	return compose.Outcomes(syncErr, closeErr)
}

// Stats returns current WAL statistics.
func (w *WAL) Stats() WALStats {
	var lastSync, lastEntry time.Time
	if t := w.lastSyncTime.Load(); t > 0 {
		lastSync = time.Unix(0, t)
	}
	if t := w.lastEntryTime.Load(); t > 0 {
		lastEntry = time.Unix(0, t)
	}

	return WALStats{
		Sequence:      w.sequence.Load(),
		EntryCount:    w.entries.Load(),
		BytesWritten:  w.bytes.Load(),
		TotalWrites:   w.totalWrites.Load(),
		TotalSyncs:    w.totalSyncs.Load(),
		LastSyncTime:  lastSync,
		LastEntryTime: lastEntry,
		Closed:        w.work.Closing(),
	}
}

// Sequence returns the published operation boundary, including persisted
// historical range floors. Refused records do not advance it. It does not
// itself flush or fsync the journal.
func (w *WAL) Sequence() uint64 {
	return w.sequence.Load()
}

var crc32Table = crc32.MakeTable(crc32.Castagnoli)

// crc32Checksum computes a proper CRC32-C checksum.
// Hardware-accelerated on modern AMD64/ARM64 CPUs via SSE4.2/NEON.
func crc32Checksum(data []byte) uint32 {
	return crc32.Checksum(data, crc32Table)
}

// verifyCRC32 verifies the checksum of data matches expected.
func verifyCRC32(data []byte, expected uint32) bool {
	return crc32Checksum(data) == expected
}

// WALIntegrityReport provides detailed integrity check results
type WALIntegrityReport struct {
	Healthy           bool                    `json:"healthy"`
	TotalEntries      int                     `json:"total_entries"`
	ValidEntries      int                     `json:"valid_entries"`
	CorruptedEntries  int                     `json:"corrupted_entries"`
	SkippedEmbeddings int                     `json:"skipped_embeddings"`
	FirstSeq          uint64                  `json:"first_seq"`
	LastSeq           uint64                  `json:"last_seq"`
	FileSize          int64                   `json:"file_size"`
	Format            string                  `json:"format"` // "atomic" or "legacy"
	Errors            []string                `json:"errors,omitempty"`
	CorruptionDetails []CorruptionDiagnostics `json:"corruption_details,omitempty"`
}

// CheckWALIntegrity performs a comprehensive integrity check on a WAL file.
// This can be used for health checks, startup validation, or manual diagnostics.
// It does NOT modify the WAL - read-only operation.
func CheckWALIntegrity(walPath string) (*WALIntegrityReport, error) {
	return checkWALIntegrity(walPath, walFrameReader{})
}

// checkWALIntegrity is CheckWALIntegrity for the frame format frameReader accepts.
func checkWALIntegrity(walPath string, frameReader walFrameReader) (*WALIntegrityReport, error) {
	report := &WALIntegrityReport{
		Healthy: true,
		Format:  "unknown",
	}

	// Check file exists and get size
	fi, err := os.Stat(walPath)
	if err != nil {
		if os.IsNotExist(err) {
			report.Healthy = true // No WAL is healthy (fresh start)
			return report, nil
		}
		return nil, fmt.Errorf("failed to stat WAL: %w", err)
	}
	report.FileSize = fi.Size()

	if report.FileSize == 0 {
		report.Healthy = true
		return report, nil
	}

	// Open and detect format
	file, err := os.Open(walPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL: %w", err)
	}
	defer file.Close()

	header := make([]byte, 4)
	n, err := file.Read(header)
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("failed to read header: %w", err)
	}

	if n == 0 {
		report.Healthy = true
		return report, nil
	}

	if _, err := file.Seek(0, 0); err != nil {
		return nil, fmt.Errorf("failed to seek: %w", err)
	}

	magic := binary.LittleEndian.Uint32(header)
	if magic == walMagic {
		report.Format = "atomic"
		return checkAtomicWALIntegrity(file, report, frameReader)
	}

	return nil, fmt.Errorf("%w: unrecognized WAL header in %s", ErrWALUnsupportedVersion, walPath)
}

func checkAtomicWALIntegrity(file *os.File, report *WALIntegrityReport, frameReader walFrameReader) (*WALIntegrityReport, error) {
	reader := bufio.NewReader(file)
	headerBuf := make([]byte, 9)
	var lastGoodSeq uint64
	// Spanned records count once, as the logical record their parts form.
	var spanned walRecordAssembler
	defer func() {
		if spanned.open() {
			report.Errors = append(report.Errors, fmt.Sprintf("incomplete spanned record at seq %d at end of file (never acknowledged)", spanned.seq))
		}
	}()

	for {
		n, err := io.ReadFull(reader, headerBuf)
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF || n != 9 {
			report.Errors = append(report.Errors, "partial header at end of file")
			break
		}
		if err != nil {
			report.Healthy = false
			report.Errors = append(report.Errors, fmt.Sprintf("read error: %v", err))
			break
		}

		magic := binary.LittleEndian.Uint32(headerBuf[0:4])
		if magic != walMagic {
			report.Healthy = false
			report.CorruptedEntries++
			report.Errors = append(report.Errors,
				fmt.Sprintf("invalid magic after seq %d", lastGoodSeq))
			break
		}

		frameVersion := headerBuf[4]
		if err := frameReader.version(frameVersion); err != nil {
			return nil, err
		}
		payloadLen := binary.LittleEndian.Uint32(headerBuf[5:9])

		if walFrameOversized(payloadLen, frameVersion) {
			entry, _, err := readOversizedEmbeddingAudit(reader, payloadLen, frameVersion)
			if err == nil {
				report.TotalEntries++
				report.ValidEntries++
				lastGoodSeq = entry.Sequence
				if report.FirstSeq == 0 {
					report.FirstSeq = entry.Sequence
				}
				report.LastSeq = entry.Sequence
				continue
			}
			report.Healthy = false
			report.CorruptedEntries++
			report.Errors = append(report.Errors,
				fmt.Sprintf("invalid payload size %d after seq %d", payloadLen, lastGoodSeq))
			break
		}

		// Read payload
		payload := make([]byte, payloadLen)
		n, err = io.ReadFull(reader, payload)
		if err != nil || uint32(n) != payloadLen {
			report.Errors = append(report.Errors, "truncated payload")
			break
		}

		// Read CRC
		crcBuf := make([]byte, 4)
		n, err = io.ReadFull(reader, crcBuf)
		if err != nil || n != 4 {
			report.Errors = append(report.Errors, "missing CRC")
			break
		}

		storedCRC := binary.LittleEndian.Uint32(crcBuf)
		computedCRC := crc32Checksum(payload)

		if storedCRC != computedCRC {
			report.Healthy = false
			report.CorruptedEntries++
			diag := CorruptionDiagnostics{
				LastGoodSeq: lastGoodSeq,
				ExpectedCRC: computedCRC,
				ActualCRC:   storedCRC,
			}
			diag.diagnoseCause()
			report.CorruptionDetails = append(report.CorruptionDetails, diag)
			report.Errors = append(report.Errors,
				fmt.Sprintf("CRC mismatch after seq %d", lastGoodSeq))
			// Continue checking to find all corrupted entries
		}

		// Read trailer for v2+
		if frameVersion >= 2 {
			trailerBuf := make([]byte, 8)
			n, err = io.ReadFull(reader, trailerBuf)
			if err != nil || n != 8 {
				report.Errors = append(report.Errors, "missing trailer")
				break
			}

			storedTrailer := binary.LittleEndian.Uint64(trailerBuf)
			if storedTrailer != walTrailer {
				report.Errors = append(report.Errors,
					fmt.Sprintf("invalid trailer after seq %d", lastGoodSeq))
			}

			// Skip padding
			rawRecordLen := int64(9 + payloadLen + 4 + 8)
			alignedRecordLen := alignUp(rawRecordLen)
			paddingLen := alignedRecordLen - rawRecordLen
			if paddingLen > 0 {
				paddingBuf := make([]byte, paddingLen)
				io.ReadFull(reader, paddingBuf)
			}
		}

		// Decode entry for sequence tracking. A frame the key cannot open is
		// not a damaged record to count and continue past: the check reports
		// the refusal instead of producing a report from ciphertext.
		payload, payloadVersion, err := frameReader.plaintext(payload, frameVersion)
		if err != nil {
			return nil, fmt.Errorf("wal: integrity check after seq %d: %w", lastGoodSeq, err)
		}
		entry, err := WALEntry{}, error(nil)
		_, err = processWALEntryPayload(walPayloadDecode, nil, &entry, payload, payloadVersion)
		if err != nil {
			if storedCRC == computedCRC {
				report.CorruptedEntries++
			}
			report.Healthy = false
			report.Errors = append(report.Errors, fmt.Sprintf("cannot decode entry after seq %d: %v", lastGoodSeq, err))
			continue
		}

		if storedCRC == computedCRC {
			logical, complete, spanErr := spanned.add(entry, payloadVersion)
			if spanErr != nil {
				report.Healthy = false
				report.CorruptedEntries++
				report.Errors = append(report.Errors, spanErr.Error())
				continue
			}
			if !complete {
				continue
			}
			entry = logical
		}
		report.TotalEntries++
		if storedCRC == computedCRC {
			report.ValidEntries++
			lastGoodSeq = entry.Sequence

			if report.FirstSeq == 0 {
				report.FirstSeq = entry.Sequence
			}
			report.LastSeq = entry.Sequence
		}
	}

	return report, nil
}

// syncDir is implemented in platform-specific files:
// - wal_sync_unix.go: Unix/Linux/macOS (uses os.Open + Sync)
// - wal_sync_windows.go: Windows (no-op, NTFS handles this automatically)

// Snapshot represents a point-in-time snapshot of the database.
type Snapshot struct {
	Sequence  uint64           `json:"sequence"`
	Timestamp time.Time        `json:"timestamp"`
	Nodes     []*Node          `json:"nodes"`
	Edges     []*Edge          `json:"edges"`
	Schemas   []SnapshotSchema `json:"schemas,omitempty"`
	Version   string           `json:"version"`
}

// CreateSnapshot creates a point-in-time snapshot from the engine.
func (w *WAL) CreateSnapshot(engine Engine) (*Snapshot, error) {
	if w.work.Closing() {
		return nil, ErrWALClosed
	}

	if err := checkNativeSnapshotPublication(engine); err != nil {
		return nil, err
	}

	// Get current sequence
	seq := w.sequence.Load()

	// Checkpoint before snapshot
	if err := w.Checkpoint(); err != nil {
		return nil, fmt.Errorf("wal: checkpoint failed: %w", err)
	}

	// Every stored node and edge: the ones the visibility layer hides from
	// reads are stored data too.
	nodes, err := CollectStoredNodes(context.Background(), engine)
	if err != nil {
		return nil, fmt.Errorf("wal: failed to get nodes: %w", err)
	}

	edges, err := CollectStoredEdges(context.Background(), engine)
	if err != nil {
		return nil, fmt.Errorf("wal: failed to get edges: %w", err)
	}
	var schemas []SnapshotSchema
	if err := streamSnapshotSchemas(context.Background(), engine, func(schema SnapshotSchema) error {
		schemas = append(schemas, schema)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("wal: failed to get schemas: %w", err)
	}

	return &Snapshot{
		Sequence:  seq,
		Timestamp: time.Now(),
		Nodes:     nodes,
		Edges:     edges,
		Schemas:   schemas,
		Version:   "1.0",
	}, nil
}

// SaveSnapshot writes a snapshot to disk with full durability guarantees.
// It writes lossless NDS2 v3 frames using write-to-temp + atomic rename.
// Older binaries reject this format; retain a pre-upgrade backup for rollback.
func SaveSnapshot(snapshot *Snapshot, path string) error {
	return saveSnapshot(snapshot, path, syncDir)
}

func saveSnapshot(snapshot *Snapshot, path string, syncDirectory func(string) error) error {
	// Create directory if needed
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("wal: failed to create snapshot directory: %w", err)
	}

	// Write to temp file first
	tmpPath := path + ".tmp"
	file, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("wal: failed to create snapshot file: %w", err)
	}

	// Use the versioned lossless framed transport; legacy JSON remains readable.
	if err := writeSnapshotCollection(file, snapshot); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("wal: failed to encode snapshot: %w", err)
	}

	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("wal: failed to sync snapshot: %w", err)
	}
	file.Close()

	// Atomic rename
	if err := os.Rename(tmpPath, path); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("wal: failed to rename snapshot: %w", err)
	}

	// Sync directory to ensure rename is durable
	// Without this, the rename may not survive a crash on some filesystems
	if err := syncDirectory(dir); err != nil {
		return fmt.Errorf("wal: failed to sync snapshot directory: %w", err)
	}

	return nil
}

// LoadSnapshot reads legacy JSON or NDS2 v1/v2/v3 framed snapshots from disk.
func LoadSnapshot(ctx context.Context, path string) (*Snapshot, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("wal: failed to open snapshot: %w", err)
	}
	defer file.Close()

	streaming, err := IsStreamingSnapshot(path)
	if err != nil {
		return nil, fmt.Errorf("wal: failed to inspect snapshot: %w", err)
	}
	var snapshot Snapshot
	if streaming {
		snapshot.Version = "1.0"
		metadata, err := readSnapshot(ctx, file, snapshotCollectionVisitor{snapshot: &snapshot}, &snapshot, materializedSnapshotRecordSize)
		if err != nil {
			return nil, fmt.Errorf("wal: failed to decode snapshot: %w", err)
		}
		snapshot.Sequence = metadata.Sequence
		snapshot.Timestamp = metadata.Timestamp
		return &snapshot, nil
	}
	if err := decodeLegacyRecoveryJSON(file, &snapshot); err != nil {
		return nil, fmt.Errorf("wal: failed to decode snapshot: %w", err)
	}

	return &snapshot, nil
}

// snapshotFileInfo holds path and mod time for retention pruning.
type snapshotFileInfo struct {
	path    string
	modTime time.Time
}

// PruneOldSnapshotFiles removes old snapshot files in dir according to cfg retention.
// Keeps at most SnapshotRetentionMaxCount snapshots (newest by mtime) and deletes
// any older than SnapshotRetentionMaxAge. Idempotent; safe to call after each save.
func PruneOldSnapshotFiles(dir string, cfg *WALConfig) error {
	if cfg == nil || (cfg.SnapshotRetentionMaxCount <= 0 && cfg.SnapshotRetentionMaxAge <= 0) {
		return nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("wal: list snapshot dir: %w", err)
	}
	var files []snapshotFileInfo
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, "snapshot-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil {
			continue
		}
		files = append(files, snapshotFileInfo{path: path, modTime: info.ModTime()})
	}
	if len(files) == 0 {
		return nil
	}
	now := time.Now()
	if cfg.SnapshotRetentionMaxAge > 0 {
		cutoff := now.Add(-cfg.SnapshotRetentionMaxAge)
		var kept []snapshotFileInfo
		for _, f := range files {
			if f.modTime.After(cutoff) {
				kept = append(kept, f)
			} else {
				_ = os.Remove(f.path)
			}
		}
		files = kept
	}
	if cfg.SnapshotRetentionMaxCount <= 0 || len(files) <= cfg.SnapshotRetentionMaxCount {
		return nil
	}
	sort.Slice(files, func(i, j int) bool { return files[i].modTime.After(files[j].modTime) })
	for i := cfg.SnapshotRetentionMaxCount; i < len(files); i++ {
		_ = os.Remove(files[i].path)
	}
	return nil
}

// WALSnapshotMode selects the post-snapshot WAL work ManageSnapshot performs.
type WALSnapshotMode uint8

const (
	// WALSnapshotTruncate reclaims the entries a snapshot covers. With WAL
	// retention configured (RetentionMaxAge or RetentionMaxSegments, e.g.
	// NORNICDB_WAL_RETENTION_MAX_AGE) entries are not dropped: the active WAL is
	// sealed into a segment and retention removes only the sealed segments the
	// snapshot covers that are past their age or count. Those entries stay
	// readable (db.txlog.entries, replication, audit) for the retention period;
	// recovery replays only entries after the snapshot. Without retention the
	// covered entries are dropped.
	WALSnapshotTruncate WALSnapshotMode = iota
	// WALSnapshotRetention applies segment retention to sealed segments only. It
	// never rotates or rewrites the active WAL and never seals property epochs.
	WALSnapshotRetention
)

// String returns the stable mode name used in logs and test subtests.
func (m WALSnapshotMode) String() string {
	switch m {
	case WALSnapshotTruncate:
		return "truncate"
	case WALSnapshotRetention:
		return "retention"
	default:
		return "unknown"
	}
}

// ManageSnapshot is the single owner of post-snapshot WAL management. Call it
// after SaveSnapshot succeeds. Both modes take w.mu once and report ErrWALClosed
// on a closed WAL.
//
// WALSnapshotTruncate validates the WAL first. It is crash-safe:
//  1. Validate and read the current WAL before closing it
//  2. Write and sync a new WAL with only post-snapshot entries
//  3. Atomically rename the new WAL over the old file
//  4. Reopen the WAL for appends
//
// If the system crashes during truncation:
//   - Old WAL remains intact (rename is atomic)
//   - Recovery will replay full WAL (safe, just slower)
//   - Retry truncation on next snapshot
//
// WALSnapshotRetention deletes sealed segments a snapshot covers that retention
// no longer keeps. A zero snapshot sequence is a no-op.
//
// Example:
//
//	snapshot, _ := wal.CreateSnapshot(engine)
//	SaveSnapshot(snapshot, "data/snapshot.json")
//	wal.ManageSnapshot(ctx, snapshot.Sequence, WALSnapshotTruncate)  // Reclaim disk space
//	wal.ManageSnapshot(ctx, snapshot.Sequence, WALSnapshotRetention) // Retention only
func (w *WAL) ManageSnapshot(ctx context.Context, snapshotSeq uint64, mode WALSnapshotMode) error {
	if w.work.Closing() {
		return ErrWALClosed
	}
	if mode != WALSnapshotTruncate && mode != WALSnapshotRetention {
		return fmt.Errorf("wal: invalid WAL snapshot mode %d", mode)
	}
	if w.beforeSnapshotLock != nil {
		w.beforeSnapshotLock()
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	// Close publishes the closed state while holding the same lock. It may
	// have won after the optimistic check above and before this acquisition.
	if w.work.Closing() {
		return ErrWALClosed
	}

	if mode != WALSnapshotTruncate {
		return w.retainSealedSegmentsLocked(ctx, snapshotSeq, false)
	}

	// An encrypted payload visit already validates the version and opens
	// each frame. Use that pass for a flushed journal under w.mu. Retention
	// can remove files without visiting them, and a flush can change the
	// active file, so both still need validation up front.
	scan := w.frameReader().borrowing()
	var incomplete bool
	if scan.cipher != nil && !w.retainsSegments() && w.writer.Buffered() == 0 {
		scan.incomplete = &incomplete
	} else if err := validateWALFormat(w.config.Dir, WALValidateCurrent, nil, scan); err != nil {
		return fmt.Errorf("wal: cannot truncate before validating WAL: %w", err)
	}

	if w.retainsSegments() {
		if err := w.rotateSegmentLocked(w.sequence.Load()); err != nil {
			return fmt.Errorf("wal: failed to seal segment before retention: %w", err)
		}
		// Retirement can remove anchors from the old journal. Clear their
		// volatile proofs even if segment cleanup fails partway through.
		w.advanceManagedVectorGeneration()
		if err := w.retainSealedSegmentsLocked(ctx, snapshotSeq, true); err != nil {
			return err
		}
		if err := w.rebuildRetainedManagedVectorProofsLocked(ctx, snapshotSeq); err != nil {
			return fmt.Errorf("wal: retain managed vector proofs: %w", err)
		}
		return w.sealPropertyEpochsLocked()
	}

	// Flush pending writes before truncation
	if err := w.syncLocked(); err != nil {
		return fmt.Errorf("wal: failed to flush before truncate: %w", err)
	}

	walPath := walActivePath(w.config.Dir)
	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return fmt.Errorf("wal: cannot load segments for truncation: %w", err)
	}

	// A failed read may include entries newer than the snapshot. Rewriting the
	// file from a best-effort subset would turn an observable failure into data
	// loss, so leave the active handle and WAL intact for recovery.
	//
	// The preflight keeps one payload visitor pass per file: a sealed segment
	// is counted and checked for entries newer than the snapshot without
	// retaining its payloads, and the active file contributes only the entries
	// the rewrite keeps. It finishes before the active file is closed or any
	// retained file changes.
	var retainedSegments, coveredSegments []WALSegment
	var retainedSegmentBytes, retainedCount int64
	// Preserve bounded proofs from records newer than this snapshot while the
	// preflight already reads them. Retirement clears proofs of older anchors.
	var retainedVectorProofs walManagedAnchorCache
	// The replacement is private until the complete scan, flush and sync
	// succeed. A late read or write error leaves the live handle untouched.
	var tmpFile *os.File
	var tmpPath string
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()
	var tmpWriter *bufio.Writer
	var bytesWritten int64
	var retainedEpoch *WALPropertyEpoch
	var rewriteErr error
	unreadableKind := "WAL"
	preflightErr := func() error {
		for _, segment := range manifest.Segments {
			path, pathErr := resolveWALSegmentPath(w.config.Dir, segment.Path)
			if pathErr != nil {
				return pathErr
			}
			sawNewer := false
			if err := visitWALEntriesWithLogger(ctx, path, nil, walPayloadBorrowed, scan, func(entry WALEntry) error {
				if entry.Sequence > snapshotSeq {
					sawNewer = true
					retainedCount++
					retainedVectorProofs.retainProof(&entry)
				}
				return nil
			}); err != nil {
				return err
			}
			// Never discard a segment based solely on inaccurate range metadata.
			if segment.LastSeq > snapshotSeq || sawNewer {
				// Retained segments stay in place. Folding them into the new
				// active file would duplicate their records if the process
				// stopped before cleanup.
				retainedSegments = append(retainedSegments, segment)
				retainedSegmentBytes += segment.SizeBytes
				continue
			}
			coveredSegments = append(coveredSegments, segment)
		}
		unreadableKind = "active WAL"
		tmpFile, err = os.CreateTemp(w.config.Dir, ".wal-truncate-*")
		if err != nil {
			return fmt.Errorf("wal: failed to create temp WAL: %w", err)
		}
		tmpPath = tmpFile.Name()
		tmpWriter = bufio.NewWriterSize(tmpFile, 64*1024)
		entryBuf := walJSONBufPool.Get().(*bytes.Buffer)
		defer putWALBuffer(entryBuf)
		var frame []byte
		return visitWALEntriesWithLogger(ctx, walPath, nil, walPayloadBorrowed, scan, func(entry WALEntry) error {
			if entry.Sequence <= snapshotSeq {
				return nil
			}
			retainedVectorProofs.retainProof(&entry)
			// Write before the next visit reuses the borrowed frame. Only the
			// property authority and write scratch survive the callback.
			var n int64
			n, rewriteErr = w.writeRetainedPropertyEpochLocked(tmpWriter, &retainedEpoch, entry)
			if rewriteErr != nil {
				return fmt.Errorf("wal: retain property epoch: %w", rewriteErr)
			}
			bytesWritten += n
			var record walRecordFrames
			record, rewriteErr = encodeStoredRecord(entryBuf, &entry)
			if rewriteErr != nil {
				return fmt.Errorf("wal: failed to serialize entry seq %d: %w", entry.Sequence, rewriteErr)
			}
			record.batchScratch = &frame
			n, rewriteErr = record.write(tmpWriter, w.cipher)
			if rewriteErr != nil {
				return fmt.Errorf("wal: failed to write entry seq %d: %w", entry.Sequence, rewriteErr)
			}
			bytesWritten += n
			retainedCount++
			return nil
		})
	}()
	if rewriteErr != nil {
		return preflightErr
	}
	// A torn trailer can stop the visitor before the frame is opened.
	// Restore the full format check on incomplete scans and preserve the
	// original error precedence before any corruption handling or rewrite.
	if scan.incomplete != nil && (incomplete || preflightErr != nil) {
		if err := validateWALFormat(w.config.Dir, WALValidateCurrent, nil, scan); err != nil {
			return fmt.Errorf("wal: cannot truncate before validating WAL: %w", err)
		}
	}
	if preflightErr != nil {
		if errors.Is(preflightErr, ErrWALCorrupted) || errors.Is(preflightErr, ErrWALChecksumFailed) {
			diag := &CorruptionDiagnostics{
				Timestamp:      time.Now(),
				WALPath:        walPath,
				BackupPath:     w.backupCorruptedWAL(walPath),
				RecoveryAction: "truncate_refused",
			}
			if fi, err := os.Stat(walPath); err == nil {
				diag.FileSize = fi.Size()
			}
			diag.diagnoseCause()
			w.reportCorruption(diag, preflightErr)
		}
		return fmt.Errorf("wal: cannot truncate unreadable %s: %w", unreadableKind, preflightErr)
	}

	if err := tmpWriter.Flush(); err != nil {
		return fmt.Errorf("wal: failed to flush temp WAL: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("wal: failed to sync temp WAL: %w", err)
	}
	err = tmpFile.Close()
	tmpFile = nil
	if err != nil {
		return fmt.Errorf("wal: failed to close temp WAL: %w", err)
	}
	if err := w.file.Close(); err != nil {
		return fmt.Errorf("wal: failed to close for truncate: %w", err)
	}

	// Atomically rename temp WAL over old WAL
	replace := os.Rename
	if w.truncateReplace != nil {
		replace = w.truncateReplace
	}
	if err := replace(tmpPath, walPath); err != nil {
		w.reopenWAL()
		return fmt.Errorf("wal: failed to rename truncated WAL: %w", err)
	}
	// The old file is no longer the active journal after rename. Drop proofs
	// of its anchors even if a later directory sync or manifest write fails.
	w.advanceManagedVectorGeneration()

	tmpPath = "" // The replacement now owns the active name.
	// Sync directory to ensure rename is durable
	if err := syncDir(w.config.Dir); err != nil {
		w.reopenWAL()
		return fmt.Errorf("wal: failed to sync directory: %w", err)
	}

	// Reopen WAL for appends
	if err := w.reopenWAL(); err != nil {
		return fmt.Errorf("wal: failed to reopen after truncate: %w", err)
	}

	// Publish the retained segment set only after the active replacement is
	// durable. Removed segments contain no entries newer than the snapshot.
	manifest.Segments = retainedSegments
	if snapshotSeq > manifest.RetiredThrough {
		manifest.RetiredThrough = snapshotSeq
	}
	manifest.ManagedVectorSnapshotSequence = 0
	manifest.ManagedVectorSnapshotName = ""
	if _, err := accessWALManifest(w.config.Dir, walPublishManifest, manifest); err != nil {
		return fmt.Errorf("wal: failed to publish truncated segments: %w", err)
	}
	for _, segment := range coveredSegments {
		path, pathErr := resolveWALSegmentPath(w.config.Dir, segment.Path)
		if pathErr != nil {
			return pathErr
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("wal: failed to remove covered segment: %w", err)
		}
	}
	if len(coveredSegments) > 0 {
		if err := syncDir(walSegmentsDir(w.config.Dir)); err != nil {
			return fmt.Errorf("wal: failed to sync truncated segments: %w", err)
		}
	}

	// reopenWAL already loaded the replacement's active segment state.
	// Publishing the manifest and removing sealed segments leave it intact.
	w.entries.Store(retainedCount)
	w.bytes.Store(bytesWritten + retainedSegmentBytes)
	// Restore only proofs carried by records retained after the snapshot cut.
	retainedVectorProofs.rebase(w.managedVectorAnchorCacheEpoch)
	w.managedVectorAnchors = retainedVectorProofs

	w.propertyEpoch, w.propertyEpochKnown, w.propertyEpochFormatChecked = retainedEpoch, true, true
	return w.sealPropertyEpochsLocked()
}

// rebuildRetainedManagedVectorProofsLocked visits only post-cut segments and
// the active tail after retention has published its manifest. It retains
// fixed-size v2 proofs, never entity bodies or vectors. A failed scan leaves
// the cache empty, which only causes a later complete anchor to be written.
func (w *WAL) rebuildRetainedManagedVectorProofsLocked(ctx context.Context, snapshotSeq uint64) error {
	if w.sequence.Load() <= snapshotSeq {
		return nil
	}
	var proofs walManagedAnchorCache
	if err := w.visitManagedVectorTailLocked(ctx, snapshotSeq, func(entry WALEntry) error {
		proofs.retainProof(&entry)
		return nil
	}); err != nil {
		return err
	}
	proofs.rebase(w.managedVectorAnchorCacheEpoch)
	w.managedVectorAnchors = proofs
	return nil
}

// visitManagedVectorTailLocked visits only the journal newer than a completed
// snapshot. The caller owns w.mu, so no new acknowledgement or property edit
// can race the observation. Retention may keep older segments on disk, but
// their records do not contribute to this snapshot's proof.
func (w *WAL) visitManagedVectorTailLocked(ctx context.Context, snapshotSeq uint64, visit func(WALEntry) error) error {
	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return err
	}
	scan := w.frameReader().borrowing()
	var incomplete bool
	scan.incomplete = &incomplete
	visitNewer := func(entry WALEntry) error {
		if entry.Sequence <= snapshotSeq {
			return nil
		}
		return visit(entry)
	}
	for _, segment := range manifest.Segments {
		// LastSeq is advisory: older manifests can understate a segment's
		// physical tail. Visit it and filter by each verified record's
		// sequence so a post-cut audit cannot be hidden from the proof.
		path, pathErr := resolveWALSegmentPath(w.config.Dir, segment.Path)
		if pathErr != nil {
			return pathErr
		}
		incomplete = false
		if err := visitWALEntriesWithLogger(ctx, path, nil, walPayloadBorrowed, scan, visitNewer); err != nil {
			return err
		}
		if incomplete {
			return fmt.Errorf("wal: incomplete retained segment %s cannot prove vector coverage: %w", segment.Path, ErrWALCorrupted)
		}
	}
	incomplete = false
	if err := visitWALEntriesWithLogger(ctx, walActivePath(w.config.Dir), nil, walPayloadBorrowed, scan, visitNewer); err != nil {
		return err
	}
	if incomplete {
		return fmt.Errorf("wal: incomplete active journal cannot prove vector coverage: %w", ErrWALCorrupted)
	}
	return nil
}

// retainsSegments reports whether WAL retention is configured: sealed
// segments are then kept for their age or count after a snapshot instead of
// being dropped by WALSnapshotTruncate.
func (w *WAL) retainsSegments() bool {
	return w.config.RetentionMaxAge > 0 || w.config.RetentionMaxSegments > 0
}

// retainSealedSegmentsLocked deletes sealed segments that are safe to drop
// after a snapshot. Segments are only deleted if their last sequence is
// <= snapshotSeq, and the manifest is published before their files are removed.
// Only segments already listed in the manifest are touched: the active WAL is
// neither rotated nor rewritten and no property epoch is sealed. The caller
// owns w.mu.
func (w *WAL) retainSealedSegmentsLocked(ctx context.Context, snapshotSeq uint64, snapshotCovered bool) error {
	if snapshotSeq == 0 {
		return nil
	}

	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return err
	}
	if snapshotCovered {
		manifest.ManagedVectorSnapshotSequence = 0
		manifest.ManagedVectorSnapshotName = ""
		if snapshotSeq > manifest.SnapshotCoveredThrough {
			manifest.SnapshotCoveredThrough = snapshotSeq
		}
	}
	if len(manifest.Segments) == 0 {
		if snapshotCovered {
			_, err = accessWALManifest(w.config.Dir, walPublishManifest, manifest)
			return err
		}
		return nil
	}

	now := time.Now()
	cutoff := now.Add(-w.config.RetentionMaxAge)

	var candidates []WALSegment
	var keep []WALSegment
	for _, seg := range manifest.Segments {
		if seg.LastSeq <= snapshotSeq {
			candidates = append(candidates, seg)
		} else {
			keep = append(keep, seg)
		}
	}

	if w.config.RetentionMaxAge > 0 {
		var remaining []WALSegment
		for _, seg := range candidates {
			if seg.CreatedAt.After(cutoff) {
				keep = append(keep, seg)
			} else {
				remaining = append(remaining, seg)
			}
		}
		candidates = remaining
	}

	if w.config.RetentionMaxSegments > 0 && len(candidates) > 0 {
		sort.Slice(candidates, func(i, j int) bool {
			return candidates[i].LastSeq < candidates[j].LastSeq
		})
		keepCount := min(len(candidates), w.config.RetentionMaxSegments)
		keep = append(keep, candidates[len(candidates)-keepCount:]...)
		candidates = candidates[:len(candidates)-keepCount]
	}

	// Range metadata is advisory. Before publishing a deletion, verify each
	// selected file's actual records. A segment that physically crosses the
	// snapshot cut must remain available even when its LastSeq is understated.
	// Refuse retirement on an unreadable file; removing a partial scan could
	// lose a committed record needed by recovery.
	safe := candidates[:0]
	observedRetired := manifest.RetiredThrough
	scan := w.frameReader().borrowing()
	var incomplete bool
	scan.incomplete = &incomplete
	for _, segment := range candidates {
		path, err := resolveWALSegmentPath(w.config.Dir, segment.Path)
		if err != nil {
			return err
		}
		var observedLast uint64
		incomplete = false
		err = visitWALEntriesWithLogger(ctx, path, nil, walPayloadBorrowed, scan, func(entry WALEntry) error {
			observedLast = max(observedLast, entry.Sequence)
			return nil
		})
		if err != nil {
			return fmt.Errorf("wal: cannot validate retained segment %s before deletion: %w", segment.Path, err)
		}
		if incomplete {
			return fmt.Errorf("wal: cannot delete incomplete retained segment %s: %w", segment.Path, ErrWALCorrupted)
		}
		if observedLast == 0 && segment.LastSeq != 0 {
			return fmt.Errorf("wal: cannot delete empty retained segment %s with a recorded sequence range: %w", segment.Path, ErrWALCorrupted)
		}
		if observedLast > snapshotSeq {
			keep = append(keep, segment)
			continue
		}
		safe = append(safe, segment)
		// An older writer could reserve a sequence without completing its
		// record. Keep that published upper bound when the file is retired.
		observedRetired = max(observedRetired, observedLast, segment.LastSeq)
	}
	candidates = safe

	manifest.Segments = keep
	if snapshotCovered && snapshotSeq > manifest.SnapshotCoveredThrough {
		manifest.SnapshotCoveredThrough = snapshotSeq
	}
	manifest.RetiredThrough = observedRetired
	sort.Slice(manifest.Segments, func(i, j int) bool {
		return manifest.Segments[i].FirstSeq < manifest.Segments[j].FirstSeq
	})

	if _, err := accessWALManifest(w.config.Dir, walPublishManifest, manifest); err != nil {
		return err
	}
	if !snapshotCovered && len(candidates) > 0 {
		// Standalone retention can retire the only durable copy of a cached
		// anchor too. Discard volatile proofs as soon as that retirement is
		// published, even if removing a file later returns an error.
		w.advanceManagedVectorGeneration()
	}
	for _, seg := range candidates {
		if err := os.Remove(filepath.Join(walSegmentsDir(w.config.Dir), seg.Path)); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("wal: remove retained segment: %w", err)
		}
	}
	if len(candidates) > 0 {
		return syncDir(walSegmentsDir(w.config.Dir))
	}
	return nil
}

// reopenWAL reopens the WAL file for appending.
// Called after truncation or other operations that close the file.
func (w *WAL) reopenWAL() error {
	walPath := walActivePath(w.config.Dir)
	file, err := os.OpenFile(walPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("wal: failed to reopen: %w", err)
	}

	w.propertyEpochKnown, w.propertyEpochFormatChecked = false, false
	w.file = file
	w.setWriterLocked(file)
	w.segmentFirstSeq = 0
	w.segmentEntries = 0
	w.segmentBytes = 0
	w.segmentCreatedAt = time.Time{}
	w.loadActiveSegmentState()

	return nil
}

// ReadWALEntries reads all entries from a WAL file.
// Reads the current atomic WAL format; older WAL formats are rejected.
// Returns error on corruption of critical entries (nodes, edges).
// Embedding updates are safe to skip as they can be regenerated.
//
// A nil logger discards recovery diagnostics. ctx supplies diagnostic provenance;
// reading the WAL does not cancel accepted recovery work.
func ReadWALEntries(ctx context.Context, walPath string, logger *slog.Logger) ([]WALEntry, error) {
	return readWALEntries(ctx, walPath, logger, walFrameReader{})
}

// readWALEntries reads one journal file in the frame format frameReader accepts.
func readWALEntries(ctx context.Context, walPath string, logger *slog.Logger, frameReader walFrameReader) ([]WALEntry, error) {
	entries := make([]WALEntry, 0)
	err := visitWALEntriesWithLogger(ctx, walPath, logger, walPayloadRetained, frameReader, func(entry WALEntry) error {
		entries = append(entries, entry)
		return nil
	})
	return entries, err
}

// walPayloadLifetime specifies whether a visitor may retain entry.Data after
// returning. Borrowed scans reuse frame storage; retained scans preserve the
// existing recovery and diagnostic reader ownership contract.
type walPayloadLifetime uint8

const (
	walPayloadRetained walPayloadLifetime = iota
	walPayloadBorrowed
)

func visitWALEntriesWithLogger(ctx context.Context, walPath string, logger *slog.Logger, lifetime walPayloadLifetime, frameReader walFrameReader, visit func(WALEntry) error) error {
	if logger == nil {
		logger = discardWALSlog()
	}
	file, err := os.Open(walPath)
	if err != nil {
		return fmt.Errorf("wal: failed to open: %w", err)
	}
	defer file.Close()

	// Peek at first 4 bytes to detect format
	header := make([]byte, 4)
	n, err := file.Read(header)
	if err == io.EOF {
		return nil // Empty file
	}
	if err != nil {
		return fmt.Errorf("wal: failed to read header: %w", err)
	}
	if n == 0 {
		return nil
	}

	// Reset to beginning
	if _, err := file.Seek(0, 0); err != nil {
		return fmt.Errorf("wal: failed to seek: %w", err)
	}

	// The current atomic format starts with magic "WALE".
	magic := binary.LittleEndian.Uint32(header)
	if magic == walMagic {
		return visitAtomicWALEntries(ctx, file, logger, lifetime, frameReader, visit)
	}

	return fmt.Errorf("%w: unrecognized WAL header in %s", ErrWALUnsupportedVersion, walPath)
}

func visitAtomicWALEntries(ctx context.Context, file *os.File, logger *slog.Logger, lifetime walPayloadLifetime, frameReader walFrameReader, visit func(WALEntry) error) error {
	visit = withWALPropertyEpochs(visit)
	if logger == nil {
		logger = discardWALSlog()
	}
	var skippedEmbeddings int
	var partialWriteDetected bool
	var lastGoodSeq uint64
	var offset uint64
	if lifetime == walPayloadBorrowed {
		frameReader = frameReader.borrowing()
	} else {
		frameReader.scratch = nil
	}
	// One logical entry per spanned record; an incomplete group (one whose
	// last part the file does not hold) is not delivered.
	var spanned walRecordAssembler

	reader := bufio.NewReader(file)
	headerBuf := make([]byte, 9) // magic(4) + version(1) + length(4)

	for {
		// Read header
		n, err := io.ReadFull(reader, headerBuf)
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			// Partial header = incomplete write at end of file
			partialWriteDetected = true
			break
		}
		if err != nil {
			return fmt.Errorf("wal: failed to read entry header: %w", err)
		}
		if n != 9 {
			partialWriteDetected = true
			break
		}

		// Verify magic
		magic := binary.LittleEndian.Uint32(headerBuf[0:4])
		if magic != walMagic {
			return fmt.Errorf("%w: invalid magic at offset, expected WALE", ErrWALCorrupted)
		}

		// Read version (for future compatibility)
		frameVersion := headerBuf[4]
		if err := frameReader.version(frameVersion); err != nil {
			return err
		}

		// Read payload length
		payloadLen := binary.LittleEndian.Uint32(headerBuf[5:9])
		if walFrameOversized(payloadLen, frameVersion) {
			entry, length, err := readOversizedEmbeddingAudit(reader, payloadLen, frameVersion)
			if err != nil {
				return fmt.Errorf("%w: entry size %d exceeds maximum %d: %w", ErrWALCorrupted, payloadLen, walMaxEntrySize, err)
			}
			offset += uint64(length)
			entry.recordEnd = offset
			if err := visit(entry); err != nil {
				return err
			}
			lastGoodSeq = entry.Sequence
			continue
		}

		recordLen := int64(9 + payloadLen + 4)
		if frameVersion >= 2 {
			recordLen = alignUp(recordLen + 8)
		}
		offset += uint64(recordLen)
		// Read payload
		payload := frameReader.buffer(payloadLen)
		n, err = io.ReadFull(reader, payload)
		if err == io.ErrUnexpectedEOF || uint32(n) != payloadLen {
			// Partial payload = incomplete write
			partialWriteDetected = true
			break
		}
		if err != nil {
			return fmt.Errorf("wal: failed to read payload: %w", err)
		}

		// Read CRC
		crcBuf := make([]byte, 4)
		n, err = io.ReadFull(reader, crcBuf)
		if err == io.ErrUnexpectedEOF || n != 4 {
			// Missing CRC = incomplete write
			partialWriteDetected = true
			break
		}
		if err != nil {
			return fmt.Errorf("wal: failed to read CRC: %w", err)
		}

		// If a regenerable embedding is corrupt, consume the entire frame before
		// advancing; its trailer and alignment padding are not the next header.
		storedCRC := binary.LittleEndian.Uint32(crcBuf)
		computedCRC := crc32Checksum(payload)
		payloadVersion := frameVersion
		skipEmbedding := false
		if storedCRC != computedCRC {
			// The stored payload is not the bytes the writer framed, so it is
			// not decoded as a record: only an authenticated regenerable
			// embedding audit is skipped, and a frame this key cannot open is
			// refused instead of being read as one.
			if opened, openedVersion, openErr := frameReader.plaintext(payload, frameVersion); openErr == nil {
				entry, decodeErr := WALEntry{}, error(nil)
				_, decodeErr = processWALEntryPayload(walPayloadDecode, nil, &entry, opened, openedVersion)
				skipEmbedding = decodeErr == nil && entry.Operation == OpUpdateEmbedding
			}
			if !skipEmbedding {
				return fmt.Errorf("%w: CRC mismatch (stored=%x, computed=%x) after seq %d",
					ErrWALChecksumFailed, storedCRC, computedCRC, lastGoodSeq)
			}
		}

		// Version 2+: Read and verify trailer canary
		if frameVersion >= 2 {
			trailerBuf := make([]byte, 8)
			n, err = io.ReadFull(reader, trailerBuf)
			if err == io.ErrUnexpectedEOF || n != 8 {
				// Missing trailer = incomplete write
				partialWriteDetected = true
				break
			}
			if err != nil {
				return fmt.Errorf("wal: failed to read trailer: %w", err)
			}

			// Verify trailer canary
			storedTrailer := binary.LittleEndian.Uint64(trailerBuf)
			if storedTrailer != walTrailer {
				// Trailer mismatch indicates incomplete/corrupted write
				partialWriteDetected = true
				break
			}

			// Skip alignment padding
			// Record size so far: header(9) + payload(N) + crc(4) + trailer(8)
			rawRecordLen := int64(9 + payloadLen + 4 + 8)
			alignedRecordLen := alignUp(rawRecordLen)
			paddingLen := alignedRecordLen - rawRecordLen
			if paddingLen > 0 {
				paddingBuf := make([]byte, paddingLen)
				_, err = io.ReadFull(reader, paddingBuf)
				if err == io.ErrUnexpectedEOF {
					// Missing padding = incomplete write (rare edge case)
					partialWriteDetected = true
					break
				}
				if err != nil {
					return fmt.Errorf("wal: failed to read padding: %w", err)
				}
			}
		}

		if skipEmbedding {
			skippedEmbeddings++
			continue
		}

		// Decode entry: an encrypted frame is opened here, and the plaintext
		// payload it holds is what the entry format describes.
		payload, payloadVersion, err = frameReader.plaintext(payload, frameVersion)
		if err != nil {
			return fmt.Errorf("wal: frame after seq %d: %w", lastGoodSeq, err)
		}
		entry, err := WALEntry{}, error(nil)
		_, err = processWALEntryPayload(walPayloadDecode, nil, &entry, payload, payloadVersion)
		if err != nil {
			return fmt.Errorf("%w: failed to decode entry after seq %d: %v",
				ErrWALCorrupted, lastGoodSeq, err)
		}

		entry.recordEnd = offset
		// Also verify the inner data checksum
		expectedDataCRC := crc32Checksum(entry.Data)
		if entry.Checksum != expectedDataCRC {
			if entry.Operation == OpUpdateEmbedding {
				skippedEmbeddings++
				continue
			}
			return fmt.Errorf("%w: data checksum mismatch at seq %d",
				ErrWALChecksumFailed, entry.Sequence)
		}
		logical, complete, spanErr := spanned.add(entry, payloadVersion)
		if spanErr != nil {
			return spanErr
		}
		if !complete {
			continue
		}
		entry = logical
		entry.recordEnd = offset

		if err := visit(entry); err != nil {
			return err
		}
		lastGoodSeq = entry.Sequence
	}

	// A spanned record without its last part is reported as an incomplete
	// write, as a torn frame is; it is not delivered.
	if spanned.open() || spanned.dropped > 0 {
		partialWriteDetected = true
	}
	if partialWriteDetected {
		if frameReader.incomplete != nil {
			*frameReader.incomplete = true
		}
		logStorageEvent(ctx, logger, slog.LevelWarn, localization.StorageWALIncompleteWriteEvent())
	}
	if skippedEmbeddings > 0 {
		logStorageEvent(ctx, logger, slog.LevelWarn, localization.StorageWALCorruptedEmbeddingsSkippedEvent(skippedEmbeddings, "atomic"))
	}

	return nil
}

// readWALEntriesForTruncation does a best-effort read of WAL entries for truncation.
// Unlike ReadWALEntries, this function:
// 1. Ignores corrupted entries (they're being discarded anyway)
// 2. Only returns entries with sequence > afterSeq
// 3. Returns whatever entries could be salvaged
// This is safe because truncation only happens AFTER a snapshot is saved,
// so corrupted entries before the snapshot sequence are no longer needed.
func readWALEntriesForTruncation(walPath string, afterSeq uint64) ([]WALEntry, error) {
	return readWALEntriesForTruncationWithReader(walPath, afterSeq, walFrameReader{})
}

// readWALEntriesForTruncationWithReader salvages entries in frameReader's format.
func readWALEntriesForTruncationWithReader(walPath string, afterSeq uint64, frameReader walFrameReader) ([]WALEntry, error) {
	file, err := os.Open(walPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	// Peek at first 4 bytes to detect format
	header := make([]byte, 4)
	n, err := file.Read(header)
	if err == io.EOF || n == 0 {
		return []WALEntry{}, nil
	}
	if err != nil {
		return nil, err
	}

	if _, err := file.Seek(0, 0); err != nil {
		return nil, err
	}

	magic := binary.LittleEndian.Uint32(header)
	if magic == walMagic {
		return readAtomicWALEntriesForTruncationWithReader(file, afterSeq, frameReader)
	}
	return nil, fmt.Errorf("%w: unrecognized WAL header in %s", ErrWALUnsupportedVersion, walPath)
}

// readAtomicWALEntriesForTruncation reads atomic format entries, skipping corrupted ones.
func readAtomicWALEntriesForTruncation(file *os.File, afterSeq uint64) ([]WALEntry, error) {
	return readAtomicWALEntriesForTruncationWithReader(file, afterSeq, walFrameReader{})
}

func readAtomicWALEntriesForTruncationWithReader(file *os.File, afterSeq uint64, frameReader walFrameReader) ([]WALEntry, error) {
	var entries []WALEntry
	var offset uint64
	visit := withWALPropertyEpochs(func(entry WALEntry) error {
		if entry.Sequence > afterSeq {
			entries = append(entries, entry)
		}
		return nil
	})
	reader := bufio.NewReader(file)
	headerBuf := make([]byte, 9)
	var spanned walRecordAssembler

	for {
		n, err := io.ReadFull(reader, headerBuf)
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF || n != 9 {
			break // Partial header, stop reading
		}
		if err != nil {
			break
		}

		magic := binary.LittleEndian.Uint32(headerBuf[0:4])
		if magic != walMagic {
			break // Invalid magic, corrupted
		}

		frameVersion := headerBuf[4]
		if err := frameReader.version(frameVersion); err != nil {
			return entries, err
		}
		payloadLen := binary.LittleEndian.Uint32(headerBuf[5:9])
		if walFrameOversized(payloadLen, frameVersion) {
			entry, length, err := readOversizedEmbeddingAudit(reader, payloadLen, frameVersion)
			if err != nil {
				break // Preserve the existing best-effort boundary for corruption.
			}
			offset += uint64(length)
			entry.recordEnd = offset
			if err := visit(entry); err != nil {
				return entries, err
			}
			continue
		}

		recordLen := int64(9 + payloadLen + 4)
		if frameVersion >= 2 {
			recordLen = alignUp(recordLen + 8)
		}
		offset += uint64(recordLen)
		payload := make([]byte, payloadLen)
		n, err = io.ReadFull(reader, payload)
		if err != nil || uint32(n) != payloadLen {
			break
		}

		crcBuf := make([]byte, 4)
		n, err = io.ReadFull(reader, crcBuf)
		if err != nil || n != 4 {
			break
		}

		outerValid := binary.LittleEndian.Uint32(crcBuf) == crc32Checksum(payload)
		trailerValid := true

		// Version 2+: Read trailer
		if frameVersion >= 2 {
			trailerBuf := make([]byte, 8)
			n, err = io.ReadFull(reader, trailerBuf)
			if err != nil || n != 8 {
				break
			}
			trailerValid = binary.LittleEndian.Uint64(trailerBuf) == walTrailer
			// Skip alignment padding
			rawRecordLen := int64(9 + payloadLen + 4 + 8)
			alignedRecordLen := alignUp(rawRecordLen)
			paddingLen := alignedRecordLen - rawRecordLen
			if paddingLen > 0 {
				paddingBuf := make([]byte, paddingLen)
				_, err = io.ReadFull(reader, paddingBuf)
				if err != nil {
					break
				}
			}
		}

		// A frame this key cannot open is refused: best-effort salvage must not
		// turn ciphertext into a silent gap in dictionary authority.
		payload, payloadVersion, err := frameReader.plaintext(payload, frameVersion)
		if err != nil {
			return entries, fmt.Errorf("wal: retained frame after seq %d: %w", getLastSeq(entries), err)
		}
		entry, err := WALEntry{}, error(nil)
		_, err = processWALEntryPayload(walPayloadDecode, nil, &entry, payload, payloadVersion)
		if err != nil {
			_ = visit(WALEntry{propertyScopeReset: true})
			continue // Unknown record cannot carry dictionary authority across the gap
		}

		entry.recordEnd = offset
		if payloadVersion == walFormatVersionSpanned {
			// Best effort: a damaged part loses its whole record, never a prefix.
			if !outerValid || !trailerValid || entry.Checksum != crc32Checksum(entry.Data) {
				spanned.drop()
				continue
			}
			logical, complete, spanErr := spanned.add(entry, payloadVersion)
			if spanErr != nil {
				spanned.drop()
				continue
			}
			if !complete {
				continue
			}
			entry = logical
			entry.recordEnd = offset
		} else {
			spanned.drop()
		}
		if isWALPropertyEpoch(entry) && (!outerValid || !trailerValid || entry.Checksum != crc32Checksum(entry.Data)) {
			return entries, fmt.Errorf("%w: invalid retained property epoch", ErrWALCorrupted)
		}
		if !outerValid || !trailerValid {
			_ = visit(WALEntry{propertyScopeReset: true})
			entry.PropertyEpoch = nil
		}
		if err := visit(entry); err != nil {
			return entries, err
		}
	}

	return entries, nil
}

// getLastSeq returns the sequence number of the last entry, or 0 if empty.
func getLastSeq(entries []WALEntry) uint64 {
	if len(entries) == 0 {
		return 0
	}
	return entries[len(entries)-1].Sequence
}

// ReplayResult tracks the outcome of WAL replay for observability.
type ReplayResult struct {
	Applied int           // Successfully applied entries
	Skipped int           // Expected skips (duplicates, checkpoints)
	Failed  int           // Unexpected failures
	Errors  []ReplayError // Detailed error information
}

// ReplayError captures details about a failed replay entry.
type ReplayError struct {
	Sequence  uint64
	Operation OperationType
	Error     error
}

// HasCriticalErrors returns true if there were unexpected failures.
func (r ReplayResult) HasCriticalErrors() bool {
	return r.Failed > 0
}

// Summary returns a human-readable summary of replay results.
func (r ReplayResult) Summary() string {
	return fmt.Sprintf("applied=%d skipped=%d failed=%d", r.Applied, r.Skipped, r.Failed)
}

// WALReadScope selects whether a WAL read covers one file or its complete directory.
type WALReadScope uint8

const (
	// WALReadFile reads only the named WAL file.
	WALReadFile WALReadScope = iota
	// WALReadDirectory reads the active WAL and retained segments in order.
	WALReadDirectory
)

// ReadWALEntriesAfter reads entries after a sequence from the selected WAL scope.
func ReadWALEntriesAfter(ctx context.Context, path string, afterSeq uint64, scope WALReadScope) ([]WALEntry, error) {
	return readWALEntriesAfter(ctx, path, afterSeq, scope, walFrameReader{})
}

// readWALEntriesAfter reads the entries after afterSeq in frameReader's format.
func readWALEntriesAfter(ctx context.Context, path string, afterSeq uint64, scope WALReadScope, frameReader walFrameReader) ([]WALEntry, error) {
	var all []WALEntry
	var err error
	switch scope {
	case WALReadFile:
		all, err = readWALEntries(ctx, path, nil, frameReader)
	case WALReadDirectory:
		all, err = readWALEntriesFromDir(ctx, path, frameReader)
	default:
		return nil, fmt.Errorf("wal: invalid read scope %d", scope)
	}
	if err != nil {
		return nil, err
	}
	filtered := make([]WALEntry, 0, len(all))
	for _, entry := range all {
		if entry.Sequence > afterSeq {
			filtered = append(filtered, entry)
		}
	}
	return filtered, nil
}

// ReplayWALEntry applies a single WAL entry to the engine as its own recovery
// boundary. Uses the database name from the entry if present, otherwise wraps
// with default database. As with batch recovery, destination must be quiescent:
// no concurrent application writers may change the recovered graph or counts.
//
// A physical buffered commit transports entity bodies without the
// destination-local count deltas that justified them, so this boundary ends
// with the same authoritative count reconciliation the recovery batch owners
// run. A caller replaying a sequence as one recovery batch applies each record
// with replayWALEntry and completes the batch itself, so that reconciliation
// stays once per batch rather than once per record. ctx must be non-nil;
// its values are retained, while cancellation is detached to finish recovery.
func ReplayWALEntry(ctx context.Context, engine Engine, entry WALEntry) error {
	ctx = context.WithoutCancel(ctx)
	if err := replayWALEntry(ctx, engine, entry); err != nil {
		return err
	}
	if entry.Operation != OpBufferedCommit {
		return nil
	}
	if native, ok := UnwrapEngine(engine).(*BadgerEngine); ok && native != nil {
		return native.completeRecoveredCounts(ctx, nil)
	}
	return nil
}

// replayWALEntry applies a single WAL entry to the engine without completing
// the derived counts its physical replay did not transport.
func replayWALEntry(ctx context.Context, engine Engine, entry WALEntry) error {
	switch entry.Operation {
	case OpCheckpoint, OpTxBegin, OpTxCommit, OpTxAbort:
		// Control records do not change graph state.
		return nil
	}
	{
		// Retain engine state through provenance, import and physical apply.
		// A lifetime lease permits delegated CRUD to acquire its own write
		// barrier; holding that barrier here would risk recursive-read deadlock.
		if b, ok := UnwrapEngine(engine).(*BadgerEngine); ok {
			_, err := b.beginHelperTxn()
			if err != nil {
				return err
			}
			defer b.work.Leave()
		}
		if err := markRecoveryPropertyForeign(engine); err != nil {
			return err
		}
	}
	// Determine database name: use entry's database if present, otherwise infer from engine/config.
	dbName := entry.Database
	if dbName == "" {
		if namespaced, ok := engine.(*NamespacedEngine); ok {
			dbName = namespaced.Namespace()
		} else {
			globalConfig := config.LoadFromEnv()
			dbName = globalConfig.Database.DefaultDatabase
			if dbName == "" {
				dbName = "nornic" // Fallback
			}
		}
	}

	// Unwrap NamespacedEngine if present to avoid double-wrapping.
	baseEngine := engine
	if namespaced, ok := engine.(*NamespacedEngine); ok {
		baseEngine = namespaced.GetInnerEngine()
	}

	// Wrap base engine with NamespacedEngine for the entry's database.
	namespacedEngine := NewNamespacedEngine(baseEngine, dbName)

	switch entry.Operation {
	case OpDeletePrefix:
		var data walDeletePrefixData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return err
		}
		namespace, whole := wholeNamespaceFromPrefix(data.Prefix)
		if !whole || namespace != dbName {
			return fmt.Errorf("wal: invalid namespace retirement %q for %q: %w", data.Prefix, dbName, ErrInvalidData)
		}
		_, _, err := baseEngine.DeleteByPrefix(data.Prefix)
		return err
	case OpSchemaDefinition:
		var schema SnapshotSchema
		if err := decodeRecoveryPayload(entry.Data, &schema); err != nil {
			return err
		}
		if schema.Namespace != dbName {
			return fmt.Errorf("wal: schema namespace %q differs from entry database %q: %w", schema.Namespace, dbName, ErrInvalidData)
		}
		return restoreSnapshotSchema(ctx, baseEngine, schema)
	case OpEntityCommit:
		var data walEntityCommitData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return err
		}
		envelope, operations, err := data.decode()
		if err != nil {
			return err
		}
		receipt, err := SubmitAcceptedEntityTransaction(ctx, baseEngine, envelope, operations, nil)
		if err != nil {
			return err
		}
		if err := receipt.WaitOutcome(ctx).Err; err != nil {
			return err
		}
		if data.Schema != nil {
			if data.Schema.Namespace != dbName {
				return fmt.Errorf("wal: schema namespace %q differs from entry database %q: %w", data.Schema.Namespace, dbName, ErrInvalidData)
			}
			return restoreSnapshotSchema(ctx, baseEngine, *data.Schema)
		}
		return nil
	case OpCreateNode:
		var data WALNodeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal node: %w", err)
		}
		_, err := namespacedEngine.CreateNode(ctx, data.Node)
		return err

	case OpUpdateNode:
		var data WALNodeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal node: %w", err)
		}
		return namespacedEngine.UpdateNode(ctx, NodeUpdateRequest{After: data.Node})

	case OpUpdateEmbedding:
		return replayEmbeddingOutcome(ctx, namespacedEngine, entry)

	case opManagedVectorAnchor:
		// The anchor carries an acknowledged node's managed embedding state
		// and restores only that, onto the node the store has committed.
		return replayManagedVectorAnchor(ctx, namespacedEngine, entry)

	case OpDeleteNode:
		var data WALDeleteData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal delete: %w", err)
		}
		return namespacedEngine.DeleteNode(ctx, NodeID(data.ID))

	case OpCreateEdge:
		var data WALEdgeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal edge: %w", err)
		}
		return namespacedEngine.CreateEdge(ctx, data.Edge)

	case OpUpdateEdge:
		var data WALEdgeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal edge: %w", err)
		}
		return namespacedEngine.UpdateEdge(ctx, EdgeUpdateRequest{After: data.Edge})

	case OpDeleteEdge:
		var data WALDeleteData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal delete: %w", err)
		}
		return namespacedEngine.DeleteEdge(ctx, EdgeID(data.ID))

	case OpBulkNodes:
		var data WALBulkNodesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk nodes: %w", err)
		}
		return namespacedEngine.BulkCreateNodes(ctx, data.Nodes)

	case OpBulkEdges:
		var data WALBulkEdgesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk edges: %w", err)
		}
		return namespacedEngine.BulkCreateEdges(ctx, data.Edges)

	case OpBulkDeleteNodes:
		var data WALBulkDeleteNodesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk delete nodes: %w", err)
		}
		ids := make([]NodeID, len(data.IDs))
		for i, id := range data.IDs {
			ids[i] = NodeID(id)
		}
		return namespacedEngine.BulkDeleteNodes(ctx, ids)

	case OpBulkDeleteEdges:
		var data WALBulkDeleteEdgesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk delete edges: %w", err)
		}
		ids := make([]EdgeID, len(data.IDs))
		for i, id := range data.IDs {
			ids[i] = EdgeID(id)
		}
		return namespacedEngine.BulkDeleteEdges(ctx, ids)

	case OpBufferedCommit:
		// A write-behind commit's full payload. Replay it through the same
		// commit application path the flusher uses, so MVCC heads, ID
		// counters, indexes and caches all land identically. Only
		// Native Badger destinations, including their canonical engine wrappers,
		// support physical replay; other engines cannot materialize these keys.
		data, err := decodeBufferedWALRecord(entry)
		if err != nil {
			return err
		}
		b, ok := UnwrapEngine(baseEngine).(*BadgerEngine)
		if !ok || b == nil {
			return fmt.Errorf("wal: buffered commit replay requires a BadgerEngine destination, got %T", baseEngine)
		}
		if len(data.Ops) == 0 && len(data.Writes) == 0 && len(data.Deletes) == 0 {
			return nil
		}
		// Earlier semantic WAL records can have acknowledged bulk writes into
		// the destination buffer. Join the drain even when the pending-operation
		// metric is zero: a rotated transactional generation can still be
		// applying. FlushWriteBehind is a no-op when the buffer is disabled.
		if err := b.FlushWriteBehind(ctx); err != nil {
			return fmt.Errorf("wal: complete preceding writes before buffered replay: %w", err)
		}
		// The recovery boundary supplies its completion context, retaining
		// operation provenance independently of initiating cancellation.
		c, err := b.importBufferedWALRecord(ctx, &data, walForeignImport)
		if err != nil {
			return err
		}
		return b.applyBufferedCommits([]bufferedCommit{c})

	default:
		return fmt.Errorf("wal: unknown operation: %s", entry.Operation)
	}
}

// ErrNoUndoData means a WAL entry lacks the before image needed for undo.
var ErrNoUndoData = errors.New("wal: entry has no undo data")

// UndoWALEntry reverses a WAL entry using its stored before image during crash
// recovery. ctx must be non-nil; its values are retained, while cancellation is
// detached so compensation completes. Missing undo data returns ErrNoUndoData.
func UndoWALEntry(ctx context.Context, engine Engine, entry WALEntry) error {
	ctx = context.WithoutCancel(ctx)
	// Determine database name: use entry's database if present, otherwise infer from engine/config.
	dbName := entry.Database
	if dbName == "" {
		if namespaced, ok := engine.(*NamespacedEngine); ok {
			dbName = namespaced.Namespace()
		} else {
			globalConfig := config.LoadFromEnv()
			dbName = globalConfig.Database.DefaultDatabase
			if dbName == "" {
				dbName = "nornic" // Fallback
			}
		}
	}

	// Unwrap NamespacedEngine if present to avoid double-wrapping.
	baseEngine := engine
	if namespaced, ok := engine.(*NamespacedEngine); ok {
		baseEngine = namespaced.GetInnerEngine()
	}

	// Wrap base engine with NamespacedEngine for the entry's database.
	namespacedEngine := NewNamespacedEngine(baseEngine, dbName)

	switch entry.Operation {
	case OpCreateNode:
		// Undo create = delete
		var data WALNodeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal node for undo: %w", err)
		}
		if data.Node == nil {
			return ErrNoUndoData
		}
		return namespacedEngine.DeleteNode(ctx, data.Node.ID)

	case OpUpdateNode:
		// Undo update = restore old node
		var data WALNodeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal node for undo: %w", err)
		}
		if data.OldNode == nil {
			return ErrNoUndoData
		}
		return namespacedEngine.UpdateNode(ctx, NodeUpdateRequest{After: data.OldNode})

	case OpDeleteNode:
		// Undo delete = recreate old node
		var data WALDeleteData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal delete for undo: %w", err)
		}
		if data.OldNode == nil {
			return ErrNoUndoData
		}
		_, err := namespacedEngine.CreateNode(ctx, data.OldNode)
		return err

	case OpCreateEdge:
		// Undo create = delete
		var data WALEdgeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal edge for undo: %w", err)
		}
		if data.Edge == nil {
			return ErrNoUndoData
		}
		return namespacedEngine.DeleteEdge(ctx, data.Edge.ID)

	case OpUpdateEdge:
		// Undo update = restore old edge
		var data WALEdgeData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal edge for undo: %w", err)
		}
		if data.OldEdge == nil {
			return ErrNoUndoData
		}
		return namespacedEngine.UpdateEdge(ctx, EdgeUpdateRequest{After: data.OldEdge})

	case OpDeleteEdge:
		// Undo delete = recreate old edge
		var data WALDeleteData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal delete for undo: %w", err)
		}
		if data.OldEdge == nil {
			return ErrNoUndoData
		}
		return namespacedEngine.CreateEdge(ctx, data.OldEdge)

	case OpBulkNodes:
		// Undo bulk create = delete all
		var data WALBulkNodesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk nodes for undo: %w", err)
		}
		ids := make([]NodeID, len(data.Nodes))
		for i, n := range data.Nodes {
			ids[i] = n.ID
		}
		return engine.BulkDeleteNodes(ctx, ids)

	case OpBulkEdges:
		// Undo bulk create = delete all
		var data WALBulkEdgesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk edges for undo: %w", err)
		}
		ids := make([]EdgeID, len(data.Edges))
		for i, e := range data.Edges {
			ids[i] = e.ID
		}
		return engine.BulkDeleteEdges(ctx, ids)

	case OpBulkDeleteNodes:
		// Undo bulk delete = recreate all
		var data WALBulkDeleteNodesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk delete nodes for undo: %w", err)
		}
		if len(data.OldNodes) == 0 {
			return ErrNoUndoData
		}
		return namespacedEngine.BulkCreateNodes(ctx, data.OldNodes)

	case OpBulkDeleteEdges:
		// Undo bulk delete = recreate all
		var data WALBulkDeleteEdgesData
		if err := decodeRecoveryPayload(entry.Data, &data); err != nil {
			return fmt.Errorf("wal: failed to unmarshal bulk delete edges for undo: %w", err)
		}
		if len(data.OldEdges) == 0 {
			return ErrNoUndoData
		}
		return namespacedEngine.BulkCreateEdges(ctx, data.OldEdges)

	case OpCheckpoint, OpTxBegin, OpTxCommit, OpTxAbort, OpUpdateEmbedding, opManagedVectorAnchor, OpSchemaDefinition, OpDeletePrefix:
		// These don't need undo. A managed vector anchor records an embedding
		// state the store already acknowledged and is never part of a
		// transaction, so there is nothing to roll back.
		return nil

	default:
		return fmt.Errorf("wal: unknown operation for undo: %s", entry.Operation)
	}
}

// GetEntryTxID extracts the transaction ID from a WAL entry, if present.
func GetEntryTxID(entry WALEntry) string {
	// Try each data type that might have a TxID
	var txID string

	switch entry.Operation {
	case OpCreateNode, OpUpdateNode:
		var data WALNodeData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpCreateEdge, OpUpdateEdge:
		var data WALEdgeData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpDeleteNode, OpDeleteEdge:
		var data WALDeleteData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpBulkNodes:
		var data WALBulkNodesData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpBulkEdges:
		var data WALBulkEdgesData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpBulkDeleteNodes:
		var data WALBulkDeleteNodesData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpBulkDeleteEdges:
		var data WALBulkDeleteEdgesData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpTxBegin, OpTxCommit, OpTxAbort:
		var data WALTxData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			txID = data.TxID
		}
	case OpBufferedCommit:
		if data, err := decodeBufferedWALRecord(entry); err == nil {
			txID = data.TxID
		}
	case OpEntityCommit:
		var data walEntityCommitData
		if decodeRecoveryPayload(entry.Data, &data) == nil {
			if envelope, _, err := decodeWALEntityPayload(data.Payload); err == nil {
				txID = envelope.LogicalTxID
			}
		}
	}

	return txID
}

// TransactionState tracks the state of an in-progress transaction during recovery.
type TransactionState struct {
	TxID    string
	Entries []WALEntry // All entries in this transaction (in order)
	Started bool       // True if we saw TxBegin
	Done    bool       // True if we saw TxCommit or TxAbort
	Aborted bool       // True if explicitly aborted
}

// RecoverWithTransactions performs transaction-aware WAL recovery.
// Incomplete transactions (no commit/abort) are rolled back using undo data.
// Returns the engine state and recovery statistics. Recovery preserves ctx values
// but completes independently of its cancellation once restoring accepted data.
func RecoverWithTransactions(ctx context.Context, walDir, snapshotPath string) (*MemoryEngine, *TransactionRecoveryResult, error) {
	return recoverWithTransactions(ctx, walDir, snapshotPath, walFrameReader{}, nil)
}

// RecoverWithTransactionsWithKey is RecoverWithTransactions for a journal
// written with key. An empty key recovers a plaintext journal.
func RecoverWithTransactionsWithKey(ctx context.Context, walDir, snapshotPath string, key []byte) (*MemoryEngine, *TransactionRecoveryResult, error) {
	frameReader, err := walFrameReaderForKey(key)
	if err != nil {
		return nil, nil, err
	}
	return recoverWithTransactions(ctx, walDir, snapshotPath, frameReader, key)
}

func recoverWithTransactions(ctx context.Context, walDir, snapshotPath string, frameReader walFrameReader, key []byte) (*MemoryEngine, *TransactionRecoveryResult, error) {
	ctx = context.WithoutCancel(ctx)
	if err := validateWALFormat(walDir, WALValidateCurrent, nil, frameReader); err != nil {
		return nil, nil, fmt.Errorf("wal: failed to read WAL: %w", err)
	}
	store := newRecoveredStore()
	defer store.close()
	engine := store.engine
	result := &TransactionRecoveryResult{
		Transactions: make(map[string]*TransactionState),
	}

	// Load snapshot if available
	if snapshotPath != "" {
		snapshot, err := LoadSnapshotWithKey(ctx, snapshotPath, key)
		if err != nil && !os.IsNotExist(err) {
			return nil, result, fmt.Errorf("wal: failed to load snapshot: %w", err)
		}
		if snapshot != nil {
			result.SnapshotSeq = snapshot.Sequence
			// Get database name from config (WAL entries have unprefixed IDs)
			globalConfig := config.LoadFromEnv()
			dbName := globalConfig.Database.DefaultDatabase
			if dbName == "" {
				dbName = "nornic" // Fallback to "nornic" if not configured
			}
			// Wrap engine with NamespacedEngine for snapshot restore (snapshot nodes have unprefixed IDs)
			namespacedEngine := NewNamespacedEngine(engine, dbName)
			if err := namespacedEngine.BulkCreateNodes(ctx, snapshot.Nodes); err != nil {
				return nil, result, fmt.Errorf("wal: failed to restore nodes: %w", err)
			}
			if err := namespacedEngine.BulkCreateEdges(ctx, snapshot.Edges); err != nil {
				return nil, result, fmt.Errorf("wal: failed to restore edges: %w", err)
			}
			for _, schema := range snapshot.Schemas {
				if err := restoreSnapshotSchema(ctx, engine, schema); err != nil {
					return nil, result, err
				}
			}
		}
	}

	// Read all WAL entries
	entries, err := readWALEntriesFromDir(ctx, walDir, frameReader)
	if err != nil && !os.IsNotExist(err) {
		return nil, result, fmt.Errorf("wal: failed to read WAL: %w", err)
	}

	// Phase 1: Categorize entries by transaction
	nonTxEntries := []WALEntry{}
	for _, entry := range entries {
		if entry.Sequence <= result.SnapshotSeq {
			continue
		}
		// These are already accepted, self-contained commits. Their IDs are
		// useful for inspection but do not make them children of a matching
		// begin/commit marker in the transaction recovery stream.
		if entry.Operation == OpBufferedCommit || entry.Operation == OpEntityCommit || entry.Operation == OpSchemaDefinition || entry.Operation == OpDeletePrefix {
			nonTxEntries = append(nonTxEntries, entry)
			continue
		}

		txID := GetEntryTxID(entry)

		switch entry.Operation {
		case OpTxBegin:
			var data WALTxData
			decodeRecoveryPayload(entry.Data, &data)
			result.Transactions[data.TxID] = &TransactionState{
				TxID:    data.TxID,
				Entries: []WALEntry{},
				Started: true,
			}

		case OpTxCommit:
			var data WALTxData
			decodeRecoveryPayload(entry.Data, &data)
			if tx, ok := result.Transactions[data.TxID]; ok {
				tx.Done = true
			}

		case OpTxAbort:
			var data WALTxData
			decodeRecoveryPayload(entry.Data, &data)
			if tx, ok := result.Transactions[data.TxID]; ok {
				tx.Done = true
				tx.Aborted = true
			}

		default:
			if txID != "" {
				// Entry belongs to a transaction
				if tx, ok := result.Transactions[txID]; ok {
					tx.Entries = append(tx.Entries, entry)
				} else {
					// Entry references unknown transaction - treat as non-transactional
					nonTxEntries = append(nonTxEntries, entry)
				}
			} else {
				// Non-transactional entry
				nonTxEntries = append(nonTxEntries, entry)
			}
		}
	}

	// Phase 2: Apply committed transactions
	// Each entry will use its own database name (stored in entry.Database)

	// Phase 2: Apply committed transactions
	for txID, tx := range result.Transactions {
		if tx.Done && !tx.Aborted {
			// Transaction committed - apply all its entries
			for _, entry := range tx.Entries {
				if err := replayWALEntry(ctx, engine, entry); err != nil {
					if !errors.Is(err, ErrAlreadyExists) {
						result.FailedTransactions = append(result.FailedTransactions, txID)
					}
				}
			}
			result.CommittedTransactions++
		}
	}

	// Roll back incomplete transactions.
	for txID, tx := range result.Transactions {
		if !tx.Done {
			// Transaction incomplete - needs rollback
			// First apply forward (in case partially applied before crash)
			for _, entry := range tx.Entries {
				replayWALEntry(ctx, engine, entry) // Ignore errors - might already exist
			}
			// Then undo in reverse order
			for i := len(tx.Entries) - 1; i >= 0; i-- {
				entry := tx.Entries[i]
				if err := UndoWALEntry(ctx, engine, entry); err != nil {
					if !errors.Is(err, ErrNoUndoData) {
						result.UndoErrors = append(result.UndoErrors, fmt.Sprintf("tx %s: %v", txID, err))
					}
				}
			}
			result.RolledBackTransactions++
		} else if tx.Aborted {
			result.AbortedTransactions++
		}
	}

	// Phase 4: Apply non-transactional entries
	for _, entry := range nonTxEntries {
		if err := replayWALEntry(ctx, engine, entry); err != nil {
			if !errors.Is(err, ErrAlreadyExists) {
				result.NonTxErrors = append(result.NonTxErrors, err.Error())
			}
		}
		result.NonTxApplied++
	}
	if result.NonTxApplied > 0 || result.CommittedTransactions > 0 || result.RolledBackTransactions > 0 {
		if err := engine.BadgerEngine.completeRecoveredCounts(ctx, nil); err != nil {
			return nil, result, err
		}
	}

	return store.release(), result, nil
}

// TransactionRecoveryResult contains detailed statistics from transaction-aware recovery.
type TransactionRecoveryResult struct {
	SnapshotSeq            uint64
	Transactions           map[string]*TransactionState
	CommittedTransactions  int
	RolledBackTransactions int
	AbortedTransactions    int
	FailedTransactions     []string
	UndoErrors             []string
	NonTxApplied           int
	NonTxErrors            []string
}

// Summary returns a human-readable summary of the recovery.
func (r *TransactionRecoveryResult) Summary() string {
	return fmt.Sprintf("committed=%d rolledback=%d aborted=%d non-tx=%d errors=%d",
		r.CommittedTransactions, r.RolledBackTransactions, r.AbortedTransactions,
		r.NonTxApplied, len(r.UndoErrors)+len(r.NonTxErrors))
}

// HasErrors returns true if there were any errors during recovery.
func (r *TransactionRecoveryResult) HasErrors() bool {
	return len(r.UndoErrors) > 0 || len(r.NonTxErrors) > 0 || len(r.FailedTransactions) > 0
}

// RecoverFromWAL recovers database state from a snapshot and WAL.
// Returns a new MemoryEngine with the recovered state. Recovery retains ctx
// values but completes independently of its cancellation.
//
// Uses a discard *slog.Logger for diagnostics. Callers wanting structured
// recovery visibility should use RecoverFromWALWithLogger.
func RecoverFromWAL(ctx context.Context, walDir, snapshotPath string) (*MemoryEngine, error) {
	return RecoverFromWALWithLogger(ctx, walDir, snapshotPath, discardWALSlog())
}

// RecoverFromWALWithLogger is the slog-aware variant of RecoverFromWAL.
// Recovery retains ctx values but completes independently of its cancellation.
// D-07: pass a child logger tagged subsystem=wal_recovery so completion-
// with-errors records land in the structured stream. Operator-actionable
// fields: failed, errors, summary; per-error attributes seq, operation, error.
func RecoverFromWALWithLogger(ctx context.Context, walDir, snapshotPath string, logger *slog.Logger) (*MemoryEngine, error) {
	if logger == nil {
		logger = discardWALSlog()
	}
	engine, result, err := RecoverFromWALWithResult(ctx, walDir, snapshotPath)
	if err != nil {
		return nil, err
	}

	// D-07 single record summarising recovery completion-with-errors. The
	// per-error detail block below is debug-level so production volume is
	// bounded by the (rare) failure rate but operators can grep for
	// `recovery_error` when triaging.
	if result.Failed > 0 {
		recoveryLog := logger.With("subsystem", "wal_recovery")
		recoveryLog.WarnContext(ctx, "wal recovery completed with errors",
			"failed", result.Failed,
			"summary", result.Summary(),
		)
		for _, e := range result.Errors {
			recoveryLog.DebugContext(ctx, "wal recovery error",
				"seq", e.Sequence,
				"operation", e.Operation,
			)
		}
	}

	return engine, nil
}

// RecoverFromWALWithResult recovers database state and returns detailed results.
// Use this for programmatic access to replay statistics and errors. ctx must
// be non-nil; values survive but cancellation is detached to finish recovery.
func RecoverFromWALWithResult(ctx context.Context, walDir, snapshotPath string) (*MemoryEngine, ReplayResult, error) {
	return recoverFromWALWithResult(ctx, walDir, snapshotPath, walFrameReader{}, nil)
}

// RecoverFromWALWithResultWithKey is RecoverFromWALWithResult for a journal
// written with key. An empty key recovers a plaintext journal.
func RecoverFromWALWithResultWithKey(ctx context.Context, walDir, snapshotPath string, key []byte) (*MemoryEngine, ReplayResult, error) {
	frameReader, err := walFrameReaderForKey(key)
	if err != nil {
		return nil, ReplayResult{}, err
	}
	return recoverFromWALWithResult(ctx, walDir, snapshotPath, frameReader, key)
}

func recoverFromWALWithResult(ctx context.Context, walDir, snapshotPath string, frameReader walFrameReader, key []byte) (*MemoryEngine, ReplayResult, error) {
	ctx = context.WithoutCancel(ctx)
	if err := validateWALFormat(walDir, WALValidateCurrent, nil, frameReader); err != nil {
		return nil, ReplayResult{}, fmt.Errorf("wal: failed to read WAL: %w", err)
	}
	store := newRecoveredStore()
	defer store.close()
	engine := store.engine
	result := ReplayResult{}

	// Load snapshot if available
	var snapshotSeq uint64
	if snapshotPath != "" {
		streaming, detectErr := IsStreamingSnapshot(snapshotPath)
		if detectErr != nil && !os.IsNotExist(detectErr) {
			return nil, result, fmt.Errorf("wal: failed to inspect snapshot: %w", detectErr)
		}
		encrypted, detectErr := IsEncryptedSnapshot(snapshotPath)
		if detectErr != nil && !os.IsNotExist(detectErr) {
			return nil, result, fmt.Errorf("wal: failed to inspect snapshot: %w", detectErr)
		}
		streaming = streaming || encrypted
		if streaming {
			file, err := os.Open(snapshotPath)
			if err != nil {
				return nil, result, fmt.Errorf("wal: failed to open snapshot: %w", err)
			}
			metadata, readErr := ReadSnapshotWithKey(ctx, file, engineSnapshotVisitor{engine: engine}, key)
			closeErr := file.Close()
			if readErr != nil {
				return nil, result, fmt.Errorf("wal: failed to load snapshot: %w", readErr)
			}
			if closeErr != nil {
				return nil, result, fmt.Errorf("wal: failed to close snapshot: %w", closeErr)
			}
			snapshotSeq = metadata.Sequence
		} else {
			snapshot, err := LoadSnapshotWithKey(ctx, snapshotPath, key)
			if err != nil {
				if !os.IsNotExist(err) {
					return nil, result, fmt.Errorf("wal: failed to load snapshot: %w", err)
				}
				// No snapshot, start fresh
			} else {
				// Apply snapshot
				snapshotSeq = snapshot.Sequence

				// Determine database name from snapshot contents or config.
				globalConfig := config.LoadFromEnv()
				dbName := globalConfig.Database.DefaultDatabase
				if dbName == "" {
					dbName = "nornic" // Fallback to "nornic" if not configured
				}

				if len(snapshot.Nodes) > 0 {
					if parsedDB, _, ok := ParseDatabasePrefix(string(snapshot.Nodes[0].ID)); ok {
						dbName = parsedDB
					}
				} else if len(snapshot.Edges) > 0 {
					if parsedDB, _, ok := ParseDatabasePrefix(string(snapshot.Edges[0].ID)); ok {
						dbName = parsedDB
					}
				}

				// Unprefix snapshot data for the selected database before restoring via NamespacedEngine.
				for _, node := range snapshot.Nodes {
					node.ID = NodeID(StripDatabasePrefix(dbName, string(node.ID)))
				}
				for _, edge := range snapshot.Edges {
					edge.ID = EdgeID(StripDatabasePrefix(dbName, string(edge.ID)))
					edge.StartNode = NodeID(StripDatabasePrefix(dbName, string(edge.StartNode)))
					edge.EndNode = NodeID(StripDatabasePrefix(dbName, string(edge.EndNode)))
				}

				namespacedEngine := NewNamespacedEngine(engine, dbName)
				if err := namespacedEngine.BulkCreateNodes(ctx, snapshot.Nodes); err != nil {
					return nil, result, fmt.Errorf("wal: failed to restore nodes: %w", err)
				}
				if err := namespacedEngine.BulkCreateEdges(ctx, snapshot.Edges); err != nil {
					return nil, result, fmt.Errorf("wal: failed to restore edges: %w", err)
				}
				for _, schema := range snapshot.Schemas {
					if err := restoreSnapshotSchema(ctx, engine, schema); err != nil {
						return nil, result, err
					}
				}
			}
		}
	}

	// Replay WAL entries after snapshot
	activePath := walActivePath(walDir)
	manifest, err := accessWALManifest(walDir, walReadManifest, nil)
	if err != nil {
		return nil, result, fmt.Errorf("wal: failed to load recovery manifest: %w", err)
	}
	if _, statErr := os.Stat(activePath); os.IsNotExist(statErr) && len(manifest.Segments) == 0 {
		return store.release(), result, nil // No WAL to replay, return engine as-is
	}

	// Ensure we don't have a torn tail record before reading for recovery.
	// This is critical when recovery is invoked because the main server never started,
	// so NewWAL() (which also repairs tails) was never called.
	if _, _, repairErr := repairWALTailWithReader(activePath, defaultWALLogger{}, frameReader); repairErr != nil {
		return nil, result, fmt.Errorf("wal: failed to inspect recovery log: %w", repairErr)
	}

	entries, err := readWALEntriesAfter(ctx, walDir, snapshotSeq, WALReadDirectory, frameReader)
	if err != nil {
		return nil, result, fmt.Errorf("wal: failed to read WAL: %w", err)
	}

	// Replay entries with proper error tracking
	// Each entry will use its own database name (stored in entry.Database)
	result.Errors = make([]ReplayError, 0)
	for _, entry := range entries {
		result.Record(entry, replayWALEntry(ctx, engine, entry))
	}
	if result.Applied > 0 {
		if err := engine.BadgerEngine.completeRecoveredCounts(ctx, nil); err != nil {
			return nil, result, err
		}
	}

	return store.release(), result, nil
}

type engineSnapshotVisitor struct {
	engine Engine
}

func (v engineSnapshotVisitor) VisitNode(ctx context.Context, node *Node) error {
	_, err := v.engine.CreateNode(ctx, qualifyRecoverySnapshotNode(node))
	if err != nil {
		return fmt.Errorf("wal: failed to restore nodes: %w", err)
	}
	return nil
}

func (v engineSnapshotVisitor) VisitEdge(ctx context.Context, edge *Edge) error {
	if err := v.engine.CreateEdge(ctx, qualifyRecoverySnapshotEdge(edge)); err != nil {
		return fmt.Errorf("wal: failed to restore edges: %w", err)
	}
	return nil
}

func (v engineSnapshotVisitor) VisitSchema(ctx context.Context, schema SnapshotSchema) error {
	return restoreSnapshotSchema(ctx, v.engine, schema)
}

// Record accumulates the actual outcome of ReplayWALEntry. Checkpoints and
// duplicate creates are expected skips; every other error retains its original
// sequence, operation and cause. For example, a caller replaying a slice uses:
//
//	for _, entry := range entries {
//		result.Record(entry, ReplayWALEntry(ctx, engine, entry))
//	}
func (r *ReplayResult) Record(entry WALEntry, err error) {
	if entry.Operation == OpCheckpoint || errors.Is(err, ErrAlreadyExists) {
		r.Skipped++
	} else if err == nil {
		r.Applied++
	} else {
		r.Failed++
		r.Errors = append(r.Errors, ReplayError{Sequence: entry.Sequence, Operation: entry.Operation, Error: err})
	}
}
