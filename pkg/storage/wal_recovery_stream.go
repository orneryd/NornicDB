package storage

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/config"
)

// RecoveryStreamStatus describes whether recovery used bounded snapshot and
// WAL paths. Legacy JSON snapshots require compatibility materialization.
type RecoveryStreamStatus struct {
	SnapshotStreaming bool
	SnapshotNodes     uint64
	SnapshotEdges     uint64
	WALEntries        uint64
}

const recoveryBatchSize = 1000

// Recovery's destination may use write-behind without a journal attached.
// Keep its snapshot transactions well below the decoded buffered-commit cap;
// the entity estimate is advisory, so an atomic size rejection is split below.
const recoveryBatchByteLimit = maxBufferedWALPayloadBytes / 4

// RecoverIntoEngine restores a snapshot and subsequent WAL entries directly
// into destination. Framed snapshots and WAL files are processed one record at
// a time. Physical bodies and name authority are retained one record at a time.
// The destination must be quiescent until recovery completes; it must not serve
// concurrent application writers while bodies and derived counts are restored.
// ctx must be non-nil. Recovery retains its values and detaches cancellation
// so restoring acknowledged data completes independently of the initiator.
func RecoverIntoEngine(ctx context.Context, destination Engine, walDir, snapshotPath string) (ReplayResult, RecoveryStreamStatus, error) {
	return recoverIntoEngine(ctx, destination, walDir, snapshotPath, walFrameReader{}, nil)
}

// RecoverIntoEngineWithKey is RecoverIntoEngine for a journal written with
// key. An empty key recovers a plaintext journal.
func RecoverIntoEngineWithKey(ctx context.Context, destination Engine, walDir, snapshotPath string, key []byte) (ReplayResult, RecoveryStreamStatus, error) {
	frameReader, err := walFrameReaderForKey(key)
	if err != nil {
		return ReplayResult{}, RecoveryStreamStatus{}, err
	}
	return recoverIntoEngine(ctx, destination, walDir, snapshotPath, frameReader, key)
}

func recoverIntoEngine(ctx context.Context, destination Engine, walDir, snapshotPath string, frameReader walFrameReader, key []byte) (ReplayResult, RecoveryStreamStatus, error) {
	ctx = context.WithoutCancel(ctx)
	result := ReplayResult{Errors: make([]ReplayError, 0)}
	status := RecoveryStreamStatus{}
	if err := validateWALFormat(walDir, WALValidateCurrent, nil, frameReader); err != nil {
		return result, status, err
	}
	var snapshotSeq uint64
	if err := markRecoveryPropertyForeign(destination); err != nil {
		return result, status, err
	}

	if snapshotPath != "" {
		streaming, err := IsStreamingSnapshot(snapshotPath)
		if err != nil && !os.IsNotExist(err) {
			return result, status, fmt.Errorf("wal: failed to inspect snapshot: %w", err)
		}
		encrypted, err := IsEncryptedSnapshot(snapshotPath)
		if err != nil && !os.IsNotExist(err) {
			return result, status, fmt.Errorf("wal: failed to inspect snapshot: %w", err)
		}
		streaming = streaming || encrypted
		status.SnapshotStreaming = streaming
		if streaming {
			file, err := os.Open(snapshotPath)
			if err != nil {
				return result, status, fmt.Errorf("wal: failed to open snapshot: %w", err)
			}
			if err := beginRecoveryPropertyRestore(destination); err != nil {
				file.Close()
				return result, status, err
			}
			visitor := newRecoverySnapshotVisitor(destination, recoveryBatchSize)
			metadata, readErr := ReadSnapshotWithKey(ctx, file, visitor, key)
			if readErr == nil {
				readErr = visitor.Flush(ctx)
			}
			closeErr := file.Close()
			if readErr != nil {
				return result, status, fmt.Errorf("wal: failed to load snapshot: %w", readErr)
			}
			if closeErr != nil {
				return result, status, fmt.Errorf("wal: failed to close snapshot: %w", closeErr)
			}
			snapshotSeq = metadata.Sequence
			status.SnapshotNodes = metadata.NodeCount
			status.SnapshotEdges = metadata.EdgeCount
		} else {
			if len(key) != 0 && err == nil {
				return result, status, ErrSnapshotEncryptionNotEncrypted
			}
			snapshot, err := LoadSnapshot(ctx, snapshotPath)
			if err != nil {
				if !os.IsNotExist(err) {
					return result, status, fmt.Errorf("wal: failed to load snapshot: %w", err)
				}
			} else {
				if err := beginRecoveryPropertyRestore(destination); err != nil {
					return result, status, err
				}
				snapshotSeq = snapshot.Sequence
				status.SnapshotNodes = uint64(len(snapshot.Nodes))
				status.SnapshotEdges = uint64(len(snapshot.Edges))
				if err := restoreLegacySnapshot(ctx, destination, snapshot); err != nil {
					return result, status, err
				}
			}
		}
		// Snapshot batches may only be acknowledged into a write-behind
		// generation. Complete that phase before physical WAL replay: otherwise
		// its older overlay masks replayed bodies and a later drain overwrites
		// them. Recovery owns completion independently of a client request.
		if flusher, ok := UnwrapEngine(destination).(interface{ FlushWriteBehind(context.Context) error }); ok {
			if err := flusher.FlushWriteBehind(ctx); err != nil {
				return result, status, fmt.Errorf("wal: failed to complete snapshot restore: %w", err)
			}
		}
	}
	if err := ValidateRecoveryBoundary(walDir, snapshotSeq); err != nil {
		return result, status, err
	}

	activePath := walActivePath(walDir)
	if _, _, err := repairWALTailWithReader(activePath, defaultWALLogger{}, frameReader); err != nil {
		return result, status, fmt.Errorf("wal: failed to inspect recovery log: %w", err)
	}
	err := visitWALEntriesAfterFromDir(ctx, walDir, snapshotSeq, frameReader, func(entry WALEntry) error {
		status.WALEntries++
		if entry.Operation == OpCheckpoint {
			result.Skipped++
			return nil
		}
		if err := replayWALEntry(ctx, destination, entry); err == nil {
			result.Applied++
		} else if errors.Is(err, ErrAlreadyExists) {
			result.Skipped++
		} else {
			result.Failed++
			result.Errors = append(result.Errors, ReplayError{Sequence: entry.Sequence, Operation: entry.Operation, Error: err})
		}
		return nil
	})
	if err != nil {
		err = fmt.Errorf("wal: failed to read WAL: %w", err)
	}
	if native, ok := UnwrapEngine(destination).(*BadgerEngine); ok {
		if result.Applied > 0 {
			err = native.completeRecoveredCounts(ctx, err)
		}
		if err == nil && result.Failed == 0 && (status.SnapshotNodes != 0 || status.SnapshotEdges != 0 || result.Applied > 0) {
			// Snapshot writes were drained above. Replayed journal writes must
			// likewise be visible before collecting the retained version bounds.
			if flushErr := native.FlushWriteBehind(ctx); flushErr != nil {
				return result, status, fmt.Errorf("wal: complete replayed writes: %w", flushErr)
			}
			if floorErr := native.recordRebuiltEntityHistoryFloors(ctx); floorErr != nil {
				return result, status, fmt.Errorf("wal: record rebuilt history floors: %w", floorErr)
			}
		}
	}
	return result, status, err
}

type recoverySnapshotVisitor struct {
	engine     Engine
	batchSize  int
	qualifyIDs bool
	nodes      []*Node
	edges      []*Edge
	nodeBytes  int64
	edgeBytes  int64
}

func newRecoverySnapshotVisitor(engine Engine, batchSize int) *recoverySnapshotVisitor {
	return &recoverySnapshotVisitor{
		engine:     engine,
		batchSize:  batchSize,
		qualifyIDs: true,
		nodes:      make([]*Node, 0, batchSize),
		edges:      make([]*Edge, 0, batchSize),
	}
}

func (v *recoverySnapshotVisitor) VisitNode(ctx context.Context, node *Node) error {
	if v.qualifyIDs {
		node = qualifyRecoverySnapshotNode(node)
	}
	size := estimateRetainedNodeBytes(node, nil)
	if len(v.nodes) > 0 {
		previous, _, _ := ParseDatabasePrefix(string(v.nodes[0].ID))
		current, _, _ := ParseDatabasePrefix(string(node.ID))
		if previous != current || v.nodeBytes+size > recoveryBatchByteLimit {
			if err := v.flushNodes(ctx); err != nil {
				return err
			}
		}
	}
	v.nodes = append(v.nodes, node)
	v.nodeBytes += size
	if len(v.nodes) < v.batchSize && v.nodeBytes < recoveryBatchByteLimit {
		return nil
	}
	return v.flushNodes(ctx)
}

func (v *recoverySnapshotVisitor) VisitEdge(ctx context.Context, edge *Edge) error {
	if v.qualifyIDs {
		edge = qualifyRecoverySnapshotEdge(edge)
	}
	if err := v.flushNodes(ctx); err != nil {
		return err
	}
	size := estimateRetainedEdgeBytes(edge)
	if len(v.edges) > 0 {
		previous, _, _ := ParseDatabasePrefix(string(v.edges[0].ID))
		current, _, _ := ParseDatabasePrefix(string(edge.ID))
		if previous != current || v.edgeBytes+size > recoveryBatchByteLimit {
			if err := v.flushEdges(ctx); err != nil {
				return err
			}
		}
	}
	v.edges = append(v.edges, edge)
	v.edgeBytes += size
	if len(v.edges) < v.batchSize && v.edgeBytes < recoveryBatchByteLimit {
		return nil
	}
	return v.flushEdges(ctx)
}

func (v *recoverySnapshotVisitor) VisitSchema(ctx context.Context, schema SnapshotSchema) error {
	if err := v.Flush(ctx); err != nil {
		return err
	}
	return restoreSnapshotSchema(ctx, v.engine, schema)
}

func (v *recoverySnapshotVisitor) Flush(ctx context.Context) error {
	if err := v.flushNodes(ctx); err != nil {
		return err
	}
	return v.flushEdges(ctx)
}

func (v *recoverySnapshotVisitor) flushNodes(ctx context.Context) error {
	if len(v.nodes) == 0 {
		return nil
	}
	if err := restoreRecoveryBatch(ctx, v.nodes, v.engine.BulkCreateNodes); err != nil {
		return fmt.Errorf("wal: failed to restore nodes: %w", err)
	}
	clear(v.nodes)
	v.nodes = v.nodes[:0]
	v.nodeBytes = 0
	return nil
}

func (v *recoverySnapshotVisitor) flushEdges(ctx context.Context) error {
	if len(v.edges) == 0 {
		return nil
	}
	if err := restoreRecoveryBatch(ctx, v.edges, v.engine.BulkCreateEdges); err != nil {
		return fmt.Errorf("wal: failed to restore edges: %w", err)
	}
	clear(v.edges)
	v.edges = v.edges[:0]
	v.edgeBytes = 0
	return nil
}

// BulkCreate is atomic on error. A conservative byte estimate cannot account
// for every encoded key and token, so retry only a transaction-size refusal
// with two smaller transactions. A single unstoreable entity keeps its error.
func restoreRecoveryBatch[T any](ctx context.Context, entities []*T, create func(context.Context, []*T) error) error {
	err := create(ctx, entities)
	if !errors.Is(err, badger.ErrTxnTooBig) || len(entities) < 2 {
		return err
	}
	mid := len(entities) / 2
	if err := restoreRecoveryBatch(ctx, entities[:mid], create); err != nil {
		return err
	}
	return restoreRecoveryBatch(ctx, entities[mid:], create)
}

// restoreLegacySnapshot uses the completion context established by its recovery owner.
func restoreLegacySnapshot(ctx context.Context, destination Engine, snapshot *Snapshot) error {
	dbName := defaultRecoveryDatabase()
	if len(snapshot.Nodes) > 0 {
		if parsed, _, ok := ParseDatabasePrefix(string(snapshot.Nodes[0].ID)); ok {
			dbName = parsed
		}
	} else if len(snapshot.Edges) > 0 {
		if parsed, _, ok := ParseDatabasePrefix(string(snapshot.Edges[0].ID)); ok {
			dbName = parsed
		}
	}
	for _, node := range snapshot.Nodes {
		node.ID = NodeID(StripDatabasePrefix(dbName, string(node.ID)))
	}
	for _, edge := range snapshot.Edges {
		edge.ID = EdgeID(StripDatabasePrefix(dbName, string(edge.ID)))
		edge.StartNode = NodeID(StripDatabasePrefix(dbName, string(edge.StartNode)))
		edge.EndNode = NodeID(StripDatabasePrefix(dbName, string(edge.EndNode)))
	}
	namespaced := NewNamespacedEngine(destination, dbName)
	visitor := newRecoverySnapshotVisitor(namespaced, recoveryBatchSize)
	visitor.qualifyIDs = false // NamespacedEngine applies the legacy prefix.
	for _, node := range snapshot.Nodes {
		if err := visitor.VisitNode(ctx, node); err != nil {
			return err
		}
	}
	for _, edge := range snapshot.Edges {
		if err := visitor.VisitEdge(ctx, edge); err != nil {
			return err
		}
	}
	if err := visitor.Flush(ctx); err != nil {
		return err
	}
	for _, schema := range snapshot.Schemas {
		if err := restoreSnapshotSchema(ctx, destination, schema); err != nil {
			return err
		}
	}
	return nil
}

func defaultRecoveryDatabase() string {
	globalConfig := config.LoadFromEnv()
	if globalConfig.Database.DefaultDatabase != "" {
		return globalConfig.Database.DefaultDatabase
	}
	return "nornic"
}

// ValidateRecoveryBoundary rejects a snapshot that predates the retired
// portion of the WAL. Use it before moving a store and again at replay.
// For WAL-only recovery pass zero as the snapshot sequence.
func ValidateRecoveryBoundary(walDir string, snapshotSeq uint64) error {
	manifest, err := accessWALManifest(walDir, walReadManifest, nil)
	if err != nil {
		return fmt.Errorf("wal: failed to inspect recovery boundary: %w", err)
	}
	if snapshotSeq < manifest.RetiredThrough {
		return fmt.Errorf("wal: snapshot sequence %d is older than retired journal sequence %d; refusing incomplete recovery", snapshotSeq, manifest.RetiredThrough)
	}
	return nil
}
