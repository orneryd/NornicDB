// Package storage provides write-ahead logging for NornicDB durability.
package storage

import (
	"bytes"
	"fmt"
	"sync"

	"time"

	"github.com/orneryd/nornicdb/pkg/config"
)

// =============================================================================
// BATCH COMMIT MODE
// =============================================================================

// BatchWriter provides explicit batch commit control for bulk operations.
// Instead of syncing after each write (even in batch mode), BatchWriter
// buffers all writes and only syncs when Commit() is called.
//
// This dramatically improves bulk write throughput by reducing fsync calls.
// Use for imports, migrations, or any operation writing many records.
//
// Example:
//
//	batch := wal.NewBatch()
//	for _, node := range nodes {
//	    batch.AppendNode(OpCreateNode, node)
//	}
//	if err := batch.Commit(); err != nil {
//	    batch.Rollback() // Discard uncommitted entries
//	}
//
// Performance:
//   - Single fsync at end instead of per-write
//   - 10-100x faster for bulk operations
//   - Memory usage proportional to batch size
//
// IMPORTANT: Sequence numbers are assigned at commit time, not append time.
// This ensures entries are written in sequence order, preventing replay issues
// when mixing batch and non-batch operations.
type BatchWriter struct {
	anchorBuffers *anchorRecordBuffers
	wal           *WAL
	pending       []pendingEntry // Operations without sequence numbers
	mu            sync.Mutex
	txID          string
	// bytes is the encoded payload size of the pending entries, so a caller
	// that must bound its own pending data can see it without encoding twice.
	bytes int
}

// Only a transaction-private, single-producer anchor batch recycles buffers.
// It can overwrite these bytes after write, sync and rotation have succeeded.
type anchorRecordBuffers struct {
	// The writer spans successive durable flushes in one anchor transaction.
	// Ordinary batch scratch stays bounded by maxWALBatchFrameScratchBytes.
	// A larger frame can borrow transaction-owned encoder storage.
	frame []byte
	free  [][]byte
	// terminal owns the last record in an immediately flushing anchor batch.
	// Its bytes remain valid through failed writes until rollback or retry.
	terminal      *valueEncoder
	terminalIndex int
}

func (b *BatchWriter) encode(data any) ([]byte, error) {
	pool := b.anchorBuffers
	if pool == nil {
		return marshalWALRecoveryPayload(nil, data)
	}
	if last := len(pool.free) - 1; last >= 0 {
		dst := bytes.NewBuffer(pool.free[last][:0])
		pool.free[last] = nil
		pool.free = pool.free[:last]
		return marshalWALRecoveryPayload(dst, data)
	}
	if b.bytes == 0 {
		if anchor, ok := data.(*walManagedVectorAnchorPayload); ok {
			if hint := anchor.firstRecordCapacity(); hint > 0 {
				encoder := getValueEncoder()
				defer putValueEncoder(encoder)
				if encoder.buffer.Cap() >= hint {
					payload, err := encoder.recovery(anchor)
					if err != nil {
						return nil, err
					}
					return encoder.ownedBytes(payload), nil
				}
				dst := bytes.NewBuffer(make([]byte, 0, hint))
				value, _ := prepareRecoveryPayload(anchor)
				payload, err := encoder.encodeTo(dst, value, storedValueFraming)
				if err != nil {
					return nil, err
				}
				if cap(payload)-len(payload) > len(payload)/4 {
					return bytes.Clone(payload), nil
				}
				return payload, nil
			}
		}
	}
	if b.bytes == 0 || pool.terminal != nil {
		return marshalWALRecoveryPayload(nil, data)
	}
	// Only the private anchor writer uses this path. Decide from the actual
	// encoded length whether the owner will flush synchronously on return.
	encoder := getValueEncoder()
	payload, err := encoder.recovery(data)
	if err != nil {
		putValueEncoder(encoder)
		return nil, err
	}
	if managedAnchorBatchFull(len(b.pending)+1, b.bytes+len(payload)) {
		pool.terminal = encoder
		pool.terminalIndex = len(b.pending)
		return payload, nil
	}
	owned := encoder.ownedBytes(payload)
	putValueEncoder(encoder)
	return owned, nil
}

func (pool *anchorRecordBuffers) committed(entries []pendingEntry, size int) {
	defer pool.releaseTerminal()
	clear(pool.free)
	pool.free = pool.free[:0]
	if len(entries) < 2 || !managedAnchorBatchFull(len(entries), size) {
		return
	}
	remaining := managedVectorAnchorBatchBytes
	for i := range entries {
		if pool.terminal != nil && i == pool.terminalIndex {
			continue
		}
		data := entries[i].Data
		if cap(data) > remaining {
			continue
		}
		pool.free = append(pool.free, data)
		remaining -= cap(data)
	}
}

func (pool *anchorRecordBuffers) releaseTerminal() {
	if pool.terminal != nil {
		putValueEncoder(pool.terminal)
		pool.terminal = nil
	}
}

// pendingEntry stores an operation before sequence number assignment.
type pendingEntry struct {
	Operation OperationType
	Data      []byte
	Checksum  uint32
	Timestamp time.Time
	// Database is the exact namespace the entry is journaled under, stored as
	// WALEntry.Database. Replay resolves an entry's entity through it, so a
	// batched entry keeps its own database instead of taking one from the batch
	// or from whichever entry the batch happens to hold first.
	Database string
}

// NewBatch creates a new batch writer.
func (w *WAL) NewBatch() *BatchWriter {
	return &BatchWriter{
		wal:     w,
		pending: make([]pendingEntry, 0, 100),
	}
}

// NewBatchWithTxID creates a new batch writer that stamps each entry with a TxID.
// The TxID will be embedded in WAL payloads (e.g., WALNodeData.TxID).
func (w *WAL) NewBatchWithTxID(txID string) *BatchWriter {
	return &BatchWriter{
		wal:     w,
		pending: make([]pendingEntry, 0, 100),
		txID:    txID,
	}
}

// AppendNode adds a node operation to the batch.
func (b *BatchWriter) AppendNode(op OperationType, node *Node) error {
	return b.append(op, &WALNodeData{Node: node, TxID: b.txID}, "")
}

// AppendEdge adds an edge operation to the batch.
func (b *BatchWriter) AppendEdge(op OperationType, edge *Edge) error {
	return b.append(op, &WALEdgeData{Edge: edge, TxID: b.txID}, "")
}

// AppendDelete adds a delete operation to the batch.
func (b *BatchWriter) AppendDelete(op OperationType, id string) error {
	return b.append(op, &WALDeleteData{ID: id, TxID: b.txID}, "")
}

// append adds a generic operation to the batch under database, which is the
// namespace this entry alone is journaled for.
// NOTE: Sequence numbers are NOT assigned here - they are assigned at commit time.
// This ensures proper ordering when mixing batch and non-batch operations.
func (b *BatchWriter) append(op OperationType, data interface{}, database string) error {
	if !config.IsWALEnabled() {
		return nil
	}

	dataBytes, err := b.encode(data)
	if err != nil {
		return fmt.Errorf("wal batch: failed to marshal data: %w", err)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	// Store operation WITHOUT sequence number - will be assigned at commit
	entry := pendingEntry{
		Operation: op,
		Data:      dataBytes,
		Checksum:  crc32Checksum(dataBytes),
		Timestamp: time.Now(),
		Database:  database,
	}
	b.pending = append(b.pending, entry)
	b.bytes += len(dataBytes)
	return nil
}

// pendingBytes returns the encoded payload size of the entries this batch has
// not committed yet. A caller that bounds its own pending data commits when it
// reaches its bound; one record larger than that bound alone still commits.
func (b *BatchWriter) pendingBytes() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.bytes
}

// Commit writes all batched entries and syncs to disk.
// Sequence numbers are assigned here to ensure proper ordering.
// This is the only fsync in the batch - much faster than per-write sync.
func (b *BatchWriter) Commit() error {
	_, _, err := b.CommitWithSeq()
	return err
}

// CommitWithSeq writes all batched entries, syncs to disk, and returns the
// sequence range assigned to the batch. If the batch is empty or WAL is disabled,
// returns (0, 0, nil).
func (b *BatchWriter) CommitWithSeq() (uint64, uint64, error) {
	if !config.IsWALEnabled() {
		return 0, 0, nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if len(b.pending) == 0 {
		return 0, 0, nil
	}

	b.wal.mu.Lock()
	defer b.wal.mu.Unlock()
	if b.wal.work.Closing() {
		return 0, 0, ErrWALClosed
	}
	if err := b.wal.readyActiveLocked(); err != nil {
		return 0, 0, err
	}

	// Assign sequence numbers and write all entries using atomic format,
	// through the WAL's one record order (encodeNextRecordLocked).
	entryBuf := walJSONBufPool.Get().(*bytes.Buffer)
	defer putWALBuffer(entryBuf)

	var firstSeq uint64
	var lastSeq uint64
	var frameScratch []byte
	for _, pending := range b.pending {
		if err := b.wal.prepareUnboundWALRecordLocked(pending.Operation); err != nil {
			return 0, 0, err
		}

		// Number the entry NOW, at commit time, and serialize it into the v3
		// raw-Data payload, which carries Data without base64. The entry keeps
		// its own database, so replay resolves it exactly as a direct append's.
		entry, record, err := b.wal.encodeNextRecordLocked(entryBuf, pending.Operation, pending.Data, pending.Checksum, pending.Timestamp, pending.Database)
		seq := entry.Sequence
		if err != nil {
			return 0, 0, fmt.Errorf("wal batch: failed to serialize entry seq %d: %w", seq, err)
		}
		if firstSeq == 0 {
			firstSeq = seq
		}
		lastSeq = seq

		record.batchScratch = &frameScratch
		if b.anchorBuffers != nil {
			record.batchScratch = &b.anchorBuffers.frame
		}
		if err := b.wal.appendRecordLocked(&entry, record); err != nil {
			return 0, 0, fmt.Errorf("wal batch: failed to write entry seq %d: %w", seq, err)
		}
	}

	// Single sync at the end
	if err := b.wal.syncLocked(); err != nil {
		return 0, 0, fmt.Errorf("wal batch: sync failed: %w", err)
	}

	// Keep segment retirement with the journal's canonical owner. A bounded
	// anchor batch must not bypass the rollover policy of ordinary appends.
	if err := b.wal.maybeRotateLocked(lastSeq); err != nil {
		return 0, 0, fmt.Errorf("wal batch: rotate failed: %w", err)
	}

	// Commit has finished consuming every pending payload.
	if b.anchorBuffers != nil {
		b.anchorBuffers.committed(b.pending, b.bytes)
	}
	clear(b.pending)
	b.pending = b.pending[:0]
	b.bytes = 0
	return firstSeq, lastSeq, nil
}

// Rollback discards all uncommitted entries.
func (b *BatchWriter) Rollback() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.anchorBuffers != nil {
		b.anchorBuffers.releaseTerminal()
	}
	clear(b.pending)
	b.pending = b.pending[:0]
	b.bytes = 0
}

// Len returns the number of pending entries.
func (b *BatchWriter) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.pending)
}
