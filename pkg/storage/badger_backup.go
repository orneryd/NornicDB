// Package storage provides storage engine implementations for NornicDB.
package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/security"
)

const projectedNativeBackupPrefix = "NDB-PROJECTED-V1\n"
const nativeBackupV2Prefix = "NDB-NATIVE-V2\n"

var nativeBackupV2FooterMagic = [8]byte{'N', 'D', 'B', 'E', 'N', 'D', '2', '!'}

const nativeBackupV2FooterSize = 8 + 8 + sha512.Size384

// Backup creates a backup of the database to the specified file path.
// Uses BadgerDB's streaming backup which creates a consistent snapshot.
// The backup file is a self-contained, portable copy of the database.
func (b *BadgerEngine) Backup(path string) error {
	ctx := context.Background()
	return b.withBackupSnapshot(ctx, func(db *managedBadgerDB) error {
		f, err := security.CreateRootedFile(path, 0o600)
		if err != nil {
			return localizedError(localization.StorageClientBackupFileCreateFailed(path, err), err)
		}
		defer f.Close()
		if err := writeBadgerBackup(ctx, db, f, b.projected); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return localizedError(localization.StorageClientBackupSyncFailed(err), err)
		}
		return nil
	})
}

// BackupTo emits the same native snapshot as Backup to a caller-owned stream.
func (b *BadgerEngine) BackupTo(ctx context.Context, dst io.Writer) error {
	return b.withBackupSnapshot(ctx, func(db *managedBadgerDB) error {
		return writeBadgerBackup(ctx, db, dst, b.projected)
	})
}

func (b *BadgerEngine) withBackupSnapshot(ctx context.Context, write func(*managedBadgerDB) error) error {
	// Flush acknowledged buffered writes before selecting the snapshot.
	if err := b.FlushWriteBehind(ctx); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	// Admit the backup as engine work so Close keeps the handle alive until
	// the output finishes. Badger pins the read timestamp while streaming;
	// Restore already drains these reads before replacing storage.
	db, err := b.beginHelperTxn()
	if err != nil {
		return localizedError(localization.StorageClientStorageClosed(), err)
	}
	defer b.work.Leave()
	if err := ctx.Err(); err != nil {
		return err
	}

	return write(db)
}

func writeBadgerBackup(ctx context.Context, db *managedBadgerDB, dst io.Writer, projected bool) error {
	// Buffer small framing writes; large native frames pass through bufio.
	buf := bufio.NewWriterSize(dst, 64*1024)
	if projected {
		if _, err := buf.WriteString(projectedNativeBackupPrefix); err != nil {
			return localizedError(localization.StorageClientBackupFailed(err), err)
		}
	}
	if _, err := buf.WriteString(nativeBackupV2Prefix); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	payload := &nativeBackupPayloadWriter{dst: buf, digest: sha512.New384()}
	if _, err := db.Backup(backupStreamWriter{ctx: ctx, dst: payload}, 0); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := buf.Write(nativeBackupV2FooterMagic[:]); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	if err := binary.Write(buf, binary.LittleEndian, payload.size); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	if _, err := buf.Write(payload.digest.Sum(nil)); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}

	// Flush buffer
	if err := buf.Flush(); err != nil {
		return localizedError(localization.StorageClientBackupFlushFailed(err), err)
	}

	return ctx.Err()
}

type nativeBackupPayloadWriter struct {
	dst    io.Writer
	digest hash.Hash
	size   uint64
}

func (w *nativeBackupPayloadWriter) Write(data []byte) (int, error) {
	n, err := w.dst.Write(data)
	if n > 0 {
		_, _ = w.digest.Write(data[:n])
		w.size += uint64(n)
	}
	return n, err
}

// Badger ends its stream when the writer returns an error. Check the request
// before each serialized write, including writes still held by the buffer.
type backupStreamWriter struct {
	ctx context.Context
	dst io.Writer
}

func (w backupStreamWriter) Write(data []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.dst.Write(data)
}

// restoreReadDrainTimeout bounds how long Restore waits for the reads and
// transactions open when it starts to end. A variable for tests.
var restoreReadDrainTimeout = 30 * time.Second

// Restore loads a Badger streaming backup into the engine. The backup format
// is the protobuf stream emitted by Backup, not the legacy JSON export.
//
// The store is offline while it is replaced (#1020). Restore stops the
// background index backfills, holds off writes (writeBarrier) and reads
// (holdReads: a read or write that starts meanwhile fails at once with
// ErrStorageRestoring, which is transient), and waits up to
// restoreReadDrainTimeout for the reads and transactions already open. If
// they are still open then, Restore fails and changes nothing. Otherwise no
// reader sees a half-restored store or decodes with a half-built
// dictionary: the in-memory state (ID and property-key dictionaries, MVCC
// floors and sequence, schemas, caches, counts) is rebuilt from the restored
// store before reads resume. The backfills then start again if the restored
// store needs them.
func (b *BadgerEngine) Restore(path string) error {
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	defer file.Close()
	sealed, err := IsSealedNativeBackup(file)
	if err != nil {
		return err
	}
	if sealed {
		return ErrOfflineDatabaseRestore
	}
	archive, err := ReadDatabaseBackupArchive(file.File)
	if err != nil {
		return err
	}
	if archive != nil {
		return ErrOfflineDatabaseRestore
	}
	return b.RestoreFrom(context.Background(), file)
}

// RestoreFrom loads the same native stream as Restore. The caller owns src.
func (b *BadgerEngine) RestoreFrom(ctx context.Context, src io.Reader) error {
	return b.restoreFrom(ctx, src, false)
}

// RestoreLegacyFrom accepts an unframed historical Badger backup only when
// restoring into a new offline data directory. Historical streams have no
// completion marker and cannot safely replace a live store.
func (b *BadgerEngine) RestoreLegacyFrom(ctx context.Context, src io.Reader) error {
	if !b.allowLegacyRestore {
		return fmt.Errorf("legacy native restore is only allowed in an offline destination: %w", ErrInvalidData)
	}
	return b.restoreFrom(ctx, src, true)
}

// A legacy stream lacks a completion marker. Even its explicit opt-in may
// only open a new destination, never an existing live store that a complete
// frame prefix could replace. Key metadata may already have been provisioned
// in the offline restore's staging directory.
func requireFreshLegacyRestoreDestination(dir string) error {
	if dir == "" {
		return fmt.Errorf("legacy native restore requires a new persistent destination: %w", ErrInvalidData)
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		switch entry.Name() {
		case "db.salt", "db.kms_dek.json", "db.cipher", "encryption-audit.jsonl":
			if entry.IsDir() {
				return fmt.Errorf("legacy native restore destination has unexpected directory %q: %w", entry.Name(), ErrInvalidData)
			}
		default:
			return fmt.Errorf("legacy native restore destination is not new (%s): %w", entry.Name(), ErrInvalidData)
		}
	}
	return nil
}

func (b *BadgerEngine) restoreFrom(ctx context.Context, src io.Reader, allowLegacy bool) (restoreErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	reader := bufio.NewReaderSize(restoreContextReader{ctx: ctx, source: src}, 16*1024)
	first, peekErr := reader.Peek(len(projectedNativeBackupPrefix))
	hasProjectedPrefix := peekErr == nil && string(first) == projectedNativeBackupPrefix
	if hasProjectedPrefix != b.projected {
		return fmt.Errorf("native backup projected mode differs from destination store: %w", ErrInvalidData)
	}
	if hasProjectedPrefix {
		_, _ = reader.Discard(len(projectedNativeBackupPrefix))
	}
	staged, err := stageNativeBackup(ctx, reader, allowLegacy)
	if err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	defer staged.close()
	validatedReader, err := staged.reader()
	if err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	reader = bufio.NewReaderSize(validatedReader, 16*1024)
	b.stopIndexBackfill(startupEdgeBetweenIndex)
	b.stopIndexBackfill(startupLabelIndex)
	defer func() { restoreErr = errors.Join(restoreErr, b.restartIndexBackfills(context.WithoutCancel(ctx))) }()
	// A backup predating the failure-only index has no readiness marker. Build
	// it after the restore's lifecycle hold is released, before returning the
	// restored engine to ordinary callers. Its DropPrefix and backfill writes
	// need their own maintenance admission, which keeps them ordered against
	// writes admitted after the restore hold ends.
	defer func() {
		if restoreErr == nil {
			maintenanceCtx := context.WithoutCancel(ctx)
			maintenance, err := b.beginMaintenanceWrite(maintenanceCtx, nil)
			if err != nil {
				restoreErr = err
				return
			}
			defer maintenance.finish()
			restoreErr = b.ensureEmbeddingFailureIndex(maintenanceCtx)
		}
	}()

	// A resumed prune carries adjacency evidence from the current physical
	// image. No step or evidence from that image may survive its replacement.
	if err := b.mvccPruneMu.LockContext(ctx); err != nil {
		return err
	}

	lifecycle, err := b.beginLifecycleWrite(ctx, "", b.mvccPruneMu.Unlock)
	if err != nil {
		if errors.Is(err, ErrStorageClosed) {
			return localizedError(localization.StorageClientStorageClosed(), ErrStorageClosed)
		}
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	defer lifecycle.finish()

	b.mu.RLock()
	db := b.db
	b.mu.RUnlock()
	if db == nil {
		return localizedError(localization.StorageClientStorageClosed(), ErrStorageClosed)
	}

	if !db.oracle.holdReads(restoreReadDrainTimeout) {
		return localizedError(localization.StorageClientRestoreBusy(restoreReadDrainTimeout.String()), nil)
	}
	defer db.oracle.releaseReads()
	// A restore replaces every named-index document, even when the backup has the
	// same entity count or loading later fails. Readers rebuild from the
	// replacement store; queued pre-restore notifications cannot certify it.
	defer b.graphMutationVersions.changedPrefix("")

	if err := ctx.Err(); err != nil {
		return err
	}
	db.oracle.mu.Lock()
	beforeReplacement := db.oracle.beforeReplacement
	db.oracle.mu.Unlock()
	if beforeReplacement != nil {
		if err := beforeReplacement(); err != nil {
			return fmt.Errorf("record native restore intent: %w", err)
		}
	}
	// Once replacement begins, a disconnected caller must not strand a store
	// after DropAll but before the validated image and its derived state settle.
	settleCtx := context.WithoutCancel(ctx)
	b.mvccPruneResume = mvccPruneCursor{}
	b.rememberIndexReadiness(startupLabelIndex, false)
	// Readers are drained. Retire every proof before replacing the
	// physical image, even if loading or folding that image fails.
	b.countBaseFolded.Store(false)
	for i := range b.labelCountReads {
		b.labelCountReads[i].Store(nil)
	}
	if err := db.DropAll(settleCtx); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	b.InvalidatePendingEmbeddingsIndex()
	if err := db.Load(settleCtx, reader, 1000); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	// The restored derived-count deltas are folded, as open folds them:
	// the engine that took the backup numbered them, and a new delta
	// reusing one's suffix would overwrite it.
	if err := b.foldRestoredCountDeltas(settleCtx, db); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	b.countBaseFolded.Store(true)
	loader := heldViewer{db: db}
	ids, keys := newIDDictionary(), newPropertyKeyDictionary()
	if err := ids.loadFromBadger(loader); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	if err := keys.loadFromBadger(loader); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	b.idDict.replaceWith(ids)
	b.propKeyDict.replaceWith(keys)
	if err := b.initializeWALPropertyIdentity(settleCtx, db, true, true); err != nil {
		return err
	}
	if err := b.loadManualSuppressions(loader); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	b.mvccByNamespaceMu.Lock()
	b.mvccByNamespace = make(map[string]*namespaceMVCCState)
	b.mvccByNamespaceMu.Unlock()
	if err := b.initializeMVCCSequence(); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	if err := b.recoverNamespaceDrops(settleCtx, &lifecycle); err != nil {
		return err
	}
	if err := b.loadMVCCFloorKeys(loader); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	if err := b.loadPersistedSchemas(); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}

	b.invalidateCachesAfterRestore()
	if err := b.initializeCounts(); err != nil {
		return localizedError(localization.StorageClientBackupFailed(err), err)
	}
	b.invalidateManagedEntityUsage()
	return nil

}

// restartIndexBackfills starts the index backfills the store needs, as open
// does. It holds the write barrier so Close, which stops the backfills before
// taking it, can't run in between; a closed engine has nothing to backfill.
func (b *BadgerEngine) restartIndexBackfills(ctx context.Context) error {
	if err := b.writeBarrier.RLockContext(ctx); err != nil {
		return err
	}
	defer b.writeBarrier.RUnlock()
	if b.ensureOpen(false) != nil {
		return nil
	}
	return errors.Join(b.startIndexBackfill(startupEdgeBetweenIndex, initializeIndexBackfill), b.startIndexBackfill(startupLabelIndex, initializeIndexBackfill))
}

func backupEngine(engine Engine, path string) error {
	if backupable, ok := engine.(interface{ Backup(string) error }); ok {
		return backupable.Backup(path)
	}
	return ErrNotImplemented
}

func restoreEngine(engine Engine, path string) error {
	if restorable, ok := engine.(interface{ Restore(string) error }); ok {
		return restorable.Restore(path)
	}
	return ErrNotImplemented
}

// invalidateCachesAfterRestore clears every cache a restore or dictionary
// repair may have replaced, including the engine-global relationship types.
func (b *BadgerEngine) invalidateCachesAfterRestore() {
	b.invalidateEntityCaches()
	b.InvalidateEdgeTypeCache()
}

// invalidateEntityCaches clears the node, node-body, edge, adjacency and
// label-first caches. It leaves the engine-global relationship-type cache to
// its caller, which decides whether that cache is cleared in full or revoked
// for the types a write actually touched.
func (b *BadgerEngine) invalidateEntityCaches() {
	b.nodeCacheGen.lockInvalidation(&b.nodeCacheMu)
	b.resetNodeReadCachesLocked()
	b.nodeCacheMu.Unlock()

	b.nodeBodyCacheMu.Lock()
	b.nodeBodyCache = nil
	b.nodeBodyCacheLRU.Init()
	b.nodeBodyCachePeak, b.nodeBodyCacheBytes = 0, 0
	b.nodeBodyCacheMu.Unlock()

	b.cacheInvalidateEdges()

	b.adjCacheInvalidate()

	b.labelFirstNodeCacheMu.Lock()
	b.labelFirstCacheGen.advance()
	b.labelFirstNodeCache = nil
	b.labelFirstCachePeak = 0
	b.labelFirstNodeCacheMu.Unlock()
}

// DeleteByPrefix deletes all nodes and edges with IDs starting with the given prefix.
// Used for DROP DATABASE operations to delete all data in a namespace.
//
// This uses Badger's native prefix drop for db-scoped keyspaces to avoid per-node
// decoding and DeleteNode/DeleteEdge loops. Secondary indexes that don't begin
// with the node/edge ID (label and edge-type indexes) are cleaned up by scanning
// those index keyspaces and deleting entries whose suffix IDs match the prefix.
func (b *BadgerEngine) DeleteByPrefix(prefix string) (nodesDeleted int64, edgesDeleted int64, err error) {
	return b.deleteByPrefixContext(context.Background(), prefix)
}

func (b *BadgerEngine) deleteByPrefixContext(ctx context.Context, prefix string) (nodesDeleted int64, edgesDeleted int64, err error) {
	if prefix == "" {
		return 0, 0, localizedError(localization.StorageClientDeletePrefixRequired(), nil)
	}

	// Runs after the locks below are released: the reset's consumers may write.
	var reset *commitNotification
	defer func() { b.awaitCommitNotification(reset) }()
	// Every write acknowledged before the delete is applied first, no write
	// runs during it, and a transaction open across it that writes under the
	// prefix fails its commit (beginLifecycleWrite).
	lifecycle, err := b.beginLifecycleWrite(ctx, prefix, nil)
	if err != nil {
		return 0, 0, err
	}
	defer lifecycle.finish()
	if conflict := b.pendingPrefixConflict(prefix); conflict != nil {
		namespace, whole := wholeNamespaceFromPrefix(prefix)
		if !whole || b.pendingNamespaceDrop(namespace) == nil {
			return 0, 0, conflict
		}
	}
	b.labelCountWriteMu.Lock()
	defer b.labelCountWriteMu.Unlock()

	nodesDeleted, edgesDeleted, reset, err = b.deleteByPrefixHeld(ctx, prefix, &lifecycle, false)
	return nodesDeleted, edgesDeleted, err
}

func (b *BadgerEngine) deleteByPrefixHeld(ctx context.Context, prefix string, lifecycle *lifecycleWrite, recovery bool) (nodesDeleted int64, edgesDeleted int64, reset *commitNotification, err error) {
	prefixBytes := []byte(prefix)
	namespace, wholeNamespace := wholeNamespaceFromPrefix(prefix)

	countKeys := func(keyPrefix []byte) (int64, error) {
		var count int64
		if err := b.db.viewHeld(func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions(keyPrefix))
			defer it.Close()

			for it.Rewind(); it.ValidForPrefix(keyPrefix); it.Next() {
				count++
			}
			return nil
		}); err != nil {
			return 0, err
		}
		return count, nil
	}

	nodeKeyPrefix := append([]byte{prefixNode}, prefixBytes...)
	edgeKeyPrefix := append([]byte{prefixEdge}, prefixBytes...)

	var deletedLabelCounts map[namespaceLabel]int64
	var deletedEdgeTypeCounts map[namespaceEdgeType]int64
	var deletedStartLabelCounts map[namespaceEdgeTypeLabel]int64
	var deletedEndLabelCounts map[namespaceEdgeTypeLabel]int64
	var intent *namespaceDropIntent
	nodeNums, edgeNums := make(map[uint64]struct{}), make(map[uint64]struct{})
	if wholeNamespace {
		intent = b.pendingNamespaceDrop(namespace)
	}
	if intent != nil {
		nodesDeleted, edgesDeleted = intent.nodesDeleted, intent.edgesDeleted
		nodeNums, edgeNums = intent.nodes, intent.edges
	} else {
		if wholeNamespace {
			nodesDeleted, err = countKeys(nodeKeyPrefix)
		} else {
			nodesDeleted, deletedLabelCounts, err = b.collectNodeLabelCountsByPrefix(nodeKeyPrefix)
		}
		if err != nil {
			return 0, 0, nil, err
		}
		if !wholeNamespace {
			deletedEdgeTypeCounts, deletedStartLabelCounts, deletedEndLabelCounts, err = b.collectEdgeTypeCountsByPrefixSnapshot(edgeKeyPrefix)
			if err != nil {
				return 0, 0, nil, err
			}
		}
		edgesDeleted, err = countKeys(edgeKeyPrefix)
		if err != nil {
			return 0, 0, nil, err
		}
		for _, entry := range []struct {
			kind byte
			ids  map[uint64]struct{}
		}{
			{prefixIDDictNodeForward, nodeNums}, {prefixIDDictEdgeForward, edgeNums},
		} {
			if err := b.db.viewHeld(func(txn *badger.Txn) error {
				it := txn.NewIterator(badgerPrefixIteratorOptions(append([]byte{entry.kind}, prefixBytes...)))
				defer it.Close()
				for it.Rewind(); it.ValidForPrefix(append([]byte{entry.kind}, prefixBytes...)); it.Next() {
					if err := it.Item().Value(func(value []byte) error {
						if len(value) == 8 {
							entry.ids[binary.BigEndian.Uint64(value)] = struct{}{}
						}
						return nil
					}); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return 0, 0, nil, err
			}
		}

		if wholeNamespace {
			intent = &namespaceDropIntent{namespace: namespace, nodesDeleted: nodesDeleted, edgesDeleted: edgesDeleted, nodes: nodeNums, edges: edgeNums}
			if err := b.writeNamespaceDropIntent(ctx, intent, lifecycle); err != nil {
				return 0, 0, nil, err
			}
		}
	}

	var publishUsage func()
	if !wholeNamespace {
		publishUsage, err = b.prepareDeletedEntityPublication(ctx, nodeNums, edgeNums)
		if err != nil {
			return 0, 0, nil, err
		}
	}

	// Drop db-scoped keyspaces (these key formats all begin with nodeID/edgeID).
	dropPrefixes := [][]byte{
		nodeKeyPrefix,
		edgeKeyPrefix,
		append([]byte{prefixOutgoingIndex}, prefixBytes...),
		append([]byte{prefixIncomingIndex}, prefixBytes...),
		append([]byte{prefixEdgeBetweenIndex}, prefixBytes...),
		append([]byte{prefixEdgeBetweenHead}, prefixBytes...),
		append([]byte{prefixPendingEmbed}, prefixBytes...),
		append([]byte{prefixEmbedding}, prefixBytes...),
		append([]byte{prefixEmbeddingFailure}, prefixBytes...),
		manualSuppressionKey(manualSuppressionNode, prefix),
		manualSuppressionKey(manualSuppressionEdge, prefix),
	}
	if wholeNamespace {
		dropPrefixes = append(dropPrefixes, labelCountNamespacePrefix(namespace))
		dropPrefixes = append(dropPrefixes, edgeTypeCountNamespacePrefix(namespace))
		dropPrefixes = append(dropPrefixes, edgeTypeLabelCountNamespacePrefix(prefixMVCCMetaEdgeTypeStartLabelCount, namespace))
		dropPrefixes = append(dropPrefixes, edgeTypeLabelCountNamespacePrefix(prefixMVCCMetaEdgeTypeEndLabelCount, namespace))
		dropPrefixes = append(dropPrefixes, countDeltaNamespacePrefix(countDeltaKindLabel, namespace))
		dropPrefixes = append(dropPrefixes, countDeltaNamespacePrefix(countDeltaKindEdgeType, namespace))
	}
	// Bulk deletion bypasses per-node marker writes. Invalidate even on a
	// partial drop failure so future claims rebuild from the durable index.
	defer b.InvalidatePendingEmbeddingsIndex()
	mode := retainPrefixSnapshots
	if recovery {
		// Recovery runs before exposure or while Restore excludes/drains reads.
		// Its held-read capability must not open an ordinary commit read.
		mode = purgePrefixVersions
	}
	if err := b.db.DropPrefix(context.Background(), prefixDropOptions{mode: mode, deletedEdgePrefix: prefix}, dropPrefixes...); err != nil {
		return 0, 0, nil, localizedError(localization.StorageClientDropPrefixFailed(prefixNode, err), err)
	}
	// Rows are gone from here on, whichever cleanup step below may fail. A retry
	// counts nothing to delete, so only this attempt can move the revision.
	if nodesDeleted > 0 || edgesDeleted > 0 {
		defer b.graphMutationVersions.changedPrefix(prefix)
	}
	// A whole-namespace drop keeps admission fenced until its schema owner
	// is retired after successful cleanup. Do not take that owner's mutex
	// here: a pre-fence metadata writer may still hold it in its committed
	// tail. Partial-prefix deletion retains the schema, so retire just its
	// deleted holders under the existing lifecycle authority.
	if !wholeNamespace {
		// Primary bodies are gone. Retire their UNIQUE claims before any later
		// cleanup can fail and before lifecycle authority admits another writer.
		// Snapshot manager references so schema registry admission is not held
		// while the individual constraint owners publish their removals.
		var affectedSchemas []*SchemaManager
		b.schemasMu.RLock()
		for name, schema := range b.schemas {
			scoped := name + ":"
			if strings.HasPrefix(scoped, prefix) || strings.HasPrefix(prefix, scoped) {
				affectedSchemas = append(affectedSchemas, schema)
			}
		}
		b.schemasMu.RUnlock()
		for _, schema := range affectedSchemas {
			schema.retireUniqueValuesByNodePrefix(prefix)
		}
	}
	if b.dropPrefixTailHook != nil {
		if err := b.dropPrefixTailHook(prefix); err != nil {
			return 0, 0, nil, err
		}
	}
	if err := b.deleteNamespaceKeyFamilies(prefixBytes, namespace, wholeNamespace, nodeNums, edgeNums); err != nil {
		return 0, 0, nil, err
	}

	deleteIndexEntriesBySuffixPrefix := func(indexPrefix byte) error {
		indexKeyPrefix := []byte{indexPrefix}
		wb := b.db.NewWriteBatch(context.WithoutCancel(ctx))
		defer wb.Cancel()

		const flushEvery = 50_000
		pending := 0

		if err := b.db.viewHeld(func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions(indexKeyPrefix))
			defer it.Close()

			for it.Rewind(); it.ValidForPrefix(indexKeyPrefix); it.Next() {
				item := it.Item()
				key := item.Key()
				if len(key) < 3 {
					continue
				}
				sep := bytes.IndexByte(key[1:], 0x00)
				if sep < 0 || 1+sep+1 >= len(key) {
					continue
				}
				suffixID := key[1+sep+1:]
				if !bytes.HasPrefix(suffixID, prefixBytes) {
					continue
				}

				if err := wb.Delete(item.KeyCopy(nil)); err != nil {
					return err
				}
				pending++
				if pending >= flushEvery {
					if err := wb.Flush(); err != nil {
						return err
					}
					pending = 0
				}
			}
			return nil
		}); err != nil {
			return err
		}

		if pending > 0 {
			if err := wb.Flush(); err != nil {
				return err
			}
		}
		return nil
	}

	// Clean up secondary indexes where the db prefix appears in the suffix.
	if err := deleteIndexEntriesBySuffixPrefix(prefixLabelIndex); err != nil {
		return 0, 0, nil, localizedError(localization.StorageClientCleanLabelIndexFailed(err), err)
	}
	if err := deleteIndexEntriesBySuffixPrefix(prefixEdgeTypeIndex); err != nil {
		return 0, 0, nil, localizedError(localization.StorageClientCleanEdgeTypeIndexFailed(err), err)
	}
	if len(deletedLabelCounts) > 0 {
		if err := b.decrementLabelCounts(ctx, deletedLabelCounts); err != nil {
			return 0, 0, nil, err
		}
	}
	if len(deletedEdgeTypeCounts) > 0 {
		if err := b.decrementEdgeTypeCounts(ctx, deletedEdgeTypeCounts); err != nil {
			return 0, 0, nil, err
		}
	}
	if len(deletedStartLabelCounts) > 0 {
		if err := b.decrementEdgeTypeLabelCounts(ctx, prefixMVCCMetaEdgeTypeStartLabelCount, deletedStartLabelCounts); err != nil {
			return 0, 0, nil, err
		}
	}
	if len(deletedEndLabelCounts) > 0 {
		if err := b.decrementEdgeTypeLabelCounts(ctx, prefixMVCCMetaEdgeTypeEndLabelCount, deletedEndLabelCounts); err != nil {
			return 0, 0, nil, err
		}
	}

	if wholeNamespace {
		if err := b.completeNamespaceDrop(ctx, intent, lifecycle); err != nil {
			return 0, 0, nil, err
		}
	}
	b.dropManualSuppressions(prefix)
	// Node and edge dict entries are sharded: collect the victim IDs shard
	// by shard, then remove each pair with the sharded helpers (the drop is
	// exclusive, so the passes race with nothing).
	var nodeVictims []NodeID
	for i := range b.idDict.nodes {
		sh := &b.idDict.nodes[i]
		sh.mu.RLock()
		for id := range sh.forward {
			if strings.HasPrefix(string(id), prefix) {
				nodeVictims = append(nodeVictims, id)
			}
		}
		sh.mu.RUnlock()
	}
	for _, id := range nodeVictims {
		removeIDPair(&b.idDict.nodes, nodeForwardShard, nodeReverseShard, id, 0, idPairByString)
	}
	var edgeVictims []EdgeID
	for i := range b.idDict.edges {
		sh := &b.idDict.edges[i]
		sh.mu.RLock()
		for id := range sh.forward {
			if strings.HasPrefix(string(id), prefix) {
				edgeVictims = append(edgeVictims, id)
			}
		}
		sh.mu.RUnlock()
	}
	for _, id := range edgeVictims {
		removeIDPair(&b.idDict.edges, edgeForwardShard, edgeReverseShard, id, 0, idPairByString)
	}
	if wholeNamespace {
		b.transitionNamespaceSchema(namespace, schemaNamespaceRetire, nil)
		// The drop deleted the persisted ceiling. Keep the live ordering
		// boundary, but require the next write to reserve a new block.
		b.mvccByNamespaceMu.RLock()
		if state := b.mvccByNamespace[namespace]; state != nil {
			state.reservedThrough.Store(0)
		}
		b.mvccByNamespaceMu.RUnlock()
		b.propKeyDict.mu.Lock()
		b.propKeyDict.walBindingDomain++
		b.propKeyDict.walBindingRevision++
		b.propKeyDict.walEpochRevision.Add(1)
		delete(b.propKeyDict.forward, namespace)
		delete(b.propKeyDict.reverse, namespace)
		delete(b.propKeyDict.persisted, namespace)
		delete(b.propKeyDict.nextID, namespace)
		b.propKeyDict.mu.Unlock()
	}
	// Clear/adjust caches and cached counters. The engine-global relationship
	// results affected by this deletion were already revoked at publication.
	if wholeNamespace {
		b.invalidateEntityCaches()
	} else {
		b.nodeCacheGen.lockInvalidation(&b.nodeCacheMu)
		for id := range b.nodeCache {
			if strings.HasPrefix(string(id), prefix) {
				b.removeNodeReadCacheImageLocked(id, nodeReadCacheFull)
			}
		}
		b.shrinkNodeReadCacheLocked(nodeReadCacheFull)
		for id := range b.queryNodeCache {
			if strings.HasPrefix(string(id), prefix) {
				b.removeNodeReadCacheImageLocked(id, nodeReadCacheQuery)
			}
		}
		b.shrinkNodeReadCacheLocked(nodeReadCacheQuery)
		b.nodeCacheMu.Unlock()
	}

	if !recovery && nodesDeleted != 0 {
		b.nodeCount.Add(-nodesDeleted)
	}
	if !recovery && edgesDeleted != 0 {
		b.edgeCount.Add(-edgesDeleted)
	}

	b.namespaceCountsMu.Lock()
	delete(b.namespaceNodeCounts, prefix)
	delete(b.namespaceEdgeCounts, prefix)
	b.namespaceCountsMu.Unlock()

	// No per-entity event was published for what this removed.
	if publishUsage != nil {
		publishUsage()
	}
	reset = b.publishNamespaceReset(prefix)
	if wholeNamespace {
		b.transitionPending(namespaceDropRetire, namespace, nil)
	}
	return nodesDeleted, edgesDeleted, reset, nil
}

func (b *BadgerEngine) deleteNamespaceKeyFamilies(prefix []byte, namespace string, wholeNamespace bool, nodes, edges map[uint64]struct{}) error {
	batch := b.db.NewWriteBatch(context.Background())
	defer batch.Cancel()
	pending := 0
	for _, family := range badgerKeyFamilies {
		err := b.db.viewHeld(func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{family.prefix}))
			defer it.Close()
			for it.Rewind(); it.ValidForPrefix([]byte{family.prefix}); it.Next() {
				key := it.Item().Key()
				if !namespaceOwnsBadgerKey(key, prefix, namespace, wholeNamespace, nodes, edges) {
					continue
				}
				if err := batch.Delete(it.Item().KeyCopy(nil)); err != nil {
					return err
				}
				pending++
				if pending >= 50_000 {
					if err := batch.Flush(); err != nil {
						return err
					}
					pending = 0
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	if pending > 0 {
		return batch.Flush()
	}
	return nil
}

// Verify BadgerEngine implements Engine interface
var _ Engine = (*BadgerEngine)(nil)
