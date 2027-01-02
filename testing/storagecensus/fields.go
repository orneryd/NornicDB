package storagecensus

import (
	"fmt"
	"github.com/orneryd/nornicdb/internal/collection"
	"github.com/orneryd/nornicdb/internal/ssawalk"
	"go/token"
	"go/types"
	"sort"
	"strings"

	"golang.org/x/tools/go/ssa"
)

// statePackages hold the module's stored-entity state in memory.
var statePackages = []string{"pkg/storage", "pkg/multidb"}

// fieldRow classifies one field. owners are the only functions that may
// change a field whose class is in ownedFieldClasses.
type fieldRow struct {
	class  string
	owners []string
	// readers may also read an owned field: it is a total across every
	// database (or unscoped), so a reader outside this list could use it
	// where a database's own count is meant.
	readers []string
}

const postingPositionClass = "derived posting positions"

// Only the declared owners may change these fields.
var ownedFieldClasses = map[string]bool{
	"entity-count": true, "derived-count": true, "quota": true, "suppression": true,
	"publication-order": true, postingPositionClass: true,
}

// Author: declared-list-owners lane (Claude), 2026-10-30: one row per
// ownership group that several fields share.
var (
	// Posting maintenance is private to CompositeIndex under its mu. The
	// ordered ID slices remain authoritative. Both key forms append ordinals;
	// only removal and rebuild change the deletion bitmap and prefix counts.
	postingDeletionOwners = []string{"pkg/storage.postingPositions.remove", "pkg/storage.postingPositions.rebuild"}
	postingOrdinalOwners  = append([]string{"pkg/storage.filePosting[interface{}]", "pkg/storage.filePosting[string]"}, postingDeletionOwners...)
	// Exact empty-range indexes share one transaction-local publication owner.
	adjacencyDecisionIndexRow = fieldRow{class: "publication-order", owners: []string{"pkg/storage.BadgerTransaction.observeEmptyAdjacencyLocked"}}
	// A transaction indexes its pending creates in operation order under tx.mu.
	pendingCreateIndexRow = fieldRow{class: "publication-order", owners: []string{"pkg/storage.BadgerTransaction.pendingCreateNodeOperationIndexLocked", "pkg/storage.BadgerTransaction.releaseStagedImagesLocked"}}
	// Physical scope generation changes are owned independently of timestamps.
	// The snapshot capture reads both families; node candidate planning also
	// compares the node generation before reusing a complete changed-ID scope.
	indexChangeGenerationRow = fieldRow{class: "publication-order", owners: []string{"pkg/storage.BadgerEngine.issueDurableCacheScope", "pkg/storage.durableCacheState.clearIndexScopeLocked"}, readers: []string{"pkg/storage.BadgerTransaction.snapshotIndexChanges"}}
	indexNodeGenerationRow   = fieldRow{class: "publication-order", owners: []string{"pkg/storage.BadgerEngine.issueDurableCacheScope", "pkg/storage.durableCacheState.clearIndexScopeLocked"}, readers: []string{
		"pkg/storage.BadgerTransaction.snapshotIndexChanges", "pkg/storage.BadgerTransaction.nodeCandidatesSinceSnapshot"}}
	// Only the remember closure records the changed-ID cache's floor, latest
	// publication and read timestamp, and the enclosing method compares them.
	indexDeltaRow = fieldRow{class: "publication-order", owners: []string{"pkg/storage.BadgerTransaction.snapshotIndexChanges$1"}, readers: []string{"pkg/storage.BadgerTransaction.snapshotIndexChanges"}}
	// The bytes that the reads of the statement that now writes hold, and have been charged.
	statementReadBytesRow = fieldRow{class: "statement reads", owners: []string{"pkg/storage.mutationSourceDependencies.account", "pkg/storage.BadgerTransaction.BeginMutationReads"}}
	// Acknowledged write-behind counts not yet applied.
	bufferedCardinalityRow = fieldRow{class: "entity-count", owners: []string{"pkg/storage.bufferedCardinalityDeltas.add"}, readers: []string{"pkg/storage.bufferedCardinalityDeltas.count"}}
	// The cached stored bytes of each database.
	storageSizeQuotaRow = fieldRow{class: "quota", owners: []string{
		"pkg/multidb.DatabaseManager.applyStorageSizeDelta", "pkg/multidb.DatabaseManager.ensureStorageSizeInitialized", "pkg/multidb.managedDatabaseRuntime.initializeStorageUsage",
		"pkg/multidb.managedDatabaseRuntime.ResetManagedEntityUsage", "pkg/multidb.DatabaseInfo.publishStorageUsage"}, readers: []string{
		"pkg/multidb.DatabaseManager.readStorageSize", "pkg/multidb.DatabaseManager.GetStorageSize", "pkg/multidb.cloneDatabaseInfo", "pkg/multidb.DatabaseInfo.reserveStorageUsage"}}
	// The actual entity counts each database's allowances are checked against.
	storageUsageQuotaRow = fieldRow{class: "quota", owners: []string{
		"pkg/multidb.managedDatabaseRuntime.initializeStorageUsage", "pkg/multidb.managedDatabaseRuntime.ResetManagedEntityUsage", "pkg/multidb.DatabaseInfo.publishStorageUsage"}, readers: []string{"pkg/multidb.DatabaseInfo.reserveStorageUsage"}}
	// Accepted allowances: their identities and their reserved amounts.
	reservationQuotaRow = fieldRow{class: "quota", owners: []string{"pkg/multidb.DatabaseInfo.reserveStorageUsage", "pkg/multidb.DatabaseInfo.removeReservationLocked"}}
)

// fieldClasses classifies, by field, every numeric field of a state package
// that the module writes (a field of integer, float or atomic integer type,
// or a map, slice or array of them), and the non-numeric fields that hold
// suppression state. A written numeric field with no row is a violation.
var fieldClasses = map[string]fieldRow{
	// The private index records the published physical cut it has caught up to.
	"pkg/storage.onlineNodeIndexBuild.populationCut": {class: "publication-order", owners: []string{
		"pkg/storage.BadgerTransaction.PrepareOnlineSchemaCommit",
	}, readers: []string{"pkg/storage.BadgerTransaction.catchUpOnlineNodeIndexLocked"}},
	// A staged create remembers its numeric binding until the publication
	// owner validates it under the entity write authority.
	"pkg/storage.BadgerTransaction.reusedNumericIDs": {class: "publication-order", owners: []string{
		"pkg/storage.BadgerTransaction.recordReusedNumericID", "pkg/storage.BadgerTransaction.releaseStagedImagesLocked",
	}, readers: []string{"pkg/storage.BadgerTransaction.validateReusedNumericIDs"}},
	// Windowed ordered reads compare the captured index and pending revisions
	// before continuing. Membership changes, schema replacement and a copied
	// pending candidate advance the respective revision under their owner lock.
	// These are publication fences, not entity counts or query-local cursors.
	"pkg/storage.CompositeIndex.orderedRevision": {class: "publication-order", owners: []string{
		"pkg/storage.CompositeIndex.fileValueLocked", "pkg/storage.CompositeIndex.unfileValueLocked",
		"pkg/storage.CompositeIndex.resetForReading", "pkg/storage.BadgerTransaction.StageSchemaChanges",
		"pkg/storage.CompositeIndex.indexNode", "pkg/storage.CompositeIndex.compositeOrderMutationLocked",
	}, readers: []string{
		"pkg/storage.SchemaManager.capturePropertyIndex", "pkg/storage.CompositeIndex.compositeOrderChunk",
		"pkg/storage.CompositeIndex.findCompositeOrder", "pkg/storage.BadgerEngine.readCompositeOrderedPage",
	}},
	// The engine budget caps retained ordered groups. A private group computes
	// its initial size before publication, then maintains it under the index
	// lock. Each page's position is local to that read.
	"pkg/storage.BadgerEngine.compositeOrderBytes": {class: "ordered group memory accounting"},
	"pkg/storage.compositeOrderGroup.bytes":        {class: "ordered group memory accounting"},
	"pkg/storage.compositeOrderGroup.rows":         {class: "ordered group cache size"},
	"pkg/storage.compositeOrderPosition.block":     {class: "ordered page cursor"},
	"pkg/storage.compositeOrderPosition.index":     {class: "ordered page cursor"},
	// These in-memory offsets are rebuilt from the value, full-key and
	// prefix postings. They carry neither entity counts nor publication cuts.
	"pkg/storage.postingPositions.slots": {class: postingPositionClass, owners: postingOrdinalOwners, readers: []string{
		"pkg/storage.postingPositions.home", "pkg/storage.postingPositions.find",
		"pkg/storage.unfilePosting[interface{}]", "pkg/storage.unfilePosting[string]",
	}},
	"pkg/storage.postingPositions.lastOrdinal": {class: postingPositionClass, owners: postingOrdinalOwners},
	"pkg/storage.postingPositions.deletedWords": {class: postingPositionClass, owners: postingDeletionOwners, readers: []string{
		"pkg/storage.postingPositions.find", "pkg/storage.postingPositions.indexAfterDeletion",
	}},
	"pkg/storage.postingPositions.deletedTree": {class: postingPositionClass, owners: postingDeletionOwners, readers: []string{
		"pkg/storage.postingPositions.indexAfterDeletion",
	}},
	// How many keys wait beside an ordered index's sorted list to be merged
	// into it; it sizes that index's own reads and counts no entities.
	"pkg/storage.sortedKeyPieces.count": {class: "ordered index noted keys"},
	"pkg/storage.pendingNodeIndex.pairRevision": {class: "publication-order", owners: []string{
		"pkg/storage.pendingNodeIndex.bumpPairRevision", "pkg/storage.WriteBehindBuffer.trackPendingValues",
	}, readers: []string{"pkg/storage.pendingWriteView.propertyRevision"}},
	// Cold relationship UNIQUE builds may publish only while the set remains
	// in the generation from which they started. Reset and pruning revoke it.
	"pkg/storage.relationshipUniqueIndexSet.generation": {class: "publication-order", owners: []string{
		"pkg/storage.BadgerEngine.resetRelationshipUniqueIndexes", "pkg/storage.BadgerEngine.pruneRelationshipUniqueIndexes",
	}, readers: []string{"pkg/storage.BadgerEngine.withRelationshipUniqueIndex", "pkg/storage.BadgerEngine.buildAndPublishRelationshipUniqueIndex"}},
	// Exact operation-local scratch: queued encoded bytes and pinned-read probe progress.
	"pkg/storage.BatchWriter.bytes":              {class: "WAL batch encoded buffer bytes"},
	"pkg/storage.snapshotEmbeddingAbsence.reads": {class: "snapshot embedding-probe progress"},
	// The comparison and pending-read owners charge and release their own
	// memory. These counters do not describe persisted entity state.
	"pkg/storage.MutationPendingSession.bytes":  {class: "pending mutation read memory accounting"},
	"pkg/storage.MutationReadComparison.bytes":  {class: "mutation comparison memory accounting"},
	"pkg/storage.MutationReadPhase.bytes":       {class: "mutation read phase memory accounting"},
	"pkg/storage.mutationEqualityScratch.bytes": {class: "equality comparison scratch accounting"},
	"pkg/storage.mutationOwnedNames.bytes":      {class: "mutation dependency name memory accounting"},
	// Each ordinal identifies a delivery of one source within a transaction.
	"pkg/storage.MutationPendingSource.deliveries": {class: "publication-order", owners: []string{"pkg/storage.MutationPendingSession.deliveredLocked"}},
	// These transitions decide which guards have to survive until commit.
	"pkg/storage.mutationPendingUse.state": {class: "publication-order", owners: []string{
		"pkg/storage.MutationPendingSession.activateDirect", "pkg/storage.MutationReadComparison.ResolvePendingRead",
	}, readers: []string{
		"pkg/storage.MutationPendingSession.unresolvedLocked", "pkg/storage.MutationPendingSource.KeepLegacyNoAdvance",
		"pkg/storage.MutationPendingSession.remainingScopesLocked", "pkg/storage.MutationPendingSession.captureSplitLocked", "pkg/storage.MutationPendingSession.endLocked",
	}},
	// The endpoint memo may only be reused at the pinned validation timestamp.
	"pkg/storage.BadgerTransaction.nodeHeadCacheTs":   {class: "publication-order", owners: []string{"pkg/storage.BadgerTransaction.validateSnapshotIsolationConflictsWithHeadMemo"}},
	"pkg/storage.borrowedPropertyMaps.used":           {class: "borrowed adjacency property map cursor"},
	"pkg/storage.nativeAdjacencyReader.physicalBytes": {class: "native adjacency window memory accounting"},
	// The projection cursor and history certify which published snapshot can
	// reuse indexed documents. Writers and readers hold the registry lock.
	"pkg/storage.PublishedEntityChanges.through": {class: "publication-order", owners: []string{"pkg/storage.PublishedEntityChanges.Advance"}, readers: []string{
		"pkg/storage.PublishedEntityChanges.Pending", "pkg/storage.PublishedEntityChanges.tellLost", "pkg/storage.publishedEntityLog.oldestReader", "pkg/storage.publishedEntityLog.record"}},
	"pkg/storage.publishedEntityLog.bytes": {class: "publication-order", owners: []string{
		"pkg/storage.publishedEntityLog.pruneThrough", "pkg/storage.publishedEntityLog.record", "pkg/storage.publishedEntityLog.empty"},
		readers: []string{"pkg/storage.publishedEntityLog.full", "pkg/storage.PublishedChangesHeldForTesting"}},
	"pkg/storage.publishedEntityLog.changed": {class: "publication-order", owners: []string{
		"pkg/storage.publishedEntityLog.pruneThrough", "pkg/storage.publishedEntityLog.record", "pkg/storage.publishedEntityLog.empty"},
		readers: []string{"pkg/storage.PublishedEntityChanges.between", "pkg/storage.PublishedEntityChanges.Pending"}},
	"pkg/storage.publishedEntityLog.floor": {class: "publication-order", owners: []string{"pkg/storage.publishedEntityLog.raiseFloor"}, readers: []string{
		"pkg/storage.PublishedEntityChanges.between", "pkg/storage.PublishedEntityChanges.WaitCovered", "pkg/storage.PublishedEntityChanges.Pending", "pkg/storage.PublishedEntityChanges.tellLost",
		"pkg/storage.publishedEntityLog.oldestReader", "pkg/storage.publishedEntityLog.pruneThrough", "pkg/storage.publishedEntityLog.record", "pkg/storage.publishedEntityLog.invalidate"}},
	"pkg/storage.publishedEntityLog.newest": {class: "publication-order", owners: []string{"pkg/storage.publishedEntityLog.record"}, readers: []string{
		"pkg/storage.PublishedEntityChanges.between", "pkg/storage.publishedEntityLog.pruneThrough", "pkg/storage.publishedEntityLog.invalidate"}},
	// Reports of commits that wait behind one with a lower version, for a record that
	// begins now: what they take, the last version that is not among them, and the
	// published version they were last cleared up to. The registry lock orders them.
	"pkg/storage.unpublished.bytes": {class: "publication-order", owners: []string{"pkg/storage.unpublished.keep", "pkg/storage.unpublished.drop"},
		readers: []string{"pkg/storage.PublishedChangesHeldForTesting"}},
	"pkg/storage.unpublished.missed": {class: "publication-order", owners: []string{"pkg/storage.unpublished.keep", "pkg/storage.unpublished.drop"},
		readers: []string{"pkg/storage.nodePresences.addPublished"}},
	"pkg/storage.unpublished.visible": {class: "publication-order", owners: []string{"pkg/storage.unpublished.keep"}},
	// Counts bytes in one encrypted restore preflight stream before any live
	// database replacement. It is owned by that request's temporary stage.
	"pkg/storage.stagedNativeBackup.plainSize": {class: "native restore staging byte count"},
	// The V2 writer counts emitted payload bytes for its authenticated footer.
	// Restore preflight checks the declared payload boundary in a private stage.
	// Both cursors are request-local framing state, not published entity state.
	"pkg/storage.nativeBackupPayloadWriter.size": {class: "native backup payload framing byte count"},
	"pkg/storage.stagedNativeBackup.payloadSize": {class: "native restore payload frame boundary"},
	// The published cut that a backup reads, and how many backups are taking
	// theirs: until then a commit goes past the write-behind buffer.
	"pkg/storage.backupView.readTs":          {class: "publication-order", owners: []string{"pkg/storage.backupViews.register"}, readers: []string{"pkg/storage.writeBadgerBackup"}},
	"pkg/storage.WriteBehindBuffer.bypass":   {class: "publication-order", owners: []string{"pkg/storage.takeBackupMoment"}, readers: []string{"pkg/storage.BadgerTransaction.PublishCommit"}},
	"pkg/storage.valueEncoder.walCompressed": {class: "caller-owned WAL compression scratch"},
	"pkg/storage.walBufferedAppend.sequence": {class: "publication-order", owners: []string{"pkg/storage.WAL.ackAppendBatches"}, readers: []string{"pkg/storage.WAL.appendWithDatabaseForcedFlush"}},
	// Encryption envelopes keep only one frame of request-local scratch. The
	// WAL manifest's segment size is refreshed from the converted file before
	// the manifest is published; none of these is entity or quota state.
	"pkg/storage.WALSegment.SizeBytes":             {class: "WAL conversion manifest size"},
	"pkg/storage.snapshotEnvelopeWriter.aad":       {class: "snapshot envelope frame scratch"},
	"pkg/storage.snapshotEnvelopeWriter.counter":   {class: "snapshot envelope nonce cursor"},
	"pkg/storage.snapshotEnvelopeWriter.plaintext": {class: "snapshot envelope frame scratch"},
	"pkg/storage.snapshotEnvelopeWriter.sealed":    {class: "snapshot envelope frame scratch"},
	"pkg/storage.snapshotEnvelopeReader.aad":       {class: "snapshot envelope frame scratch"},
	"pkg/storage.snapshotEnvelopeReader.counter":   {class: "snapshot envelope nonce cursor"},
	"pkg/storage.snapshotEnvelopeReader.frame":     {class: "snapshot envelope frame scratch"},
	"pkg/storage.snapshotEnvelopeReader.offset":    {class: "snapshot envelope frame cursor"},
	"pkg/storage.snapshotEnvelopeReader.plaintext": {class: "snapshot envelope frame scratch"},
	// Author: #1667 implementation lane (Codex). This is the dictionary
	// number returned in a caller-owned snapshot reference, not stored count,
	// quota, suppression or publication state. Future fields need their own row.
	"pkg/storage.nodeRef.num":                    {class: "snapshot dictionary numeric reference (local value)"},
	"pkg/storage.bufferedOrderResources.stripes": {class: "write-order stripes (the acquisition itself)"},
	// The native commit writer retains the selected durability policy and its
	// encoded journal payload only across one physical publication.
	"pkg/storage.commitWriter.entityMode":        {class: "native commit policy snapshot", owners: []string{"pkg/storage.BadgerTransaction.PublishCommit"}, readers: []string{"pkg/storage.commitWriter.prepareNativeWAL"}},
	"pkg/storage.commitWriter.entityJournalData": {class: "native commit journal payload", owners: []string{"pkg/storage.commitWriter.prepareNativeWAL", "pkg/storage.commitWriter.finish"}, readers: []string{"pkg/storage.commitWriter.acceptNativeWAL"}},
	// Pending destructive cleanup is published by one lifecycle transition;
	// point/scan/write owners consult the same scope fence.
	"pkg/storage.prefixDrops.pendingCount": {class: "publication-order", owners: []string{"pkg/storage.BadgerEngine.transitionPending"}, readers: []string{"pkg/storage.BadgerEngine.pendingNamespaceConflict", "pkg/storage.BadgerEngine.pendingPrefixConflict", "pkg/storage.commitWriter.pendingNamespaceWriteConflict"}},
	"pkg/storage.prefixDrops.pending":      {class: "publication-order", owners: []string{"pkg/storage.BadgerEngine.transitionPending"}, readers: []string{"pkg/storage.BadgerEngine.pendingNamespaceConflict", "pkg/storage.BadgerEngine.pendingPrefixConflict", "pkg/storage.BadgerEngine.pendingNamespaceDrop"}},
	"pkg/storage.prefixDrops.seq":          {class: "prefix-delete sequence"},
	"pkg/storage.prefixDrops.start":        {class: "prefix-delete sequence"},

	// The MVCC reservation ledger retains unpublished versions across a snapshot
	// cut: inflight holds them and at holds each position, so a publication removes
	// one without a search; published holds the versions a cut still must copy,
	// and cuts are the cuts in progress, numbered by cutsStarted. lastCutNanos
	// floors later reservations so their versions cannot precede the latest cut.
	// All four are publication-order controls, not graph entity counts; name each
	// real writer and reader so an additional caller or field still fails closed.
	"pkg/storage.mvccReservations.at":           {class: "publication-order", owners: []string{"pkg/storage.mvccReservations.enterLocked", "pkg/storage.mvccReservations.retireLocked"}},
	"pkg/storage.mvccReservations.cuts":         {class: "publication-order", owners: []string{"pkg/storage.mvccReservations.cutStarted", "pkg/storage.mvccReservations.endCutLocked"}, readers: []string{"pkg/storage.mvccReservations.retireLocked"}},
	"pkg/storage.mvccReservations.cutsStarted":  {class: "publication-order", owners: []string{"pkg/storage.mvccReservations.cutStarted"}, readers: []string{"pkg/storage.mvccReservations.retireLocked"}},
	"pkg/storage.mvccReservations.lastCutNanos": {class: "publication-order", owners: []string{"pkg/storage.mvccReservations.cutTaken"}, readers: []string{"pkg/storage.mvccReservations.reserve"}},

	// An entity write lock is held until its transaction ends. latest counts the
	// held locks whose entity a commit the snapshot does not hold already committed:
	// the transaction reads those as last committed (readsLatestLocked), and its
	// validation then relies on the lock instead of enrolling the key
	// (enrollCommittedWriteLocked). That is runtime publication order, not an entity
	// count, so only lockEntityForWrite changes it. index maps a lock key to its
	// position in held, so find need not scan a transaction that holds many locks;
	// its consistency selects the authority used by conflict validation, so
	// only add may change it and find may consult it.
	"pkg/storage.entityWriteLocks.latest": {class: "publication-order", owners: []string{"pkg/storage.BadgerTransaction.lockEntityForWrite"}, readers: []string{
		"pkg/storage.BadgerTransaction.readsLatestLocked", "pkg/storage.BadgerTransaction.enrollCommittedWriteLocked", "pkg/storage.BadgerTransaction.mergePendingAdjacentEdgesLocked", "pkg/storage.BadgerTransaction.nodesAheadOfIndexesLocked", "pkg/storage.BadgerTransaction.writesOldImageLocked", "pkg/storage.BadgerTransaction.ReadBufferedNodeProjection", "pkg/storage.BadgerTransaction.mutationReadCutAdvancedLocked", "pkg/storage.BadgerTransaction.populationEqualityCandidates",
		"pkg/storage.BadgerTransaction.StreamNodesWithOptions"}},
	"pkg/storage.entityWriteLocks.index": {class: "publication-order", owners: []string{"pkg/storage.entityWriteLocks.add"}, readers: []string{"pkg/storage.entityWriteLocks.find"}},
	// loaded is a transaction-local progress cursor over the append-only held
	// write locks. Only the locked-image loader advances it after admitting or
	// skipping a held image; a second writer could hide an image from later
	// reads, so keep both concrete generic owners explicit.
	"pkg/storage.lockedImageCache.loaded": {class: "publication-order", owners: []string{"pkg/storage.loadLockedReadImagesLocked[pkg/storage.NodeID, *pkg/storage.Node]", "pkg/storage.loadLockedReadImagesLocked[pkg/storage.EdgeID, *pkg/storage.Edge]"}},
	// asked is a cursor of the same kind over the held locks: up to it none is known
	// to lock a committed node. A second writer could hide such a lock, and with it
	// that an index must not answer for the end of a walk (mayCorrectLocked).
	"pkg/storage.entityWriteLocks.asked": {class: "publication-order", owners: []string{"pkg/storage.BadgerTransaction.locksCommittedNodeLocked"}},
	// Exact empty-range lookup metadata is written and read only by its transaction owner.
	"pkg/storage.entityWriteLocks.absenceIndex":      adjacencyDecisionIndexRow,
	"pkg/storage.entityWriteLocks.absenceCollisions": adjacencyDecisionIndexRow,

	// Runtime publication order is assigned only by stage registration, not an entity MVCC field.
	"pkg/storage.commitPublication.ts": {class: "publication-order", owners: []string{"pkg/storage.publicationStage.register"}},
	// The commit's physical version, for the index entries it publishes.
	"pkg/storage.commitCacheImages.version": {class: "publication-order", owners: []string{"pkg/storage.commitWriter.publishDerivedState"}, readers: []string{
		"pkg/storage.BadgerEngine.publishCommitOperations", "pkg/storage.BadgerEngine.EnqueueDeindexIfSuppressed"}},
	// An accepted command's pending reports reach its outer receipt in the
	// order their cause arose: ObservePending sequences a cause, and
	// publishPending keeps the highest sequence already reported under
	// pendingMu, so an asynchronous join cannot report an earlier cause over a
	// later one. That is runtime report ordering, not an entity count, quota or
	// suppression field, so only publishPending changes it.
	"pkg/storage.AcceptedEntityCommitHandle.pendingTop": {class: "publication-order", owners: []string{"pkg/storage.AcceptedEntityCommitHandle.publishPending"}},
	// A reserved commit notification is unready from its reservation until it is
	// made ready: reserveCommitNotification increments and readyCommitNotification
	// decrements it under notificationMu, and ReadPublicationSettled reads it under
	// the same lock. It certifies logical publication readiness, not completed
	// listener delivery; this is publication-order state, not an entity count,
	// quota or suppression field.
	"pkg/storage.BadgerEngine.notificationUnready": {class: "publication-order", owners: []string{"pkg/storage.BadgerEngine.reserveCommitNotification", "pkg/storage.BadgerEngine.readyCommitNotification"}, readers: []string{"pkg/storage.BadgerEngine.readPublicationSettled"}},
	// Entity counts: applied by the engine's count publication (after a
	// direct write, a transaction commit and a write-behind replay), the
	// prefix delete, the recount at open, and construction and close.
	"pkg/storage.BadgerEngine.nodeCount": {class: "entity-count", owners: []string{
		"pkg/storage.BadgerEngine.deleteByPrefixHeld", "pkg/storage.BadgerEngine.publishTotalCountChange", "pkg/storage.storeReading.publish"}, readers: []string{"pkg/storage.BadgerEngine.NodeCount", "pkg/storage.BadgerEngine.labelCoversScope"}},
	"pkg/storage.BadgerEngine.edgeCount": {class: "entity-count", owners: []string{
		"pkg/storage.BadgerEngine.deleteByPrefixHeld", "pkg/storage.BadgerEngine.publishTotalCountChange", "pkg/storage.storeReading.publish"}, readers: []string{"pkg/storage.BadgerEngine.EdgeCount"}},
	"pkg/storage.BadgerEngine.namespaceNodeCounts": {class: "entity-count", owners: []string{
		"pkg/storage.BadgerEngine.deleteByPrefixHeld", "pkg/storage.BadgerEngine.addNamespaceNodeCount", "pkg/storage.storeReading.publish",
		"pkg/storage.BadgerEngine.releaseClosedStateLocked", "pkg/storage.openBadgerEngine"}, readers: []string{"pkg/storage.BadgerEngine.entityCountByPrefix", "pkg/storage.BadgerEngine.ListNamespaces"}},
	"pkg/storage.BadgerEngine.namespaceEdgeCounts": {class: "entity-count", owners: []string{
		"pkg/storage.BadgerEngine.deleteByPrefixHeld", "pkg/storage.BadgerEngine.addNamespaceEdgeCount", "pkg/storage.storeReading.publish",
		"pkg/storage.BadgerEngine.releaseClosedStateLocked", "pkg/storage.openBadgerEngine"}, readers: []string{"pkg/storage.BadgerEngine.entityCountByPrefix", "pkg/storage.BadgerEngine.ListNamespaces"}},
	// Counts of acknowledged write-behind commits not yet applied.
	"pkg/storage.bufferedCardinalityDeltas.nodes":     bufferedCardinalityRow,
	"pkg/storage.bufferedCardinalityDeltas.edges":     bufferedCardinalityRow,
	"pkg/storage.bufferedCardinalityDeltas.nodeTotal": bufferedCardinalityRow,
	"pkg/storage.bufferedCardinalityDeltas.edgeTotal": bufferedCardinalityRow,
	"pkg/storage.CommitBuffer.edgeCreateCount":        {class: "entity-count", owners: []string{"pkg/storage.CommitBuffer.AddCommit", "pkg/storage.CommitBuffer.addEdge"}},
	"pkg/storage.CommitBuffer.edgeDeleteCount":        {class: "entity-count", owners: []string{"pkg/storage.CommitBuffer.AddCommit"}},
	// CountStoreRead is a detached per-call answer, not retained engine state.
	// The synchronous read snapshot fills it before returning it by value.
	"pkg/storage.CountStoreRead.Count":                     {class: "count-store read answer (detached result value)"},
	"pkg/storage.BadgerTransaction.pendingCreatePositions": pendingCreateIndexRow,
	"pkg/storage.BadgerTransaction.createsIndexedThrough":  pendingCreateIndexRow,
	// Physical publication boundaries for transaction-local index repair.
	// SET value dependencies are created under tx.mu, classified by the
	// commit owner and retired at close; only identity metadata is retained.
	"pkg/storage.mutationSourceDependencies.entries": {class: "publication-order", owners: []string{"pkg/storage.BadgerTransaction.recordMutationReadSource", "pkg/storage.BadgerTransaction.recordMutationReadConflictLocked", "pkg/storage.BadgerTransaction.classifyMutationSourceOriginsLocked$1", "pkg/storage.BadgerTransaction.closeLocked"}, readers: []string{"pkg/storage.BadgerTransaction.classifyMutationSourceOriginsLocked", "pkg/storage.BadgerTransaction.validateMutationReadSourcesLocked", "pkg/storage.BadgerTransaction.appendMutationSourceAuthorityLocked", "pkg/storage.BadgerTransaction.RequiresCommitValidation", "pkg/storage.BadgerTransaction.deliveredNewerLocked", "pkg/storage.mutationSourceDependencies.heldBytes"}},
	// What the reads of the statement that now writes handed out, under tx.mu. It ends
	// with the statement.
	"pkg/storage.MutationRead.state":                         {class: "statement reads", owners: []string{"pkg/storage.BadgerTransaction.BindMutationRead", "pkg/storage.BadgerTransaction.DropMutationCandidates", "pkg/storage.BadgerTransaction.DropMutationRead", "pkg/storage.BadgerTransaction.KeepMutationRead"}},
	"pkg/storage.handedOut.count":                            {class: "statement reads", owners: []string{"pkg/storage.handedOut.add"}},
	"pkg/storage.mutationSourceDependencies.held":            statementReadBytesRow,
	"pkg/storage.mutationSourceDependencies.charged":         statementReadBytesRow,
	"pkg/storage.mutationSourceDependencies.written":         {class: "statement reads", owners: []string{"pkg/storage.BadgerTransaction.BeginMutationReads"}},
	"pkg/storage.BadgerTransaction.indexDeltaAll":            indexDeltaRow,
	"pkg/storage.BadgerTransaction.indexDeltaKind":           indexDeltaRow,
	"pkg/storage.BadgerTransaction.indexDeltaNodeGeneration": indexDeltaRow,
	"pkg/storage.BadgerTransaction.indexDeltaEdgeGeneration": indexDeltaRow,
	"pkg/storage.BadgerTransaction.indexDeltaReadTs":         indexDeltaRow,
	// Derived counts a transaction stages until it commits.
	"pkg/storage.BadgerTransaction.pendingNodeCountDelta":           {class: "derived-count", owners: []string{"pkg/storage.BadgerTransaction.createNode", "pkg/storage.BadgerTransaction.recordNodeDeletionLocked", "pkg/storage.BadgerTransaction.closeLocked"}, readers: []string{"pkg/storage.BadgerTransaction.PendingNodeCountDelta"}},
	"pkg/storage.BadgerTransaction.pendingLabelCountDeltas":         {class: "derived-count", owners: []string{"pkg/storage.BadgerTransaction.bufferAdjustLabelCount", "pkg/storage.BadgerTransaction.closeLocked"}, readers: []string{"pkg/storage.BadgerTransaction.storeKeyLimitErrorLocked", "pkg/storage.BadgerTransaction.writeScalarCountDeltasInCommitLocked", "pkg/storage.BadgerTransaction.commitBufferedLocked", "pkg/storage.BadgerTransaction.PublishCommit", "pkg/storage.BadgerTransaction.PendingNodeLabelCountDelta", "pkg/storage.BadgerTransaction.pendingCountStoreContributionLocked"}},
	"pkg/storage.BadgerTransaction.pendingEdgeTypeCountDeltas":      {class: "derived-count", owners: []string{"pkg/storage.BadgerTransaction.bufferAdjustEdgeTypeCount", "pkg/storage.BadgerTransaction.closeLocked"}, readers: []string{"pkg/storage.BadgerTransaction.storeKeyLimitErrorLocked", "pkg/storage.BadgerTransaction.writeScalarCountDeltasInCommitLocked", "pkg/storage.BadgerTransaction.commitBufferedLocked", "pkg/storage.BadgerTransaction.PublishCommit", "pkg/storage.BadgerTransaction.PendingEdgeTypeCountDelta", "pkg/storage.BadgerTransaction.pendingCountStoreContributionLocked"}},
	"pkg/storage.BadgerTransaction.pendingEdgeTypeLabelCountDeltas": {class: "derived-count", owners: []string{"pkg/storage.BadgerTransaction.bufferPositionalLabelCountsLocked", "pkg/storage.BadgerTransaction.closeLocked"}, readers: []string{"pkg/storage.BadgerTransaction.storeKeyLimitErrorLocked", "pkg/storage.BadgerTransaction.writeScalarCountDeltasInCommitLocked", "pkg/storage.BadgerTransaction.commitBufferedLocked", "pkg/storage.BadgerTransaction.completeCommitLocked", "pkg/storage.BadgerTransaction.acquireCommitPublicationLocked", "pkg/storage.BadgerTransaction.PendingCountStoreDelta"}},
	// Direct entity writes stage positional changes alongside the entity
	// update and publish them through the same commit writer.
	"pkg/storage.entityWriteContext.positional": {class: "derived-count", owners: []string{
		"pkg/storage.BadgerEngine.UpdateNode", "pkg/storage.BadgerEngine.DeleteNode",
		"pkg/storage.BadgerEngine.createEdgeWithWriteContext", "pkg/storage.BadgerEngine.UpdateEdge", "pkg/storage.BadgerEngine.DeleteEdge",
	}, readers: []string{"pkg/storage.entityWriteContext.stagePublication"}},
	// Suppression: whether reads must consult manual suppression at all.
	"pkg/storage.BadgerEngine.manualSuppressionCount": {class: "suppression", owners: []string{
		"pkg/storage.BadgerEngine.dropManualSuppressions", "pkg/storage.BadgerEngine.forgetManualSuppression",
		"pkg/storage.BadgerEngine.loadManualSuppressions", "pkg/storage.BadgerEngine.markManualSuppression"}, readers: []string{"pkg/storage.BadgerEngine.manuallySuppressed", "pkg/storage.BadgerEngine.visibilityFiltered", "pkg/storage.BadgerEngine.HasManualSuppressions"}},
	// Quota usage: the cached stored bytes of each database.
	"pkg/multidb.DatabaseInfo.nodeSize":  storageSizeQuotaRow,
	"pkg/multidb.DatabaseInfo.edgeSize":  storageSizeQuotaRow,
	"pkg/multidb.DatabaseInfo.totalSize": storageSizeQuotaRow,

	// Accepted allowance identities are quota state even though their map values
	// are structs, so numeric-field discovery alone cannot classify this map.
	"pkg/multidb.DatabaseInfo.pending": reservationQuotaRow,

	// Shared actual counts and accepted allowances use the existing byte-cache mutex.
	"pkg/multidb.DatabaseInfo.usageNodes":      storageUsageQuotaRow,
	"pkg/multidb.DatabaseInfo.usageEdges":      storageUsageQuotaRow,
	"pkg/multidb.reservedUsage.nodes":          reservationQuotaRow,
	"pkg/multidb.reservedUsage.edges":          reservationQuotaRow,
	"pkg/multidb.reservedUsage.bytes":          reservationQuotaRow,
	"pkg/multidb.storageUsage.nodes":           {class: "local stored-image accounting delta"},
	"pkg/multidb.storageUsage.edges":           {class: "local stored-image accounting delta"},
	"pkg/multidb.storageUsage.nodeBytes":       {class: "local stored-image accounting delta"},
	"pkg/multidb.storageUsage.edgeBytes":       {class: "local stored-image accounting delta"},
	"pkg/storage.BadgerTransaction.commitMode": {class: "transaction producer durability and ACK policy"},
	// These counters bound the bytes staged in one recovery transaction. They
	// are reset after each batch and do not represent stored entity totals.
	"pkg/storage.recoverySnapshotVisitor.nodeBytes": {class: "recovery snapshot batch byte budget"},
	"pkg/storage.recoverySnapshotVisitor.edgeBytes": {class: "recovery snapshot batch byte budget"},

	// The write budget of one transaction of a maintenance pass: how many records it
	// takes, halved after a conflict or an overflow. It is local to the pass and decides
	// no entity count and no order.
	"pkg/storage.chunkBudget.limit": {class: "maintenance transaction budget of a new chunk"},
	"pkg/storage.chunkBudget.size":  {class: "maintenance transaction budget of this attempt"},

	// The database whose answer a pass over waiting nodes remembers, so that it asks once
	// for each. It is local to the pass and decides no entity count and no order.
	"pkg/storage.EmbeddingDatabaseFilter.database": {class: "database of the last ID in one pass over waiting nodes"},

	// The bulk read owns this stack-local polling countdown. It controls only
	// when ctx.Err is observed; it is neither an entity count nor a persisted,
	// quota, suppression or publication-order value. Classify the exact field,
	// so new state on the type still requires its own census decision.
	"pkg/storage.bulkReadCancellation.remaining": {class: "request-local cancellation polling progress"},
	// One node's rebuild plan advances through its discovered constraints.
	// This local derivation cursor is not persisted or used for entity accounting.
	"pkg/storage.temporalRebuildPlan.next": {class: "temporal backfill derivation cursor"},
	// A fresh walker owns this bounded cursor for one caller-copy traversal;
	// it is neither retained engine state nor a stored entity/accounting count.
	"pkg/storage.callerCopyWalker.count": {class: "caller-copy traversal progress"},
	// The overflow identity index belongs exclusively to that same walk. These
	// exact fields track its append cursor and lookup handles; release clears
	// all source/destination references before pooling the scratch.
	"pkg/storage.callerCopyIndex.count":   {class: "caller-copy traversal progress"},
	"pkg/storage.callerCopyIndex.current": {class: "caller-copy traversal progress"},
	"pkg/storage.callerCopyIndex.slots":   {class: "caller-copy identity lookup scratch"},
	// These fields belong to transient wire/proof-reuse state, not stored
	// entities: references omit coordinates from the borrowed encoding image,
	// and the fixed WAL proof cache advances only its replacement cursor.
	// The snapshot audit filter and proof generations are fixed-size transient
	// recovery evidence owned by the WAL mutex. Each field has a distinct row
	// so new proof state still requires review.
	"pkg/storage.semanticTransactionNode.ChunkEmbeddings": {class: "WAL reference encoding scratch"},
	"pkg/storage.walManagedAnchorBucket.next":             {class: "WAL proof-cache replacement cursor"},
	"pkg/storage.walManagedVectorDirtyFilter.bits":        {class: "WAL snapshot dirty filter"},
	"pkg/storage.walManagedAnchorCache.auditEpoch":        {class: "WAL proof-cache audit epoch"},
	"pkg/storage.walManagedAnchorSlot.generation":         {class: "WAL proof-cache snapshot generation"},
	// These offsets delimit equal-value groups in the privately owned ID result
	// of readPropertyIndexSnapshot. They are query-result metadata, created by
	// snapshotPropertyIndexLocked and consumed after the source leases end; they
	// are not stored entity counts, quotas, suppression or publication state.
	// Classify only this field so future fields still require their own review.
	"pkg/storage.propertyIndexSnapshot.groupEnds": {class: "owned read-snapshot group boundaries"},
	// IndexNode and relationshipUniqueIndex.put own this local prepared-key
	// image until applyNodeKeysLocked copies its hashes into posting maps.
	// appendPrefix advances only this scratch cursor; it is not an entity
	// count, quota, suppression or publication-order field. No other field on
	// preparedCompositeNodeKeys inherits this exact classification.
	"pkg/storage.preparedCompositeNodeKeys.prefixCount": {class: "index-entry preparation prefix cursor"},
	// This counter belongs to one synchronous constraint validation. It is
	// neither an engine total nor quota/publication state; only counts changes
	// it as the validation streams its selected edge images.
	"pkg/storage.edgeCardinalityCounter.count": {class: "validation-local relationship cardinality count"},
	// Author: prune-lockup lane (Claude Opus 5.5), 9 November 2026. One
	// PruneMVCCVersions call owns its mvccPrunePass: the version records it
	// deleted (returned to the caller) and the last key whose decision is
	// committed (the resume cursor). Neither is an entity count, quota,
	// suppression or publication-order field; each field has its own row so
	// new state on the type still needs a census decision.
	"pkg/storage.mvccPrunePass.deleted": {class: "prune-pass deleted version records (per-call result)"},
	"pkg/storage.mvccPrunePass.decided": {class: "prune-pass committed-decision cursor (per-call progress)"},
	// A logical-key attempt counts history retained only for readers. The
	// pass carries completed decisions over a resume and publishes a pressure
	// estimate at traversal end. Neither counter changes entity ownership,
	// quotas or write ordering. Keep each classification field-specific.
	"pkg/storage.mvccPrunePass.pinned":    {class: "prune traversal reader-retained bytes"},
	"pkg/storage.mvccPruneReaders.pinned": {class: "prune attempt reader-retained bytes"},
	"pkg/storage.mvccPruneReaders.floor":  {class: "staged prune floor cache key published only after its native transaction commits"},

	// A retry resets freed bytes for the current key. The pass carries the
	// number of retained keys across resumes and reports work to its caller.
	// These pruning measurements do not control entity counts or publication.
	"pkg/storage.mvccPruneReaders.freed":             {class: "prune attempt deleted version value bytes"},
	"pkg/storage.mvccPrunePass.debtKeys":             {class: "prune traversal reader-retained keys"},
	"pkg/storage.MVCCPruneStats.KeysScanned":         {class: "prune logical keys scanned (per-call result)"},
	"pkg/storage.MVCCPruneStats.KeysProcessed":       {class: "prune logical keys completed (per-call result)"},
	"pkg/storage.MVCCPruneStats.BytesFreed":          {class: "prune deleted version value bytes (per-call result)"},
	"pkg/storage.MVCCPruneStats.NamespaceBytesFreed": {class: "prune deleted version value bytes by namespace (per-call result)"},
	"pkg/storage.MVCCPruneStats.DebtBytes":           {class: "prune traversal reader-retained bytes (completed result)"},
	"pkg/storage.MVCCPruneStats.DebtKeys":            {class: "prune traversal reader-retained keys (completed result)"},

	// These are explicit per-field classifications, not type exemptions.
	// MarshalJSON owns the request buffer; it never publishes stored entities.
	"pkg/storage.remoteHTTPWriter.buf": {class: "request serialization scratch"},
	// write owns this per-stream header/CRC scratch; it holds framing bytes,
	// not stored entities, entity counts, quota or publication state.
	"pkg/storage.snapshotFrameWriter.scratch": {class: "snapshot frame serialization scratch"},
	// Author: NOR-412 implementation agent (Claude Fable 5.2), 11 November
	// 2026. A WAL reader owns one walRecordAssembler per scan: the sequence,
	// part count, next part and payload of the spanned record it is joining,
	// and how many unfinished records it dropped. They hold journal framing
	// read back from a file, not stored entities, entity counts, quota or
	// publication state; each field has its own row so new state on the type
	// still needs a census decision.
	"pkg/storage.walRecordAssembler.seq":     {class: "WAL spanned-record read scratch"},
	"pkg/storage.walRecordAssembler.count":   {class: "WAL spanned-record read scratch"},
	"pkg/storage.walRecordAssembler.next":    {class: "WAL spanned-record read scratch"},
	"pkg/storage.walRecordAssembler.payload": {class: "WAL spanned-record read scratch"},
	"pkg/storage.walRecordAssembler.dropped": {class: "WAL spanned-record read scratch"},
	// Layout owns the serialized metadata for one WAL record. own detaches
	// the header bytes so the encoding buffer can be reused for other entries.
	"pkg/storage.walEntryPayload.header": {class: "WAL entry payload header bytes"},
	// Each row describes bytes owned by one encoder, record or anchor batch.
	// WAL append and sync publish the encoded record separately.
	"pkg/storage.anchorRecordBuffers.frame":         {class: "anchor batch frame workspace"},
	"pkg/storage.anchorRecordBuffers.free":          {class: "anchor batch reusable record buffers"},
	"pkg/storage.anchorRecordBuffers.terminalIndex": {class: "anchor batch buffer return index"},
	"pkg/storage.walEntryPayload.data":              {class: "WAL record body slice"},
	"pkg/storage.walEntryPayload.frameScratch":      {class: "WAL frame workspace"},
	"pkg/storage.walEntityCommitData.Payload":       {class: "encoded transaction envelope for WAL append or inspection"},
	// These counters size a representation before writing or admitting it.
	"pkg/storage.semanticPropertySize.framing":     {class: "transaction encoder framing estimate"},
	"pkg/storage.semanticPropertySize.payload":     {class: "transaction encoder payload estimate"},
	"pkg/storage.tokenizedPropertyOutput.measured": {class: "encoded property byte count"},
	"pkg/storage.walPropertyPlanner.savings":       {class: "record-local property compaction byte estimate"},
	// WAL inspection collects temporary display bytes.
	"pkg/storage.bufferedWALDisplayPayload.Deletes": {class: "WAL inspection serialization scratch"},
	// The operation kind belongs to a newly encoded transaction image, not
	// the stored entity or its publication-order state.
	"pkg/storage.semanticTransactionChange.Type": {class: "semantic transaction serialization kind"},
	// QueryCypher owns the resolved mode; Fabric consumes it to claim writes.
	"pkg/storage.remoteCypherTx.resolvedMode": {class: "resolved remote query mode"},
	// BeginCypherTx sets, once, how often the coordinator renews the remote
	// HTTP transaction's session (NOR-284): a lease interval, not stored state.
	"pkg/storage.remoteCypherTx.leaseEvery": {class: "remote transaction lease renewal interval"},
	// The composite engine's configured transaction timeout, set by its
	// database manager (NOR-284); not entity state.
	"pkg/storage.CompositeEngine.transactionTimeout": {class: "configuration"},

	// The pinned historical read counts the reads in flight on it so that a
	// Close while they run retires the snapshot once, after the last read
	// ends: reader bookkeeping, not a stored entity count, quota, suppression
	// or publication-order value. Classify only this field so another field on
	// the type still needs its own row.
	"pkg/storage.historicalReadEngine.active": {class: "snapshot readers"},

	// Not entity state.
	"pkg/storage.BadgerEngine.activeMVCCSnapshotReaders": {class: "snapshot readers"},
	"pkg/storage.BadgerEngine.edgeCachePeak":             {class: "read cache"},
	"pkg/storage.BadgerEngine.edgeTypeCachePeak":         {class: "read cache"},
	"pkg/storage.BadgerEngine.labelFirstCachePeak":       {class: "read cache"},
	"pkg/storage.BadgerEngine.nodeBodyCachePeak":         {class: "read cache"},
	"pkg/storage.BadgerEngine.nodeCachePeak":             {class: "read cache"},
	"pkg/storage.BadgerEngine.queryNodeCachePeak":        {class: "read cache"},
	"pkg/storage.BadgerEngine.adjCacheMaxNodes":          {class: "configuration"},
	"pkg/storage.BadgerEngine.edgeCacheMaxItems":         {class: "configuration"},
	"pkg/storage.BadgerEngine.edgeTypeCacheMaxTypes":     {class: "configuration"},
	"pkg/storage.BadgerEngine.labelFirstCacheMax":        {class: "configuration"},
	"pkg/storage.BadgerEngine.nodeBodyCacheMaxBytes":     {class: "configuration"},
	"pkg/storage.BadgerEngine.nodeCacheMaxBytes":         {class: "configuration"},
	"pkg/storage.BadgerEngine.nodeCacheMaxEntries":       {class: "configuration"},
	"pkg/storage.BadgerEngine.cacheHits":                 {class: "metrics"},
	"pkg/storage.BadgerEngine.cacheMisses":               {class: "metrics"},
	"pkg/storage.BadgerEngine.countDeltaPending":         {class: "count-delta fold scheduling"},
	"pkg/storage.BadgerEngine.edgeCacheBytes":            {class: "read cache"},
	// Author: NOR-407 implementation lane (Claude). The view a remembered
	// walk of a label's index read from: a copy's source cut, compared with
	// the label's revocation floor, not a count.
	"pkg/storage.recentLabelScan.source": {class: "read cache physical source cut"},
	// The view of the scan whose images of the label the node read cache
	// refused: a source cut, compared with the label's revocation floor like
	// the one above.
	"pkg/storage.recentLabelScan.refused": {class: "read cache physical source cut"},
	// A validation-pass-local copy of the published cut that guards reuse of
	// cached relationship reads; it does not publish or advance that cut.
	"pkg/storage.temporalValidationRead.readCut": {class: "read cache physical source cut"},
	// Author: #1548 implementation lane (Codex). Physical source cuts and
	// monotone revocation floors belong to cache coherence, not entity counts.
	// A whole source entry (read cut, item version and admission charge) is installed atomically.
	"pkg/storage.BadgerEngine.edgeCacheSources":           {class: "read cache physical source cut"},
	"pkg/storage.BadgerEngine.edgeTypeCacheCosts":         {class: "read cache"},
	"pkg/storage.BadgerEngine.typedAdjBytes":              {class: "read cache"},
	"pkg/storage.BadgerEngine.edgeTypeCacheBytes":         {class: "read cache"},
	"pkg/storage.commitWriter.durableVersion":             {class: "writer physical publication cut"},
	"pkg/storage.durableCacheState.all":                   {class: "global cache revocation floor"},
	"pkg/storage.durableCacheState.latest":                {class: "latest physical cache source cut"},
	"pkg/storage.durableCacheState.relationshipFloor":     {class: "publication-order", owners: []string{"pkg/storage.BadgerEngine.issueDurableCacheScope", "pkg/storage.BadgerEngine.issueDurableCacheScope$1"}, readers: []string{"pkg/storage.BadgerTransaction.relationshipSnapshotCurrentLocked"}},
	"pkg/storage.durableCacheState.nodes":                 {class: "node cache revocation floors"},
	"pkg/storage.durableCacheState.edges":                 {class: "relationship cache revocation floors"},
	"pkg/storage.durableCacheState.adjacency":             {class: "adjacency cache revocation floors"},
	"pkg/storage.durableCacheState.types":                 {class: "relationship type cache revocation floors"},
	"pkg/storage.durableCacheState.labels":                {class: "label cache revocation floors"},
	"pkg/storage.durableCacheState.indexNodesGeneration":  indexNodeGenerationRow,
	"pkg/storage.durableCacheState.indexEdgesGeneration":  indexChangeGenerationRow,
	"pkg/storage.durableCacheState.indexNodes":            {class: "retained distinct node index change identities"},
	"pkg/storage.durableCacheState.indexEdges":            {class: "retained distinct relationship index change identities"},
	"pkg/storage.durableCacheState.indexRetainCut":        {class: "index change identity retirement cut"},
	"pkg/storage.durableCacheState.indexNodesLatest":      {class: "retained index change scope cut"},
	"pkg/storage.durableCacheState.indexEdgesLatest":      {class: "retained index change scope cut"},
	"pkg/storage.durableCacheState.indexPrunedThrough":    {class: "retained index change scope cut"},
	"pkg/storage.durableCacheState.indexUncertainThrough": {class: "retained index change scope cut"},
	// N152-425: semantic label completeness belongs to durable publication,
	// independently of bounded body-cache revocation. These maps/cuts carry
	// identity metadata only, never counters or stored entity bodies.
	"pkg/storage.durableCacheState.indexLabels":                  {class: "retained namespaced index label publication knowledge"},
	"pkg/storage.durableCacheState.indexLabelLatest":             {class: "publication-order", owners: []string{"pkg/storage.durableCacheState.recordIndexLabelPublicationLocked"}, readers: []string{"pkg/storage.durableCacheState.pruneIndexScopeLocked", "pkg/storage.durableCacheState.clearIndexScopeLocked"}},
	"pkg/storage.durableCacheState.indexLabelSequence":           {class: "publication-order", owners: []string{"pkg/storage.durableCacheState.recordIndexLabelPublicationLocked"}},
	"pkg/storage.durableCacheState.indexLabelPrunedThrough":      {class: "retired index label completeness cut"},
	"pkg/storage.durableCacheState.indexLabelUnknownThrough":     {class: "unknown index label completeness cut"},
	"pkg/storage.durableCacheState.indexLabelNamespaceUnknown":   {class: "retained namespaced index label completeness cuts"},
	"pkg/storage.contextRWMutex.readers":                         {class: "write admission shared holds"},
	"pkg/storage.contextRWMutex.waitingWriters":                  {class: "write admission exclusive waiters"},
	"pkg/storage.BadgerEngine.nodeBodyCacheBytes":                {class: "read cache"},
	"pkg/storage.BadgerEngine.nodeCacheBytes":                    {class: "read cache"},
	"pkg/storage.BadgerEngine.mvccLegacyGlobalSeed":              {class: "MVCC sequence"},
	"pkg/storage.BadgerEngine.storageVersion":                    {class: "store metadata"},
	"pkg/storage.BadgerTransaction.badgerReadTs":                 {class: "transaction snapshot"},
	"pkg/storage.BadgerTransaction.endedOperations":              {class: "number of operations of an ended transaction"},
	"pkg/storage.BadgerTransaction.counterMax":                   {class: "ID counters a written commit saves (completeCommitLocked)"},
	"pkg/storage.bufferedCommit.counterNodeMax":                  {class: "count or counter handed over with a buffered commit"},
	"pkg/storage.bufferedCommit.counterEdgeMax":                  {class: "count or counter handed over with a buffered commit"},
	"pkg/storage.bufferedCommit.labelDeltas":                     {class: "count or counter handed over with a buffered commit"},
	"pkg/storage.bufferedCommit.edgeTypeDeltas":                  {class: "count or counter handed over with a buffered commit"},
	"pkg/storage.bufferedCommit.edgeTypeLabelDeltas":             {class: "count or counter handed over with a buffered commit"},
	"pkg/storage.BadgerTransaction.bufferEpoch":                  {class: "transaction snapshot"},
	"pkg/storage.BadgerTransaction.lifecycleSeq":                 {class: "transaction snapshot"},
	"pkg/storage.BadgerTransaction.pendingWrites":                {class: "transaction staging size"},
	"pkg/storage.BadgerTransaction.snapshotEdgeBytes":            {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.snapshotEdgeBytesByID":        {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.snapshotLabelPopulationBytes": {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.snapshotLabelPrefixBytes":     {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.snapshotLabelPrefixNodeBytes": {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.snapshotNodeLabelBytes":       {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.snapshotPrefixNodeBytes":      {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.snapshotPrefixNodeBytesByID":  {class: "transaction read cache"},
	"pkg/storage.snapshotLabelPopulation.bytes":                  {class: "transaction read cache"},
	// The current label probe records only a lower bound on a label
	// population that exceeded a candidate bound. The bound only selects
	// between the complete label population and the complete changed-ID
	// alternative; a stale bound can skip a probe but never narrow a candidate
	// set, so these transaction-local planning bounds are cache. labelNodes is the
	// size of a label as first asked: it only chooses between two complete ways to
	// the same nodes (propertyIndexPays) and is never given out as a count.
	"pkg/storage.BadgerTransaction.indexFills":                 {class: "index fills before the transaction's snapshot"},
	"pkg/storage.BadgerTransaction.indexRepairCurrentLabelGen": {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.indexRepairCurrentLabelMin": {class: "transaction read cache"},
	"pkg/storage.BadgerTransaction.labelNodes":                 {class: "transaction read cache"},
	"pkg/storage.CommitBuffer.deletes":                         {class: "write-behind generation contents"},
	"pkg/storage.CommitBuffer.ops":                             {class: "write-behind generation size"},
	"pkg/storage.CommitBuffer.beginPins":                       {class: "transaction snapshot readers"},
	"pkg/storage.WriteBehindBuffer.curInterval":                {class: "write-behind scheduling"},
	"pkg/storage.WriteBehindBuffer.drainDur":                   {class: "write-behind scheduling"},
	"pkg/storage.WriteBehindBuffer.drainRate":                  {class: "write-behind scheduling"},
	"pkg/storage.WriteBehindBuffer.maxDelay":                   {class: "write-behind scheduling"},
	"pkg/storage.WriteBehindBuffer.minDelay":                   {class: "write-behind scheduling"},
	"pkg/storage.WriteBehindBuffer.opCount":                    {class: "write-behind generation size"},
	"pkg/storage.WriteBehindBuffer.targetOps":                  {class: "write-behind scheduling"},
	"pkg/storage.WriteBehindBuffer.warnState":                  {class: "write-behind scheduling"},
	"pkg/multidb.DatabaseManager.statementCacheGeneration":     {class: "statement cache"},
	"pkg/multidb.DatabaseManager.statementCacheIndexID":        {class: "statement cache"},
	"pkg/multidb.databaseLimitChecker.activeQueries":           {class: "query concurrency"},
}

// typeClasses classify, as a whole, struct types that hold no stored-entity
// state: entity values passed by value, configuration, limits, reports,
// WAL and dictionary bookkeeping, statistics. A type in stateTypes may not
// have a row here: its fields are classified one by one.
var typeClasses = map[string]string{
	"pkg/storage.Node":                         "entity value (a copy, not stored state)",
	"pkg/storage.Edge":                         "entity value (a copy, not stored state)",
	"pkg/storage.SchemaDefinition":             "schema value",
	"pkg/storage.RangeIndex":                   "schema index structure",
	"pkg/storage.SchemaManager":                "schema constraint locks",
	"pkg/storage.uniqueConstraintCommitLock":   "schema constraint locks",
	"pkg/storage.NodeConfig":                   "per-node edge caps and trust (node configuration)",
	"pkg/storage.NodeConfigStore":              "per-node edge caps and trust (node configuration)",
	"pkg/storage.EdgeMetaStore":                "edge metadata statistics",
	"pkg/storage.WAL":                          "WAL file bookkeeping",
	"pkg/storage.WALConfig":                    "configuration",
	"pkg/storage.WALEngine":                    "WAL snapshot bookkeeping",
	"pkg/storage.WALIntegrityReport":           "report",
	"pkg/storage.WALManifest":                  "WAL file bookkeeping",
	"pkg/storage.walBlockReader":               "a WAL check's read buffer",
	"pkg/storage.walFile":                      "WAL file bookkeeping",
	"pkg/storage.readRecoverySnapshot":         "what is known of a recovery snapshot file",
	"pkg/storage.walReadGaps":                  "what one WAL read could not deliver",
	"pkg/storage.WALSegment":                   "WAL file bookkeeping",
	"pkg/storage.walTailScan":                  "one WAL pass's reading state",
	"pkg/storage.RecoverySource":               "recovery snapshot headers read so far",
	"pkg/storage.RecoveryPoint":                "recovery snapshot selection",
	"pkg/storage.RecoverySnapshotFile":         "recovery snapshot selection",
	"pkg/storage.NativeRestore":                "restore boundary of the WAL",
	"pkg/storage.v4WALControlRewrite":          "WAL upgrade staging offsets",
	"pkg/storage.RecoveryStreamStatus":         "report",
	"pkg/storage.PreparedDatabase":             "offline store seal and initial graph counts",
	"pkg/storage.ReplayResult":                 "report",
	"pkg/storage.changeCapture":                "configuration",
	"pkg/storage.changeLog":                    "change capture sequence",
	"pkg/storage.commitOracle":                 "commit timestamps and readers",
	"pkg/storage.nodeIndexHistory":             "past index entries that open transactions read",
	"pkg/storage.nodeIndexPast":                "past index entries that open transactions read",
	"pkg/storage.nodeIndexCut":                 "past index entries that open transactions read",
	"pkg/storage.nodeIndexHold":                "past index entries that open transactions read",
	"pkg/storage.transactionIndexEntries":      "one index read's correction for a transaction (local value)",
	"pkg/storage.deleteCleanup":                "background cleanup scheduling",
	"pkg/storage.idDictShard":                  "id dictionary",
	"pkg/storage.idDictionary":                 "id dictionary",
	"pkg/storage.propertyKeyDictionary":        "property key dictionary",
	"pkg/storage.txnCounterState":              "id dictionary",
	"pkg/storage.edgeTypeCountSnapshot":        "a count snapshot under construction (local value)",
	"pkg/storage.embeddingRangeManifestRecord": "embedding sidecar layout",
	"pkg/storage.largeCommit":                  "large-commit batching",
	"pkg/storage.namespaceMVCCState":           "MVCC timestamps",
	// The one reading of a store that is opened or restored. Its counts and versions
	// reach the engine only through storeReading.publish.
	"pkg/storage.storeReading":               "opening read working state",
	"pkg/storage.relationshipIndexReading":   "opening read working state",
	"pkg/storage.storedCounts":               "opening read working state",
	"pkg/storage.storedKeyCounter":           "opening read working state",
	"pkg/storage.storedKeyPart":              "opening read working state",
	"pkg/storage.ownedNames":                 "opening read working state",
	"pkg/storage.indexChunk":                 "opening read working state",
	"pkg/storage.numberSet":                  "opening read working state",
	"pkg/storage.labelSets":                  "opening read working state",
	"pkg/storage.labelSetReader":             "opening read working state",
	"pkg/storage.labelRecount":               "opening read working state",
	"pkg/storage.nodeCheck":                  "opening read working state",
	"pkg/storage.relationshipCheck":          "opening read working state",
	"pkg/storage.kindFindings":               "what a comparison of version heads has found",
	"pkg/storage.headComparison":             "what a comparison of version heads has found",
	"pkg/storage.headRepairs":                "what a comparison of version heads has found",
	"pkg/storage.storedVersions":             "what a comparison of version heads has found",
	"pkg/storage.namespaceVersions":          "opening read working state",
	"pkg/storage.storeReaderPool":            "opening read shares of readers and memory",
	"pkg/storage.orderedReading":             "opening read shares of readers and memory",
	"pkg/storage.partOutput":                 "opening read shares of readers and memory",
	"pkg/storage.labelScanTail":              "an ordered label scan cursor",
	"pkg/storage.nodeIndexReader":            "a scan cursor",
	"pkg/storage.nodeSelectionRead":          "one node selection read's scratch state",
	"pkg/storage.indexedValues":              "what one node selection read has taken from indexes",
	"pkg/storage.nodeSelectionWorker":        "one goroutine's cursor and buffers of a node selection read",
	"pkg/storage.helperPool":                 "how many goroutines help the process's selection reads now",
	"pkg/storage.selectedNodeRecord":         "one node selection read's scratch state",
	"pkg/storage.reportGathering":            "the entities of one commit while its report is made (local value)",
	"pkg/storage.NodePresence":               "a search's retained memory of nodes seen to exist, with the versions of their last changes",
	"pkg/storage.overlayScopeEpoch":          "write-behind read scopes",
	"pkg/storage.pendingEmbeddingCandidates": "pending-embedding index cache",
	"pkg/storage.projectedNodeDecoder":       "a decoder's scratch state",
	"pkg/storage.temporalCreationGroups":     "a temporal index build's scratch state",
	"pkg/storage.v1ToV2IndexStats":           "migration statistics",
	"pkg/storage.v1ToV2PassStats":            "migration statistics",
	"pkg/multidb.ConnectionLimits":           "limits configuration",
	"pkg/multidb.QueryLimits":                "limits configuration",
	"pkg/multidb.RateLimits":                 "limits configuration",
	"pkg/multidb.StorageLimits":              "limits configuration",
	"pkg/multidb.ConnectionTracker":          "connection counts (not stored state)",
	"pkg/multidb.rateLimiter":                "rate-limit tokens",
}

// stateTypes hold stored-entity counts, quota usage or suppression state
// among other fields: each of their written numeric fields needs its own row.
var stateTypes = map[string]bool{
	"pkg/storage.prefixDrops":  true,
	"pkg/storage.BadgerEngine": true, "pkg/storage.BadgerTransaction": true, "pkg/storage.WriteBehindBuffer": true,
	"pkg/storage.CommitBuffer": true, "pkg/storage.bufferedCardinalityDeltas": true,
	"pkg/multidb.DatabaseInfo": true, "pkg/multidb.DatabaseManager": true, "pkg/multidb.databaseLimitChecker": true,
}

// typeOf is the struct type part of a field name.
func typeOf(field string) string {
	return field[:strings.LastIndex(field, ".")]
}

// classOf is a field's row, from its own row or its type's.
func classOf(field string) (fieldRow, bool) {
	if row, ok := fieldClasses[field]; ok {
		return row, true
	}
	if c, ok := typeClasses[typeOf(field)]; ok && !stateTypes[typeOf(field)] {
		return fieldRow{class: c}, true
	}
	return fieldRow{}, false
}

// numeric reports whether t holds a count, a size or another number.
func numeric(t types.Type) bool {
	switch u := t.Underlying().(type) {
	case *types.Basic:
		return u.Info()&(types.IsInteger|types.IsFloat) != 0
	case *types.Map:
		return numeric(u.Elem())
	case *types.Slice:
		return numeric(u.Elem())
	case *types.Array:
		return numeric(u.Elem())
	case *types.Struct:
		if n, ok := t.(*types.Named); ok && n.Obj().Pkg() != nil && n.Obj().Pkg().Path() == "sync/atomic" {
			return strings.Contains(n.Obj().Name(), "Int")
		}
	}
	return false
}

// fieldWrite is one change of a field.
type fieldWrite struct {
	field, fn, pos string
}

// field names a struct field as "pkg/storage.Type.field" when its struct is
// a named type of a state package.
func (p *program) field(st types.Type, index int) (string, *types.Var) {
	if ptr, ok := st.Underlying().(*types.Pointer); ok {
		st = ptr.Elem()
	}
	named, ok := st.(*types.Named)
	if !ok || named.Obj().Pkg() == nil {
		return "", nil
	}
	path := strings.TrimPrefix(named.Obj().Pkg().Path(), Module)
	state := false
	for _, s := range statePackages {
		state = state || path == s
	}
	if !state {
		return "", nil
	}
	s, ok := named.Underlying().(*types.Struct)
	if !ok || index >= s.NumFields() {
		return "", nil
	}
	f := s.Field(index)
	return path + "." + named.Obj().Name() + "." + f.Name(), f
}

// rootFields are the state fields an address or map value v designates.
func (a *analysis) rootFields(v ssa.Value, seen map[ssa.Value]bool) []string {
	if seen[v] {
		return nil
	}
	seen[v] = true
	switch v := v.(type) {
	case *ssa.FieldAddr:
		if fresh(v.X) {
			return nil // initializing a value this function allocates
		}
		if name, f := a.p.field(v.X.Type().Underlying().(*types.Pointer).Elem(), v.Field); name != "" && f != nil {
			return []string{name}
		}
		return a.rootFields(v.X, seen)
	case *ssa.Field:
		if name, f := a.p.field(v.X.Type(), v.Field); name != "" && f != nil {
			return []string{name}
		}
	case *ssa.IndexAddr:
		return a.rootFields(v.X, seen)
	case *ssa.UnOp:
		return a.rootFields(v.X, seen)
	case *ssa.Phi:
		var out []string
		for _, e := range v.Edges {
			out = append(out, a.rootFields(e, seen)...)
		}
		return out
	}
	return nil
}

// fresh reports whether v is, through field and element addresses, a value
// its function allocates.
func fresh(v ssa.Value) bool {
	for i := 0; i < 16; i++ {
		switch x := v.(type) {
		case *ssa.Alloc:
			return true
		case *ssa.FieldAddr:
			v = x.X
		case *ssa.IndexAddr:
			v = x.X
		default:
			return false
		}
	}
	return false
}

// fieldWrites finds every change of a state field: a store, a map update or
// delete, an atomic method, and an address of a field passed on (from then
// on the census cannot follow it, so passing it counts as changing it).
func (a *analysis) fieldWrites() []fieldWrite {
	var out []fieldWrite
	add := func(fields []string, fn *ssa.Function, ins ssa.Instruction) {
		for _, f := range fields {
			out = append(out, fieldWrite{field: f, fn: a.p.funcName(fn), pos: a.p.pos(ins.Pos())})
		}
	}
	steps := ssawalk.Instructions(a.p.funcs)
	for _, step := range steps {
		fn, ins := step.Func, step.Ins
		switch ins := ins.(type) {
		case *ssa.Store:
			add(a.rootFields(ins.Addr, map[ssa.Value]bool{}), fn, ins)
		case *ssa.MapUpdate:
			add(a.rootFields(ins.Map, map[ssa.Value]bool{}), fn, ins)
		case ssa.CallInstruction:
			c := ins.Common()
			if b, ok := c.Value.(*ssa.Builtin); ok && b.Name() == "delete" && len(c.Args) > 0 {
				add(a.rootFields(c.Args[0], map[ssa.Value]bool{}), fn, ins)
				continue
			}
			callee := c.StaticCallee()
			for i, arg := range c.Args {
				fa, ok := arg.(*ssa.FieldAddr)
				if !ok {
					continue
				}
				if i == 0 && callee != nil && callee.Signature.Recv() != nil {
					// A method of the field's own type changes it
					// only through its own fields, except atomics.
					if pkg := callee.Pkg; pkg == nil || pkg.Pkg.Path() != "sync/atomic" || !mutating(callee.Name()) {
						continue
					}
				}
				add(a.rootFields(fa, map[ssa.Value]bool{}), fn, ins)
			}
		}
	}
	sortFieldWrites(out)
	return out
}

func sortFieldWrites(out []fieldWrite) {
	sort.Slice(out, func(i, j int) bool {
		if out[i].field != out[j].field {
			return out[i].field < out[j].field
		}
		if out[i].pos != out[j].pos {
			return out[i].pos < out[j].pos
		}
		return out[i].fn < out[j].fn
	})
}

// fieldReads finds every read of a state field: a load through its
// address and an atomic Load.
func (a *analysis) fieldReads() []fieldWrite {
	var out []fieldWrite
	for _, step := range ssawalk.Instructions(a.p.funcs) {
		fn, ins := step.Func, step.Ins
		var fields []string
		switch ins := ins.(type) {
		case *ssa.UnOp:
			if ins.Op == token.MUL {
				fields = a.rootFields(ins.X, map[ssa.Value]bool{})
			}
		case *ssa.Call:
			c := ins.Common()
			if callee := c.StaticCallee(); callee != nil && callee.Pkg != nil && callee.Pkg.Pkg.Path() == "sync/atomic" && !mutating(callee.Name()) && len(c.Args) > 0 {
				fields = a.rootFields(c.Args[0], map[ssa.Value]bool{})
			}
		}
		for _, f := range fields {
			out = append(out, fieldWrite{field: f, fn: a.p.funcName(fn), pos: a.p.pos(ins.Pos())})
		}
	}
	return out
}

func mutating(name string) bool {
	switch name {
	case "Load":
		return false
	}
	return true
}

// checkFields reports written numeric fields with no row, changes of owned
// fields outside their owners, and rows that no longer match the code.
func (a *analysis) checkFields(r *Report) {
	written := map[string]bool{}
	for _, w := range a.fieldWrites() {
		_, f := a.lookupField(w.field)
		numericField := f != nil && numeric(f.Type())
		row, ok := classOf(w.field)
		written[w.field] = true
		switch {
		case !ok && numericField:
			r.Violations = append(r.Violations, fmt.Sprintf("unclassified field: %s is changed at %s in %s", w.field, w.pos, w.fn))
		case ok && ownedFieldClasses[row.class] && !contains(row.owners, w.fn) && !contains(row.owners, outer(w.fn)):
			r.Violations = append(r.Violations, fmt.Sprintf("unowned %s change: %s at %s in %s (owners: %s)", row.class, w.field, w.pos, w.fn, strings.Join(row.owners, ", ")))
		}
		if _, own := fieldClasses[w.field]; own {
			r.FieldWrites = append(r.FieldWrites, FieldWriteRow{Field: w.field, Class: row.class, Func: w.fn, Pos: w.pos})
		}
	}
	for _, rd := range a.fieldReads() {
		row, ok := classOf(rd.field)
		if !ok || !ownedFieldClasses[row.class] {
			continue
		}
		if contains(row.owners, rd.fn) || contains(row.owners, outer(rd.fn)) || contains(row.readers, rd.fn) || contains(row.readers, outer(rd.fn)) {
			continue
		}
		r.Violations = append(r.Violations, fmt.Sprintf("unowned %s read: %s at %s in %s (readers: %s)", row.class, rd.field, rd.pos, rd.fn, strings.Join(append(append([]string(nil), row.owners...), row.readers...), ", ")))
	}
	for _, name := range collection.SortedKeys(typeClasses) {
		if stateTypes[name] {
			r.Violations = append(r.Violations, "type row for a state type: "+name+" holds entity state; classify its fields one by one")
		}
		if named, _ := a.lookupField(name + ".-"); named == nil {
			r.Violations = append(r.Violations, "stale: type row "+name+" names no type")
		}
	}
	funcs := map[string]bool{}
	for _, fn := range a.p.funcs {
		funcs[a.p.funcName(fn)] = true
	}
	for _, name := range collection.SortedKeys(fieldClasses) {
		if !written[name] {
			r.Violations = append(r.Violations, "stale: field row "+name+" names no written field")
		}
		row := fieldClasses[name]
		for _, fn := range append(append([]string(nil), row.owners...), row.readers...) {
			if !funcs[fn] {
				r.Violations = append(r.Violations, "stale: field row "+name+" lists "+fn+", which is no function")
			}
		}
	}
}

// outer is a closure's outermost enclosing function.
func outer(fn string) string {
	if i := strings.Index(fn, "$"); i >= 0 {
		return fn[:i]
	}
	return fn
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// lookupField finds a field by its census name.
func (a *analysis) lookupField(name string) (*types.Named, *types.Var) {
	dot := strings.LastIndex(name, ".")
	typeDot := strings.LastIndex(name[:dot], ".")
	pkgPath, typeName, fieldName := name[:typeDot], name[typeDot+1:dot], name[dot+1:]
	pkg := a.p.ssa.ImportedPackage(Module + pkgPath)
	if pkg == nil {
		return nil, nil
	}
	tn, ok := pkg.Pkg.Scope().Lookup(typeName).(*types.TypeName)
	if !ok {
		return nil, nil
	}
	named, ok := tn.Type().(*types.Named)
	if !ok {
		return nil, nil
	}
	s, ok := named.Underlying().(*types.Struct)
	if !ok {
		return named, nil
	}
	for i := 0; i < s.NumFields(); i++ {
		if s.Field(i).Name() == fieldName {
			return named, s.Field(i)
		}
	}
	return named, nil
}

// FieldWriteRow is a classified field change.
type FieldWriteRow struct {
	Field string `json:"field"`
	Class string `json:"class"`
	Func  string `json:"func"`
	Pos   string `json:"pos"`
}
