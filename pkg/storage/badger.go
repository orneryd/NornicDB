// Package storage provides storage engine implementations for NornicDB.
//
// BadgerEngine provides persistent disk-based storage using BadgerDB.
// It implements the Engine interface with full ACID transaction support.
package storage

import (
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/hbdb"
	badgeroptions "github.com/orneryd/hbdb/options"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/observability"
	"go.opentelemetry.io/otel/trace"
)

const maxMVCCCommitSequence = ^uint64(0)

// Key prefixes for BadgerDB storage organization
// Using single-byte prefixes for efficiency
const (
	prefixNode             = byte(0x01) // nodes:nodeID -> Node
	prefixEdge             = byte(0x02) // edges:edgeID -> Edge
	prefixLabelIndex       = byte(0x03) // label:labelName:nodeID -> []byte{}
	prefixOutgoingIndex    = byte(0x04) // outgoing:nodeID:edgeID -> []byte{}
	prefixIncomingIndex    = byte(0x05) // incoming:nodeID:edgeID -> []byte{}
	prefixEdgeTypeIndex    = byte(0x06) // edgetype:type:edgeID -> []byte{} (for fast type lookups)
	prefixPendingEmbed     = byte(0x07) // pending_embed:nodeID -> []byte{} (nodes needing embedding)
	prefixEmbedding        = byte(0x08) // embedding:nodeID:chunkIndex -> []float32 (separate storage for large embeddings)
	prefixSchema           = byte(0x09) // schema:global -> JSON(SchemaDefinition)
	prefixTemporalIndex    = byte(0x0A) // temporal:namespace:label:keyprops:keyhash:valid_from:nodeID -> []byte{}
	prefixTemporalHead     = byte(0x0B) // temporal_current:namespace:label:keyprops:keyhash -> nodeID
	prefixMVCCNode         = byte(0x0C) // mvcc_node:nodeID:version -> Node version payload
	prefixMVCCEdge         = byte(0x0D) // mvcc_edge:edgeID:version -> Edge version payload
	prefixMVCCNodeHead     = byte(0x0E) // mvcc_node_head:nodeID -> MVCCHead
	prefixMVCCEdgeHead     = byte(0x0F) // mvcc_edge_head:edgeID -> MVCCHead
	prefixMVCCMeta         = byte(0x10) // mvcc_meta:* -> MVCC metadata (sequence, rebuild markers)
	prefixEdgeBetweenIndex = byte(0x11) // edgebetween_set:start:end:type:edgeID -> []byte{} (all exact relationship lookups)
	prefixEdgeBetweenHead  = byte(0x12) // edgebetween_head:start:end:type -> edgeID (fast single relationship lookup)
	prefixMVCCOutgoingAdj  = byte(0x23) // mvcc_outgoing:nodeNum:edgeNum:version -> adjacency membership tombstone/live
	prefixMVCCIncomingAdj  = byte(0x24) // mvcc_incoming:nodeNum:edgeNum:version -> adjacency membership tombstone/live
	prefixMVCCPruneFloor   = byte(0x25) // pruned historical floor:kind:numID -> MVCCVersion
	prefixBufferedFlush    = byte(0x13) // buffered_flush:txID -> []byte{} (write-behind commit reached Badger)
	prefixEmbeddingFailure = byte(0x27) // embedding_failure:nodeID -> []byte{} (parked failures only)
)

// prefixMVCCMeta subkeys reserved by storage metadata records.
const (
	prefixMVCCMetaSchemaVersion         = byte(0x02)
	prefixMVCCMetaEdgeBetweenIndexReady = byte(0x03)
	// prefixMVCCMetaNamespaceSeq stores the durable MVCC sequence ceiling
	// for one namespace. Encoded as
	//   [prefixMVCCMeta, prefixMVCCMetaNamespaceSeq, namespace bytes…]
	// (the namespace is the trailing variable-length field; its bytes are
	// already a valid Badger key segment because namespaces are validated
	// to contain neither ':' nor binary control bytes).
	//
	// On engine open, the legacy global key [prefixMVCCMeta, 0x01] (no
	// namespace component) is read once as a backward-compatibility seed:
	// per-namespace counters bootstrap to max(persisted-per-ns, legacy)
	// before the first allocation, so versions in any namespace remain
	// strictly greater than anything previously committed under the
	// global counter. The legacy key is left in place for older binaries
	// that may still read it; new commits no longer write it.
	prefixMVCCMetaNamespaceSeq = byte(0x04)

	// prefixMVCCMetaLabelIndexReady marks completion of the one-time
	// label-index startup backfill (see badger_label_index_backfill.go).
	// Older stores carried over from binaries that wrote node bodies
	// without the corresponding label-index keys — or from mid-write
	// file-level copies — return zero rows from MATCH (n:Label) until
	// this marker is present and the rebuild has run. Same shape as
	// prefixMVCCMetaEdgeBetweenIndexReady.
	prefixMVCCMetaLabelIndexReady = byte(0x05)
	// prefixMVCCMetaLabelCountReady marks completion of the label-count
	// verification/rebuild pass at engine open.
	prefixMVCCMetaLabelCountReady = byte(0x06)
	// prefixMVCCMetaLabelCount stores one namespace-scoped label count as:
	//   [prefixMVCCMeta, prefixMVCCMetaLabelCount, namespace bytes..., 0x00, label] -> uint64 count
	prefixMVCCMetaLabelCount = byte(0x07)
	// prefixMVCCMetaCleanShutdown is present only after the owning DB has
	// stopped writers, flushed async state, and completed a graceful shutdown.
	// Startup consumes it before accepting work, so a crash always leaves the
	// next process on the conservative derived-index rebuild path.
	prefixMVCCMetaCleanShutdown = byte(0x08)
	// prefixMVCCMetaEdgeTypeCountReady marks completion of the edge-type-count
	// verification/rebuild pass at engine open. Same shape as the label-count
	// ready marker.
	prefixMVCCMetaEdgeTypeCountReady = byte(0x09)
	// prefixMVCCMetaEdgeTypeCount stores one namespace-scoped relationship-type
	// count as:
	//   [prefixMVCCMeta, prefixMVCCMetaEdgeTypeCount, namespace bytes..., 0x00, type] -> uint64 count
	prefixMVCCMetaEdgeTypeCount = byte(0x0A)
	// prefixMVCCMetaLabelCountDelta stores committed per-label count deltas as:
	//   [prefixMVCCMeta, prefixMVCCMetaLabelCountDelta, namespace..., 0x00, label, 0x00, unique8] -> int64
	// These are the append-only change log of prefixMVCCMetaLabelCount (see
	// badger_count_deltas.go), not positional pair counts: sub-IDs 0x0F/0x10
	// are the first free MVCC-meta sub-keys.
	prefixMVCCMetaLabelCountDelta = byte(0x0F)
	// prefixMVCCMetaEdgeTypeCountDelta stores committed per-type count deltas:
	//   [prefixMVCCMeta, prefixMVCCMetaEdgeTypeCountDelta, namespace..., 0x00, type, 0x00, unique8] -> int64
	prefixMVCCMetaEdgeTypeCountDelta = byte(0x10)
	// prefixMVCCMetaEdgeTypeStartLabelCount / ...EndLabelCount store the
	// positional namespace-scoped (label, relationship-type) counts Neo4j
	// answers one-labeled-endpoint shapes from its counts store, e.g.
	// (s:Label)-[:T]->() and ()-[:T]->(e:Label):
	//   [prefixMVCCMeta, sub, namespace bytes..., 0x00, label, 0x00, type] -> uint64 count
	// The start tier counts edges whose physical START endpoint carries the
	// label; the end tier counts edges whose physical END endpoint does.
	prefixMVCCMetaEdgeTypeStartLabelCount = byte(0x0B)
	prefixMVCCMetaEdgeTypeEndLabelCount   = byte(0x0C)
	// prefixMVCCMetaLargeCommitIntent marks a commit larger than one Badger
	// batch while its batches are written (see largeCommitIntentKey).
	prefixMVCCMetaLargeCommitIntent = byte(0x0D)
	// prefixMVCCMetaDeleteCleanupMarker is a throw-away key the deleted-entry
	// clean-up writes and then drops, to have Badger compact level 0 (see
	// deleteCleanupMarkerKey). It never outlives one clean-up.
	prefixMVCCMetaDeleteCleanupMarker = byte(0x0E)
	// prefixMVCCMetaTemporalIndexFormat records the temporal history index's
	// key format; see temporalIndexFormatKey.
	prefixMVCCMetaTemporalIndexFormat = byte(0x12)
	// prefixMVCCMetaEmbeddingFailureReady certifies that every parked sidecar
	// metadata record is represented in prefixEmbeddingFailure.
	prefixMVCCMetaEmbeddingFailureReady = byte(0x13)
	// prefixMVCCMetaProjectedFormat pins the immutable physical projection
	// choice to the store itself, independently of its catalog options.
	prefixMVCCMetaProjectedFormat = byte(0x14)
)

// maxNodeSize is the maximum size for a node to be stored inline (50KB to leave room for BadgerDB overhead)
// Nodes exceeding this will have embeddings stored separately
const maxNodeSize = 50 * 1024 // 50KB

const (
	defaultBadgerNodeCacheMaxEntries   = 10000
	defaultBadgerNodeBodyCacheMaxBytes = int64(256 << 20)
	defaultBadgerNodeCacheMaxBytes     = int64(256 << 20)
	defaultBadgerEdgeTypeCacheMaxTypes = 50
	defaultBadgerLabelFirstCacheMax    = 1000
)

// BadgerEngine provides persistent storage using BadgerDB.
//
// Features:
//   - ACID transactions for all operations
//   - Persistent storage to disk
//   - Secondary indexes for efficient queries
//   - Thread-safe concurrent access
//   - Automatic crash recovery
//
// Key Structure:
//   - Nodes: 0x01 + nodeID -> JSON(Node)
//   - Edges: 0x02 + edgeID -> JSON(Edge)
//   - Label Index: 0x03 + label + 0x00 + nodeID -> empty
//   - Outgoing Index: 0x04 + nodeID + 0x00 + edgeID -> empty
//   - Incoming Index: 0x05 + nodeID + 0x00 + edgeID -> empty
//   - Edge-Between Set: 0x18 + startID + 0x00 + endID + 0x00 + type + 0x00 + edgeID -> empty
//   - Edge-Between Head: 0x19 + startID + 0x00 + endID + 0x00 + type -> edgeID
//
// Example:
//
//	engine, err := storage.NewBadgerEngine("/path/to/data")
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer engine.Close()
//
//	node := &storage.Node{
//		ID:     "user-123",
//		Labels: []string{"User"},
//		Properties: map[string]any{"name": "Alice"},
//	}
//	engine.CreateNode(node)
type BadgerEngine struct {
	// startupLogContext exists only during an unpublished store's open.
	// It carries trace identity with the engine lifetime, never request cancellation.
	startupLogContext           context.Context
	experimentalLayout          bool
	projected                   bool
	allowLegacyRestore          bool
	cleanShutdownMu             sync.Mutex // serializes marker consumption and publication
	startupCleanShutdown        bool
	startupCleanShutdownChecked bool
	startupNodeIndexesVerified  bool
	// Set after live edge bodies and MVCC heads have been reconciled. Older
	// clean markers cannot attest that this repair ran.
	startupLiveEdgeHeadsVerified atomic.Bool
	durableCaches                durableCacheState
	nodeIndexHistory             nodeIndexHistory
	nodePresences                nodePresences

	// headsAtOpening is what the reading at the opening found out about the version heads,
	// until the start asks how the last stop was; headsToRepair, from then until they are
	// repaired. The journal is applied between the reading and the repair, and needs the
	// heads as they are.
	headsAtOpening, headsToRepair atomic.Pointer[headFindings]

	// Author: NOR-288 lane (Codex), 2026-10-26. One native application owner
	// per live accepted logical command; terminal publication retires the entry.
	acceptedApplications map[acceptedApplicationKey]*acceptedEntityApplication // guarded by mu
	// nativeSyncHook is nil in production; tests fence the real Sync boundary.
	nativeSyncHook func()
	// dropPrefixTailHook is nil in production and held under the lifecycle barrier.
	dropPrefixTailHook    func(string) error
	storedEntityObservers atomic.Pointer[storedEntityObserverRegistry]

	db      *managedBadgerDB
	mu      sync.RWMutex // Protects lifecycle state (e.g., Close) and any coarse-grained engine invariants
	closing bool         // write admission is closed before the final buffered drain
	// prefixDrops records prefix deletes for the transactions open across
	// them (prefixDroppedSince).
	prefixDrops prefixDrops
	// Positive proof for views at/after a durably completed label index.
	labelIndexReadyAt atomic.Uint64
	// pendingCandidates accelerates the durable pending-embedding index. Adds
	// are published by the common commit writer only after a successful commit.
	pendingCandidates           pendingEmbeddingCandidates
	pendingEmbeddingAdds        sync.Map // *badger.Txn -> map[NodeID]struct{}
	pendingCandidatesGeneration atomic.Uint64
	// changes is the change data capture state (change_capture.go, #937).
	changes                            changeCapture
	notificationMu                     sync.Mutex
	notificationHead, notificationTail *commitNotification
	notificationDraining               bool
	// notificationUnready is owned by reserve/readyCommitNotification under
	// notificationMu. Logical publication ends before listener delivery, so
	// a blocked callback does not make an already committed read view unstable.
	notificationUnready uint64
	closeMu             sync.Mutex
	// work is the engine's one admission, completion and outcome owner.
	// Helper transactions and reserved commit notifications are its accepted
	// work; Close seals it after the last durable write published, and its
	// Shutdown releases engine state only after every ticket returned.
	work lifecycle.WorkLifetime
	// writeBarrier orders Close against durable writes. Every public
	// non-transactional mutator holds it for read for its whole duration,
	// and an explicit transaction holds it for read from just before its
	// Badger commit through the post-commit tail (derived counts, MVCC
	// sequence, ID counters, caches). Listeners hold their notification's work ticket. Close takes it for write
	// before releasing engine state, so a write whose Badger commit has
	// already returned always finishes publishing and reports success, and a
	// write that arrives after Close fails cleanly with ErrStorageClosed.
	// Lock order: writeBarrier before mu; Close stops its background
	// backfills before taking the barrier so they cannot wait on it.
	writeBarrier trackedRWMutex
	// deleteCleanup counts deletes and runs the deleted-entry clean-up; nil
	// for in-memory engines (see badger_delete_cleanup.go).
	deleteCleanup    *deleteCleanup
	inMemory         bool   // True if running in memory-only mode (testing)
	dataDir          string // Captured from BadgerOptions.DataDir; used by migration logging.
	catalogUpgradeV4 *CatalogUpgradeV4

	// writeBehind buffers implicit autocommit commits for background replay
	// (see badger_write_behind.go). Nil when disabled.
	writeBehind *WriteBehindBuffer

	offlineImportNamespace string
	// memoryPolicy is the database-owned soft admission budget for retained
	// write-behind generations. Nil preserves the legacy unbounded path.
	memoryPolicy *memory.Policy

	// bufferedCommitWAL, when set, receives the full payload of every
	// acknowledged write-behind commit before the ACK (see
	// commitBufferedLocked). The WALEngine installs it at construction.
	// Writes are guarded by the WAL's own mutex; the pointer is set once
	// before the engine serves traffic.
	bufferedCommitWAL *WAL
	// schemaWAL owns the snapshot cut shared by schema-only commits and the
	// WAL decorator. It is installed once before the engine serves traffic.
	schemaWAL *WALEngine

	// migrationDidRun is set by RunOnStartMigrations when at least one
	// migration arm rewrote bodies. The engine open path uses it to
	// decide whether to pay the close+reopen+Flatten cost: most opens
	// don't migrate, and only an actual migration leaves enough stale
	// keys behind to make synchronous compaction worthwhile.
	migrationDidRun bool

	// Per-namespace schema (Neo4j-compatible: each database has its own schema).
	schemasMu sync.RWMutex
	schemas   map[string]*SchemaManager // namespace -> schema

	// temporalIndexReady is set once RebuildTemporalIndexes has rebuilt the
	// temporal history index from every stored node (and cleared while a
	// rebuild runs): every temporal constraint known by then is indexed
	// completely, and every write since maintains it. See
	// temporal_index_completeness.go.
	temporalIndexReady atomic.Bool

	// Hot node cache for frequently accessed nodes
	// Dramatically speeds up repeated MATCH lookups
	nodeCache   map[NodeID]*Node
	nodeCacheMu sync.RWMutex
	// queryNodeCache holds nodes as GetQueryNode reads them (no separately
	// stored chunks), including when a full image is also cached. It is
	// guarded by nodeCacheMu and invalidated on the same writes.
	queryNodeCache                    map[NodeID]*Node
	nodeCachePeak, queryNodeCachePeak int
	// Both current-value node caches share a byte budget, under nodeCacheMu.
	nodeCacheBytes    int64
	nodeCacheMaxBytes int64
	// filteredLabelScans remembers the labels of the engine's last filtered
	// query scans: a label whose scan repeats is read through the node read
	// cache (streamNodesByLabelProjectedInScope).
	filteredLabelScans recentLabelScans
	// The generations order each read cache's fills against its writes
	// (see cacheGeneration).
	nodeCacheGen       cacheGeneration
	edgeCacheGen       cacheGeneration
	edgeTypeCacheGen   cacheGeneration
	adjCacheGen        cacheGeneration
	labelFirstCacheGen cacheGeneration
	cacheHits          int64
	cacheMisses        int64

	// Current primary-key body cache for MVCC GetNodeVisibleAt reads. Entries
	// are tagged with Badger's item version so a snapshot read can only reuse a
	// decoded body when it has first observed the exact primary-key version.
	nodeBodyCache         map[NodeID]*nodeBodyCacheEntry
	nodeBodyCacheMu       sync.RWMutex
	nodeBodyCacheLRU      list.List
	nodeBodyCacheBytes    int64
	nodeBodyCacheMaxBytes int64
	nodeBodyCachePeak     int

	// Edge type cache for mutual relationship queries
	// Caches edges by type for O(1) lookup
	relationshipUniqueIndexes relationshipUniqueIndexSet
	edgeTypeCache             map[string][]*Edge // edgeType -> edges of that type
	edgeTypeCacheCosts        map[string]int64
	edgeTypeCacheBytes        int64
	edgeTypeCacheMu           sync.RWMutex
	edgeTypeCachePeak         int

	// Hot edge-body cache. BFS-style traversals (shortestPath, variable-
	// length MATCH) re-read the same edges repeatedly across requests; the
	// CPU profile showed badger.Txn.Get + decodeEdgeBodyByID was the
	// dominant per-request cost on warm runs. Populated lazily inside
	// collectEdgesByIndexPrefix and invalidated on every edge mutation.
	edgeCache         map[EdgeID]*Edge
	edgeCacheSources  map[EdgeID]edgeCacheSource
	edgeCacheBytes    int64
	edgeCacheMu       sync.RWMutex
	edgeCacheMaxItems int
	edgeCachePeak     int

	// Per-node adjacency-ID caches. Stores the result of an
	// outgoing/incoming index iteration so subsequent BFS frontier
	// expansions skip the Badger iterator entirely. Profiling showed
	// Iterator.Rewind+Next+parseItem was ~55% of warm shortestPath cost
	// after the edge-body cache landed. Invalidated when any edge that
	// touches one of the cached nodes is created/updated/deleted.
	outgoingAdjCache map[NodeID][]EdgeID
	incomingAdjCache map[NodeID][]EdgeID
	adjCacheMu       sync.RWMutex
	adjCacheMaxNodes int
	typedAdjCache    map[typedAdjacencyDirection][]typedAdjacencyIDs
	typedAdjBytes    int64
	adjCachePeaks    struct{ outgoing, incoming, typed int } // guarded by adjCacheMu

	// Fast label lookup cache: label -> first node ID
	// Used by ID-only label scans to avoid repeated index iteration.
	labelFirstNodeCache   map[string]NodeID
	labelFirstNodeCacheMu sync.RWMutex
	labelFirstCachePeak   int

	// Cache sizing (tunable via config/options).
	// Used by the cache invalidation helpers to preserve invariants.
	nodeCacheMaxEntries   int
	edgeTypeCacheMaxTypes int
	labelFirstCacheMax    int

	// Cached counts for O(1) stats lookups (updated on create/delete)
	// Eliminates expensive full table scans for node/edge counts
	// totalCountWriteMu publishes cached totals and retires their buffered delta
	// together. It is released before any storage callbacks.
	// Request-owned count reads use the existing cancellable admission owner.
	// Author: storage-format-owners lane (Codex), 1 November 2026.
	totalCountWriteMu trackedRWMutex
	nodeCount         atomic.Int64
	edgeCount         atomic.Int64

	// mvccByNamespace holds the per-database MVCC sequence counter and
	// high-water clamp. Each transaction is pinned to one namespace at
	// BeginTransaction (see BadgerTransaction.namespace), so the engine
	// keeps an independent monotonic sequence per database — a
	// high-throughput tenant cannot accelerate another tenant's version
	// numbers, and DROP DATABASE drops its counter alongside its keys.
	//
	// Each namespaceMVCCState.seq is a strictly-increasing uint64
	// incremented on every commit in that namespace. .highWaterNanos
	// caches the most recent commit-timestamp stamped onto any version
	// in the namespace; currentMVCCReadVersion clamps a transaction's
	// readTS to max(now, highWater) so a non-monotonic wall clock
	// (containerized CI runners under NTP correction, Linux
	// clock_gettime drift across goroutine schedulings) cannot let a
	// freshly-committed head's timestamp exceed a subsequent
	// BeginTransaction's sample — which previously surfaced as spurious
	// "node X changed after transaction start" conflicts on
	// single-goroutine code paths.
	//
	// On engine open, the legacy engine-global mvccSequenceKey is read
	// once as a backward-compatibility seed; new namespaces bootstrap
	// to max(persisted-per-ns, legacy-global) so no namespace can
	// regress past versions previously emitted under the global
	// counter. See loadPersistedMVCCSequence and namespaceMVCC().
	mvccByNamespaceMu  sync.RWMutex
	mvccByNamespace    map[string]*namespaceMVCCState
	mvccNamespaceLoads map[string]*namespaceMVCCLoad
	// mvccReadVersions are the newest versions that the reading of the store has
	// found, until each database takes its own (recoverNamespaceMVCCFloor).
	mvccReadVersions     map[string]*namespaceVersions
	mvccLegacyGlobalSeed uint64
	// mvccReservations lists the versions reserved by writes that have not
	// published yet; a transaction's cut copies it (mvccReservations).
	mvccReservations mvccReservations

	retentionPolicy           RetentionPolicy
	activeMVCCSnapshotReaders atomic.Int64
	compositeOrderBytes       atomic.Int64
	mvccPruneMu               trackedRWMutex
	mvccFloorKeysMu           sync.RWMutex
	mvccFloorKeys             map[[9]byte]struct{}
	lifecycleController       MVCCLifecycleController
	// mvccPruneMu orders whole prune passes against each other and guards
	// mvccPruneResume; no reader takes it. mvccPruneBatchMu is held by a
	// prune only while one bounded step reads the reader floors and commits
	// its deletes; an as-of reader registers under it shared, so it waits
	// for one step at most, whose scan of its key's remaining history grows
	// with that chain's length (badger_mvcc_prune.go).
	mvccPruneBatchMu trackedRWMutex
	mvccPruneResume  mvccPruneCursor

	// Cached per-namespace counts for O(1) multi-database stats.
	// Keys are namespace prefixes like "nornic:".
	namespaceCountsMu   sync.RWMutex
	namespaceNodeCounts map[string]int64
	namespaceEdgeCounts map[string]int64

	edgeBetweenIndexBackfillMu sync.Mutex
	edgeBetweenIndexBackfill   *engineWorker // the running backfill, engine work

	// labelIndexBackfill* mirrors the edge-between backfill state for
	// the (label, nodeNumID) index rebuild. See
	// badger_label_index_backfill.go for the rebuild contract.
	labelIndexBackfillMu sync.Mutex
	labelIndexBackfill   *engineWorker // the running backfill, engine work

	// idDict assigns compact 8-byte numeric IDs to string node/edge IDs
	// so secondary indexes (edge-between, outgoing/incoming, edge-type,
	// label, MVCC heads) can encode references with 8 bytes instead of
	// 40–50-byte UUID strings. See id_dictionary.go for the full layout.
	idDict *idDictionary

	// propKeyDict tokenizes property-key NAMES (per-namespace) to varint
	// IDs so node and edge bodies can store keys as 1-2 byte integers
	// instead of repeating the string in every record. See
	// property_key_dictionary.go for the full layout.
	propKeyDict *propertyKeyDictionary

	walPropertySource walPropertySource

	// storageVersion is the on-disk schema version after migrations have
	// run during engine open. Written once during NewBadgerEngineWithOptions
	// and read-only thereafter. The encode path picks codecs deterministically
	// from this value; the decode path dispatches on per-record format bytes
	// because old bodies coexist with new ones until rewritten.
	storageVersion int

	// Event callbacks for external coordination (search indexes, caches, etc.)
	// These are fired AFTER storage operations succeed, every registered one
	// in registration order
	onNodeCreated         []nodeEventHandler
	onNodeUpdated         []nodeEventHandler
	onNodeDeleted         []NodeDeleteCallback
	onEdgeCreated         []edgeEventHandler
	onEdgeUpdated         []edgeEventHandler
	onEdgeDeleted         []EdgeDeleteCallback
	onNamespaceReset      []NamespaceResetCallback
	callbackMu            sync.RWMutex
	graphMutationVersions graphMutationVersions

	// Knowledge-layer decay scoring (Phase 4).
	decayEnabled bool
	accumulator  accessIncrementor
	revealAll    atomic.Bool
	// revealQueryMu serializes query reveal modes: REVEAL executions hold it
	// exclusively while normal queries hold it shared. Its context-aware
	// acquisition lets a cancelled request stop waiting instead of blocking
	// behind unrelated reveal work (badger_decay_filter.go).
	revealQueryMu contextRWMutex

	// The entities suppressed on demand (badger_manual_suppression.go), as
	// kind+ID, and their count, which reads check before taking the lock.
	manualSuppressionMu    sync.RWMutex
	manualSuppressed       map[string]struct{}
	manualSuppressionCount atomic.Int64

	// suppressionEnds are the stored suppressions of deleted entities still
	// to delete (endSuppressions, suppressionEnding while it runs), under
	// manualSuppressionMu. suppressionWriteMu orders every write of a stored
	// suppression.
	suppressionEnds    map[string]struct{}
	suppressionEnding  bool
	suppressionWriteMu trackedRWMutex

	// labelCountWriteMu orders folds/rebuilds of the derived label counts
	// against each other and keeps backup's count snapshot exclusive. Commit
	// paths do not take it: every commit appends a unique delta key instead
	// of a read-modify-write on the shared base key (PR #1043 item #2).
	labelCountWriteMu trackedRWMutex

	// edgeTypeCountWriteMu is the edge-type analogue of labelCountWriteMu:
	// it orders folds/rebuilds of the derived per-type counts (issue #638).
	// Commit paths append unique delta keys instead of taking it.
	edgeTypeCountWriteMu trackedRWMutex

	// countDeltaSeq numbers derived-count delta keys uniquely within this
	// engine lifetime. Folding at open removes every persisted delta before
	// new writes, so suffix reuse across restarts cannot collide.
	countDeltaSeq atomic.Uint64
	// With no append in this lifetime, a completed open/restore fold
	// proves all label counts are already in their base keys.
	countBaseFolded atomic.Bool
	labelCountReads [64]atomic.Pointer[labelCountRead]

	// countDeltaPending counts appended delta keys since the last background
	// fold trigger; countFold folds them off the read path (PR #1043 issue B).
	countDeltaPending atomic.Int64
	countFold         *countDeltaFoldWorker

	// embeddingsEnabled gates the pending-embed index write on node creates.
	// When false, new nodes skip the pendingEmbed marker since no embed worker
	// will consume it — saves one Badger Set per user node on hot-path writes.
	embeddingsEnabled    atomic.Bool
	embeddingRules       atomic.Pointer[embeddingLabelPolicies] // updateEmbeddingLabelPolicy
	embeddingPolicyOwner *BadgerEngine                          // ShareEmbeddingPolicies; nil: this engine
	markCorrections      markCorrections
	// embeddingTextPolicy says which properties and labels feed managed
	// embedding text (SetEmbeddingTextPolicy, #963).
	embeddingTextPolicy atomic.Pointer[EmbeddingTextPolicy]

	// log is the structured *slog.Logger for storage subsystem emissions.
	// Tagged at construction with component=storage, engine=badger.
	// D-01 logger DI; D-07 storage internals use e.log directly. Discard
	// fallback installed in NewBadgerEngineWithOptions when opts.Logger == nil.
	log *slog.Logger

	// lockWait bounds and reports MERGE key waits (EngineOptions.LockWait).
	lockWait LockWaitOptions

	// Plan 04-04-06: pre-bound storage observers cached at AttachMetrics
	// time (MET-25). Hot-path observation funnels through these — zero
	// WithLabelValues lookup per Get/Put/Delete/Scan call. Nil-safe: when
	// opObserve is the zero value (no metrics attached) the deferred
	// observation in observeStorageOp is a no-op.
	storageMetrics    *observability.StorageMetrics
	compactionMetrics *compactionMetricSink
	mvccMetrics       *observability.MVCCMetrics
	opDurGet          observability.BoundLatencyObserver
	opDurPut          observability.BoundLatencyObserver
	opDurDelete       observability.BoundLatencyObserver
	opDurScan         observability.BoundLatencyObserver
	metricsAttached   atomic.Bool
}

// IsInMemory returns true if the engine is running in memory-only mode.
// In-memory mode is used for testing - there's no disk to fsync to.
func (b *BadgerEngine) IsInMemory() bool {
	return b.inMemory
}

// DB returns the underlying *badger.DB handle. Used by Plan 04-04-04
// bytes_metrics_sweeper to call EstimateSize(prefix). Read-only handle —
// callers must not invoke lifecycle methods (Close/DropAll) on the
// returned pointer; the engine owns lifecycle. Badger runs in managed mode
// (see managedBadgerDB): transactions and writes must go through the
// engine, never through this handle.
func (b *BadgerEngine) DB() *badger.DB {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.db == nil {
		return nil
	}
	return b.db.DB
}

// OnNodeCreated adds a callback to be invoked when nodes are created.
// Implements StorageEventNotifier interface.
func (b *BadgerEngine) OnNodeCreated(callback NodeEventCallback) error {
	b.registerNodeEvent(callback, false, NodeEventFull, nil)
	return nil
}

// OnNodeUpdated adds a callback to be invoked when nodes are updated.
// Implements StorageEventNotifier interface.
func (b *BadgerEngine) OnNodeUpdated(callback NodeEventCallback) error {
	b.registerNodeEvent(callback, true, NodeEventFull, nil)
	return nil
}

// OnNodeDeleted adds a callback to be invoked when nodes are deleted.
// Implements StorageEventNotifier interface.
func (b *BadgerEngine) OnNodeDeleted(callback NodeDeleteCallback) error {
	if callback == nil {
		return nil
	}
	b.callbackMu.Lock()
	defer b.callbackMu.Unlock()
	b.onNodeDeleted = append(b.onNodeDeleted, callback)
	return nil
}

// OnEdgeCreated adds a callback to be invoked when edges are created.
// Implements StorageEventNotifier interface.
func (b *BadgerEngine) OnEdgeCreated(callback EdgeEventCallback) error {
	if callback == nil {
		return nil
	}
	b.registerEdgeHandler(edgeEventHandler{image: callback}, false)
	return nil
}

// OnEdgeUpdated adds a callback to be invoked when edges are updated.
// Implements StorageEventNotifier interface.
func (b *BadgerEngine) OnEdgeUpdated(callback EdgeEventCallback) error {
	if callback == nil {
		return nil
	}
	b.registerEdgeHandler(edgeEventHandler{image: callback}, true)
	return nil
}

// OnEdgeDeleted adds a callback to be invoked when edges are deleted.
// Implements StorageEventNotifier interface.
func (b *BadgerEngine) OnEdgeDeleted(callback EdgeDeleteCallback) error {
	if callback == nil {
		return nil
	}
	b.callbackMu.Lock()
	defer b.callbackMu.Unlock()
	b.onEdgeDeleted = append(b.onEdgeDeleted, callback)
	return nil
}

// NamespaceResetCallback reports that every node and relationship whose ID
// starts with prefix was removed at once (DeleteByPrefix), without a per-entity
// event.
type NamespaceResetCallback func(prefix string)

// NamespaceResetNotifier is implemented by engines that report DeleteByPrefix.
// Consumers that derive state from the stored entities (search indexes) drop
// that state for the namespace.
type NamespaceResetNotifier interface {
	OnNamespaceReset(callback NamespaceResetCallback)
}

// OnNamespaceReset registers a callback for DeleteByPrefix. It is called in
// commit order with the other storage event callbacks.
func (b *BadgerEngine) OnNamespaceReset(callback NamespaceResetCallback) {
	if callback == nil {
		return
	}
	b.callbackMu.Lock()
	defer b.callbackMu.Unlock()
	b.onNamespaceReset = append(b.onNamespaceReset, callback)
}

func (b *BadgerEngine) dispatchNamespaceReset(prefix string) {
	b.callbackMu.RLock()
	callbacks := b.onNamespaceReset
	b.callbackMu.RUnlock()
	for _, callback := range callbacks {
		callback(prefix)
	}
}

// dispatchNodeUpdated publishes callbacks for an already visible graph mutation.
func (b *BadgerEngine) dispatchNodeUpdated(node *Node) {
	b.dispatchNodeUpdatedOutcome(node, false, false)
}

func (b *BadgerEngine) dispatchNodeUpdatedOutcome(node *Node, outcome, private bool) {
	b.publishNodeOutcome(node, outcome, func() {
		b.deliverNodeEvent(node, true, private)
	})
}

func (b *BadgerEngine) dispatchNodeDeleted(nodeID NodeID) {
	b.callbackMu.RLock()
	callbacks := b.onNodeDeleted
	b.callbackMu.RUnlock()

	for _, callback := range callbacks {
		callback(nodeID)
	}
}

// dispatchEdgeCreated publishes callbacks for an already visible graph mutation.
func (b *BadgerEngine) dispatchEdgeCreated(edge *Edge) {
	b.deliverEdgeEvent(edge, false, false)
}

// dispatchEdgeUpdated publishes callbacks for an already visible graph mutation.
func (b *BadgerEngine) dispatchEdgeUpdated(edge *Edge) {
	b.deliverEdgeEvent(edge, true, false)
}

// dispatchEdgeDeleted publishes callbacks for an already visible graph mutation.
func (b *BadgerEngine) dispatchEdgeDeleted(edgeID EdgeID) {
	b.callbackMu.RLock()
	callbacks := b.onEdgeDeleted
	b.callbackMu.RUnlock()

	for _, callback := range callbacks {
		callback(edgeID)
	}
}

// BadgerOptions configures the BadgerDB engine.
type BadgerOptions struct {
	// StartupLogSpan supplies trace identity for migration and open logs.
	// It does not control the store's lifetime or migration cancellation.
	StartupLogSpan trace.SpanContext
	// VerifyNodeIndexes checks label membership and both directions of each
	// node ID mapping after an unclean stop or upgrade. Database servers enable
	// this before serving queries. Offline repair tools must be able to open
	// a damaged dictionary without assigning replacement node numbers.
	VerifyNodeIndexes bool
	// AllowLegacyRestore permits an unframed historical native stream in an
	// offline restore destination. Such streams have no completion proof and
	// must never replace an existing live store.
	AllowLegacyRestore bool
	// ExperimentalLayout selects experimental property and SST encodings for this store.
	ExperimentalLayout bool
	// Projected selects the opt-in physical projected-read format for a new store.
	// It is independent of ExperimentalLayout and absent for existing stores.
	Projected bool
	// CatalogUpgradeV4 is the optional exact catalog migration plan. It is
	// captured at open; startup integration decides when V4 is authorized.
	CatalogUpgradeV4 *CatalogUpgradeV4

	// DataDir is the directory for storing data files.
	// Required.
	DataDir string

	// InMemory runs BadgerDB in memory-only mode.
	// Useful for testing. Data is not persisted. Unless HighPerformance or
	// LowMemory is set, in-memory engines use a smaller test-oriented profile
	// so large test suites do not retain one default-sized Badger arena per
	// fixture while still accepting normal-sized schema and node values.
	InMemory bool

	// SyncWrites forces fsync after each write.
	// Slower but more durable.
	SyncWrites bool

	// WriteBehind buffers implicit autocommit transaction commits in the
	// engine's rotating commit buffer and replays them into Badger in
	// background batches. Explicit transactions and snapshot opens drain the
	// buffer first. Off by default.
	WriteBehind bool

	// WriteBehindInterval rotates the active buffer generation this often.
	// Defaults to 50ms when WriteBehind is set and this is <= 0.
	WriteBehindInterval time.Duration

	// WriteBehindMaxOps rotates the active generation once it holds this
	// many buffered operations. 0 selects auto sizing against the engine's
	// default cap (defaultWriteBehindMaxOps); a positive value is a manual
	// cap for operators with unusual hardware.
	WriteBehindMaxOps int
	// MemoryPolicy is the optional shared application budget. Buffered commit
	// payloads reserve before their replayable WAL record is written.
	MemoryPolicy *memory.Policy

	// BadgerInternalLogger is the logger handed to BadgerDB itself for its
	// own internal logging (compaction, value-log GC, etc.). If nil, BadgerDB's
	// quiet/default logger is used. This field replaces the previous
	// BadgerOptions.Logger which collided with the new structured *slog.Logger
	// field below; rename is internal-only (no external setter ever existed
	// outside doc comments — verified 2026-05-01).
	BadgerInternalLogger badger.Logger

	// Logger is the structured *slog.Logger threaded into the storage engine.
	// D-01 logger DI: optional; nil falls back to a discard handler at ctor
	// entry per D-01a so existing callers (and tests) compile unchanged.
	// Once set, BadgerEngine emits all operational diagnostics through this
	// logger tagged with component=storage, engine=badger.
	Logger *slog.Logger

	// LowMemory enables memory-constrained settings.
	// Reduces MemTableSize and other buffers to use less RAM.
	LowMemory bool

	// HighPerformance enables aggressive caching and larger buffers.
	// Uses more RAM but significantly faster writes/reads.
	HighPerformance bool

	// EncryptionKey is the 32-byte external live-store encryption key.
	// WARNING: If you lose this key, your data is irrecoverable!
	// Leave empty to disable encryption.
	EncryptionKey []byte
	// EncryptionSuite selects the cipher for new encrypted Badger files.
	// Empty and aes-256 use the existing AES-CTR format; XChaCha20-Poly1305
	// uses the fork's authenticated value and table encryption.
	EncryptionSuite string

	// AllowStorageUpgrade authorizes the engine to advance the on-disk
	// storage version through whichever migration arms this binary
	// understands. Without it, a binary that opens a data directory
	// older than its own version refuses to start. The upgrade is
	// one-way; operators should back up before passing this flag.
	AllowStorageUpgrade bool
	// BeforeStorageUpgrade is called before an admitted startup migration
	// changes the store. Return an error to stop before applying the upgrade.
	BeforeStorageUpgrade func() error

	// NodeCacheMaxEntries is the maximum number of nodes held in the in-process
	// hot node cache. Relationship bodies use the same entry limit separately.
	// Set to 0 to use the default.
	NodeCacheMaxEntries int
	// NodeCacheMaxBytes bounds the estimated retained bytes across full and
	// query node images, including vectors. The relationship body and whole-type
	// caches each have an independent budget of the same size. Zero selects
	// the 256 MiB default per cache.
	NodeCacheMaxBytes int64

	// NodeBodyCacheMaxBytes bounds decoded MVCC node bodies by retained bytes.
	// Entries larger than the budget are not cached. Set to 0 for the default.
	NodeBodyCacheMaxBytes int64

	// EdgeTypeCacheMaxTypes is the maximum number of distinct edge types cached
	// for GetEdgesByType. Results are evicted by type to fit both limits.
	// Set to 0 to use the default.
	EdgeTypeCacheMaxTypes int

	// LabelFirstNodeCacheMaxEntries is the maximum number of labels cached for
	// fast label-first lookups. When exceeded, the cache is cleared.
	// Set to 0 to use the default.
	LabelFirstNodeCacheMaxEntries int

	// EngineOptions holds engine-wide MVCC retention defaults and similar policies.
	EngineOptions EngineOptions
}

// NewBadgerEngine creates a new persistent storage engine with default settings.
//
// This is the simplest way to create a storage engine. The engine uses BadgerDB
// for persistent disk storage with ACID transaction guarantees. All data is
// stored in the specified directory and persists across restarts.
//
// Parameters:
//   - dataDir: Directory path for storing data files. Created if it doesn't exist.
//
// Returns:
//   - *BadgerEngine on success
//   - error if database cannot be opened (e.g., permissions, disk space)
//
// Example 1 - Basic Usage:
//
//	engine, err := storage.NewBadgerEngine("./data/nornicdb")
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer engine.Close()
//
//	// Engine is ready - create nodes
//	node := &storage.Node{
//		ID:     "user-1",
//		Labels: []string{"User"},
//		Properties: map[string]any{"name": "Alice"},
//	}
//	engine.CreateNode(node)
//
// Example 2 - Production Application:
//
//	// Use absolute path for production
//	dataDir := filepath.Join(os.Getenv("APP_HOME"), "data", "nornicdb")
//	engine, err := storage.NewBadgerEngine(dataDir)
//	if err != nil {
//		return fmt.Errorf("failed to open database: %w", err)
//	}
//	defer engine.Close()
//
// Example 3 - Multiple Databases:
//
//	// Main application database
//	mainDB, _ := storage.NewBadgerEngine("./data/main")
//	defer mainDB.Close()
//
//	// Test database
//	testDB, _ := storage.NewBadgerEngine("./data/test")
//	defer testDB.Close()
//
//	// Cache database
//	cacheDB, _ := storage.NewBadgerEngine("./data/cache")
//	defer cacheDB.Close()
//
// ELI12:
//
// Think of NewBadgerEngine like setting up a filing cabinet in your room.
// You tell it "put the cabinet here" (the dataDir), and it creates folders
// and organizes everything. Even if you turn off your computer, the cabinet
// stays there with all your files inside. Next time you start up, all your
// data is still there!
//
// Disk Usage:
//   - Approximately 2-3x the size of your actual data
//   - Includes write-ahead log and compaction overhead
//
// Thread Safety:
//
//	Safe for concurrent use from multiple goroutines.
func NewBadgerEngine(dataDir string) (*BadgerEngine, error) {
	return NewBadgerEngineWithOptions(BadgerOptions{
		DataDir: dataDir,
	})
}

// NewBadgerEngineWithOptions creates a BadgerEngine with custom configuration.
//
// Use this function when you need fine-grained control over the storage engine
// behavior, such as enabling in-memory mode for testing, forcing synchronous
// writes for maximum durability, or reducing memory usage.
//
// Parameters:
//   - opts: BadgerOptions struct with configuration settings
//
// Returns:
//   - *BadgerEngine on success
//   - error if database cannot be opened
//
// Example 1 - In-Memory Database for Testing:
//
//	engine, err := storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
//		DataDir:  "./test", // Still needs a path but won't be used
//		InMemory: true,     // All data in RAM, lost on shutdown
//	})
//	defer engine.Close()
//
//	// Perfect for unit tests - fast and clean
//	testCreateNodes(engine)
//
// Example 2 - Maximum Durability for Financial Data:
//
//	engine, err := storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
//		DataDir:    "./data/transactions",
//		SyncWrites: true, // Force fsync after each write (slower but safer)
//	})
//	// Guaranteed data persistence even if power fails
//
// Example 3 - Low Memory Mode for Embedded Devices:
//
//	engine, err := storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
//		DataDir:   "./data/nornicdb",
//		LowMemory: true, // Reduces RAM usage by 50-70%
//	})
//	// Uses ~50MB instead of ~150MB for typical workloads
//
// Example 4 - Custom Logger Integration:
//
//	logger := zerolog.New(os.Stdout).With().Timestamp().Logger()
//	engine, err := storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
//		DataDir: "./data/nornicdb",
//		Logger:  &BadgerLogger{zlog: logger}, // Custom logging
//	})
//
// ELI12:
//
// NewBadgerEngine is like getting a basic backpack for school.
// NewBadgerEngineWithOptions is like customizing your backpack - you can:
//   - Make it waterproof (SyncWrites = true)
//   - Make it lighter but less storage (LowMemory = true)
//   - Use it as a temporary bag (InMemory = true)
//   - Add custom labels (Logger)
//
// Configuration Trade-offs:
//   - SyncWrites=true: Slower writes (2-5x) but maximum safety
//   - LowMemory=true: Less RAM but slightly slower
//   - InMemory=true: Fastest but data lost on shutdown
//
// Thread Safety:
//
//	Safe for concurrent use from multiple goroutines.
func NewBadgerEngineWithOptions(opts BadgerOptions) (*BadgerEngine, error) {
	return openBadgerEngine(opts, "")
}

// OpenBadgerForOfflineImport opens the native store for a single offline graph
// import. The importer owns the handle and is the only producer of graph writes
// until the bulk creates are complete. An existing store uses ordinary bulk
// validation, including when the requested namespace is empty. For encrypted
// storage, supply the installation's encryption key as the optional third argument.
func OpenBadgerForOfflineImport(dataDir, namespace string, encryptionKey ...[]byte) (*BadgerEngine, error) {
	var key []byte
	switch len(encryptionKey) {
	case 1:
		key = encryptionKey[0]
	case 0:
	default:
		return nil, fmt.Errorf("offline import accepts at most one encryption key: %w", ErrInvalidData)
	}
	suite := ""
	if len(key) != 0 {
		var err error
		suite, err = ReadBadgerEncryptionSuite(dataDir, key)
		if err != nil {
			return nil, err
		}
		if len(key) != 32 && suite == BadgerEncryptionAES256 {
			suite = "" // Read-only compatibility for prestandard AES-128/192 stores.
		}
	}
	return openBadgerEngine(BadgerOptions{DataDir: dataDir, HighPerformance: true, EncryptionKey: key, EncryptionSuite: suite}, namespace)
}

// VerifyBadgerEncryptionKey checks an existing registry without taking the
// graph store lock or writing data. The engine remains the registry owner.
func VerifyBadgerEncryptionKey(dataDir string, key []byte) error {
	if _, err := os.Stat(filepath.Join(dataDir, badger.KeyRegistryFileName)); err != nil {
		return err
	}
	registry, err := badger.OpenKeyRegistry(badger.KeyRegistryOptions{Dir: dataDir, ReadOnly: true, EncryptionKey: key})
	if err != nil {
		return err
	}
	return registry.Close()
}

func openBadgerEngine(opts BadgerOptions, offlineNamespace string) (*BadgerEngine, error) {
	// Validate the process budget before we can create an encryption marker.
	if _, err := configuredBadgerReadCacheBytes(); err != nil {
		return nil, err
	}
	if opts.AllowLegacyRestore {
		if err := requireFreshLegacyRestoreDestination(opts.DataDir); err != nil {
			return nil, err
		}
	}
	inMemoryDefaultProfile := opts.InMemory && !opts.HighPerformance && !opts.LowMemory
	retentionPolicy := normalizeRetentionPolicy(opts.EngineOptions.RetentionPolicy)
	// Precommit validation cannot see a peer that publishes afterward. Native
	// conflict tracking closes that window for the writer's enrolled keys in
	// every storage mode, including the default high-performance server mode.
	badgerOpts := badger.DefaultOptions(opts.DataDir).WithDetectConflicts(true)
	compactionMetrics := new(compactionMetricSink)
	badgerOpts = badgerOpts.WithCompactionObserver(compactionMetrics.observe)
	// A failed block read can appear as the end of an iterator. Check the
	// complete persisted table before exposing any rows, across all ciphers.
	if !opts.InMemory {
		badgerOpts = badgerOpts.WithChecksumVerificationMode(badgeroptions.OnTableAndBlockRead)
	}

	if opts.InMemory {
		badgerOpts = badgerOpts.WithInMemory(true)
	}

	if opts.SyncWrites {
		badgerOpts = badgerOpts.WithSyncWrites(true)
	}

	if opts.BadgerInternalLogger != nil {
		badgerOpts = badgerOpts.WithLogger(opts.BadgerInternalLogger)
	} else {
		// Use a quiet logger by default
		badgerOpts = badgerOpts.WithLogger(nil)
	}

	// D-01a discard fallback: structured *slog.Logger is optional. When the
	// caller does not supply one (e.g., test paths, scripts/perf_direct), a
	// discard logger keeps the LOG-01 invariant that no storage code path
	// reaches stdlib log printers even when no observability stack exists.
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	storageLog := opts.Logger.With("component", "storage", "engine", "badger")

	// Enable encryption at rest if key is provided.
	if len(opts.EncryptionKey) > 0 {
		if len(opts.EncryptionKey) != 32 {
			legacyAES := opts.EncryptionSuite == "" &&
				(len(opts.EncryptionKey) == 16 || len(opts.EncryptionKey) == 24)
			if legacyAES {
				_, statErr := os.Stat(filepath.Join(opts.DataDir, badger.KeyRegistryFileName))
				legacyAES = statErr == nil
			}
			if !legacyAES {
				return nil, fmt.Errorf("new live-store encryption key must be 32 bytes (got %d bytes)", len(opts.EncryptionKey))
			}
		}
		if !opts.InMemory && opts.DataDir != "" && len(opts.EncryptionKey) == 32 {
			if err := os.MkdirAll(opts.DataDir, 0700); err != nil {
				return nil, err
			}
			if _, err := EnsureBadgerEncryptionSuite(opts.DataDir, opts.EncryptionSuite, opts.EncryptionKey); err != nil {
				return nil, err
			}
		}
		badgerOpts = badgerOpts.WithEncryptionKey(opts.EncryptionKey)
		switch opts.EncryptionSuite {
		case "", BadgerEncryptionAES256:
			badgerOpts = badgerOpts.WithEncryptionAlgorithm(badger.EncryptionAES)
		case BadgerEncryptionXChaCha20Poly1305:
			badgerOpts = badgerOpts.WithEncryptionAlgorithm(badger.EncryptionXChaCha20Poly1305)
		default:
			return nil, fmt.Errorf("unsupported live-store encryption suite %q: %w", opts.EncryptionSuite, ErrInvalidData)
		}
	} else if opts.EncryptionSuite != "" {
		return nil, fmt.Errorf("live-store encryption suite requires a 32-byte key: %w", ErrInvalidData)
	} else if !opts.InMemory && opts.DataDir != "" {
		if _, err := os.Lstat(filepath.Join(opts.DataDir, BadgerEncryptionSuiteFile)); err == nil {
			return nil, fmt.Errorf("encrypted live-store cipher marker requires an external key: %w", ErrInvalidData)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}

	if opts.HighPerformance {
		// HIGH PERFORMANCE MODE: Maximize speed, use more RAM
		// Target: Get close to in-memory performance for small-medium datasets
		badgerOpts = badgerOpts.
			WithMemTableSize(32 << 20).      // Bound unflushed delete markers on hot index ranges
			WithValueLogFileSize(256 << 20). // 256MB value log files
			WithNumMemtables(5).             // 5 memtables for write buffering
			WithNumLevelZeroTables(1).       // Compact each flushed L0 table when safe
			WithNumLevelZeroTablesStall(20). // Higher stall threshold
			WithValueThreshold(1 << 20).     // 1MB - keep most values in LSM tree
			WithBlockCacheSize(256 << 20).   // 256MB block cache
			WithIndexCacheSize(128 << 20).   // 128MB index cache
			WithNumCompactors(4).            // More parallel compaction
			WithCompactL0OnClose(true)       // Retire safe tombstones before the next open
	} else if opts.LowMemory {
		// LOW MEMORY MODE: Minimize RAM usage
		badgerOpts = badgerOpts.
			WithMemTableSize(8 << 20).      // 8MB memtable
			WithValueLogFileSize(32 << 20). // 32MB value log
			WithNumMemtables(1).            // Single memtable
			WithNumLevelZeroTables(1).      // Aggressive compaction
			WithNumLevelZeroTablesStall(2).
			WithValueThreshold(512).     // Small values in LSM
			WithBlockCacheSize(8 << 20). // 8MB block cache
			WithIndexCacheSize(4 << 20)  // 4MB index cache
	} else if inMemoryDefaultProfile {
		// Keep small arenas and caches for in-memory stores.
		badgerOpts = badgerOpts.
			WithMemTableSize(32 << 20).
			WithValueLogFileSize(128 << 20).
			WithNumMemtables(2).
			WithNumLevelZeroTables(5).
			WithNumLevelZeroTablesStall(10).
			WithBlockCacheSize(8 << 20).
			WithIndexCacheSize(4 << 20)
	} else {
		// DEFAULT: Balanced settings
		badgerOpts = badgerOpts.
			WithMemTableSize(64 << 20).      // 64MB memtable (default)
			WithValueLogFileSize(128 << 20). // 128MB value log
			WithNumMemtables(3).             // 3 memtables
			WithNumLevelZeroTables(5).       // Default L0 tables
			WithNumLevelZeroTablesStall(10).
			WithValueThreshold(64 << 10). // 64KB threshold - allows larger property values
			WithBlockCacheSize(64 << 20). // 64MB block cache
			WithIndexCacheSize(32 << 20)  // 32MB index cache
	}

	if opts.InMemory {
		// Without a value log Badger rejects values above this threshold.
		// Use its supported maximum for every memory profile so a node with
		// multiple named vectors can fit without increasing arena sizes.
		badgerOpts = badgerOpts.WithValueThreshold(1 << 20)
	}

	if opts.ExperimentalLayout {
		badgerOpts = badgerOpts.WithCompression(badgeroptions.NornicColumnar).
			WithColumnarValueLayout(experimentalColumnLayout)
	}
	stepLog := storageLog
	if opts.InMemory {
		stepLog = nil // there is nothing to read
	}
	step := BeginStartStep(stepLog, "opening the store and checking its files", nil, storeFileSize(opts.DataDir, ".sst", ".vlog")...)
	db, err := openManagedBadger(badgerOpts)
	step.End()
	if err != nil {
		return nil, fmt.Errorf("failed to open BadgerDB: %w", err)
	}
	if err := validateProjectedStoreMode(db, opts.Projected); err != nil {
		_ = db.Close()
		return nil, err
	}

	// Warn (but don't fail) if the data directory still holds legacy gob
	// bodies. The decoder handles them, but operators should run
	// MigrateBadgerToMsgpack to upgrade in place.
	if detected, hasData, derr := detectStoredSerializer(db); derr != nil {
		db.Close()
		return nil, fmt.Errorf("detecting storage serializer: %w", derr)
	} else if hasData && detected == detectedGob {
		storageLog.Warn("legacy gob-encoded bodies detected; run MigrateBadgerToMsgpack to upgrade in place",
			"data_dir", opts.DataDir,
		)
	}

	engine := &BadgerEngine{
		compactionMetrics:  compactionMetrics,
		experimentalLayout: opts.ExperimentalLayout,
		projected:          opts.Projected,
		allowLegacyRestore: opts.AllowLegacyRestore,
		db:                 db,
		inMemory:           opts.InMemory,
		dataDir:            opts.DataDir,
		memoryPolicy:       opts.MemoryPolicy,
		schemas:            make(map[string]*SchemaManager),
		retentionPolicy:    retentionPolicy,

		nodeCacheMaxEntries:   opts.NodeCacheMaxEntries,
		nodeCacheMaxBytes:     opts.NodeCacheMaxBytes,
		nodeBodyCacheMaxBytes: opts.NodeBodyCacheMaxBytes,
		edgeTypeCacheMaxTypes: opts.EdgeTypeCacheMaxTypes,
		labelFirstCacheMax:    opts.LabelFirstNodeCacheMaxEntries,

		log: storageLog,
	}

	// Check the physical store under Badger's directory lock, before the
	// engine writes its own startup metadata.
	if offlineNamespace != "" && db.MaxVersion() == 0 {
		engine.offlineImportNamespace = offlineNamespace
	}

	if opts.CatalogUpgradeV4 != nil {
		plan := *opts.CatalogUpgradeV4
		engine.catalogUpgradeV4 = &plan
	}

	if engine.nodeCacheMaxEntries <= 0 {
		engine.nodeCacheMaxEntries = defaultBadgerNodeCacheMaxEntries
	}
	if engine.nodeCacheMaxBytes <= 0 {
		engine.nodeCacheMaxBytes = defaultBadgerNodeCacheMaxBytes
	}
	if engine.nodeBodyCacheMaxBytes <= 0 {
		engine.nodeBodyCacheMaxBytes = defaultBadgerNodeBodyCacheMaxBytes
	}
	if engine.edgeTypeCacheMaxTypes <= 0 {
		engine.edgeTypeCacheMaxTypes = defaultBadgerEdgeTypeCacheMaxTypes
	}
	if engine.labelFirstCacheMax <= 0 {
		engine.labelFirstCacheMax = defaultBadgerLabelFirstCacheMax
	}

	// Cache limits govern admission. Each map is allocated when its first
	// entry is accepted, and grows with the number of entries it retains.
	engine.edgeCacheMaxItems = engine.nodeCacheMaxEntries
	engine.adjCacheMaxNodes = engine.nodeCacheMaxEntries
	engine.namespaceNodeCounts = make(map[string]int64)
	engine.namespaceEdgeCounts = make(map[string]int64)
	db.cacheOwner = engine

	engine.idDict = newIDDictionary()
	engine.idDict.setFreelistTTL(opts.EngineOptions.IDFreelistTTL)
	engine.lockWait = opts.EngineOptions.LockWait
	step = BeginStartStep(stepLog, "loading the IDs", nil, "store", opts.DataDir)
	err = engine.idDict.loadFromBadger(db)
	step.End()
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load id dictionary: %w", err)
	}

	engine.propKeyDict = newPropertyKeyDictionary()
	if err := engine.propKeyDict.loadFromBadger(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load property key dictionary: %w", err)
	}
	// Opening belongs to the engine lifetime, not to the request that may
	// have initiated recovery. Use that owner throughout startup before
	// publishing the initialized engine.
	if err := engine.initializeWALPropertyIdentity(engine.work.Context(), engine.db, false, false); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize property dictionary identity: %w", err)
	}
	if err := engine.loadManualSuppressions(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load manual suppressions: %w", err)
	}

	if err := engine.initializeMVCCSequence(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to initialize mvcc sequence: %w", err)
	}

	if err := engine.recoverNamespaceDrops(engine.work.Context(), nil); err != nil {
		db.Close()
		return nil, fmt.Errorf("recover namespace DROP: %w", err)
	}

	// Run migrations BEFORE loadPersistedSchemas. The schema loader reads
	// the stored bodies to populate per-namespace unique-value caches, the
	// counts and the newest versions (readStore); it can only succeed
	// once bodies are in the current (v2) format. Pre-migration this
	// would fail immediately on the first v0/v1 body with "unexpected
	// format byte 0xff; expected V2 (0x10)" and the engine would
	// refuse to open even with --upgrade-storage.
	if opts.StartupLogSpan.IsValid() {
		engine.startupLogContext = trace.ContextWithSpanContext(engine.work.Context(), opts.StartupLogSpan)
	}
	defer func() { engine.startupLogContext = nil }()
	if err := engine.runOnStartMigrations(opts.AllowStorageUpgrade, migrationStartupOpening, opts.BeforeStorageUpgrade); err != nil {
		db.Close()
		return nil, err
	}

	// If a migration arm rewrote bodies, the v2 versions of every
	// node and edge are still in memtables. Closing the DB drains
	// memtables to SSTs; reopening gives Flatten a tree where the v1
	// originals and v2 rewrites are both on disk so it can collapse
	// them. Without this, Flatten only sees the untouched v1 SSTs and
	// reclaims a few percent of disk instead of unwinding the upgrade
	// bloat. reopenForPostMigrationCompaction also re-runs the dict
	// loaders against the fresh DB handle.
	if engine.migrationDidRun && !opts.InMemory {
		newDB, err := engine.reopenForPostMigrationCompaction(badgerOpts)
		if err != nil {
			return nil, fmt.Errorf("post-migration reopen: %w", err)
		}
		engine.db = newDB
		db = newDB
		engine.compactAfterMigration(engine.migrationLogContext())
	}

	if err := engine.loadMVCCFloorKeys(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load mvcc prune floors: %w", err)
	}

	checks, err := engine.startupChecks(opts.VerifyNodeIndexes)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to check clean shutdown: %w", err)
	}
	// Now bodies are guaranteed v2. Schema load + the reading of the
	// store can decode them.
	reading, err := engine.loadPersistedSchemasAndCheck(checks)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load persisted schema: %w", err)
	}
	// Consume the one-use marker before trusting derived counts. A crash during
	// startup must not leave a stale clean marker for the following open.
	clean, err := engine.takeCleanShutdownMarker(engine.work.Context())
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to check clean shutdown: %w", err)
	}
	// A migration may have rewritten graph bodies or derived keys after the
	// previous clean shutdown. Its old marker cannot certify this new layout.
	clean = clean && !engine.migrationDidRun
	engine.startupCleanShutdown = clean
	engine.startupCleanShutdownChecked = true

	verifyIndexes := opts.VerifyNodeIndexes && (!clean || !engine.startupNodeIndexesVerified)
	if err := engine.ensureStartupLabelCounts(engine.work.Context(), clean, verifyIndexes, reading); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to initialize label counts: %w", err)
	}

	// Per-type edge counts (issue #638): marker-gated verify/rebuild pass
	// over the edge-type index, same shape as the label counts above.
	if err := engine.ensureEdgeTypeCountsOnOpen(engine.work.Context(), clean, reading); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to initialize edge-type counts: %w", err)
	}
	if heads := reading.heads; heads != nil {
		if err := engine.removeUnreadableHeads(engine.work.Context(), heads); err != nil {
			db.Close()
			return nil, fmt.Errorf("remove unreadable version heads: %w", err)
		}
		heads.release()
		engine.headsAtOpening.Store(heads)
	}
	reading = nil
	engine.countBaseFolded.Store(true)
	if err := engine.ensureEmbeddingFailureIndex(engine.work.Context()); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to initialize embedding failure index: %w", err)
	}
	// Recover existing namespaces before handing the engine to a listener.
	// Otherwise the first client write pays for a scan of every head in its
	// namespace, after the service has reported itself ready.
	if err := engine.preloadNamespaceMVCC(); err != nil {
		db.Close()
		return nil, fmt.Errorf("recover namespace MVCC floors: %w", err)
	}

	// Edge-between index backfill runs only after migrations have
	// settled the body format. Failure here is non-fatal at open
	// time — the index self-heals from the outgoing index on read.
	if err := engine.startIndexBackfill(startupEdgeBetweenIndex, initializeIndexBackfill); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to initialize edge-between index: %w", err)
	}

	// Label-index backfill: rebuilds (label, nodeNumID) entries from
	// node bodies for stores carried over from binaries that didn't
	// maintain the index, or restored via file-level copy. Marker-gated
	// so the walk runs at most once per store. Same non-fatal stance as
	// the edge-between backfill — MATCH (n:Label) on an unrebuilt store
	// reads the partial on-disk index until the goroutine finishes.
	if err := engine.startIndexBackfill(startupLabelIndex, initializeIndexBackfill); err != nil {
		engine.stopIndexBackfill(startupEdgeBetweenIndex)
		engine.stopIndexBackfill(startupLabelIndex)
		db.Close()
		return nil, fmt.Errorf("failed to initialize label index: %w", err)
	}

	if !opts.InMemory {
		engine.startDeleteCleanup()
		engine.startCountDeltaFoldWorker()
	}

	if opts.WriteBehind {
		interval := opts.WriteBehindInterval
		if interval <= 0 {
			interval = 50 * time.Millisecond
		}
		engine.writeBehind = NewWriteBehindBuffer(interval, opts.WriteBehindMaxOps, engine.replayWriteBehind)
		engine.writeBehind.setDispatch(engine.drainCommitNotifications)
		engine.writeBehind.SetWarn(func(msg string) {
			engine.log.Warn(msg, "subsystem", "storage")
		})
		engine.transitionNamespaceSchema("", schemaNamespaceAttachPending, nil)
	}
	return engine, nil
}

// reopenForPostMigrationCompaction closes the current Badger handle
// (forcing memtable flush to SSTs) and opens a fresh one with the same
// options, then re-loads the in-memory state that depends on the live
// DB pointer. Returns the new *badger.DB so the caller can swap it on
// the engine.
//
// The state we restore is everything that was loaded BEFORE migrations
// ran in NewBadgerEngineWithOptions: id dictionary, property-key
// dictionary, MVCC sequence. Schema load, with the cached counts, is
// deferred to the caller — it decodes node bodies, so it has to run
// after migrations + reopen, not from inside this helper.
func (b *BadgerEngine) reopenForPostMigrationCompaction(badgerOpts badger.Options) (*managedBadgerDB, error) {
	if b.log != nil {
		b.log.InfoContext(b.migrationLogContext(), "post-migration DB reopen starting")
	}
	if err := b.db.Close(); err != nil {
		return nil, fmt.Errorf("close pre-compaction DB: %w", err)
	}
	newDB, err := openManagedBadger(badgerOpts)
	if err != nil {
		return nil, fmt.Errorf("reopen DB: %w", err)
	}
	if err := b.idDict.loadFromBadger(newDB); err != nil {
		newDB.Close()
		return nil, fmt.Errorf("reload id dictionary: %w", err)
	}
	if err := b.propKeyDict.loadFromBadger(newDB); err != nil {
		newDB.Close()
		return nil, fmt.Errorf("reload property-key dictionary: %w", err)
	}
	// initializeMVCCSequence reads off b.db, so swap it before calling it.
	b.db = newDB
	newDB.cacheOwner = b
	if err := b.initializeWALPropertyIdentity(b.work.Context(), newDB, false, false); err != nil {
		newDB.Close()
		return nil, err
	}
	if err := b.initializeMVCCSequence(); err != nil {
		newDB.Close()
		return nil, fmt.Errorf("reinitialize mvcc sequence: %w", err)
	}
	if b.log != nil {
		b.log.InfoContext(b.migrationLogContext(), "post-migration DB reopen complete")
	}
	return newDB, nil
}

// NewBadgerEngineInMemory creates an in-memory BadgerDB for testing.
//
// Data is not persisted and is lost when the engine is closed.
// Useful for unit tests that need persistent storage semantics
// without actual disk I/O.
//
// Example:
//
//	engine, err := storage.NewBadgerEngineInMemory()
//	if err != nil {
//		t.Fatal(err)
//	}
//	defer engine.Close()
//
//	// Use engine for testing...
func NewBadgerEngineInMemory() (*BadgerEngine, error) {
	return NewBadgerEngineWithOptions(BadgerOptions{
		InMemory: true,
	})
}

// initializeMVCCSequence reads the legacy engine-global MVCC sequence
// counter (if any) into b.mvccLegacyGlobalSeed. Per-namespace counters
// hydrate lazily via namespaceMVCC() and bootstrap to
// max(persisted-per-ns, legacyGlobalSeed) so versions in any namespace
// remain strictly greater than anything emitted under the global
// counter by older binaries.
func (b *BadgerEngine) initializeMVCCSequence() error {
	seed, err := b.loadPersistedMVCCSequence()
	if err != nil {
		return err
	}
	b.mvccLegacyGlobalSeed = seed
	return nil
}

func (b *BadgerEngine) loadPersistedMVCCSequence() (uint64, error) {
	var seq uint64
	err := b.db.viewHeld(func(txn *badger.Txn) error {
		item, err := txn.Get(mvccSequenceKey())
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			if len(val) != 8 {
				return fmt.Errorf("invalid mvcc sequence length: %d", len(val))
			}
			seq = binary.BigEndian.Uint64(val)
			return nil
		})
	})
	if err != nil {
		return 0, err
	}
	return seq, nil
}

// allocateMVCCVersion reserves a version for a write that has yet to publish.
func (b *BadgerEngine) allocateMVCCVersion(ctx context.Context, txn *badger.Txn, namespace string, commitTime time.Time) (MVCCVersion, error) {
	return b.allocateNamespaceMVCCVersion(ctx, txn, namespace, commitTime, false)
}

// allocateHistoricalMVCCVersion keeps the source time of a bootstrap head.
func (b *BadgerEngine) allocateHistoricalMVCCVersion(ctx context.Context, txn *badger.Txn, namespace string, entityTime time.Time) (MVCCVersion, error) {
	return b.allocateNamespaceMVCCVersion(ctx, txn, namespace, entityTime, true)
}
func (b *BadgerEngine) readSchemaVersion() (int, error) {
	var version int
	err := b.db.View(func(txn *badger.Txn) error {
		var err error
		version, err = accessSchemaVersionInTxn(txn, loadSchemaVersion, 0)
		return err
	})
	return version, err
}

type schemaVersionAccess uint8

const (
	loadSchemaVersion schemaVersionAccess = iota
	storeSchemaVersion
	schemaVersionRecordBytes = 8
)

// accessSchemaVersionInTxn owns the existing schema-version record. The caller
// retains transaction ownership. Loads accept the historical one-byte ready
// marker as version zero; stores always emit the same eight-byte big-endian
// value at the unchanged key. Store's first return value is unused.
func accessSchemaVersionInTxn(txn *badger.Txn, operation schemaVersionAccess, value int) (int, error) {
	switch operation {
	case storeSchemaVersion:
		buf := make([]byte, schemaVersionRecordBytes)
		binary.BigEndian.PutUint64(buf, uint64(value))
		return 0, txn.Set(mvccSchemaVersionKey(), buf)
	case loadSchemaVersion:
	default:
		panic("invalid schema-version access")
	}
	item, err := txn.Get(mvccSchemaVersionKey())
	if err == badger.ErrKeyNotFound {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var version int
	err = item.Value(func(val []byte) error {
		// The historical edge-between ready marker predates this record.
		if len(val) == 1 && val[0] == 1 {
			return nil
		}
		if len(val) != schemaVersionRecordBytes {
			return fmt.Errorf("invalid schema version length: %d", len(val))
		}
		version = int(binary.BigEndian.Uint64(val))
		return nil
	})
	return version, err
}

func (b *BadgerEngine) writeSchemaVersion(version int) error {
	return b.db.updateMetadataContext(b.work.Context(), func(txn *badger.Txn) error {
		_, err := accessSchemaVersionInTxn(txn, storeSchemaVersion, version)
		return err
	})
}

// ============================================================================
