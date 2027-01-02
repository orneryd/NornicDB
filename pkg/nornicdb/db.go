// Package nornicdb provides the main API for embedded NornicDB usage.
//
// This package implements the core NornicDB graph database API, providing a
// high-level interface for nodes, edges, search, automatic relationship
// inference, knowledge-layer decay policies, and Cypher query execution.
//
// All data is represented as generic labeled property graph elements:
//   - Nodes have labels ([]string) and properties (map[string]any)
//   - Edges connect nodes with a type and optional properties
//   - Knowledge-layer policies control visibility and decay per label/type
//
// Example Usage:
//
//	db, err := nornicdb.Open("./data", nornicdb.DefaultConfig())
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer db.Close()
//
//	// Create a node
//	node, err := db.CreateNode(ctx, []string{"Concept"}, map[string]any{
//		"content": "Machine learning is a subset of artificial intelligence",
//		"title":   "ML Definition",
//		"tags":    []string{"AI", "ML"},
//	})
//
//	// Execute Cypher queries
//	result, err := db.Cypher(ctx, "MATCH (n:Concept) RETURN n.title", nil)
package nornicdb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/orneryd/nornicdb/pkg/audit"
	nornicConfig "github.com/orneryd/nornicdb/pkg/config"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/envutil"
	"github.com/orneryd/nornicdb/pkg/errors/compose"
	"github.com/orneryd/nornicdb/pkg/inference"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	lifetime "github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/retention"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/search/stemmer"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/storage/lifecycle"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Errors returned by DB operations.
var (
	ErrNotFound     = localizedError(localization.NornicDBCoreNotFound(), nil)
	ErrInvalidID    = localizedError(localization.NornicDBCoreInvalidID(), nil)
	ErrClosed       = localizedError(localization.NornicDBCoreDatabaseClosed(), nil)
	ErrInvalidInput = localizedError(localization.NornicDBCoreInvalidInput(), nil)

	// ErrQueryEmbeddingDimensionMismatch is returned when the query is embedded
	// with global embedder dimensions that do not match the database's resolved
	// embedding dimensions (e.g. per-DB override), which would cause vector
	// search to return no results. Use EmbedQueryForDB and align config or use
	// the same dimensions for the index and query.
	ErrQueryEmbeddingDimensionMismatch = localizedError(localization.NornicDBCoreQueryEmbeddingDimensionMismatch(), nil)
)

// generateID creates a unique UUID.
func generateID() string {
	return uuid.New().String()
}

// Config holds NornicDB database configuration options.
//
// The configuration controls all aspects of the database including storage,
// embeddings, knowledge-layer decay policies, automatic relationship inference, and server ports.
//
// Example:
//
//	// Production configuration
//	config := &nornicdb.Config{
//		DataDir:                      "/var/lib/nornicdb",
//		EmbeddingProvider:            "openai",
//		EmbeddingAPIURL:              "https://api.openai.com/v1",
//		EmbeddingModel:               "text-embedding-3-large",
//		EmbeddingDimensions:          3072,
//		DecayEnabled:                 true,
//		DecayInterval:     30 * time.Minute,
//		VisibilityThreshold:        0.01, // Archive at 1%
//		AutoLinksEnabled:             true,
//		AutoLinksSimilarityThreshold: 0.85, // Higher precision
//		AutoLinksCoAccessWindow:      60 * time.Second,
//		BoltPort:                     7687,
//		HTTPPort:                     7474,
//	}
//
//	// Development configuration
//	config = nornicdb.DefaultConfig()
//	config.DecayEnabled = false // Disable for testing
type Config = nornicConfig.Config

// DefaultConfig returns sensible default configuration for NornicDB.
//
// The defaults are optimized for development and small-scale deployments:
//   - Local Ollama for embeddings (bge-m3 model)
//   - Knowledge-layer decay policies enabled
//   - Auto-linking enabled with 0.82 similarity threshold
//   - Standard Neo4j ports (7687 Bolt, 7474 HTTP)
//
// Example:
//
//	config := nornicdb.DefaultConfig()
//	// Customize as needed
//	config.EmbeddingModel = "nomic-embed-text"
//	config.VisibilityThreshold = 0.1 // Archive at 10%
//
//	db, err := nornicdb.Open("./data", config)
func DefaultConfig() *Config {
	return nornicConfig.LoadDefaults()
}

// DB represents a NornicDB database instance with all core functionality.
//
// The DB provides a high-level API for creating nodes and edges, executing
// Cypher queries, and performing hybrid search. It coordinates between storage,
// knowledge-layer decay policies, relationship inference, and search services.
//
// Example:
//
//	db, err := nornicdb.Open("./data", nil)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer db.Close()
//
//	node, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]any{"content": "Important information"})
//
// Thread Safety:
//
//	All methods are thread-safe and can be called concurrently.
type DB struct {
	config *Config
	// cluster is the cluster configuration Open resolved for this database,
	// before any storage opened. Open sets it once, and maybeEnableReplication
	// starts replication from it.
	cluster *clusterStartup
	// The boot selection is shared by the native upgrade and the catalog;
	// server construction must not independently resolve a different key.
	remoteCredentialKey       string
	remoteCredentialKeySource string
	mu                        sync.RWMutex
	opened                    bool // only a published DB may write the clean marker

	// Internal components
	storage           storage.Engine // Namespaced storage for default database (all DB operations use this)
	baseStorage       storage.Engine // Underlying storage chain (must be closed to release Badger/WAL locks)
	wal               *storage.WAL   // Write-ahead log for durability
	accessAccumulator *knowledgepolicy.AccessAccumulator
	accessFlusher     *knowledgepolicy.AccessFlusher
	cypherExecutor    *cypher.StorageExecutor
	memoryPolicy      *memory.Policy
	gpuManagerMu      sync.RWMutex
	gpuManager        interface{} // *gpu.Manager - interface to avoid circular import

	// Search services (per database) using pre-computed embeddings.
	embeddingDims       int     // Effective vector index dimensions in use
	searchMinSimilarity float64 // Default MinSimilarity threshold for search
	searchServicesMu    sync.RWMutex
	searchServices      map[string]*dbSearchService
	// searchGenerations counts, per database, the generations of its search
	// state that invalidateSearchState ended (search_state.go).
	searchGenerations map[string]uint64
	// defaultSearchMetrics is attached to every default-database search
	// service (AttachDefaultSearchMetrics), under searchServicesMu.
	defaultSearchMetrics *observability.SearchMetrics
	searchContinuationMu sync.Mutex
	searchContinuation   *resultstream.Registry
	// Constructors are DB work and work of the current construction epoch;
	// publication remains in searchServices. A reset seals that epoch and
	// joins it, and publishes a new epoch only after it stopped.
	searchServiceCreationMu sync.Mutex
	searchConstruction      *lifetime.WorkLifetime   // searchServicesMu; the current constructor epoch
	searchRetirement        *lifetime.OnceCompletion // searchServicesMu; the running reset, nil otherwise
	searchReranker          search.Reranker          // Optional Stage-2 reranker for hybrid search

	// Per-database inference engines (topology, Kalman, etc.).
	inferenceServicesMu sync.RWMutex
	inferenceServices   map[string]*inference.Engine

	// Async embedding queue for auto-generating embeddings
	// Query setup reads this pointer while native backup validation holds
	// db.mu. After Open, pointer replacements take both locks in that order.
	embedQueueMu      sync.RWMutex
	embedQueue        *EmbedQueue
	embedStoreCatalog atomic.Pointer[multidb.DatabaseManager]
	embedWorkerConfig *EmbedWorkerConfig // Configurable via ENV vars
	embedQueueYieldFn func() bool
	embeddingPause    embeddingPause

	// K-means clustering timer (runs on schedule instead of trigger)
	clusterTicker           *time.Ticker
	lastClusteredEmbedCount int // Track embedding count at last clustering

	// Encryption flag - when true, all data is encrypted at BadgerDB level
	encryptionEnabled          bool
	isolatedStoreEncryptionKey []byte
	isolatedDefaultID          string
	isolatedDefault            storage.Engine

	// work is the DB's one admission, completion and outcome owner: background
	// tasks, constructors, provider users and the stop signal are its accepted
	// work; Close seals it and retires the DB after they actually returned.
	work lifetime.WorkLifetime
	// replicationStop is the replicator's one shutdown, started by the stop
	// signal and joined by retirement.
	replicationStop lifetime.OnceCompletion

	// buildCtx is cancelled when the DB closes so startup index build stops promptly.
	buildCtx    context.Context
	buildCancel context.CancelFunc
	// derivedIndexesHealthy is false when startup reconstruction failed. A
	// failed startup must not leave a clean-shutdown marker that would suppress
	// reconstruction on the next restart.
	derivedIndexesHealthy bool

	// Replication / HA (optional; enabled when NORNICDB_CLUSTER_MODE != standalone)
	replicator         replication.Replicator
	replicationAdapter *replication.StorageAdapter
	replicationTrans   replication.Transport

	// Optional: when set, EmbeddingCount() aggregates across all DBs returned by this provider (used by server with multi-db).
	allDatabasesProvider func() []DatabaseAndStorage

	// Optional: when set, per-database config overrides are applied for search/embed (dims, minSimilarity).
	// Server wires this when system DB and DbConfigStore are available.
	// Use dbConfigResolverMu (not db.mu) so GetOrCreateSearchService does not contend with other db.mu users and avoid deadlock.
	dbConfigResolverMu      sync.RWMutex
	dbConfigResolver        DbConfigResolver
	dbSearchOptionsResolver DbSearchOptionsResolver
	databaseStorageResolver func(string) (storage.Engine, error)
	closeIsolatedStores     func() error

	// Per-database search index master switches + warming triggers. When the
	// resolver is unset, every database defaults to (true, true, startup,
	// startup) — today's behaviour. Server wires this from dbconfig.Resolve.
	dbSearchFlagsResolverMu sync.RWMutex
	dbSearchFlagsResolver   DbSearchFlagsResolver

	// searchWarmupReady gates the background search-index warmup so it
	// doesn't start resolving per-DB flags until the wiring layer
	// (typically pkg/server) has installed the per-DB resolver. Without
	// this gate, the warmup goroutine races server.New: it can read
	// db.dbSearchFlagsResolver as nil and fall through to the global
	// fallback even though per-DB overrides exist for the database it's
	// warming. The default DB hit this most visibly because it's the
	// first thing warmed.
	//
	// Completed by MarkSearchWarmupReady (typically called by server.New
	// AFTER SetDbSearchFlagsResolver). Embedded callers that never set
	// a resolver still get warmup — the auto-ready timer in
	// startSearchIndexWarmup completes the gate after a grace window
	// so callers without a server layer don't deadlock.
	searchWarmupReady lifetime.OnceCompletion

	// Per-DB embedder registry: keyed by embedConfigKey(cfg). Used by EmbedQueryForDB when embedConfigForDB is set.
	embedderRegistryMu sync.RWMutex
	embedderRegistry   map[string]embed.Embedder
	embedderNumbers    map[string]uint64          // the number of each provider in embedderRegistry
	embedderFailed     map[[sha256.Size]byte]bool // by the hash of the key, which holds a secret: whether the last attempt to create it failed
	lastEmbedderNumber uint64                     // protected by embedderRegistryMu; the latest number given
	ownedProviders     []*providerResource        // protected by mu; released after workers join
	ownedWork          lifetime.Outcomes          // lifetime completion outcomes, independent of host registry admission
	defaultEmbedKey    string                     // key for the embedder set via SetEmbedder (global default)
	defaultEmbedConfig *embed.Config              // protected by embedderRegistryMu; owns failure diagnostics
	// embedderFactory allows tests to inject deterministic embedder creation behavior.
	// Production uses embed.NewEmbedder.
	embedderFactory func(ctx context.Context, cfg *embed.Config) (embed.Embedder, error)
	// in-flight embedder creations keyed by embedConfigKey(cfg), used to avoid duplicate
	// expensive model loads under concurrent query traffic.
	embedderCreateMu sync.Mutex
	embedderCreate   map[string]chan struct{}
	// embedConfigForDB returns resolved embed config for a database; when set, EmbedQueryForDB uses the registry.
	embedConfigForDB func(dbName string) (*embed.Config, error)

	// Optional: when set, GetOrCreateSearchService uses this to get the reranker for a database (enables per-DB reranker).
	rerankerResolver func(dbName string) search.Reranker

	lifecycleManager      *lifecycle.MVCCLifecycleManager
	retentionManager      *retention.Manager
	retentionAuditFailure audit.FirstFailure // see retentionAuditOutcome

	onRetentionAction func(action, recordID, category string) error
}

// DbConfigResolver returns effective embedding dimensions and search min similarity for a database.
// When set, GetOrCreateSearchService uses these instead of the global db.config values.
// A non-positive dimension uses the global dimension; similarity is used as returned.
type DbConfigResolver func(dbName string) (embeddingDims int, searchMinSimilarity float64)

// DbSearchOptionsResolver returns resource options for a database search service.
type DbSearchOptionsResolver func(dbName string) search.ServiceOptions

// DbSearchFlagsResolver returns the per-database search index master switches
// and warming triggers. Defaults reproduce today's behaviour: bm25Enabled=true,
// vectorEnabled=true, both warming="startup".
//
// When set, GetOrCreateSearchService and the boot orchestrator consult it to
// decide whether to build, lazy-defer, or skip each index per database.
//
// Returning an empty `bm25Warming` or `vectorWarming` is treated as "startup".
type DbSearchFlagsResolver func(dbName string) (bm25Enabled, vectorEnabled bool, bm25Warming, vectorWarming string)

// embedConfigKey returns a stable key for the embedder registry from an embed config:
// what decides the vectors, and with which account and where the model runs.
func embedConfigKey(cfg *embed.Config) string {
	if cfg == nil {
		return ""
	}
	// The identity hides a user and password in the address.
	return cfg.ModelIdentity() + "|" + cfg.APIURL + "|" + cfg.APIKey + "|" + cfg.ModelsDir + "|" + strconv.Itoa(cfg.GPULayers)
}

// DatabaseAndStorage pairs a database name with its storage engine.
// Used by SetAllDatabasesProvider so EmbeddingCount() can aggregate across all databases.
type DatabaseAndStorage struct {
	Name        string
	Storage     storage.Engine
	IsComposite bool
}

// Open opens or creates a NornicDB database at the specified directory.
//
// This initializes all database components including storage, decay management,
// relationship inference, and search services based on the configuration. The
// database is ready for use immediately after opening.
// The supplied config owns the default database. Nil uses DefaultConfig; callers
// loading environment or YAML settings pass the resolved config explicitly.
//
// # Initialization Steps
//
// The function performs the following initialization in order:
//  1. Applies DefaultConfig() if config is nil
//  2. Opens or creates persistent storage (BadgerDB) if dataDir provided
//  3. Initializes Cypher query executor
//  4. Sets up knowledge-layer decay policies (if enabled in config)
//  5. Configures relationship inference engine (if enabled)
//  6. Prepares hybrid search services
//
// # Storage Modes
//
// Persistent Storage (dataDir != ""):
//   - Uses BadgerDB for durable storage
//   - Data survives process restarts
//   - Suitable for production use
//   - Directory created if doesn't exist
//
// In-Memory Storage (dataDir == ""):
//   - Uses memory-only storage
//   - Data lost on process exit
//   - Faster for testing/development
//   - No disk I/O overhead
//
// # Parameters
//
// dataDir: Database directory path
//   - Non-empty: Persistent storage at this location
//   - Empty string: In-memory storage (not persistent)
//   - Created if doesn't exist
//   - Must be writable by current user
//
// config: Database configuration
//   - nil: Uses DefaultConfig() with sensible defaults
//   - See Config type for all options
//   - See DefaultConfig() for default values
//
// # Returns
//
//   - DB: Ready-to-use database instance
//   - error: nil on success, error if initialization fails
//
// # Thread Safety
//
// The returned DB instance is thread-safe and can be used
// concurrently from multiple goroutines.
//
// # Performance Characteristics
//
// Startup Time:
//   - In-memory: <10ms (instant)
//   - Persistent (empty): ~50-100ms (directory creation)
//   - Persistent (existing): ~100-500ms (BadgerDB recovery)
//   - With large database: ~1-5s (index rebuilding)
//
// Memory Usage:
//   - Minimum: ~50MB (base overhead)
//   - Per node: ~1KB (without embedding)
//   - Per embedding: dimensions × 4 bytes (1024 dims = 4KB)
//   - 100K nodes with embeddings: ~500MB
//
// Disk Usage (Persistent):
//   - Metadata: ~10MB base
//   - Per node: ~0.5-2KB (compressed)
//   - Badger value log: Grows with data
//   - Recommend 10x data size for value log
//
// Example (Basic Usage):
//
//	// Open persistent database
//	db, err := nornicdb.Open("./mydata", nil)
//	if err != nil {
//		log.Fatalf("Failed to open database: %v", err)
//	}
//	defer db.Close()
//
//	// Database is ready
//	fmt.Println("Database opened successfully")
//
//	// Create a node
//	node, _ := db.CreateNode(context.Background(), []string{"Concept"}, map[string]any{"content": "Important fact"})
//	fmt.Printf("Created node: %s\n", node.ID)
//
// Example (Production Setup):
//
//	// Production configuration
//	config := nornicdb.DefaultConfig()
//	config.DataDir = "/var/lib/nornicdb"
//	config.DecayEnabled = true
//	config.DecayInterval = 30 * time.Minute
//	config.VisibilityThreshold = 0.01 // Archive at 1%
//	config.AutoLinksEnabled = true
//	config.AutoLinksSimilarityThreshold = 0.85
//
//	db, err := nornicdb.Open("/var/lib/nornicdb", config)
//	if err != nil {
//		log.Fatalf("Failed to open database: %v", err)
//	}
//	defer db.Close()
//
//	// Set up periodic maintenance
//	go func() {
//		ticker := time.NewTicker(1 * time.Hour)
//		for range ticker.C {
//			stats, err := db.Stats(context.Background())
//			if err != nil {
//				log.Printf("Maintenance statistics unavailable: %v", err)
//				continue
//			}
//			log.Printf("Nodes: %d, Edges: %d, Memory: %d MB",
//				stats.NodeCount, stats.EdgeCount, stats.MemoryUsageMB)
//		}
//	}()
//
// Example (Development/Testing):
//
//	// In-memory database for tests
//	db, err := nornicdb.Open("", nil) // Empty string = in-memory
//	if err != nil {
//		t.Fatal(err)
//	}
//	defer db.Close()
//
//	// Fast, no disk I/O
//	// Data lost when db.Close() or process exits
//
//	// Disable decay for predictable tests
//	config := nornicdb.DefaultConfig()
//	config.DecayEnabled = false
//	db, err = nornicdb.Open("", config)
//
// Example (Multiple Databases):
//
//	// Open multiple databases for different purposes
//	userDB, err := nornicdb.Open("/data/users", nil)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer userDB.Close()
//
//	docsDB, err := nornicdb.Open("/data/documents", nil)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer docsDB.Close()
//
//	// Each database is independent
//	// No data sharing between them
//
// Example (Custom Embeddings):
//
//	// Configure for OpenAI embeddings
//	config := nornicdb.DefaultConfig()
//	config.EmbeddingProvider = "openai"
//	config.EmbeddingAPIURL = "https://api.openai.com/v1"
//	config.EmbeddingModel = "text-embedding-3-large"
//	config.EmbeddingDimensions = 3072
//
//	db, err := nornicdb.Open("./data", config)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Note: NornicDB expects pre-computed embeddings
//	// The config documents what embeddings you're using
//	// Actual embedding computation done by the application
//
// Example (Disaster Recovery):
//
//	// Open database with recovery
//	db, err := nornicdb.Open("/data/backup", nil)
//	if err != nil {
//		log.Printf("Failed to open primary: %v", err)
//		// Try backup location
//		db, err = nornicdb.Open("/data/backup-secondary", nil)
//		if err != nil {
//			log.Fatal("All database locations failed")
//		}
//	}
//	defer db.Close()
//
//	// Database recovered
//	fmt.Println("Database opened successfully")
//
// Example (Enumerating Existing Data):
//
//	db, err := nornicdb.Open("/data/existing", nil)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer db.Close()
//	for offset := 0; ; offset += 1000 {
//		nodes, err := db.ListNodes(context.Background(), "", 1000, offset)
//		if err != nil {
//			log.Fatal(err)
//		}
//		if len(nodes) == 0 {
//			break
//		}
//		for _, node := range nodes {
//			fmt.Println(node.ID, node.Labels)
//		}
//	}
//
// # Error Handling
//
// Common errors and solutions:
//
// Permission Denied:
//   - Ensure directory is writable
//   - Check SELinux/AppArmor policies
//   - Run with appropriate user permissions
//
// Directory Not Found:
//   - Parent directory must exist
//   - Function creates final directory only
//   - Create parent: os.MkdirAll(filepath.Dir(dataDir), 0755)
//
// Database Locked:
//   - Another process has the database open
//   - BadgerDB uses file locks
//   - Close other instances or use different directory
//
// Corruption:
//   - BadgerDB detected corruption
//   - Restore from backup
//   - Or use badger.DB.Verify() to check integrity
//
// Out of Disk Space:
//   - Free up disk space
//   - Or use in-memory mode
//   - Check value log size (can grow large)
//
// # ELI12 Explanation
//
// Think of Open() like opening a library:
//
// When you open a library:
//  1. **Check if it exists**: If the building (dataDir) doesn't exist, we build it
//  2. **Unlock the doors**: Open the storage system (BadgerDB)
//  3. **Set up the catalog**: Initialize the search system
//  4. **Hire the librarian**: Start the decay manager to organize old books
//  5. **Connect related books**: Set up the inference engine to find relationships
//
// Two types of libraries:
//   - **Real building** (dataDir provided): Books stored on shelves, survive overnight
//   - **Pop-up library** (no dataDir): Books on temporary tables, packed away at night
//
// After opening, the library is ready:
//   - You can add books (Create nodes)
//   - Search for books (Search queries)
//   - Find related books (Relationship inference)
//   - Old books fade from view (Knowledge-layer decay policies)
//
// Important:
//   - Only one person can have the keys (file lock)
//   - Must close the library when done (db.Close())
//   - Multiple libraries can exist in different locations
//
// The library staff (background goroutines) work automatically:
//   - Decay manager reorganizes books periodically
//   - Inference engine finds connections between books
//   - Search system keeps the catalog updated
//
// You just add books and search - the rest happens automatically!
func Open(dataDir string, config *Config) (*DB, error) {
	return open(dataDir, config, nil)
}

// OpenWithReplication opens a database with caller-supplied cluster settings.
// Use replication.DefaultConfig as the starting point and set the node ID,
// mode, and peer settings before opening. An empty cluster DataDir places
// the replication journal under dataDir. The server TLS policy takes
// precedence when it is enabled.
func OpenWithReplication(dataDir string, config *Config, clusterConfig replication.Config) (*DB, error) {
	return open(dataDir, config, &clusterConfig)
}

func open(dataDir string, config *Config, clusterConfig *replication.Config) (opened *DB, openErr error) {
	if config == nil {
		config = DefaultConfig()
	}
	// Opening one store must not change the caller's default for a later store.
	resolved := *config
	config = &resolved
	if name := config.Database.DefaultDatabase; name != "" {
		if err := storage.ValidateDatabaseNamespace(name); err != nil {
			return nil, err
		}
	}
	// Resolve and check persisted write authority before touching the graph.
	cluster := resolveClusterStartup(dataDir, clusterConfig)
	if _, err := replication.ResolveLocalHARole(dataDir, cluster.replication); err != nil {
		return nil, err
	}
	if cluster.replication != nil && cluster.mode == replication.ModeHAStandby {
		cluster.replication.HAStandby.RoleStateDir = dataDir
	}
	// A replacement can be interrupted before the destination even exists.
	// Never provision keys or open an empty database in that interval.
	if err := checkRecoveryIntent(dataDir); err != nil {
		return nil, err
	}
	if err := resolveStorageEncryptionPolicy(dataDir, config); err != nil {
		return nil, err
	}
	if err := config.Database.ValidateBackupEncryption(); err != nil {
		return nil, err
	}
	if err := config.Database.ValidateRecoverySnapshotEncryption(); err != nil {
		return nil, err
	}
	recoveryCtx := context.Background()
	needsHistoricalRecoveryBaseline := false
	var durabilityKey []byte
	if dataDir != "" && config.Database.EncryptionEnabled {
		// Resolve the installation key before inspecting a possibly encrypted
		// WAL. Unsupported or unauthenticatable frames must fail before the
		// Badger store can be opened or upgraded.
		var err error
		durabilityKey, err = InitializeStorageEncryption(dataDir, config)
		if err != nil {
			return nil, err
		}
		config.Database.EncryptionSuite, err = storage.EnsureBadgerEncryptionSuite(dataDir, config.Database.EncryptionSuite, durabilityKey)
		if err != nil {
			return nil, err
		}
		// Check the existing registry read-only before opening Badger or touching
		// WAL/snapshot artifacts. A wrong external key must not mutate a store.
		if _, statErr := os.Stat(filepath.Join(dataDir, "KEYREGISTRY")); statErr == nil {
			if err := storage.VerifyBadgerEncryptionKey(dataDir, durabilityKey); err != nil {
				return nil, err
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return nil, statErr
		}
	}
	// Refuse an unsupported WAL before opening or migrating the Badger store.
	// Otherwise a failed startup can advance the storage version while leaving
	// the old WAL unreadable by the new binary.
	if info, statErr := os.Stat(dataDir); dataDir != "" && statErr == nil && info.IsDir() {
		walDir := filepath.Join(dataDir, "wal")
		var err error
		if len(durabilityKey) != 0 {
			// A crash between file conversions can leave plain and encrypted
			// segments together. Validate each file without changing it before
			// the Badger startup migration is allowed to advance.
			err = storage.ValidateWALFormatForEncryptionUpgrade(walDir, durabilityKey, config.Database.AllowStorageUpgrade)
		} else {
			err = storage.ValidateWALFormat(walDir, storage.WALValidateCurrent)
			if err != nil && config.Database.AllowStorageUpgrade && errors.Is(err, storage.ErrWALUnsupportedVersion) {
				err = storage.ValidateWALFormat(walDir, storage.WALValidateV4Upgrade)
				needsHistoricalRecoveryBaseline = err == nil
			}
		}
		if err != nil {
			return nil, localizedError(localization.NornicDBCoreWALInitializeFailed(err), err)
		}
		// A newly-created empty directory has no historical schema to
		// preserve. Existing Badger or recovery artifacts require a fresh
		// schema-capable baseline before traffic if their snapshot is old.
		_, manifestErr := os.Stat(filepath.Join(dataDir, "MANIFEST"))
		if !needsHistoricalRecoveryBaseline && (manifestErr == nil || hasRecoverableArtifacts(recoveryCtx, dataDir, durabilityKey)) {
			needsHistoricalRecoveryBaseline, err = needsSchemaRecoveryBaseline(recoveryCtx, dataDir, durabilityKey)
			if err != nil {
				return nil, fmt.Errorf("inspect schema recovery baseline: %w", err)
			}
		}
	}
	// An authorized migration must persist its guard before the first
	// storage change. An ordinary open may just be missing a snapshot.
	if needsHistoricalRecoveryBaseline && config.Database.AllowStorageUpgrade && hasLegacyRecoverySource(recoveryCtx, dataDir, durabilityKey) {
		if err := markHistoricalRecoveryBaselinePending(dataDir); err != nil {
			return nil, err
		}
	}
	historicalBaselinePending := false
	if info, statErr := os.Stat(dataDir); dataDir != "" && statErr == nil && info.IsDir() {
		var err error
		historicalBaselinePending, err = historicalRecoveryBaselineIsPending(dataDir)
		if err != nil {
			return nil, err
		}
	}
	intervalMS, rearmMS := config.Memory.RecoveryIntervalMS, config.Memory.RecoveryRearmMS
	// Literal embedded configurations predate these fields. The all-zero pair
	// means omitted here; explicit zero in YAML or environment fails parsing.
	if intervalMS == 0 && rearmMS == 0 {
		intervalMS, rearmMS = nornicConfig.DefaultMemoryRecoveryIntervalMS, nornicConfig.DefaultMemoryRecoveryRearmMS
	}
	if err := nornicConfig.ValidateMemoryRecoveryTimings(intervalMS, rearmMS); err != nil {
		return nil, err
	}
	if cluster.replication != nil && config.Server.TLSPolicy.Active() {
		cluster.replication.TLS.Policy = config.Server.TLSPolicy
		if !cluster.replication.TLS.Enabled {
			return nil, errors.New("replication TLS policy requires cluster TLS")
		}
	}
	if err := prepareReplicationWALWithKey(cluster.replicationWALDir, config.Database.AllowStorageUpgrade, string(cluster.mode), durabilityKey); err != nil {
		return nil, localizedError(localization.NornicDBCoreReplicationStorageAdapterCreateFailed(err), err)
	}
	config.Database.DataDir = dataDir
	// Defensive defaults for the per-DB search-index master switches.
	// Two distinct cases to handle correctly:
	//
	//   1. Caller built &Config{...} literally without going through
	//      DefaultConfig/LoadFromEnv → all four Search* fields are zero
	//      (false / ""). Naively defaulting both enabled+warming would
	//      silently disable search for legacy callers; naively defaulting
	//      only warming would leave enabled=false (the same regression).
	//      Disambiguator: if EVERY Search* field is at its zero value,
	//      the caller didn't touch any of them → apply safe defaults.
	//
	//   2. Caller deliberately set SearchBM25Enabled=false (or
	//      SearchVectorEnabled=false) and left the warming string empty.
	//      Their explicit `false` MUST win. We only fill in an empty
	//      warming value here, never override an explicit `enabled`.
	//
	// Distinguishing the two cases by "are all four fields zero" lets
	// callers pick whichever mix they want without surprise.
	allUnset := !config.Memory.SearchBM25Enabled && config.Memory.SearchBM25Warming == "" &&
		!config.Memory.SearchVectorEnabled && config.Memory.SearchVectorWarming == ""
	if allUnset {
		config.Memory.SearchBM25Enabled = true
		config.Memory.SearchVectorEnabled = true
	}
	if config.Memory.SearchBM25Warming == "" {
		config.Memory.SearchBM25Warming = "startup"
	}
	if config.Memory.SearchVectorWarming == "" {
		config.Memory.SearchVectorWarming = "startup"
	}

	db := &DB{
		config:  config,
		cluster: &cluster,
	}
	db.remoteCredentialKey, db.remoteCredentialKeySource = config.RemoteCredentialEncryptionKey()
	// Every construction failure enters the same retirement owner as Close.
	// Register each acquired component before the next fallible start site.
	defer func() {
		if openErr != nil {
			openErr = compose.Outcomes(openErr, db.Close())
		}
	}()

	if limit := config.Memory.ApplicationSoftMax; limit > 0 {
		headroom := max(int64(128<<20), limit/10)
		db.memoryPolicy = memory.NewPolicy(limit, headroom, 2*time.Second, memory.CgroupSample, time.Now,
			memory.WithRecoveryTimings(time.Duration(intervalMS)*time.Millisecond,
				time.Duration(rearmMS)*time.Millisecond))
	}

	selectedDefaultDBName := config.Database.DefaultDatabase
	if selectedDefaultDBName == "" {
		selectedDefaultDBName = "nornic"
	}

	// Initialize storage - use BadgerEngine for persistence, MemoryEngine for testing
	if dataDir != "" {
		// Configure BadgerDB based on memory mode
		// HighPerformance uses ~1GB RAM, LowMemory uses ~50MB
		badgerOpts, walConfig := resolveDurabilityOptions(dataDir, config)
		// The WAL writes under the record policy of this server's cluster mode
		// (NOR-412).
		walConfig.RecordPolicy = cluster.walRecordPolicy()
		catalogUpgrade, err := multidb.NewCatalogUpgradeV4("system", db.remoteCredentialKey)
		if err != nil {
			return nil, err
		}
		badgerOpts.CatalogUpgradeV4 = catalogUpgrade
		badgerOpts.MemoryPolicy = db.memoryPolicy
		if config.Database.EncryptionEnabled {
			encryptionKey := durabilityKey
			badgerOpts.EncryptionKey = encryptionKey
			badgerOpts.EncryptionSuite = config.Database.EncryptionSuite
			// The same installation key is independently domain-separated by the
			// durability codecs. Never create a plaintext WAL for an encrypted DB.
			walConfig.EncryptionKey = encryptionKey
			db.isolatedStoreEncryptionKey = encryptionKey
			db.encryptionEnabled = true
			provider := strings.ToLower(strings.TrimSpace(config.Database.EncryptionProvider))
			if provider == "" {
				provider = "password"
			}
			cipher := config.Database.EncryptionSuite
			if cipher == "" {
				cipher = storage.BadgerEncryptionAES256
			}
			fmt.Printf("🔒 Database encryption enabled (%s/%s)\n", cipher, provider)
		}

		if needsHistoricalRecoveryBaseline && !historicalBaselinePending && badgerOpts.AllowStorageUpgrade {
			badgerOpts.BeforeStorageUpgrade = func() error {
				historicalBaselinePending = true
				return markHistoricalRecoveryBaselinePending(dataDir)
			}
		}
		var badgerEngine *storage.BadgerEngine
		if err = checkRecoveryPrimary(db.work.Context(), dataDir, durabilityKey, false); err == nil {
			badgerEngine, err = storage.NewBadgerEngineWithOptions(badgerOpts)
			if err == nil {
				badgerEngine, err = checkPriorSnapshotFailure(db.work.Context(), dataDir, badgerEngine)
			}

		} else if !errors.Is(err, errDamagedManifest) {
			return nil, err
		}
		if err != nil {
			// A historical WAL can omit acknowledged entity images. Until the
			// upgraded store has published a current snapshot, rebuilding from
			// that old snapshot and WAL could silently lose acknowledged data.
			if historicalBaselinePending {
				cause := fmt.Errorf("persistent store cannot be rebuilt while its post-upgrade recovery baseline is pending: %w", err)
				if !looksLikeCorruption(err) || errors.Is(err, os.ErrPermission) {
					return nil, cause
				}
				return nil, recoveryUnavailable(inspectRecoveryStatus(dataDir), fmt.Errorf("%w. Preserve the original directory and restore a complete verified backup into a separate directory before retrying the upgrade", cause))
			}
			// Auto-recover (Neo4j-style): if the primary store can't open due to corruption,
			// rebuild a fresh Badger store from snapshot + WAL replay, preserving the old
			// directory for forensics.
			if shouldRecoverBadgerOpen(db.work.Context(), dataDir, durabilityKey, err, false) {
				if config.Database.EncryptionEnabled {
					// The registry key was checked read-only before Badger opened.
					// Complete any older WAL/snapshot conversion before authenticated
					// recovery preflight; an invalid frame stops without moving data.
					if migrateErr := migrateEncryptedDurabilityArtifacts(db.work.Context(), dataDir, cluster.replicationWALDir, durabilityKey); migrateErr != nil {
						return nil, fmt.Errorf("validate encrypted recovery artifacts: %w", migrateErr)
					}
				}
				if schemaErr := requireRecoverySchemaSource(db.work.Context(), dataDir, durabilityKey); schemaErr != nil {
					return nil, errors.Join(err, fmt.Errorf("persistent store cannot be rebuilt without complete schema recovery: %w", schemaErr))
				}
				log.Printf("🔧 Auto-recover setting: enabled=%t env(NORNICDB_AUTO_RECOVER_ON_CORRUPTION)=%q", autoRecoverOnCorruptionEnabled(), os.Getenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION"))
				log.Printf("⚠️  Persistent store open failed: %v; attempting auto-recovery from snapshots + WAL (dataDir=%s)", err, dataDir)
				recovered, backupDir, recErr := recoverBadgerFromSnapshotAndWAL(db.work.Context(), dataDir, badgerOpts)
				if recErr != nil {
					return nil, fmt.Errorf("failed to open persistent storage: %v (auto-recovery failed: %w)", err, recErr)
				}
				log.Printf("✅ Auto-recovery succeeded; preserved old data dir at %s", backupDir)
				badgerEngine = recovered
			} else {
				log.Printf("🔧 Auto-recover skipped: enabled=%t env(NORNICDB_AUTO_RECOVER_ON_CORRUPTION)=%q corruption_suspected=%t encryption_enabled=%t",
					autoRecoverOnCorruptionEnabled(), os.Getenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION"), looksLikeCorruption(err), config.Database.EncryptionEnabled)
				return nil, localizedError(localization.NornicDBCorePersistentStorageOpenFailed(err), err)
			}
		}
		db.baseStorage = badgerEngine
		if db.encryptionEnabled {
			if err := migrateEncryptedDurabilityArtifacts(db.work.Context(), dataDir, cluster.replicationWALDir, durabilityKey); err != nil {
				return nil, fmt.Errorf("upgrade encrypted recovery artifacts: %w", err)
			}
		}
		if err := db.upgradeRelationshipSnapshots(config.Database.AllowStorageUpgrade, nil); err != nil {
			return nil, fmt.Errorf("upgrading search snapshots: %w", err)
		}
		db.lifecycleManager = attachStorageLifecycle(config, badgerEngine)

		if config.Compliance.RetentionEnabled {
			rm := retention.NewManager()
			rm.SetAutoDelete(config.Compliance.RetentionAutoDelete)
			defaultArchivePath := filepath.Join(dataDir, "archive")
			rm.SetDefaultArchivePath(defaultArchivePath)
			policiesPath := db.retentionPoliciesPath()
			if _, err := os.Stat(policiesPath); err == nil {
				if loadErr := rm.LoadPolicies(policiesPath); loadErr != nil {
					log.Printf("⚠️  Failed to load retention policies: %v", loadErr)
				}
			}

			if config.Retention.DefaultPolicies {
				for _, policy := range retention.DefaultPolicies() {
					if err := rm.AddPolicy(policy); err != nil && !errors.Is(err, retention.ErrAlreadyExists) {
						log.Printf("⚠️  Failed to add default retention policy %s: %v", policy.ID, err)
					}
				}
			}

			for _, policyConfig := range config.Retention.Policies {
				active := true
				if policyConfig.Active != nil {
					active = *policyConfig.Active
				}

				policy := &retention.Policy{
					ID:                   policyConfig.ID,
					Name:                 policyConfig.Name,
					Category:             retention.DataCategory(policyConfig.Category),
					ArchiveBeforeDelete:  policyConfig.ArchiveBeforeDelete,
					ArchivePath:          policyConfig.ArchivePath,
					ComplianceFrameworks: append([]string(nil), policyConfig.ComplianceFrameworks...),
					Description:          policyConfig.Description,
					Active:               active,
				}
				if policyConfig.Indefinite {
					policy.RetentionPeriod = retention.RetentionPeriod{Indefinite: true}
				} else {
					policy.RetentionPeriod = retention.RetentionPeriod{
						Duration: time.Duration(policyConfig.RetentionDays) * 24 * time.Hour,
					}
				}
				if err := rm.AddPolicy(policy); err != nil && !errors.Is(err, retention.ErrAlreadyExists) {
					log.Printf("⚠️  Failed to add retention policy %s: %v", policyConfig.ID, err)
				}
			}

			if len(rm.ListPolicies()) == 0 && config.Compliance.RetentionPolicyDays > 0 {
				defaultPolicy := &retention.Policy{
					ID:       "config-default",
					Name:     "Default Retention Policy (from config)",
					Category: retention.CategoryUser,
					RetentionPeriod: retention.RetentionPeriod{
						Duration: time.Duration(config.Compliance.RetentionPolicyDays) * 24 * time.Hour,
					},
					ArchiveBeforeDelete: !config.Compliance.RetentionAutoDelete,
					ArchivePath:         defaultArchivePath,
					Active:              true,
				}
				if err := rm.AddPolicy(defaultPolicy); err != nil {
					log.Printf("⚠️  Failed to add default retention policy: %v", err)
				}
			}

			rm.SetDeleteCallback(func(ctx context.Context, record *retention.DataRecord) error {
				if err := db.storage.DeleteNode(ctx, storage.NodeID(record.ID)); err != nil {
					return err
				}
				return db.retentionAuditOutcome("RETENTION_DELETE", record.ID, string(record.Category))
			})
			rm.SetArchiveCallback(func(ctx context.Context, record *retention.DataRecord, archivePath string) error {
				node, err := db.storage.GetNode(ctx, storage.NodeID(record.ID))
				if err != nil {
					return err
				}
				data, err := valueconvert.PropertyJSON.Marshal(node)
				if err != nil {
					return err
				}
				if err := os.MkdirAll(archivePath, 0755); err != nil {
					return err
				}
				archiveFile := filepath.Join(archivePath, record.ID+".json")
				if err := os.WriteFile(archiveFile, data, 0644); err != nil {
					return err
				}
				return db.retentionAuditOutcome("RETENTION_ARCHIVE", record.ID, string(record.Category))
			})

			db.retentionManager = rm
			log.Printf("📋 Retention manager enabled (%d policies loaded)", len(rm.ListPolicies()))
		}

		// Initialize WAL for durability (uses batch sync mode by default for better performance)
		wal, err := storage.NewWAL(walConfig.Dir, walConfig)
		if err != nil {
			return nil, localizedError(localization.NornicDBCoreWALInitializeFailed(err), err)
		}
		db.wal = wal

		// Wrap storage with WAL for durability
		walEngine := storage.NewWALEngine(badgerEngine, wal)
		db.baseStorage = walEngine

		// A database's change-capture mode (its txLogEnrichment option) is a
		// persisted catalog option, and a commit the journal holds is applied
		// here in its database's mode. Load the persisted modes before the
		// replay: the server creates the database manager, which loads this same
		// catalog record, only after Open returns.
		if err := multidb.LoadChangeCaptureModes(context.Background(), badgerEngine, "system"); err != nil {
			return nil, fmt.Errorf("failed to load database change-capture modes: %w", err)
		}

		// Replay accepted semantic transactions and buffered ACKs before traffic.
		// Semantic records can precede physical publication in either mode.
		restore, err := readNativeRestore(dataDir)
		if err != nil {
			return nil, err
		}
		replayAccepted := func() (int, error) {
			recovered, recErr := storage.RecoverBufferedCommitsAtOpenAfter(badgerEngine, wal, restore)
			if recErr != nil {
				return 0, fmt.Errorf("failed to replay accepted commits from WAL: %w", recErr)
			}
			return recovered, nil
		}
		recoveredCommits, recErr := replayAccepted()
		if recErr != nil && errors.Is(recErr, storage.ErrMissingLiveEntityBody) {
			if historicalBaselinePending {
				cause := fmt.Errorf("persistent store cannot be rebuilt while its post-upgrade recovery baseline is pending: %w", recErr)
				return nil, recoveryUnavailable(inspectRecoveryStatus(dataDir), fmt.Errorf("%w. Preserve the original directory and restore a complete verified backup into a separate directory before retrying the upgrade", cause))
			}
			if !autoRecoverOnCorruptionEnabled() || !hasRecoverableArtifacts(db.work.Context(), dataDir, durabilityKey) || errors.Is(recErr, os.ErrPermission) {
				return nil, recErr
			}
			if schemaErr := requireRecoverySchemaSource(db.work.Context(), dataDir, durabilityKey); schemaErr != nil {
				return nil, errors.Join(recErr, fmt.Errorf("persistent store cannot be rebuilt without complete schema recovery: %w", schemaErr))
			}
			// The recovery owner moves dataDir; release the open Badger and WAL
			// handles after authenticating the recovery source and before moving it.
			if closeErr := walEngine.Close(); closeErr != nil {
				return nil, errors.Join(recErr, fmt.Errorf("close storage before recovery: %w", closeErr))
			}
			db.baseStorage = nil
			db.wal = nil
			log.Printf("🔧 Auto-recover setting: enabled=%t env(NORNICDB_AUTO_RECOVER_ON_CORRUPTION)=%q", autoRecoverOnCorruptionEnabled(), os.Getenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION"))
			log.Printf("⚠️  Persistent store replay failed: %v; attempting auto-recovery from snapshots + WAL (dataDir=%s)", recErr, dataDir)
			recoveredEngine, backupDir, recoveryErr := recoverBadgerFromSnapshotAndWAL(db.work.Context(), dataDir, badgerOpts)
			if recoveryErr != nil {
				return nil, fmt.Errorf("%v (auto-recovery failed: %w)", recErr, recoveryErr)
			}
			log.Printf("✅ Auto-recovery succeeded; preserved old data dir at %s", backupDir)
			badgerEngine = recoveredEngine
			db.baseStorage = badgerEngine
			db.lifecycleManager = attachStorageLifecycle(config, badgerEngine)
			wal, err = storage.NewWAL(walConfig.Dir, walConfig)
			if err != nil {
				return nil, localizedError(localization.NornicDBCoreWALInitializeFailed(err), err)
			}
			db.wal = wal
			walEngine = storage.NewWALEngine(badgerEngine, wal)
			db.baseStorage = walEngine
			restore, err = readNativeRestore(dataDir)
			if err != nil {
				return nil, err
			}
			if err := multidb.LoadChangeCaptureModes(context.Background(), badgerEngine, "system"); err != nil {
				return nil, fmt.Errorf("failed to load database change-capture modes: %w", err)
			}
			recoveredCommits, recErr = replayAccepted()
		}
		if recErr != nil {
			return nil, recErr
		}
		if recoveredCommits > 0 {
			fmt.Printf("♻️  Recovered %d accepted commits from the WAL\n", recoveredCommits)
		}

		// Replayed commits carry their admitted capture decision. Settle the
		// final recovered catalog for new statements before exposing the DB.
		if err := multidb.LoadChangeCaptureModes(context.Background(), badgerEngine, "system"); err != nil {
			return nil, fmt.Errorf("failed to load recovered database change-capture modes: %w", err)
		}
		if err := completeHistoricalRecoveryBaseline(db.work.Context(), dataDir, walEngine, needsHistoricalRecoveryBaseline); err != nil {
			return nil, fmt.Errorf("failed to publish post-upgrade recovery baseline: %w", err)
		}

		// Enable auto-compaction to prevent unbounded WAL growth
		// This creates periodic snapshots and truncates the WAL
		if config.Database.WALAutoCompactionEnabled {
			snapshotDir := dataDir + "/snapshots"
			if err := walEngine.EnableAutoCompaction(snapshotDir); err != nil {
				fmt.Printf("⚠️  WAL auto-compaction failed to enable: %v\n", err)
			} else {
				fmt.Printf("🗜️  WAL auto-compaction enabled (checks every %v whether a snapshot is due)\n", walConfig.SnapshotInterval)
			}
		} else {
			fmt.Printf("🛑 WAL auto-compaction disabled (manual snapshots required)\n")
		}

		// Writes flow straight to the WAL+Badger stack. When async writes are
		// enabled, the async timing knob (AsyncFlushInterval) drives the WAL
		// batch-sync interval at the durability layer instead of a
		// write-behind cache above it.
		var baseStorage storage.Engine
		baseStorage = walEngine
		if config.Database.AsyncWritesEnabled && !config.Database.StrictDurability {
			fmt.Printf("📂 Using persistent storage at %s (WAL batch sync: %v, async timing: %v, node cache: %d, edge cache: %d)\n",
				dataDir, walConfig.BatchSyncInterval, config.Database.AsyncFlushInterval, config.Database.AsyncMaxNodeCacheSize, config.Database.AsyncMaxEdgeCacheSize)
		} else {
			fmt.Printf("📂 Using persistent storage at %s (WAL enabled, batch sync: %v)\n", dataDir, walConfig.BatchSyncInterval)
		}
		// One greppable line that says exactly which commit path writes take:
		// the write-behind buffer ACKs in memory and replays in the
		// background, durable sync commits go straight to Badger. This is the
		// line to check when a benchmark run isn't showing the write-behind
		// speedup — if it says OFF, the async-writes option never reached the
		// engine (PR #1043 retest part 3 diagnosis).
		if badgerOpts.WriteBehind {
			fmt.Printf("⚡ Write-behind buffer: ON (auto-sizing, flush interval %v)\n", badgerOpts.WriteBehindInterval)
		} else {
			fmt.Printf("⚡ Write-behind buffer: OFF (durable synchronous commits)\n")
		}

		// Track the underlying storage chain so Close() can release Badger directory locks.
		db.baseStorage = baseStorage

		// Optionally wrap base storage with replication.
		//
		// This uses the existing pkg/replication cluster protocol transport (port 7688)
		// and routes ALL writes through a Replicator, while reads remain local.
		baseStorage, err = db.maybeEnableReplication(baseStorage)
		if err != nil {
			return nil, err
		}

		// Resolve the physical owner before building any default-scoped services.
		defaultEngine, err := db.openDefaultEngine(baseStorage, selectedDefaultDBName)
		if err != nil {
			return nil, err
		}
		db.storage = storage.NewNamespacedEngine(defaultEngine, selectedDefaultDBName)
		if config.Memory.DecayEnabled {
			if err := maybeBootstrapDefaultKnowledgePolicy(db.LifetimeContext(), defaultEngine, selectedDefaultDBName); err != nil {
				return nil, err
			}
		}
		fmt.Printf("📦 Wrapped storage with namespace '%s' (all operations are namespaced)\n", selectedDefaultDBName)
	} else {
		// The in-memory store opens with the same engine-wide policy as a
		// persistent one (resolveEngineOptions).
		memoryEngine, err := storage.NewMemoryEngineWithOptions(storage.BadgerOptions{EngineOptions: resolveEngineOptions(config), Logger: config.Logger})
		if err != nil {
			return nil, err
		}
		var baseStorage storage.Engine = memoryEngine
		fmt.Println("⚠️  Using in-memory storage (data will not persist)")

		// Track the underlying storage chain so Close() can cleanly shut down goroutines/locks.
		db.baseStorage = baseStorage

		// Optionally wrap base storage with replication.
		replicated, err := db.maybeEnableReplication(baseStorage)
		if err != nil {
			return nil, err
		}
		baseStorage = replicated

		// Wrap in-memory storage with NamespacedEngine for consistency
		// Use the same resolved config snapshot as the other startup components.
		db.storage = storage.NewNamespacedEngine(baseStorage, selectedDefaultDBName)
		if config.Memory.DecayEnabled {
			if err := maybeBootstrapDefaultKnowledgePolicy(db.LifetimeContext(), baseStorage, selectedDefaultDBName); err != nil {
				return nil, err
			}
		}
		fmt.Printf("📦 Wrapped in-memory storage with namespace '%s' (all operations are namespaced)\n", selectedDefaultDBName)
	}
	// How long change data capture events are kept (#937).
	if capture, ok := storage.ChangeCaptureOf(db.baseStorage); ok {
		capture.SetChangeRetention(config.Database.ChangeRetention)
	}

	// Initialize Cypher executor
	db.cypherExecutor = cypher.NewStorageExecutor(db.storage)
	db.cypherExecutor.QueryEmbedderBinding().SetLifetime(db.beginProviderUse)
	db.cypherExecutor.QueryEmbedderBinding().SetDatabaseEmbedder(db.databaseQueryEmbedder)
	db.cypherExecutor.QueryEmbedderBinding().SetAutomaticEmbedding(db)
	// The base executor is shared by every embedded caller of DB.Cypher /
	// ExecuteCypher: a statement must never leave it inside a transaction.
	// Embedded callers that want explicit transactions create their own
	// session executor (cypher.NewStorageExecutor(db.GetStorage())).
	db.cypherExecutor.SetSharedExecutor(true)

	// Configure executor with embedding dimensions for vector index creation
	if config.Memory.EmbeddingDimensions > 0 {
		db.cypherExecutor.SetDefaultEmbeddingDimensions(config.Memory.EmbeddingDimensions)
	}

	// Load function plugins from configured directory
	// Heimdall plugins will be loaded later by the server after Heimdall is initialized
	if db.config.Server.PluginsDir != "" {
		if err := LoadPluginsFromDir(context.Background(), db.config.Server.PluginsDir, nil); err != nil {
			fmt.Printf("⚠️  Plugin loading warning: %v\n", err)
		}
	}
	if db.config.Server.StemmerPluginsDir != "" {
		diagnostics, err := stemmer.LoadDirBestEffort(db.config.Server.StemmerPluginsDir)
		if err != nil {
			return nil, fmt.Errorf("loading stemmer plugins: %w", err)
		}
		for _, diagnostic := range diagnostics {
			fmt.Printf("⚠️  Stemmer plugin quarantined: %v\n", diagnostic)
		}
		selectedStemmer := stemmer.NormalizeSelection(db.config.Memory.SearchBM25Stemmer)
		if selectedStemmer != stemmer.NoneID {
			if _, ok := stemmer.Lookup(selectedStemmer); !ok {
				return nil, fmt.Errorf("configured stemmer %q is unavailable after loading plugins", selectedStemmer)
			}
		}
	}

	// Wire up plugin function lookup and listing for Cypher executor
	cypher.PluginFunctionList = pluginFunctionInfos
	// Author: Codex NOR-184 lane. Only admitted callables reach query dispatch.
	cypher.PluginFunctionLookup = func(name string) (*cypher.PluginFunctionHandler, bool) {
		fn, found := GetPluginFunction(name)
		if !found {
			return nil, false
		}
		return fn.Handler, true
	}

	// Configure parallel execution
	parallelCfg := cypher.ParallelConfig{
		Enabled:      true,
		MaxWorkers:   0,
		MinBatchSize: 1000,
	}
	// If MaxWorkers is 0, the parallel package will use runtime.NumCPU()
	cypher.SetParallelConfig(parallelCfg)

	// Gate the pending-embed index at the storage layer. When embeddings are
	// globally disabled nobody consumes the marker, so writing it is pure
	// write amplification on every CreateNode/UpsertNode. Thread the flag
	// down to the engine once at startup.
	if be := unwrapToBadgerEngine(db.baseStorage); be != nil {
		configureEmbeddingStore(be, config)
	}

	// Initialize knowledge-layer decay: wire scorer into BadgerEngine read paths.
	// The flusher is created here but started later (after buildCtx is initialized).
	if config.Memory.DecayEnabled {
		if be := unwrapToBadgerEngine(db.storage); be != nil {
			be.SetDecayEnabled(true)
			defaultDBName := db.defaultDatabaseName()

			// Record startup reconcile pass so operators see the init-time
			// schema sweep in the counter. We read the metrics handle via
			// the global ref so late-initialised observability (common when
			// Provider.New runs AFTER nornicdb.Open in main.go) still
			// captures the startup fire on the next scrape.
			if kp := observability.GetKnowledgePolicyMetrics(); kp != nil {
				kp.IncReconcile("startup", defaultDBName)
			}

			be.GetSchemaForNamespace(defaultDBName).SetKnowledgePolicyChangedHook(func() {
				// Wrap schema-change reconcile in a span + counter so the
				// (usually rare) churn from DDL is visible.
				hookCtx, span := otel.Tracer("nornicdb/knowledge_policy").Start(
					context.Background(), "nornicdb.knowledge_policy.reconcile",
					trace.WithSpanKind(trace.SpanKindInternal),
				)
				defer span.End()
				if kp := observability.GetKnowledgePolicyMetrics(); kp != nil {
					kp.IncReconcile("schema_change", defaultDBName)
				}
				changes, err := be.ReconcileDecaySuppressionWithChanges(defaultDBName)
				if err != nil || db.cypherExecutor == nil {
					return
				}
				span.SetAttributes(
					attribute.Int("changes_count", len(changes)),
					attribute.String("trigger", "schema_change"),
					attribute.String("database", defaultDBName),
				)
				for _, change := range changes {
					db.cypherExecutor.InvalidateEntityCaches(change.EntityID, change.Tokens)
				}
				_ = hookCtx
			})
			db.accessAccumulator = knowledgepolicy.NewAccessAccumulator(true, config.Memory.AccessFlushBufferSize)
			be.SetAccessAccumulator(db.accessAccumulator)
			db.accessFlusher = knowledgepolicy.NewAccessFlusher(
				db.accessAccumulator, be, config.Memory.DecayInterval,
			)
			// Metrics are resolved lazily via the global ref inside the
			// flusher; no explicit SetMetrics call needed. Same for Scorer.
			db.accessFlusher.SetPropertySuppression(
				func(namespace string) *knowledgepolicy.Scorer {
					s := be.ScorerForNamespace(namespace)
					if s != nil {
						// Database label is the namespace; metrics resolve
						// via the global ref at fire time.
						s.SetMetrics(nil, namespace)
					}
					return s
				},
				be,
				func(entityID string) { be.AddToPendingEmbeddings(storage.NodeID(entityID)) },
			)
			db.accessFlusher.SetSuppressionRecheck(func(ctx context.Context, entityID string, meta knowledgepolicy.EntityMeta) {
				// ctx is the flush cycle that observed the change: the write belongs to
				// that accepted work, not to a request or run lifetime that has ended.
				becameSuppressed, err := be.EnqueueDeindexIfSuppressed(ctx, entityID, meta.Scope == knowledgepolicy.ScopeEdge)
				if err == nil && becameSuppressed {
					// Emit deindex counter + on-access suppression record.
					if kp := observability.GetKnowledgePolicyMetrics(); kp != nil {
						kind := "node"
						if meta.Scope == knowledgepolicy.ScopeEdge {
							kind = "edge"
						}
						kp.IncDeindexEnqueued(kind, defaultDBName)
						kp.IncSuppression(kind, "on_access", defaultDBName)
					}
					if db.cypherExecutor != nil {
						tokens := append([]string(nil), meta.Labels...)
						if meta.EdgeType != "" {
							tokens = append(tokens, meta.EdgeType)
						}
						db.cypherExecutor.InvalidateEntityCaches(entityID, tokens)
					}
				}
			})
		}
	}

	// Initialize inference engine
	if config.Memory.AutoLinksEnabled {
		db.inferenceServices = make(map[string]*inference.Engine)
		// Eagerly create default DB inference for parity with prior behavior.
		if _, err := db.getOrCreateInferenceService(db.defaultDatabaseName(), db.storage); err != nil {
			return nil, localizedError(localization.NornicDBCoreInferenceInitializeFailed(err), err)
		}
	}

	// Initialize embedding worker config from main config
	embedChunkSize, embedChunkOverlap := resolveEmbedWorkerChunking(
		config.Memory.EmbeddingProvider,
		config.Memory.EmbeddingMode,
		config.EmbeddingWorker.ChunkSize,
		config.EmbeddingWorker.ChunkSizeSet,
		config.EmbeddingWorker.ChunkOverlap,
		config.EmbeddingWorker.ChunkOverlapSet,
	)
	db.loadEmbeddingPause(db.LifetimeContext())
	db.embedWorkerConfig = &EmbedWorkerConfig{
		NumWorkers:              config.EmbeddingWorker.NumWorkers,
		ScanInterval:            config.EmbeddingWorker.ScanInterval,
		BatchDelay:              config.EmbeddingWorker.BatchDelay,
		TriggerDebounceDelay:    config.EmbeddingWorker.TriggerDebounceDelay,
		MaxRetries:              config.EmbeddingWorker.MaxRetries,
		ProviderRetryBackoff:    2 * time.Second,
		ProviderRetryBackoffMax: time.Minute,
		ChunkSize:               embedChunkSize,
		ChunkOverlap:            embedChunkOverlap,
		ClusterDebounceDelay:    30 * time.Second, // Wait 30s after last embedding before k-means
		ClusterMinBatchSize:     10,               // Need at least 10 embeddings to trigger k-means
		PropertiesInclude:       config.EmbeddingWorker.PropertiesInclude,
		PropertiesExclude:       config.EmbeddingWorker.PropertiesExclude,
		IncludeLabels:           config.EmbeddingWorker.IncludeLabels,

		RelationshipPropertiesInclude: config.EmbeddingWorker.RelationshipPropertiesInclude,
		RelationshipPropertiesExclude: config.EmbeddingWorker.RelationshipPropertiesExclude,
	}

	// Initialize search service config (per-database services are created lazily).
	embeddingDims := config.Memory.EmbeddingDimensions
	if embeddingDims <= 0 {
		embeddingDims = 1024 // Default for bge-m3 / mxbai-embed-large
	}
	db.embeddingDims = embeddingDims
	db.searchMinSimilarity = config.Memory.SearchMinSimilarity
	db.searchServices = make(map[string]*dbSearchService)
	log.Printf("🔍 Search services enabled (per-database init, %d-dimension vector index)", embeddingDims)

	// Defer workers until per-database configuration is wired. The provider
	// can load independently: SetEmbedder wakes workers waiting for it.
	if config.Memory.EmbeddingEnabled && db.baseStorage != nil && db.embedWorkerConfig != nil {
		workerCfg := *db.embedWorkerConfig
		workerCfg.DeferWorkerStart = true
		db.embedQueue = db.newEmbedQueue(nil, &workerCfg)
		if db.cypherExecutor != nil {
			db.cypherExecutor.SetNodeMutatedCallback(func(nodeID string) {
				if db.embedQueue != nil {
					db.embedQueue.Enqueue(nodeID)
				}
			})
		}
		log.Printf("🧠 Embed queue created (waiting for startup configuration)")
	}

	// Wire Cypher vector procedures through the unified search service.
	// This preserves Neo4j/Cypher interface compatibility while centralizing the
	// implementation in the core search layer.
	if db.cypherExecutor != nil {
		if _, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage); err == nil {
			db.cypherExecutor.SetSearchServiceResolver(db.defaultDatabaseName(), db.SearchServiceResolver())
		} else {
			fmt.Printf("⚠️  Search service unavailable for Cypher executor: %v\n", err)
		}
	}

	// Storage is the single source of truth for search: every node and
	// relationship event, and every namespace reset (a DeleteByPrefix from any
	// DROP DATABASE path, or a replicated one), reaches it. The subscription
	// goes through the engine this DB's namespaced view wraps, so events carry
	// fully-qualified IDs (<db>:<id>); every wrapper in between forwards it
	// (storage.EventSubscriber), and one that does not fails Open.
	if namespaced, ok := db.storage.(*storage.NamespacedEngine); ok {
		owner := namespaced.GetInnerEngine()
		if db.isolatedDefault != nil {
			// openIsolatedStore already subscribed the dedicated owner.
			owner = db.baseStorage
		}
		if err := db.subscribeSearchEvents(owner); err != nil {
			return nil, err
		}
	}

	// Enable k-means clustering if feature flag is set (applied lazily per database).
	if db.kmeansEnabled() {
		fmt.Println("🔬 K-means clustering enabled (per-database init)")
	}

	// Note: Database encryption is now handled at the BadgerDB storage level (see above)
	// When encryption is enabled, ALL data is encrypted at rest using AES-256.

	// Build search indexes (BM25 + vector) for all databases on startup, then run k-means.
	// This ensures search is ready before first query and k-means runs after indexes exist.
	// Use a context cancelled on DB close so the build stops when the process is killed.
	defaultDBName := db.defaultDatabaseName()
	// The database lifetime context is the DB owner's: stopping the DB, or a
	// signalled stop, cancels it.
	db.buildCtx, db.buildCancel = context.WithCancel(db.work.Context())
	if db.accessFlusher != nil {
		db.accessFlusher.Start(db.buildCtx)
	}
	// Temporal index + MVCC head recovery MUST complete before Open() returns.
	// Both ops touch the same key prefixes that user mutations write to, so
	// running them concurrently with the first user CreateNode/UpdateNode
	// produces races where the rebuild rewrites the head a user txn just
	// observed → MVCC SSI conflict, with the user txn silently swallowed by
	// some Cypher write paths (executor_mutations.go's `if err == nil` SET).
	// Both rebuild ops are fast (single-pass scans) on a fresh DB; on a
	// recovered DB they are bounded by node/edge count.
	bootstrapCtx, bootstrapCancel := context.WithTimeout(db.buildCtx, 4*time.Hour)
	db.derivedIndexesHealthy = prepareDerivedIndexes(bootstrapCtx, db.baseStorage)
	bootstrapCancel()

	// Only Open's queue is deferred. A replacement starts its own workers.
	startupQueue := db.embedQueue
	_ = db.RunBackgroundTask(func(backgroundCtx context.Context) {
		ctx, cancel := context.WithTimeout(db.buildCtx, 4*time.Hour)
		defer cancel()

		if db.lifecycleManager != nil {
			db.lifecycleManager.StartLifecycle(db.buildCtx)
			if db.lifecycleManager.IsLifecycleEnabled() {
				if db.config.Database.MVCCLifecycleCycleInterval > 0 {
					log.Printf("🔄 MVCC lifecycle manager enabled (cycle=%s)", db.config.Database.MVCCLifecycleCycleInterval)
				} else {
					log.Printf("🔄 MVCC lifecycle manager enabled in manual-only mode")
				}
			}
		}
		if db.config != nil && db.config.Compliance.RetentionEnabled && db.retentionManager != nil {
			db.startRetentionSweep(db.buildCtx)
		}

		// Wait for the wiring layer to release the search-warmup gate.
		// Ownership is explicit: when Config.DeferSearchWarmup is true
		// (set by pkg/server before Open returns), the caller MUST
		// call MarkSearchWarmupReady once it has installed the per-DB
		// flags resolver. When false (default for embedded callers),
		// Open itself opens the gate as part of construction — see
		// the MarkSearchWarmupReady call right after Open returns
		// below — so this select returns immediately. No timer, no
		// race window: either the caller signed up for the gate and
		// will release it, or it was never closed.
		select {
		case <-db.searchWarmupReady.Done():
		case <-ctx.Done():
			return
		}

		// Exact vector reads during warmup depend on persisted embeddings.
		// Let writes make progress independently of every database's index
		// build and clustering, using the normal worker pressure controls.
		if startupQueue != nil && ctx.Err() == nil {
			startupQueue.StartWorkers()
		}

		// Collect all database names: default plus any from storage namespace listing.
		dbNames := make(map[string]struct{})
		dbNames[defaultDBName] = struct{}{}
		namespaces, err := storage.ReadNamespaces(db.baseStorage)
		if err != nil {
			log.Printf("⚠️  Search warmup: failed to list database namespaces: %v", err)
		}
		for _, ns := range namespaces {
			if ns != "" && ns != "system" {
				dbNames[ns] = struct{}{}
			}
		}

		// Build search indexes (BM25 + vector) for each database in parallel so a large
		// database warmup doesn't block smaller databases from becoming ready.
		// Track three outcomes so the summary log is accurate:
		//   - built:    indexes were actually constructed
		//   - skipped:  both flags off → no build ran (no_build)
		//   - deferred: warming=lazy → build deferred to first query
		results := make(chan searchBuildResult, len(dbNames))
		var buildWg sync.WaitGroup
		for dbName := range dbNames {
			buildWg.Add(1)
			go func(dbName string) {
				defer buildWg.Done()
				if ctx.Err() != nil {
					results <- searchBuildResult{dbName: dbName, err: ctx.Err()}
					return
				}
				var storageEngine storage.Engine
				if dbName == defaultDBName {
					storageEngine = db.storage
				}
				bm25On, vectorOn, bm25Warming, vectorWarming := db.resolveSearchFlags(dbName)
				outcome := "built"
				switch {
				case !bm25On && !vectorOn:
					log.Printf("🔍 Search disabled for database %s — skipping BM25 + vector index build", dbName)
					outcome = "skipped"
				case (!bm25On || bm25Warming == "lazy") && (!vectorOn || vectorWarming == "lazy"):
					log.Printf("🔍 Search warming=lazy for database %s — deferring BM25 + vector index build to first query", dbName)
					outcome = "deferred"
				default:
					log.Printf("🔍 Building BM25 + vector indexes for database %s (bm25=%v vector=%v)...", dbName, bm25On, vectorOn)
				}
				_, err := db.EnsureSearchIndexes(ctx, dbName, storageEngine, SearchIndexBuildWait)
				results <- searchBuildResult{dbName: dbName, err: err, outcome: outcome}
			}(dbName)
		}
		go func() {
			buildWg.Wait()
			close(results)
		}()
		summarizeSearchBuilds(ctx, len(dbNames), results)

		// Run k-means only after all search indexes are built (skip if build was cancelled).
		if ctx.Err() == nil {
			db.mu.RLock()
			timerActive := db.clusterTicker != nil
			db.mu.RUnlock()
			if !timerActive {
				db.runClusteringOnceAllDatabases(ctx)
			}
		}
	})

	// Default contract: Open releases the search-warmup gate before
	// returning so embedded callers (scripts, tests, anyone using Open
	// without a server layer) get warmup with no extra wiring. Callers
	// that need the gate held — typically pkg/server, which has to
	// install the per-DB flags resolver first — opt in via
	// Config.DeferSearchWarmup and call db.MarkSearchWarmupReady once
	// their wiring is complete.
	if !config.DeferSearchWarmup {
		db.MarkSearchWarmupReady()
	}
	if db.memoryPolicy != nil {
		_ = db.memoryPolicy.Refresh()
		ticks := time.NewTicker(250 * time.Millisecond)
		if !db.RunBackgroundTask(func(backgroundCtx context.Context) {
			defer ticks.Stop()
			db.memoryPolicy.Run(db.buildCtx, ticks.C)
		}) {
			ticks.Stop()
		}
	}

	// Publish process-wide transaction defaults only after every fallible open
	// step succeeded. A failed second Open must not reset a serving DB's limits.
	cypher.ConfigureTransactionMemory(config.Memory.TransactionTotalMax, cypher.TransactionMemoryLimits{TransactionMax: config.Memory.TransactionMax})
	db.opened = true
	return db, nil
}

func resolveEmbedWorkerChunking(provider, mode string, chunkSize int, chunkSizeSet bool, overlap int, overlapSet bool) (int, int) {
	if strings.EqualFold(strings.TrimSpace(provider), "voyage") &&
		strings.EqualFold(strings.TrimSpace(mode), embed.VoyageModeContextualized) {
		if !chunkSizeSet {
			chunkSize = embed.VoyageContextualizedDefaultChunkTokens
		}
		if !overlapSet {
			overlap = -1
		}
	}
	return chunkSize, overlap
}

func resolveBadgerOptions(dataDir string, config *Config) storage.BadgerOptions {
	lowMemory := strings.EqualFold(strings.TrimSpace(config.Storage.Mode), "low")
	return storage.BadgerOptions{
		DataDir:               dataDir,
		VerifyNodeIndexes:     true,
		HighPerformance:       !lowMemory,
		LowMemory:             lowMemory,
		NodeCacheMaxEntries:   config.Database.BadgerNodeCacheMaxEntries,
		EdgeTypeCacheMaxTypes: config.Database.BadgerEdgeTypeCacheMaxTypes,
		AllowStorageUpgrade:   config.Database.AllowStorageUpgrade,
		EngineOptions:         resolveEngineOptions(config),
		Logger:                config.Logger,
	}
}

// resolveEngineOptions is the engine-wide policy a database's storage opens
// with, persistent or in memory: MVCC retention, ID recycling, and how long a
// MERGE waits for a node key another transaction holds: at most the
// transaction timeout, and a wait past the slow-query threshold is logged
// (NOR-284).
func resolveEngineOptions(config *Config) storage.EngineOptions {
	return storage.EngineOptions{
		RetentionPolicy: storage.RetentionPolicy{
			MaxVersionsPerKey: config.Database.MVCCRetentionMaxVersions,
			TTL:               config.Database.MVCCRetentionTTL,
		},
		IDFreelistTTL: config.Database.IDFreelistTTL,
		LockWait: storage.LockWaitOptions{
			Timeout:  config.Database.TransactionTimeout,
			LogAfter: config.Logging.SlowQueryThreshold,
		},
	}
}

func resolveDurabilityOptions(dataDir string, config *Config) (storage.BadgerOptions, *storage.WALConfig) {
	badgerOptions := resolveBadgerOptions(dataDir, config)

	// Durable writes are the default: the write-behind buffer stays off
	// unless the user opts into async writes AND relaxes strict durability.
	// AsyncWritesEnabled turns on the rotating commit buffer with AUTO
	// sizing (WriteBehindMaxOps 0): its rotation delay and generation size
	// adapt to measured drain latency and throughput at runtime, bounded by
	// the engine's researched default cap. A positive AsyncMaxOps (or the
	// deprecated node/edge cache knobs) overrides that cap.
	if config.Database.AsyncWritesEnabled && !config.Database.StrictDurability {
		badgerOptions.WriteBehind = true
		if config.Database.AsyncFlushInterval > 0 {
			badgerOptions.WriteBehindInterval = config.Database.AsyncFlushInterval
		}
		maxOps := config.Database.AsyncMaxOps
		if maxOps <= 0 {
			// Deprecated legacy knobs still bind when the primary cap is
			// unset, so existing configs keep their documented effect.
			maxOps = config.Database.AsyncMaxNodeCacheSize + config.Database.AsyncMaxEdgeCacheSize
		}
		badgerOptions.WriteBehindMaxOps = maxOps
	}

	walConfig := storage.DefaultWALConfig()
	walConfig.CompactEntityProperties = config.Database.WALCompactEntityProperties
	walConfig.RecoverySnapshotEncryptionSuite = config.Database.RecoverySnapshotEncryptionSuite
	walConfig.Dir = filepath.Join(dataDir, "wal")
	walConfig.SyncMode = strings.ToLower(strings.TrimSpace(config.Database.WALSyncMode))
	walConfig.BatchSyncInterval = config.Database.WALSyncInterval
	if config.Database.AsyncWritesEnabled && !config.Database.StrictDurability && walConfig.SyncMode == "batch" {
		// The async timing knob drives the WAL batch-sync interval at the
		// durability layer — the proper async boundary — instead of a
		// write-behind cache above it.
		if config.Database.AsyncFlushInterval > 0 {
			walConfig.BatchSyncInterval = config.Database.AsyncFlushInterval
		}
		// The same bounded-loss window lets appends skip their per-record
		// userspace flush (write(2)) entirely; the background sync drains
		// and fsyncs the buffer on its tick.
		walConfig.DeferAppendFlush = true
	}
	if walConfig.SyncMode != "batch" {
		walConfig.BatchSyncInterval = 0
	}
	walConfig.SnapshotInterval = config.Database.WALSnapshotInterval
	if walConfig.SnapshotInterval <= 0 {
		walConfig.SnapshotInterval = 5 * time.Minute
	}
	walConfig.RetentionMaxSegments = config.Database.WALRetentionMaxSegments
	walConfig.RetentionMaxAge = config.Database.WALRetentionMaxAge
	if config.Database.WALRetentionLedgerDefaults && walConfig.RetentionMaxSegments == 0 && walConfig.RetentionMaxAge == 0 {
		walConfig.RetentionMaxSegments = 24
		walConfig.RetentionMaxAge = 7 * 24 * time.Hour
	}
	if config.Database.WALSnapshotRetentionMaxCount > 0 {
		walConfig.SnapshotRetentionMaxCount = config.Database.WALSnapshotRetentionMaxCount
	}
	walConfig.SnapshotRetentionMaxAge = config.Database.WALSnapshotRetentionMaxAge
	walConfig.SlogLogger = config.Logger

	if config.Database.StrictDurability {
		badgerOptions.SyncWrites = true
		walConfig.SyncMode = "immediate"
		walConfig.BatchSyncInterval = 0
	}

	return badgerOptions, walConfig
}

// clusterStartup is the configuration resolved before storage opens.
type clusterStartup struct {
	// mode selects the replication implementation and journal record policy.
	mode replication.ReplicationMode
	// replicationWALDir is the separate replication log's directory, or
	// empty when this server has none.
	replicationWALDir string
	// replication is the loaded replication configuration of a cluster
	// member, with this startup's mode and directory. It is nil for a
	// standalone server.
	replication *replication.Config
}

// resolveClusterStartup translates the legacy environment or the caller's
// configuration into the same storage and runtime initialization inputs.
func resolveClusterStartup(dataDir string, explicit *replication.Config) clusterStartup {
	var mode replication.ReplicationMode
	var dir string
	if explicit == nil {
		mode = replication.ReplicationMode(envutil.Get("NORNICDB_CLUSTER_MODE", string(replication.ModeStandalone)))
		dir = os.Getenv("NORNICDB_CLUSTER_DATA_DIR")
		if mode != replication.ModeStandalone {
			explicit = replication.LoadFromEnv()
		}
	} else {
		mode, dir = explicit.Mode, explicit.DataDir
		if mode == "" {
			mode = replication.ModeStandalone
		}
	}

	startup := clusterStartup{mode: mode, replicationWALDir: replicationWALDirectory(dataDir, dir, mode)}
	if mode != replication.ModeStandalone {
		resolved := *explicit
		resolved.Mode = mode
		resolved.DataDir = filepath.Dir(startup.replicationWALDir)
		startup.replication = &resolved
	}
	return startup
}

// walRecordPolicy is the one place production code selects the large journal
// record policy (NOR-412): a standalone server gets it, and every other mode
// keeps the standard policy, under which a record that does not fit one
// frame is refused.
func (c clusterStartup) walRecordPolicy() storage.WALRecordPolicy {
	if c.mode == replication.ModeStandalone {
		return storage.WALRecordsLarge
	}
	return storage.WALRecordsStandard
}

func replicationWALDirectory(dataDir, replicationDir string, mode replication.ReplicationMode) string {
	if replicationDir == "" {
		if dataDir == "" {
			if mode == "" || mode == replication.ModeStandalone {
				return ""
			}
			replicationDir = filepath.Join("data", "replication")
		} else {
			replicationDir = filepath.Join(dataDir, "replication")
		}
	}
	return filepath.Join(replicationDir, "wal")
}

// prepareReplicationWAL checks or upgrades the separate replication log before
// the primary store can change.
func prepareReplicationWAL(dir string, allowUpgrade bool, mode string) error {
	if dir == "" {
		return nil
	}
	if allowUpgrade {
		// Replication carries one-frame commands only: an old command over
		// one frame is refused, as before (NOR-412).
		_, err := storage.UpgradeWALV4(dir, storage.WALV4UpgradeOptions{Transform: replication.TranscodeV4WALPayload, OneFrameRecords: true})
		return err
	}
	if mode != "" && mode != string(replication.ModeStandalone) {
		return storage.ValidateWALFormat(dir, storage.WALValidateCurrent)
	}
	return nil
}

func prepareReplicationWALWithKey(dir string, allowUpgrade bool, mode string, key []byte) error {
	if dir == "" || len(key) == 0 {
		return prepareReplicationWAL(dir, allowUpgrade, mode)
	}
	if err := storage.ValidateWALFormatForEncryptionUpgrade(dir, key, allowUpgrade); err != nil {
		return err
	}
	if allowUpgrade {
		// Historical replication commands need their existing payload
		// transform before the encryption conversion seals those records.
		if err := storage.ValidateWALFormat(dir, storage.WALValidateCurrent); errors.Is(err, storage.ErrWALUnsupportedVersion) {
			return prepareReplicationWAL(dir, true, mode)
		}
	}
	return nil
}

func (db *DB) maybeEnableReplication(base storage.Engine) (storage.Engine, error) {
	cluster := db.cluster
	if cluster == nil {
		// A DB that Open did not build has resolved nothing yet: it reads the
		// cluster configuration and prepares the replication WAL here.
		dataDir, allowUpgrade := "", false
		if db.config != nil {
			dataDir, allowUpgrade = db.config.Database.DataDir, db.config.Database.AllowStorageUpgrade
		}
		resolved := resolveClusterStartup(dataDir, nil)
		if db.config != nil && resolved.replication != nil {
			resolved.replication.TLS.Policy = db.config.Server.TLSPolicy
		}
		if err := prepareReplicationWALWithKey(resolved.replicationWALDir, allowUpgrade, string(resolved.mode), db.isolatedStoreEncryptionKey); err != nil {
			return nil, localizedError(localization.NornicDBCoreReplicationStorageAdapterCreateFailed(err), err)
		}
		cluster = &resolved
	}
	// A standalone server keeps base as it is.
	if cluster.replication == nil {
		return base, nil
	}
	replicationConfig := *cluster.replication
	if replicationConfig.Mode == replication.ModeHAStandby {
		replicationConfig.HAStandby.ActivateCheckpoint = db.activateHAStage
	}
	runtime, err := replication.StartRuntimeWithWALKey(context.Background(), base, &replicationConfig, db.isolatedStoreEncryptionKey)
	if err != nil {
		return nil, err
	}
	db.replicator = runtime.Replicator
	db.replicationAdapter = runtime.Adapter
	db.replicationTrans = runtime.Transport
	return runtime.Engine, nil
}

// SetEmbedder configures the auto-embed queue with the given embedder.
// This should be called by the server after creating a working embedder.
// The embedder is shared with the MCP server and Cypher executor for consistency.
// It reports whether the database took the embedder. A closing or closed
// database refuses it and closes it, so a caller can't be left holding a
// model (and its warmup goroutine) after DB.Close: the decision is made
// under db.mu, where Close sets closed, not by a cancellation check made
// before the call.
func (db *DB) SetEmbedder(embedder embed.Embedder) bool {
	if embedder == nil {
		return false
	}
	// Metadata is provider code too. Enroll before invoking it, then keep the
	// same DB retention through publication so Close cannot dispose the model
	// between an unlocked metadata call and installing the queue binding.
	_, finish, retained := db.RetainBackground()
	if !retained {
		// Preserve the existing rejected-provider disposal contract.
		_, _ = db.OwnEmbedder(embedder)
		return false
	}
	defer finish()
	if _, accepted := db.OwnEmbedder(embedder); !accepted {
		return false
	}
	model, dimensions := embedder.Model(), embedder.Dimensions()

	// Publication callbacks can acquire db.mu. Wait for their provider/write
	// barrier BEFORE holding db.mu, then recheck the queue under the lifecycle
	// lock. A concurrently created queue must be admitted through its barrier.
	var queue *EmbedQueue
	for {
		db.mu.RLock()
		queue = db.embedQueue
		db.mu.RUnlock()
		if queue != nil {
			queue.providerWriteMu.Lock()
		}
		db.mu.Lock()
		if queue == db.embedQueue {
			break
		}
		db.mu.Unlock()
		if queue != nil {
			queue.providerWriteMu.Unlock()
		}
	}
	if queue != nil {
		defer queue.providerWriteMu.Unlock()
	}

	if db.work.Closing() {
		// Close has stopped, or is stopping, the queue and timers this
		// would start.
		db.mu.Unlock()
		// Ownership was already registered; Close releases it after joining users.
		return false
	}
	// Relationships whose embedding failed for want of an embedder are
	// embedded now, not after the retry delay (#1065).
	defer db.wakeRelationshipEmbedding()

	if db.baseStorage == nil {
		// baseStorage is required for correctness (it’s the only engine that can see all namespaces).
		// If this ever happens, initialization order is broken.
		db.mu.Unlock()
		panic("nornicdb: baseStorage is nil in SetEmbedder")
	}

	// Share embedder with Cypher executor for server-side query embedding
	// This enables: CALL db.index.vector.queryNodes('idx', 10, 'search text')
	if db.cypherExecutor != nil {
		db.cypherExecutor.SetEmbedder(embedder)
	}

	if db.embedQueue != nil {
		// Queue was created in Open(); activate with loaded embedder and start cluster timer
		if db.embedQueueYieldFn != nil {
			db.embedQueue.SetShouldYield(db.embedQueueYieldFn)
		}
		db.embedQueue.setEmbedderUnderWriteBarrier(embedder)
		log.Printf("🧠 Auto-embed queue started using %s (%d dims)",
			model, dimensions)
		db.mu.Unlock()
		db.registerDefaultEmbedder(embedder)
		db.refreshEmbedFailureRedactor()
		if db.kmeansEnabled() {
			interval := db.config.Memory.KmeansClusterInterval
			if interval > 0 {
				db.startClusteringTimer(interval)
			}
		}
		return true
	}

	queue = db.newEmbedQueue(embedder, db.embedWorkerConfig)
	db.embedQueueMu.Lock()
	db.embedQueue = queue
	db.embedQueueMu.Unlock()

	// Start timer-based k-means clustering instead of trigger-based.
	// Compute decision under lock, but start the timer outside the lock.
	var startClusterTimer bool
	var clusterInterval time.Duration
	if db.kmeansEnabled() {
		clusterInterval = db.config.Memory.KmeansClusterInterval
		if clusterInterval > 0 {
			startClusterTimer = true
		} else {
			log.Printf("🔬 K-means clustering enabled (manual trigger only, no timer)")
		}
	}

	// Wire up Cypher executor to trigger embedding queue when nodes are created or mutated
	// This ensures nodes created or updated via Cypher get embeddings (re)generated
	if db.cypherExecutor != nil {
		db.cypherExecutor.SetNodeMutatedCallback(func(nodeID string) {
			queue.Enqueue(nodeID)
		})
	}

	log.Printf("🧠 Auto-embed queue started using %s (%d dims)",
		model, dimensions)

	db.mu.Unlock()
	db.registerDefaultEmbedder(embedder)
	db.mu.RLock()
	configResolver := db.embedConfigForDB
	db.mu.RUnlock()
	if configResolver != nil {
		db.SetEmbedConfigForDB(configResolver)
	} else {
		db.refreshEmbedFailureRedactor()
	}

	if startClusterTimer {
		db.startClusteringTimer(clusterInterval)
	}
	return true
}

// SetEmbedQueueShouldYield sets an optional foreground-pressure callback used to
// pause background embedding while high-priority request traffic is active.
func (db *DB) SetEmbedQueueShouldYield(fn func() bool) {
	db.mu.Lock()
	db.embedQueueYieldFn = fn
	q := db.embedQueue
	db.mu.Unlock()
	if q != nil {
		q.SetShouldYield(fn)
	}
}

// getOrCreateEmbedderForDB returns the embedder for the given database, using the registry when embedConfigForDB is set.
func (db *DB) getOrCreateEmbedderForDB(dbName string) (embed.Embedder, error) {
	embedder, _ := db.workingEmbedder(dbName, true)
	return embedder, nil
}

// workingEmbedder returns the embedder that works for dbName, nil when none is loaded,
// and the configuration it was made from: the database's own, or the default one where
// its own gives no embedder. Without load it answers at once from what is loaded: the
// default one stands in only if the last attempt to load the database's own failed. If
// that was not tried yet, nobody knows which will work, and it returns nil.
func (db *DB) workingEmbedder(dbName string, load bool) (embed.Embedder, embed.Config) {
	db.mu.RLock()
	queue := db.embedQueue
	db.mu.RUnlock()
	if queue == nil {
		return nil, embed.Config{}
	}
	fallback := queue.currentEmbedder()
	if fallback == nil {
		return nil, embed.Config{}
	}
	if own := db.ownEmbedConfig(dbName); own != nil {
		var resolved embed.Embedder
		if load {
			resolved = db.embedderForConfig(own)
		} else {
			key := embedConfigKey(own)
			db.embedderRegistryMu.RLock()
			resolved = db.embedderRegistry[key]
			failed := db.embedderFailed[sha256.Sum256([]byte(key))]
			db.embedderRegistryMu.RUnlock()
			if resolved == nil && !failed {
				return nil, embed.Config{}
			}
		}
		if resolved != nil {
			return resolved, *own
		}
	}
	return fallback, db.sharedEmbedConfig()
}

// ownEmbedConfig is the configuration resolved for dbName; nil when there is none.
func (db *DB) ownEmbedConfig(dbName string) *embed.Config {
	db.mu.RLock()
	configFor := db.embedConfigForDB
	db.mu.RUnlock()
	if configFor == nil {
		return nil
	}
	own, err := configFor(dbName)
	if err != nil {
		return nil
	}
	return own
}

// sharedEmbedConfig is the configuration of the embedder that databases share. Until
// it is set (SetDefaultEmbedConfig) it is what the database's settings say.
func (db *DB) sharedEmbedConfig() embed.Config {
	db.embedderRegistryMu.RLock()
	defer db.embedderRegistryMu.RUnlock()
	if db.defaultEmbedConfig != nil {
		return *db.defaultEmbedConfig
	}
	if db.config == nil {
		return embed.Config{}
	}
	memory := db.config.Memory
	return embed.Config{Provider: memory.EmbeddingProvider, Mode: memory.EmbeddingMode, Model: memory.EmbeddingModel,
		Dimensions: memory.EmbeddingDimensions, APIURL: memory.EmbeddingAPIURL,
		CtxType: memory.EmbeddingCtxType, PoolingType: memory.EmbeddingPoolingType, AttentionType: memory.EmbeddingAttentionType}
}

// embedderForConfig shares the model registry and single-flight creation between
// document workers and query snapshots. The caller owns its fallback provider.
func (db *DB) embedderForConfig(cfg *embed.Config) embed.Embedder {
	// Per-database model construction is also part of the DB lifetime. In
	// particular, a constructor ignoring cancellation cannot outlive Close.
	if !db.work.Enter() {
		return nil
	}
	defer db.work.Leave()

	key := embedConfigKey(cfg)
	db.embedderRegistryMu.RLock()
	if db.embedderRegistry != nil {
		if e, ok := db.embedderRegistry[key]; ok {
			db.embedderRegistryMu.RUnlock()
			return e
		}
	}
	db.embedderRegistryMu.RUnlock()

	db.embedderRegistryMu.Lock()
	if db.embedderRegistry == nil {
		db.embedderRegistry = make(map[string]embed.Embedder)
	}
	// Only an exact registry key can reuse an embedder: the same model can
	// require different GPU-layer choices (including CPU-only zero). An entry
	// another caller added since the lookup above is found by the re-check in
	// the single-flight section below.
	db.embedderRegistryMu.Unlock()

	create := db.embedderFactory
	if create == nil {
		create = embed.NewEmbedder
	}

	// Single-flight per embedder key: do not hold embedderRegistryMu while creating.
	db.embedderCreateMu.Lock()
	if db.embedderCreate == nil {
		db.embedderCreate = make(map[string]chan struct{})
	}
	// Re-check the registry after entering the single-flight section. A concurrent
	// creator may have completed after our optimistic registry lookup above but
	// before we acquired embedderCreateMu, in which case starting a new creation
	// would duplicate work.
	db.embedderRegistryMu.RLock()
	if e, ok := db.embedderRegistry[key]; ok {
		db.embedderRegistryMu.RUnlock()
		db.embedderCreateMu.Unlock()
		return e
	}
	db.embedderRegistryMu.RUnlock()
	if ch, ok := db.embedderCreate[key]; ok {
		db.embedderCreateMu.Unlock()
		<-ch
		db.embedderRegistryMu.RLock()
		if e, ok := db.embedderRegistry[key]; ok {
			db.embedderRegistryMu.RUnlock()
			return e
		}
		db.embedderRegistryMu.RUnlock()
		// Creation completed but no registry entry (likely create failed). Fall back.
		return nil
	}
	ch := make(chan struct{})
	db.embedderCreate[key] = ch
	db.embedderCreateMu.Unlock()

	newEmbedder, createErr := create(db.LifetimeContext(), cfg)
	release, accepted := db.OwnEmbedder(newEmbedder)
	if createErr != nil || !accepted {
		_ = release()
		newEmbedder = nil
	}

	discard, published := false, false
	db.embedderRegistryMu.Lock()
	if createErr == nil && newEmbedder != nil {
		if existing, ok := db.embedderRegistry[key]; ok {
			// SetDefaultEmbedConfig may publish this key during construction.
			// The unused model still has to be released.
			discard = !sameEmbedder(existing, newEmbedder)
			newEmbedder = existing
		} else {
			db.publishEmbedderLocked(key, newEmbedder)
			published = true
		}
	}
	if attempt := sha256.Sum256([]byte(key)); newEmbedder == nil {
		if db.embedderFailed == nil {
			db.embedderFailed = make(map[[sha256.Size]byte]bool)
		}
		db.embedderFailed[attempt] = true
	} else {
		delete(db.embedderFailed, attempt)
	}
	db.embedderRegistryMu.Unlock()
	if discard {
		_ = release()
	}
	if published { // not after a failure: the worker that is woken tries again itself
		defer db.wakeRelationshipEmbedding()
	}

	db.embedderCreateMu.Lock()
	close(ch)
	delete(db.embedderCreate, key)
	db.embedderCreateMu.Unlock()

	if createErr != nil || newEmbedder == nil {
		return nil
	}
	return newEmbedder
}

// BuildSearchIndexes builds the search indexes of the default database from
// its data. Call this after loading data to enable search functionality.
//
// It is coordinated with the database's initial search-index build, the one
// startup or the first write starts in the background (startSearchIndexBuild):
// when that hasn't started, this call runs it; when it is running, this call
// waits for it and then rebuilds, so the result includes data loaded while it
// ran. Otherwise an initial build starting after this one returns would put
// the service back into "building", and searches would fail with
// ErrSearchIndexBuilding until it finished. Once the initial build is done,
// each call rebuilds the indexes.
func (db *DB) BuildSearchIndexes(ctx context.Context) error {
	db.mu.RLock()
	closed := db.work.Closing()
	db.mu.RUnlock()
	if closed {
		return ErrClosed
	}

	dbName := db.defaultDatabaseName()
	svc, err := db.GetOrCreateSearchService(dbName, db.storage)
	if err != nil {
		return err
	}
	db.searchServicesMu.RLock()
	entry := db.searchServices[dbName]
	db.searchServicesMu.RUnlock()
	if entry != nil && entry.svc == svc {
		select {
		case <-entry.build.Done():
			// The initial build finished earlier: this call rebuilds below.
		default:
			// Join the initial build before rebuilding from current storage.
			// Its snapshot may predate data loaded before this call.
			db.startSearchIndexBuild(entry, ctx)
			select {
			case <-entry.build.Done():
				if err := entry.build.Err(); err != nil {
					return err
				}
			case <-svc.LifetimeContext().Done():
				return svc.LifetimeContext().Err()
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return svc.BuildIndexes(ctx)
}

// GetStorage returns the namespaced storage engine for the default database.
// This is used by the DB itself for all operations (embedding queue, search, etc.).
//
// Note: This returns the namespaced storage, not the base storage.
// All DB operations use namespaced storage - there is no direct base storage access.
// Use GetBaseStorageForManager() if you need the base storage for DatabaseManager.
func (db *DB) GetStorage() storage.Engine {
	// Fixed at Open. A query must reach the storage read gate even
	// while native restore holds the database administration lock.
	return db.storage
}

// WALPendingBytes reports the root database's unretired journal bytes for
// installation-level monitoring. In-memory stores have no journal.
func (db *DB) WALPendingBytes() (int64, error) {
	db.mu.RLock()
	wal := db.wal
	db.mu.RUnlock()
	return wal.PendingBytes()
}

// GetBaseStorageForManager returns the underlying base storage engine (unwraps namespace).
// This is used by DatabaseManager to create NamespacedEngines for other databases.
//
// This method unwraps the NamespacedEngine to get the base storage (BadgerEngine/MemoryEngine/etc.)
// so that DatabaseManager can create new NamespacedEngines for different databases.
func (db *DB) GetBaseStorageForManager() storage.Engine {
	db.mu.RLock()
	defer db.mu.RUnlock()

	// The catalog and other shared namespaces always live on the root.
	if db.isolatedDefault != nil {
		return db.baseStorage
	}
	if namespaced, ok := db.storage.(*storage.NamespacedEngine); ok {
		return namespaced.GetInnerEngine()
	}

	// DB storage must always be namespaced; anything else is a programmer error.
	panic("nornicdb: GetBaseStorageForManager called but DB storage is not namespaced")
}

// StopEmbedQueue stops the embed queue and waits for workers to exit.
// Call this as soon as shutdown is requested (e.g. on SIGINT) so embeddings stop
// before the server is torn down. Safe to call if already stopped or never started.
func (db *DB) StopEmbedQueue() {
	db.mu.Lock()
	q := db.embedQueue
	db.embedQueueMu.Lock()
	db.embedQueue = nil
	db.embedQueueMu.Unlock()
	db.mu.Unlock()
	if q != nil {
		q.Close()
	}
}

// RunBackgroundTask enrolls fn before launch and passes its actual owner ticket.
// Close joins fn before disposing database resources. Ordinary jobs observe the
// ticket's cancellation; accepted completion may explicitly retain its values
// without cancellation while the same release credit remains held.
func (db *DB) RunBackgroundTask(fn func(context.Context)) bool {
	ctx, release, accepted := db.RetainBackground()
	if !accepted {
		return false
	}
	go func() { defer release(); fn(ctx) }()
	return true
}

// RetainBackground enrolls construction before it can run. The returned context
// carries the admitted ticket; release belongs to actual completion, never a
// caller deadline. Construction may discard an unused ticket context explicitly.
func (db *DB) RetainBackground() (context.Context, func(), bool) {
	return db.work.Acquire(db.work.Context())
}

// GetRetentionManager returns the retention manager or nil when retention is disabled.
func (db *DB) GetRetentionManager() *retention.Manager {
	return db.retentionManager
}

// SetRetentionAuditCallback installs a callback invoked after retention archive/delete actions.
func (db *DB) SetRetentionAuditCallback(fn func(action, recordID, category string)) {
	if fn == nil {
		db.SetRetentionAuditOutcomeCallback(nil)
		return
	}
	db.SetRetentionAuditOutcomeCallback(func(action, recordID, category string) error { fn(action, recordID, category); return nil })
}

// SetRetentionAuditOutcomeCallback installs the error-producing audit consumer.
// Native enforcement receives its result, and DB.Close retains outcomes from
// scheduled enforcement before releasing the DB's background lifetime.
func (db *DB) SetRetentionAuditOutcomeCallback(fn func(action, recordID, category string) error) {
	db.mu.Lock()
	db.onRetentionAction = fn
	db.mu.Unlock()
}
func (db *DB) retentionAuditOutcome(action, recordID, category string) error {
	db.mu.RLock()
	fn := db.onRetentionAction
	db.mu.RUnlock()
	if fn == nil {
		return nil
	}
	err := fn(action, recordID, category)
	if err != nil {
		// The caller gets each failure; for Close the first one is enough.
		db.retentionAuditFailure.Record(db.ownedWork.Record, "retention audit", fmt.Errorf("%s %s: %w", action, recordID, err))
	}
	return err
}

// EmbedQueueStats returns statistics about the async embedding queue.
// Returns nil if auto-embed is not enabled.
func (db *DB) EmbedQueueStats() *QueueStats {
	if db.embedQueue == nil {
		return nil
	}
	stats := db.embedQueue.Stats()
	return &stats
}

// EmbedQueueMonitoringStats reports worker counters with Pending set to -1
// when the monitoring request cannot obtain the count within its budget.
func (db *DB) EmbedQueueMonitoringStats(ctx context.Context) *QueueStats {
	if db.embedQueue == nil {
		return nil
	}
	stats := db.embedQueue.monitoringStats(ctx)
	return &stats
}

// EmbeddingFailures lists nodes parked after terminal embedding errors.
func (db *DB) EmbeddingFailures(ctx context.Context, limit int) ([]EmbeddingFailure, error) {
	if db.embedQueue == nil {
		return nil, localizedError(localization.NornicDBCoreAutoEmbedNotEnabled(), nil)
	}
	return db.embedQueue.ParkedEmbeddingFailures(ctx, limit)
}

// RetryEmbeddingFailures clears terminal failure state and requeues the
// selected nodes. An empty ID list retries all parked nodes.
func (db *DB) RetryEmbeddingFailures(ctx context.Context, ids []storage.NodeID) (int, error) {
	if db.embedQueue == nil {
		return 0, localizedError(localization.NornicDBCoreAutoEmbedNotEnabled(), nil)
	}
	return db.embedQueue.RetryParkedEmbeddingFailures(ctx, ids)
}

// ReadPendingEmbeddingsCount returns durable queued work plus nodes currently
// claimed by embedding workers, or the error that prevented a complete count.
func (db *DB) ReadPendingEmbeddingsCount(ctx context.Context) (int, error) {
	// Read once: StopEmbedQueue can take the queue away meanwhile.
	if queue := db.GetEmbedQueue(); queue != nil {
		return queue.readPendingEmbeddingsCount(ctx)
	}
	return storage.ReadEmbeddingCount(db.baseStorage)
}

// PendingEmbeddingsCount returns the complete count when it is available.
// A negative value means the underlying count failed; callers that need the
// original failure should use ReadPendingEmbeddingsCount.
func (db *DB) PendingEmbeddingsCount() int {
	count, err := db.ReadPendingEmbeddingsCount(context.Background())
	if err != nil {
		return -1
	}
	return count
}

// WaitForEmbeddings waits for queued and claimed embedding work to drain.
// Callers that need a complete vector corpus before search should invoke this
// after triggering embedding work and before building or evaluating an index.
func (db *DB) WaitForEmbeddings(ctx context.Context) error {
	if db.embedQueue == nil {
		return localizedError(localization.NornicDBCoreAutoEmbedNotEnabled(), nil)
	}
	db.embedQueue.TriggerImmediate()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		count, err := db.embedQueue.readPendingEmbeddingsCount(ctx)
		if err != nil || count == 0 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// EmbeddingCountCached returns total embeddings from already-initialized search services only.
// Unlike EmbeddingCount(), this does not create services and therefore avoids startup/path contention.
func (db *DB) EmbeddingCountCached() int {
	db.searchServicesMu.RLock()
	defer db.searchServicesMu.RUnlock()
	total := 0
	for _, entry := range db.searchServices {
		if entry != nil && entry.svc != nil {
			total += entry.svc.EmbeddingCount()
		}
	}
	return total
}

// VectorIndexDimensionsCached returns dimensions from an existing default-db search service,
// or configured embedding dimensions when the service is not initialized yet.
func (db *DB) VectorIndexDimensionsCached() int {
	defaultDB := db.defaultDatabaseName()
	db.searchServicesMu.RLock()
	entry := db.searchServices[defaultDB]
	db.searchServicesMu.RUnlock()
	if entry != nil && entry.svc != nil {
		return entry.svc.VectorIndexDimensions()
	}
	if db.embeddingDims > 0 {
		return db.embeddingDims
	}
	return 0
}

// EmbeddingCount returns the total number of nodes with embeddings.
// When allDatabasesProvider is set (e.g. by the server in multi-db mode), it get-or-creates
// the search service for each database and sums their tracked counts (O(1) per DB).
// Otherwise returns the count for the default database only.
func (db *DB) EmbeddingCount() int {
	if db.allDatabasesProvider != nil {
		var total int
		for _, d := range db.allDatabasesProvider() {
			if d.Name == "system" || d.IsComposite {
				continue
			}
			svc, err := db.GetOrCreateSearchService(d.Name, d.Storage)
			if err != nil || svc == nil {
				continue
			}
			total += svc.EmbeddingCount()
		}
		return total
	}
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
	if err != nil || svc == nil {
		return 0
	}
	return svc.EmbeddingCount()
}

// SetAllDatabasesProvider sets an optional provider so EmbeddingCount() aggregates across all databases.
// The server sets this when multi-database is enabled so "Total embeddings" reflects every DB.
func (db *DB) SetAllDatabasesProvider(provider func() []DatabaseAndStorage) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.allDatabasesProvider = provider
}

// SetDbConfigResolver sets an optional resolver for per-database config
// (embedding dimensions and search min similarity).
// When set, GetOrCreateSearchService uses the resolver for the given dbName instead of global db.config.
// Call with nil to use global config only.
func (db *DB) SetDbConfigResolver(resolver DbConfigResolver) {
	db.dbConfigResolverMu.Lock()
	defer db.dbConfigResolverMu.Unlock()
	db.dbConfigResolver = resolver
}

// SetDbSearchOptionsResolver configures per-database search resource options.
func (db *DB) SetDbSearchOptionsResolver(resolver DbSearchOptionsResolver) {
	db.dbConfigResolverMu.Lock()
	defer db.dbConfigResolverMu.Unlock()
	db.dbSearchOptionsResolver = resolver
}

// SetDbSearchFlagsResolver sets an optional resolver for per-database search
// index master switches and warming triggers. When set, the boot orchestrator
// and GetOrCreateSearchService consult it to decide whether to build, lazy-
// defer, or skip each index per database. Call with nil to use global defaults
// (today's behaviour).
func (db *DB) SetDbSearchFlagsResolver(resolver DbSearchFlagsResolver) {
	db.dbSearchFlagsResolverMu.Lock()
	defer db.dbSearchFlagsResolverMu.Unlock()
	db.dbSearchFlagsResolver = resolver
}

// MarkSearchWarmupReady signals to the background search-index warmup
// goroutine that the wiring layer has finished installing per-DB
// resolvers and warmup may proceed. Idempotent; safe to call before or
// after the warmup goroutine has reached its wait point.
//
// Typical caller is server.New, AFTER it has called
// SetDbSearchFlagsResolver and SetDbConfigResolver. Embedded callers
// that don't run a server layer don't need to call this — Open's
// warmup auto-readies after a grace window so they aren't blocked.
func (db *DB) MarkSearchWarmupReady() {
	db.searchWarmupReady.Do(func() error { return nil })
}

// resolveSearchFlags returns the per-database search index master switches
// and warming triggers. Resolution order:
//  1. The DbSearchFlagsResolver (server-wired, sees per-DB overrides).
//  2. Fallback to db.config.Memory.Search* (the global defaults set via
//     yaml/env/CLI). This branch is what the bench script and any direct
//     consumer of DefaultConfig + Open() relies on — it ensures that
//     `--search-bm25-enabled=false` on the CLI actually disables BM25
//     for the default database WITHOUT requiring the per-DB resolver
//     from pkg/server to be wired up.
//  3. Final fallback: (true, true, startup, startup) — today's behaviour.
//
// Warming values normalised to "startup" or "lazy" — anything else (empty,
// typo) is treated as "startup".
func (db *DB) resolveSearchFlags(dbName string) (bm25Enabled, vectorEnabled bool, bm25Warming, vectorWarming string) {
	db.dbSearchFlagsResolverMu.RLock()
	resolver := db.dbSearchFlagsResolver
	db.dbSearchFlagsResolverMu.RUnlock()
	if resolver != nil {
		bm25Enabled, vectorEnabled, bm25Warming, vectorWarming = resolver(dbName)
		if bm25Warming != "lazy" {
			bm25Warming = "startup"
		}
		if vectorWarming != "lazy" {
			vectorWarming = "startup"
		}
		return
	}
	// Resolver not wired — consult global config defaults. This is the
	// path the bench script + any DefaultConfig-based caller hits.
	bm25Enabled = true
	vectorEnabled = true
	bm25Warming = "startup"
	vectorWarming = "startup"
	if db.config != nil {
		bm25Enabled = db.config.Memory.SearchBM25Enabled
		vectorEnabled = db.config.Memory.SearchVectorEnabled
		if w := db.config.Memory.SearchBM25Warming; w == "lazy" {
			bm25Warming = "lazy"
		}
		if w := db.config.Memory.SearchVectorWarming; w == "lazy" {
			vectorWarming = "lazy"
		}
	}
	return
}

// VectorIndexDimensions returns the actual dimensions of the search service's vector index.
// This is useful for debugging dimension mismatches between config and runtime.
func (db *DB) VectorIndexDimensions() int {
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
	if err != nil || svc == nil {
		return 0
	}
	return svc.VectorIndexDimensions()
}

// EmbedExisting triggers the worker to scan for nodes without embeddings.
// The worker runs automatically, but this can be used to trigger immediate processing.
func (db *DB) EmbedExisting(ctx context.Context) (int, error) {
	if db.embedQueue == nil {
		return 0, localizedError(localization.NornicDBCoreAutoEmbedNotEnabled(), nil)
	}
	db.embedQueue.TriggerImmediate()
	return 0, nil // Worker will process in background
}

// ResetEmbedWorker stops the current embedding worker and restarts it fresh.
// This clears all worker state (processed counts, recently-processed cache),
// which is necessary when regenerating all embeddings after ClearAllEmbeddings.
func (db *DB) ResetEmbedWorker() error {
	if db.embedQueue == nil {
		return localizedError(localization.NornicDBCoreAutoEmbedNotEnabled(), nil)
	}
	db.embedQueue.Reset()
	return nil
}

// ClearAllEmbeddings removes embeddings from all nodes, allowing them to be
// regenerated. This is useful for re-embedding with a new model or fixing
// corrupted embeddings. The search index follows each cleared node through the
// storage commit that resets it (clearEmbeddings).
// Storage resets are per node, not atomic. On failure, the returned count is
// completed node resets; the error must be handled before reporting completion.
func (db *DB) ClearAllEmbeddings() (int, error) {
	return db.clearEmbeddings(db.defaultDatabaseName(), db.storage)
}

// ClearDatabaseEmbeddings clears managed embeddings only in the supplied
// database namespace. The vector index follows through the same per-node
// storage commits (clearEmbeddings). It does not reset the shared worker.
func (db *DB) ClearDatabaseEmbeddings(database string, engine storage.Engine) (int, error) {
	// DatabaseManager wraps its namespaced view for size tracking. Follow only
	// transparent engine wrappers, then validate the namespace before clearing.
	for depth := 0; depth < 16; depth++ {
		if _, ok := engine.(*storage.NamespacedEngine); ok {
			break
		}
		wrapper, ok := engine.(storage.EngineUnwrapper)
		if !ok {
			return 0, fmt.Errorf("embedding regeneration requires matching database-scoped storage")
		}
		next := wrapper.GetInnerEngine()
		if next == nil || next == engine {
			return 0, fmt.Errorf("embedding regeneration requires matching database-scoped storage")
		}
		engine = next
	}
	namespace, ok := engine.(*storage.NamespacedEngine)
	if !ok || database == "" || namespace.Namespace() != database {
		return 0, fmt.Errorf("embedding regeneration requires matching database-scoped storage")
	}
	return db.clearEmbeddings(database, engine)
}

// clearEmbeddings resets the stored embeddings. The serving vector index
// follows each reset through the storage commit that performs it: the node
// update is published to the database's search service
// (indexNodeFromEvent -> RefreshNodeWithMutation), which reads the reset node
// from storage and removes exactly the vectors it no longer holds.
//
// There is no wholesale index clear here. The storage reset already publishes
// every node it clears, and a clear that ran after it would delete a vector an
// embedding worker published between the two, and would also drop the vectors
// of nodes this reset did not clear (a property vector, which the reset leaves
// in storage). A reset the journal refuses therefore clears no node and leaves
// every node's serving entries as storage holds them; a completed reset
// publishes its cleared nodes as their refreshes apply.
func (db *DB) clearEmbeddings(database string, scopedStorage storage.Engine) (int, error) {
	ctx, release, admitted := db.RetainBackground()
	if !admitted {
		return 0, storage.ErrStorageClosed
	}
	defer release()
	// Strip the namespace wrapper. The physical store retains its WAL and
	// exposes the same prefix-reset operation through its decorators.
	engine := scopedStorage
	idPrefix := ""

	// Unwrap NamespacedEngine first (DB instances are scoped to a single database namespace)
	if namespacedEngine, ok := engine.(*storage.NamespacedEngine); ok {
		idPrefix = namespacedEngine.Namespace() + ":"
		engine = namespacedEngine.GetInnerEngine()
	}

	// Storage publishes each accepted reset through the existing per-node
	// refresh owner. Catch up those reservations before returning, including
	// completed nodes of a partial reset, without discarding newer vectors.
	native, ok := engine.(interface{ ClearAllEmbeddingsForPrefix(string) (int, error) })
	// MemoryEngine embeds Badger's methods. Keep regeneration limited to
	// the same persistent storage implementations as the public reset API.
	_, inMemory := engine.(*storage.MemoryEngine)
	if !ok || inMemory {
		return 0, localizedError(localization.NornicDBCoreClearEmbeddingsUnsupported(), nil)
	}
	count, err := native.ClearAllEmbeddingsForPrefix(idPrefix)
	if count > 0 {
		db.searchServicesMu.RLock()
		entry := db.searchServices[database]
		db.searchServicesMu.RUnlock()
		if entry != nil && entry.svc != nil {
			err = errors.Join(err, entry.svc.CatchUpPendingRefreshes(ctx))
		}
		// The reset leaves a node's source revision unchanged. Forget its prior
		// successful embedding before the worker claims it again; otherwise
		// the recent-revision guard defers regeneration despite the durable
		// pending marker. Do this for completed nodes even on a partial clear.
		db.mu.RLock()
		queue := db.embedQueue
		db.mu.RUnlock()
		if queue != nil {
			queue.forgetDatabaseRecentEmbeddings(database)
			queue.TriggerImmediate()
		}
	}
	return count, err
}

// DecayInfo contains decay system information for monitoring.
type DecayInfo struct {
	Enabled             bool          `json:"enabled"`
	VisibilityThreshold float64       `json:"visibilityThreshold"`
	FlushInterval       time.Duration `json:"flushInterval"`
}

// GetDecayInfo returns information about the decay system configuration.
func (db *DB) GetDecayInfo() *DecayInfo {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if !db.config.Memory.DecayEnabled {
		return &DecayInfo{Enabled: false}
	}
	return &DecayInfo{
		Enabled:             true,
		VisibilityThreshold: db.config.Memory.VisibilityThreshold,
		FlushInterval:       db.config.Memory.DecayInterval,
	}
}

// GetCypherExecutor returns the Cypher executor for this database.
// This is used by GraphQL and other integrations that need direct access to the executor.
func (db *DB) GetCypherExecutor() *cypher.StorageExecutor {
	// Fixed at Open. A query must reach the storage read gate even
	// while native restore holds the database administration lock.
	return db.cypherExecutor
}

// GetEmbedQueue returns the embedding queue for this database.
// This is used by GraphQL and other integrations that need to wire up
// embedding callbacks for namespaced executors.
func (db *DB) GetEmbedQueue() *EmbedQueue {
	db.embedQueueMu.RLock()
	defer db.embedQueueMu.RUnlock()
	return db.embedQueue
}

// GetAccessFlusher returns the active knowledge-policy AccessFlusher, or
// nil when decay is disabled / not yet constructed. Exposed so the
// observability layer can install a passive-scrape callback reading
// flusher.BufferFullness().
func (db *DB) GetAccessFlusher() *knowledgepolicy.AccessFlusher {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.accessFlusher
}

// GetReplicator returns the active replicator (nil when running in
// standalone mode or before maybeEnableReplication has run). Used by
// cmd/nornicdb to inject Plan-04-06 ReplicationMetrics via the
// replication.MetricsAware optional interface.
func (db *DB) GetReplicator() replication.Replicator {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.replicator
}

// Cypher executes a Cypher query.
func (db *DB) Cypher(ctx context.Context, query string, params map[string]any) ([]map[string]any, error) {
	if db.work.Closing() {
		return nil, ErrClosed
	}
	executor := db.GetCypherExecutor()

	// The executor's shared lifetime guard joins this statement. Do not hold
	// mu while it runs: Close needs the lock to cancel a blocked embedding.
	result, err := executor.Execute(ctx, query, params)
	if err != nil {
		return nil, err
	}

	// Convert to []map[string]any format
	results := make([]map[string]any, len(result.Rows))
	for i, row := range result.Rows {
		results[i] = make(map[string]any)
		for j, col := range result.Columns {
			if j < len(row) {
				results[i][col] = row[j]
			}
		}
	}

	return results, nil
}

// unwrapToBadgerEngine walks the engine wrapper chain to find the underlying BadgerEngine.
func unwrapToBadgerEngine(eng storage.Engine) *storage.BadgerEngine {
	badger, ok := storage.UnwrapEngine(eng).(*storage.BadgerEngine)
	if !ok {
		return nil
	}
	return badger
}

// SetEmbeddingLabelPolicy configures managed-embedding admission for one database. When it
// returns, no text of a node leaves any more that the new policy excludes.
func (db *DB) SetEmbeddingLabelPolicy(dbName string, eligible, excluded []string) {
	if badger := db.embeddingPolicies(); badger != nil {
		badger.SetEmbeddingLabelPolicy(dbName, eligible, excluded)
	}
	if queue := db.GetEmbedQueue(); queue != nil {
		queue.awaitQuestions()
	}
}

// searchBuildResult is one database's outcome of the startup search index
// build: built, skipped (search disabled) or deferred (warming=lazy), or an
// error.
type searchBuildResult struct {
	dbName  string
	err     error
	outcome string // "built" | "skipped" | "deferred"
}

// searchBuildSummary counts the startup search build's outcomes.
type searchBuildSummary struct {
	built, skipped, deferred, failed int
}

// summarizeSearchBuilds drains the startup search build's results, logs each
// database's outcome (per database only when there are several) and one
// summary line, and returns the counts. An error after ctx is canceled is a
// shutdown, not a failure. It runs in Open's background warmup goroutine.
func summarizeSearchBuilds(ctx context.Context, dbCount int, results <-chan searchBuildResult) searchBuildSummary {
	var built, skipped, deferred, failed int
	for res := range results {
		if res.err != nil {
			if ctx.Err() != nil {
				log.Printf("🔍 Search index build cancelled for db %s (shutdown)", res.dbName)
				continue
			}
			log.Printf("⚠️  Failed to build search indexes for db %s: %v", res.dbName, res.err)
			failed++
			continue
		}
		switch res.outcome {
		case "skipped":
			skipped++
			if dbCount > 1 {
				log.Printf("✅ Search disabled for db %s — no build ran", res.dbName)
			}
		case "deferred":
			deferred++
			if dbCount > 1 {
				log.Printf("✅ Search warming=lazy for db %s — build deferred to first query", res.dbName)
			}
		default:
			built++
			if dbCount > 1 {
				log.Printf("✅ BM25 + vector indexes built for db %s", res.dbName)
			}
		}
	}
	// Summary line. Only print "indexes ready" when at least one DB actually
	// built; otherwise the line would be misleading (the user explicitly
	// disabled or deferred all of them).
	switch {
	case dbCount == 1 && built == 1:
		log.Printf("✅ BM25 + vector search indexes ready (default database)")
	case built > 0 && (skipped+deferred) > 0:
		log.Printf("✅ Search lifecycle: %d built, %d skipped (disabled), %d deferred (lazy)", built, skipped, deferred)
	case built > 0:
		log.Printf("✅ BM25 + vector search indexes ready for %d database(s)", built)
	case skipped > 0 && deferred == 0:
		log.Printf("ℹ️  Search disabled for all %d database(s) — no indexes built", skipped)
	case deferred > 0 && skipped == 0:
		log.Printf("ℹ️  Search warming=lazy for all %d database(s) — indexes deferred to first query", deferred)
	case skipped+deferred > 0:
		log.Printf("ℹ️  Search lifecycle: %d skipped (disabled), %d deferred (lazy) — no indexes built", skipped, deferred)
	}
	if failed > 0 {
		log.Printf("⚠️  Search index build failed for %d database(s)", failed)
	}
	return searchBuildSummary{built: built, skipped: skipped, deferred: deferred, failed: failed}
}
