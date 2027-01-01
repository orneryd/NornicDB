package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/storage/lifecycle"
	"go.opentelemetry.io/otel/trace"
)

// isolatedWALEngine is the store of a database of its own: a WALEngine that also ends its
// lifecycle and records the clean shutdown when it is closed.
type isolatedWALEngine struct {
	*storage.WALEngine
	indexesHealthy bool
	lifecycle      *lifecycle.MVCCLifecycleManager
	closeOnce      sync.Once
	closeErr       error
}

// AliasedEngine implements storage.EngineAlias.
func (e *isolatedWALEngine) AliasedEngine() storage.Engine { return e.WALEngine }

func (e *isolatedWALEngine) Close() error {
	e.closeOnce.Do(func() {
		if e.lifecycle != nil {
			e.lifecycle.StopLifecycle()
		}
		markerErr := markStorageCleanShutdown(context.Background(), e.WALEngine, e.indexesHealthy)
		e.closeErr = errors.Join(markerErr, e.WALEngine.Close())
	})
	return e.closeErr
}

// SetIsolatedStoresClose retires dedicated stores after serving and background work have stopped.
func (db *DB) SetIsolatedStoresClose(closeStores func() error) {
	db.dbConfigResolverMu.Lock()
	db.closeIsolatedStores = closeStores
	db.dbConfigResolverMu.Unlock()
}

func (db *DB) openDefaultEngine(root storage.Engine, name string) (storage.Engine, error) {
	owner := db.IsolatedStoreConfig()
	if owner == nil {
		return root, nil
	}
	ctx := db.LifetimeContext()
	detail, err := multidb.DefaultStoreDetail(ctx, root, name)
	if err != nil {
		return nil, fmt.Errorf("resolve default database %q: %w", name, err)
	}
	if detail.ID == "" {
		return root, nil
	}
	engine, err := owner.Open(ctx, name, detail.ID, detail.Options, false)
	if err != nil {
		return nil, fmt.Errorf("open default database %q: %w", name, err)
	}
	db.isolatedDefaultID, db.isolatedDefault = detail.ID, engine
	return engine, nil
}

// IsolatedStoreConfig supplies a separate Badger and WAL pair to the catalog
// owner on persistent standalone servers. The catalog stays in the root store.
func (db *DB) IsolatedStoreConfig() *multidb.IsolatedStoreConfig {
	if db.config == nil || db.config.Database.DataDir == "" || db.cluster == nil || db.cluster.mode != replication.ModeStandalone {
		return nil
	}
	root := db.config.Database.DataDir
	return &multidb.IsolatedStoreConfig{
		RetireSearch: func(name string) {
			db.DropSearchServiceState(name)
			db.embeddingNodesGone(name+":", true)
		},
		DefaultPlaintext: !db.encryptionEnabled && !hasStorageKeySettings(db.config),
		ValidateEncryption: func(options map[string]string, isolated bool) error {
			return db.validateDatabaseEncryptionOptions(options, isolated)
		},
		Create: func(ctx context.Context, name string, options map[string]string) (string, storage.Engine, error) {
			if err := ctx.Err(); err != nil {
				return "", nil, err
			}
			id, dir, err := storage.CreatePreparedDatabaseDirectory(root, name)
			if err != nil {
				return "", nil, err
			}
			engine, err := db.openIsolatedStore(ctx, dir, name, options, nil, false, true)
			if err != nil {
				return "", nil, errors.Join(err, os.RemoveAll(dir))
			}
			if err := storage.SealPreparedDatabase(dir, storage.PreparedDatabase{Database: name}); err != nil {
				return "", nil, errors.Join(err, engine.Close(), os.RemoveAll(dir))
			}
			return id, engine, nil
		},
		Open: func(ctx context.Context, name, id string, options map[string]string, verify bool) (storage.Engine, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			// The embedded default already holds the Badger directory lock.
			if !verify && db.isolatedDefault != nil && id == db.isolatedDefaultID && name == db.defaultDatabaseName() {
				return db.isolatedDefault, nil
			}
			readStore := storage.ReadPreparedDatabaseSeal
			if verify {
				readStore = storage.ReadPreparedDatabase
			}
			dir, graph, err := readStore(root, id, name)
			if err != nil {
				return nil, err
			}
			return db.openIsolatedStore(ctx, dir, name, options, &graph, verify, false)
		},
		Drop: func(id string) error {
			dir, err := storage.PreparedDatabaseDirectory(root, id)
			if err != nil {
				return err
			}
			parent := filepath.Dir(dir)
			info, err := os.Lstat(parent)
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			if !info.IsDir() {
				return storage.ErrInvalidData
			}
			if err := os.RemoveAll(dir); err != nil {
				return err
			}
			return storage.SyncDir(parent)
		},
	}
}

// ValidateDatabaseEncryptionOptions checks create options against the physical
// store and externally configured key providers before catalog publication.
func (db *DB) ValidateDatabaseEncryptionOptions(options map[string]string, isolated bool) error {
	return db.validateDatabaseEncryptionOptions(options, isolated)
}

func (db *DB) validateDatabaseEncryptionOptions(options map[string]string, isolated bool) error {
	mode := options[multidb.OptionEncryption]
	provider := options[multidb.OptionEncryptionProvider]
	keyURI := options[multidb.OptionEncryptionKeyURI]
	credentialRef := options[multidb.OptionEncryptionCredentialRef]
	suite := options[multidb.OptionRecoverySnapshotEncryptionSuite]
	if !isolated {
		if credentialRef != "" {
			return fmt.Errorf("shared database cannot select an independent encryption credential: %w", storage.ErrInvalidData)
		}
		if !db.encryptionEnabled && (provider != "" || keyURI != "" || suite != "") {
			return fmt.Errorf("plaintext shared store cannot select encryption settings: %w", storage.ErrInvalidData)
		}
		rootSuite := multidb.EncryptionPlaintext
		if db.encryptionEnabled {
			rootSuite = db.config.Database.EncryptionSuite
			if rootSuite == "" {
				rootSuite = multidb.EncryptionAES256
			}
		}
		if mode != "" && mode != rootSuite {
			return fmt.Errorf("shared database encryption must match the physical root store: %w", storage.ErrInvalidData)
		}
		rootProvider := db.config.Database.EncryptionProvider
		if rootProvider == "" {
			rootProvider = "password"
		}
		rootSnapshotSuite := db.config.Database.RecoverySnapshotEncryptionSuite
		if rootSnapshotSuite == "" {
			rootSnapshotSuite = "aes-256-gcm"
		}
		if provider != "" && provider != rootProvider ||
			keyURI != "" && keyURI != sharedKeyReference(db.config) ||
			suite != "" && suite != rootSnapshotSuite {
			return fmt.Errorf("shared database encryption settings must match the physical root store: %w", storage.ErrInvalidData)
		}
		return nil
	}
	return validateIsolatedDatabaseEncryptionOptions(db.config, options)
}

func validateIsolatedDatabaseEncryptionOptions(config *Config, options map[string]string) error {
	if options[multidb.OptionEncryption] == multidb.EncryptionPlaintext {
		return nil
	}
	cfg, err := isolatedEncryptionConfig(config, options)
	if err != nil {
		return err
	}
	if err := cfg.Database.ValidateRecoverySnapshotEncryption(); err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Database.EncryptionProvider)) {
	case "", "password":
		if len(cfg.Database.EncryptionPassword) < 16 {
			return fmt.Errorf("encrypted database requires an external password of at least 16 bytes: %w", storage.ErrInvalidData)
		}
	case "local":
		if _, err := decodeProviderMasterKey(cfg.Database.EncryptionMasterKey); err != nil {
			return fmt.Errorf("invalid external local master key: %w", errors.Join(storage.ErrInvalidData, err))
		}
	case "aws-kms":
		if cfg.Database.EncryptionAWSRegion == "" || cfg.Database.EncryptionAWSKMSKeyID == "" {
			return fmt.Errorf("AWS KMS encryption requires a region and key reference: %w", storage.ErrInvalidData)
		}
	case "azure-keyvault":
		if cfg.Database.EncryptionAzureVaultName == "" || cfg.Database.EncryptionAzureKeyName == "" {
			return fmt.Errorf("Azure Key Vault encryption requires a vault and key reference: %w", storage.ErrInvalidData)
		}
	case "gcp-cloudkms":
		if cfg.Database.EncryptionGCPProject == "" || cfg.Database.EncryptionGCPLocation == "" ||
			cfg.Database.EncryptionGCPKeyRing == "" || cfg.Database.EncryptionGCPKeyName == "" {
			return fmt.Errorf("GCP Cloud KMS encryption requires a complete key reference: %w", storage.ErrInvalidData)
		}
	default:
		return fmt.Errorf("invalid database encryption provider: %w", storage.ErrInvalidData)
	}
	return nil
}

func (db *DB) isolatedStoreKey(dir string, options map[string]string, creating bool) ([]byte, error) {
	return isolatedStoreKeyWithConfig(dir, db.config, db.isolatedStoreEncryptionKey, options, creating)
}

func isolatedStoreKeyWithConfig(dir string, config *Config, rootKey []byte, options map[string]string, creating bool) ([]byte, error) {
	mode := options[multidb.OptionEncryption]
	if mode == "" { // Existing stores predate per-database encryption metadata.
		return rootKey, nil
	}
	if err := validateIsolatedDatabaseEncryptionOptions(config, options); err != nil {
		return nil, err
	}
	if mode == multidb.EncryptionPlaintext {
		return nil, nil
	}
	cfg, err := isolatedEncryptionConfig(config, options)
	if err != nil {
		return nil, err
	}
	var key []byte
	if creating {
		key, err = InitializeStorageEncryption(dir, cfg)
	} else {
		key, err = ReadStorageEncryptionKey(dir, cfg)
	}
	if err != nil {
		return nil, err
	}
	if _, err := storage.EnsureBadgerEncryptionSuite(dir, mode, key); err != nil {
		return nil, err
	}
	return key, nil
}

// InitializeIsolatedStorageEncryption provisions a restored isolated store
// from nonsecret catalog options and credentials supplied outside the backup.
func InitializeIsolatedStorageEncryption(dir string, cfg *Config, options map[string]string) ([]byte, error) {
	if cfg == nil {
		return nil, fmt.Errorf("isolated storage encryption requires external configuration: %w", storage.ErrInvalidData)
	}
	return isolatedStoreKeyWithConfig(dir, cfg, nil, options, true)
}

// ReadIsolatedStorageEncryptionKey resolves an existing dedicated store's
// external credential and verifies its physical key without provisioning.
func ReadIsolatedStorageEncryptionKey(dir string, cfg *Config, options map[string]string) ([]byte, error) {
	if cfg == nil {
		return nil, fmt.Errorf("isolated storage encryption requires external configuration: %w", storage.ErrInvalidData)
	}
	return isolatedStoreKeyWithConfig(dir, cfg, nil, options, false)
}

func (db *DB) openIsolatedStore(ctx context.Context, dir, name string, options map[string]string, graph *storage.PreparedDatabase, verify, creating bool) (storage.Engine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	badgerOpts, walConfig := resolveDurabilityOptions(dir, db.config)
	badgerOpts.StartupLogSpan = trace.SpanContextFromContext(ctx)
	// The isolated WAL writes under the record policy of this server's cluster
	// mode (NOR-412), as the root WAL does.
	walConfig.RecordPolicy = db.cluster.walRecordPolicy()
	badgerOpts.MemoryPolicy = db.memoryPolicy
	key, err := db.isolatedStoreKey(dir, options, creating)
	if err != nil {
		return nil, err
	}
	badgerOpts.EncryptionKey = key
	if len(key) != 0 {
		badgerOpts.EncryptionSuite = options[multidb.OptionEncryption]
		if badgerOpts.EncryptionSuite == "" { // Legacy isolated stores remain AES.
			badgerOpts.EncryptionSuite = multidb.EncryptionAES256
		}
	}
	walConfig.EncryptionKey = key
	if len(key) == 0 {
		walConfig.RecoverySnapshotEncryptionSuite = ""
	} else if suite := options[multidb.OptionRecoverySnapshotEncryptionSuite]; suite != "" {
		walConfig.RecoverySnapshotEncryptionSuite = suite
	}
	// An older isolated store has the same schema-loss recovery boundary as
	// the root store. Inspect it with this store's resolved key, then publish
	// a v3 baseline after accepted WAL replay and before serving traffic.
	var needsBaseline bool
	if graph != nil {
		_, manifestErr := os.Stat(filepath.Join(dir, "MANIFEST"))
		if manifestErr == nil || hasRecoverableArtifacts(ctx, dir, badgerOpts.EncryptionKey) {
			needsBaseline, err = needsSchemaRecoveryBaseline(ctx, dir, badgerOpts.EncryptionKey)
			if err != nil {
				return nil, fmt.Errorf("inspect isolated schema recovery baseline: %w", err)
			}
			if needsBaseline && badgerOpts.AllowStorageUpgrade {
				badgerOpts.BeforeStorageUpgrade = func() error { return markHistoricalRecoveryBaselinePending(dir) }
				legacy := hasLegacyRecoverySource(ctx, dir, key)
				// A canceled snapshot probe cannot establish the store's age.
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if legacy {
					if err := badgerOpts.BeforeStorageUpgrade(); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	badgerOpts.ExperimentalLayout = options[multidb.OptionPhysicalLayout] == multidb.LayoutExperimental
	badgerOpts.Projected = options[multidb.OptionProjected] == "true"
	var native *storage.BadgerEngine
	// err above belongs to the key resolution, and is reused below.
	if graph != nil && !verify {
		native, err = openPublishedIsolatedStore(ctx, dir, badgerOpts, graph)
	} else {
		native, err = storage.NewBadgerEngineWithOptions(badgerOpts)
	}
	if err != nil {
		return nil, err
	}
	if len(key) != 0 {
		if err := migrateEncryptedDurabilityArtifacts(ctx, dir, "", key); err != nil {
			return nil, errors.Join(err, native.Close())
		}
	}
	wal, err := storage.NewWAL(walConfig.Dir, walConfig)
	if err != nil {
		return nil, errors.Join(err, native.Close())
	}
	engine := storage.NewWALEngine(native, wal)
	configureEmbeddingStore(native, db.config)
	native.OnEmbeddingMarksCorrected(db.embeddingMarksCorrected)
	native.ShareEmbeddingPolicies(db.embeddingPolicies())
	native.SetChangeCapture(name, storage.ParseChangeCaptureMode(options[multidb.OptionTxLogEnrichment]))
	if _, err := storage.RecoverBufferedCommitsAtOpen(native, wal); err != nil {
		return nil, errors.Join(err, engine.Close())
	}
	if err := completeHistoricalRecoveryBaseline(ctx, dir, engine, needsBaseline); err != nil {
		return nil, errors.Join(err, engine.Close())
	}
	if verify {
		scoped := storage.NewNamespacedEngine(engine, name)
		nodes, nodeErr := scoped.NodeCount(ctx)
		edges, edgeErr := scoped.EdgeCount(ctx)
		if err := errors.Join(nodeErr, edgeErr); err != nil {
			return nil, errors.Join(err, engine.Close())
		}
		if nodes != graph.Nodes || edges != graph.Relationships {
			return nil, errors.Join(fmt.Errorf("prepared graph counts differ from the seal: %w", storage.ErrInvalidData), engine.Close())
		}
	}
	indexesHealthy := prepareDerivedIndexes(ctx, engine)
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, engine.Close())
	}
	if err := db.subscribeSearchEvents(engine); err != nil {
		return nil, errors.Join(err, engine.Close())
	}
	if db.config.Database.WALAutoCompactionEnabled {
		if err := engine.EnableAutoCompaction(filepath.Join(dir, "snapshots")); err != nil {
			return nil, errors.Join(err, engine.Close())
		}
	}
	controller := attachStorageLifecycle(db.config, native)
	if controller != nil {
		controller.StartLifecycle(db.LifetimeContext())
	}
	return &isolatedWALEngine{WALEngine: engine, indexesHealthy: indexesHealthy, lifecycle: controller}, nil
}

func openPublishedIsolatedStore(ctx context.Context, dir string, opts storage.BadgerOptions, seal *storage.PreparedDatabase) (*storage.BadgerEngine, error) {
	if err := checkRecoveryIntent(dir); err != nil {
		return nil, err
	}
	var native *storage.BadgerEngine
	err := checkRecoveryPrimary(ctx, dir, opts.EncryptionKey, true)
	missingManifest := errors.Is(err, os.ErrNotExist)
	if err == nil {
		native, err = storage.NewBadgerEngineWithOptions(opts)
		if err == nil {
			native, err = checkPriorSnapshotFailure(ctx, dir, native)
		}

	} else if !errors.Is(err, errDamagedManifest) {
		return nil, err
	}
	if !shouldRecoverBadgerOpen(ctx, dir, opts.EncryptionKey, err, missingManifest) {
		return native, err
	}
	if pending, pendingErr := historicalRecoveryBaselineIsPending(dir); pendingErr != nil {
		return nil, errors.Join(err, pendingErr)
	} else if pending {
		return nil, fmt.Errorf("isolated store cannot be rebuilt while its schema recovery baseline is pending: %w", err)
	}
	if len(opts.EncryptionKey) != 0 {
		if keyErr := storage.VerifyBadgerEncryptionKey(dir, opts.EncryptionKey); keyErr != nil {
			return nil, errors.Join(err, keyErr)
		}
		if migrationErr := migrateEncryptedDurabilityArtifacts(ctx, dir, "", opts.EncryptionKey); migrationErr != nil {
			return nil, errors.Join(err, migrationErr)
		}
	}
	recovered, preserved, recoverErr := recoverBadgerStore(ctx, dir, opts, seal)
	if recoverErr != nil {
		return nil, errors.Join(err, recoverErr)
	}
	log.Printf("Recovered isolated store %q from snapshot and WAL artifacts. Preserved files at %s", seal.Database, preserved)
	return recovered, nil
}

func attachStorageLifecycle(config *Config, native *storage.BadgerEngine) *lifecycle.MVCCLifecycleManager {
	if !config.Database.MVCCLifecycleEnabled {
		return nil
	}
	settings := lifecycle.DefaultLifecycleConfig()
	// Head-only stores still produce deletion and adjacency markers that
	// periodic pruning must retire.
	settings.Enabled = true
	settings.CycleInterval = config.Database.MVCCLifecycleCycleInterval
	settings.MaxVersionsPerKey = config.Database.MVCCRetentionMaxVersions
	settings.TTL = config.Database.MVCCRetentionTTL
	settings.MaxSnapshotLifetime = config.Database.MVCCLifecycleMaxSnapshotAge
	settings.MaxChainHardCap = config.Database.MVCCLifecycleMaxChainCap
	controller := lifecycle.NewMVCCLifecycleManager(settings, native)
	native.SetLifecycleController(controller)
	return controller
}
