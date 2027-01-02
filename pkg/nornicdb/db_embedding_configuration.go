package nornicdb

import (
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func configureEmbeddingStore(engine *storage.BadgerEngine, config *Config) {
	options := config.EmbeddingWorker
	engine.SetEmbeddingsEnabled(config.Memory.EmbeddingEnabled)
	engine.SetEmbeddingLabelPolicy("", options.EligibleLabels, options.ExcludedLabels)
	engine.SetEmbeddingTextPolicy(embeddingutil.TextPolicy(embeddingutil.EmbedTextOptionsFromFields(
		options.PropertiesInclude, options.PropertiesExclude, options.IncludeLabels)))
}

// embeddingMarksCorrected has the queue look for nodes that wait although nobody has written them
// (storage.BadgerEngine.OnEmbeddingMarksCorrected).
func (db *DB) embeddingMarksCorrected(missing bool) {
	queue := db.GetEmbedQueue()
	switch {
	case queue == nil:
	case missing:
		queue.turns.ask()
		queue.signalAllWorkers()
	default:
		queue.signalTrigger()
	}
}

// embeddingPolicies is the engine that holds the embedding settings of every database,
// also of those with a store of their own (openIsolatedStore), stopped or not.
func (db *DB) embeddingPolicies() *storage.BadgerEngine {
	return unwrapToBadgerEngine(db.baseStorage)
}

// publishEmbedderLocked makes embedder the registry's provider for key. Every
// publication has a number of its own, so a replaced provider is recognized
// without comparing providers. The caller holds embedderRegistryMu.
func (db *DB) publishEmbedderLocked(key string, embedder embed.Embedder) {
	if db.embedderRegistry == nil {
		db.embedderRegistry = make(map[string]embed.Embedder)
	}
	if db.embedderNumbers == nil {
		db.embedderNumbers = make(map[string]uint64)
	}
	db.lastEmbedderNumber++
	db.embedderRegistry[key] = embedder
	db.embedderNumbers[key] = db.lastEmbedderNumber
}

// SetDefaultEmbedConfig binds the default provider configuration for per-database
// embedder selection and failure diagnostics. It may be set before or after the
// provider is published.
func (db *DB) SetDefaultEmbedConfig(defaultConfig *embed.Config) {
	if defaultConfig == nil {
		return
	}
	db.mu.Lock()
	eq := db.embedQueue
	closed := db.work.Closing()
	db.mu.Unlock()
	if closed {
		return
	}
	key := embedConfigKey(defaultConfig)
	configCopy := *defaultConfig
	db.embedderRegistryMu.Lock()
	db.defaultEmbedConfig = &configCopy
	if eq != nil {
		if defaultEmbedder := eq.currentEmbedder(); defaultEmbedder != nil {
			db.publishEmbedderLocked(key, defaultEmbedder)
			db.defaultEmbedKey = key
		}
	}
	db.embedderRegistryMu.Unlock()
	db.refreshEmbedFailureRedactor()
	db.wakeRelationshipEmbedding()
}

func (db *DB) registerDefaultEmbedder(embedder embed.Embedder) {
	if embedder == nil {
		return
	}
	db.embedderRegistryMu.Lock()
	if db.defaultEmbedConfig != nil {
		key := embedConfigKey(db.defaultEmbedConfig)
		db.publishEmbedderLocked(key, embedder)
		db.defaultEmbedKey = key
	}
	db.embedderRegistryMu.Unlock()
}

// SetEmbedConfigForDB sets the optional resolver that returns resolved embed config for a database.
// When set, EmbedQueryForDB uses the embedder registry (get or create by config key) instead of the global embedder.
func (db *DB) SetEmbedConfigForDB(fn func(dbName string) (*embed.Config, error)) {
	defer db.wakeRelationshipEmbedding()
	db.mu.Lock()
	db.embedConfigForDB = fn
	queue := db.embedQueue
	db.mu.Unlock()
	if queue == nil {
		return
	}
	if fn == nil {
		queue.SetEmbedderResolver(nil)
		db.refreshEmbedFailureRedactor()
		return
	}
	queue.SetEmbedderResolver(func(nodeID storage.NodeID) (embed.Embedder, error) {
		dbName, _, ok := splitQualifiedID(string(nodeID))
		if !ok {
			return nil, nil
		}
		return db.getOrCreateEmbedderForDB(dbName)
	})
	db.refreshEmbedFailureRedactor()
}

// refreshEmbedFailureRedactor binds the durable error owner to the same
// default or per-database config that selects the provider. This runs when
// configuration changes and on the worker's failure/read paths, not per query.
func (db *DB) refreshEmbedFailureRedactor() {
	db.mu.RLock()
	queue := db.embedQueue
	configForDB := db.embedConfigForDB
	db.mu.RUnlock()
	if queue == nil {
		return
	}
	db.embedderRegistryMu.RLock()
	var defaultConfig *embed.Config
	if db.defaultEmbedConfig != nil {
		copy := *db.defaultEmbedConfig
		defaultConfig = &copy
	}
	db.embedderRegistryMu.RUnlock()
	queue.SetFailureErrorRedactor(func(nodeID storage.NodeID, failure error) error {
		config := defaultConfig
		if configForDB != nil {
			if dbName, _, qualified := splitQualifiedID(string(nodeID)); qualified {
				if resolved, err := configForDB(dbName); err == nil && resolved != nil {
					config = resolved
				}
			}
		}
		if config == nil {
			return observability.RedactError(failure)
		}
		return observability.RedactClientError(failure, config.APIURL, config.APIKey)
	})
}

// SetDatabaseEmbeddingsEnabled applies the persisted managed-generation setting.
// Enabling requests a background pending-index refresh so records written while
// disabled become eligible without blocking the admin request on a full scan.
// After it is disabled, no text of this database leaves any more.
func (db *DB) SetDatabaseEmbeddingsEnabled(database string, enabled bool) {
	engine := db.embeddingPolicies()
	if engine == nil {
		return
	}
	changed := engine.SetDatabaseEmbeddingsEnabled(database, enabled)
	db.mu.RLock()
	queue := db.embedQueue
	db.mu.RUnlock()
	if queue != nil && changed {
		if enabled {
			queue.turns.ask()
		} else {
			queue.awaitQuestions()
		}
		queue.signalAllWorkers()
	}
	if enabled && changed {
		db.wakeRelationshipEmbedding()
	}
}
