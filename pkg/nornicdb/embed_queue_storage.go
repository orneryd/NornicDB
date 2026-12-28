package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// readEmbeddingNode resolves the physical store before taking a versioned
// projection. Full caller-authority images are scoped separately at dispatch.
func (ew *EmbedWorker) readEmbeddingNode(ctx context.Context, id storage.NodeID, forAuthority bool) (*storage.Node, error) {
	engine, err := ew.storeOf(id)
	if err != nil {
		return nil, err
	}
	if forAuthority || ew.config == nil {
		return storage.ReadNodeForEmbedding(ctx, engine, id, nil, nil)
	}
	return storage.ReadNodeForEmbedding(ctx, engine, id, ew.config.PropertiesInclude, ew.config.PropertiesExclude)
}

// storeOf is the physical store of a node, for work on it.
func (ew *EmbedWorker) storeOf(id storage.NodeID) (storage.Engine, error) {
	if routed, ok := ew.storage.(*embeddingQueueStorage); ok {
		return routed.storeForNode(id)
	}
	return ew.storage, nil
}

// providerProperties narrows a full caller-authority snapshot before a
// structured submission. Ordinary claims already own the scoped map.
func (ew *EmbedWorker) providerProperties(node *storage.Node) map[string]any {
	if token := node.EmbeddingAttempt(); token == nil || !token.RequireExactBody {
		return node.Properties
	}
	policy := storage.EmbeddingTextPolicy{Include: ew.config.PropertiesInclude, Exclude: ew.config.PropertiesExclude}
	props := make(map[string]any)
	for k, v := range node.Properties {
		if policy.SelectsProperty(k) {
			props[k] = storage.CopyValue(v, nil)
		}
	}
	return props
}

// SetEmbeddingStoreCatalog supplies the databases of the server: which exist, which are
// started, and the store of each. Every server has it, also in memory and in a cluster.
// The worker owns its existing claims, provider selection, and retry scheduler.
func (db *DB) SetEmbeddingStoreCatalog(manager *multidb.DatabaseManager) {
	db.embedStoreCatalog.Store(manager)
	if manager != nil {
		manager.OnStatusChange(db.databaseStatusChanged)
	}
}

// newEmbedQueue is the one place that makes and wires the queue of this server, which
// processes fully qualified node IDs across the physical stores. The workers start last:
// none claims a node before it can ask for the pause and the setting of its database.
func (db *DB) newEmbedQueue(embedder embed.Embedder, config *EmbedWorkerConfig) *EmbedQueue {
	if config == nil {
		config = DefaultEmbedWorkerConfig()
	}
	wired := *config
	wired.DeferWorkerStart = true
	wired.Paused = db.embeddingPause.paused.Load
	queue := NewEmbedQueue(embedder, db.embeddingQueueStorage(), &wired)
	queue.setEmbeddingDecision(db.decideNodeEmbedding)
	if db.embedQueueYieldFn != nil {
		queue.SetShouldYield(db.embedQueueYieldFn)
	}
	// Update the search index after embedding and run inference. IndexNode is idempotent
	// (it uses a map keyed by node ID), so if the storage OnNodeUpdated callback also
	// calls it, no double-counting occurs.
	queue.SetOnEmbedded(db.onNodeEmbedded)
	if !config.DeferWorkerStart {
		queue.StartWorkers()
	}
	return queue
}

// embeddingNodesGone tells the queue of deleted nodes (EmbedWorker.nodesGone).
func (db *DB) embeddingNodesGone(id string, prefix bool) {
	if queue := db.GetEmbedQueue(); queue != nil {
		queue.nodesGone(id, prefix)
	}
}

// nodesIn tells the nodes of one physical store from those of the others.
func (db *DB) nodesIn(store storage.Engine) func(id string) bool {
	catalog, store := db.embedStoreCatalog.Load(), storage.UnwrapEngine(store)
	return func(id string) bool {
		if catalog == nil {
			return true
		}
		database, _ := db.EmbeddingDatabaseOfNodeID(storage.NodeID(id))
		engine, err := catalog.OpenGraphStore(database)
		return err == nil && storage.UnwrapEngine(engine) == store
	}
}

func (db *DB) embeddingQueueStorage() storage.Engine {
	if root, ok := db.baseStorage.(*storage.WALEngine); ok {
		return &embeddingQueueStorage{WALEngine: root, catalog: &db.embedStoreCatalog}
	}
	return db.baseStorage
}

// An embedding queue uses fully qualified node IDs. Store-wide scans visit
// each physical store once. Point operations use the matching WAL and Badger.
type embeddingQueueStorage struct {
	*storage.WALEngine
	catalog *atomic.Pointer[multidb.DatabaseManager]
	next    atomic.Uint64
}

func (s *embeddingQueueStorage) storeForNode(id storage.NodeID) (storage.Engine, error) {
	name, _, _ := splitQualifiedID(string(id))
	return s.storeForNamespace(name)
}

func (s *embeddingQueueStorage) storeForNamespace(name string) (storage.Engine, error) {
	if manager := s.catalog.Load(); manager != nil && name != "" {
		return s.shared(manager.BackgroundGraphStore(name))
	}
	return s.WALEngine, nil
}

// shared puts this server's WAL in the place of the shared store that the catalog has. In a
// cluster that is the replicated one, which takes no vectors: each server makes its own.
func (s *embeddingQueueStorage) shared(engine storage.Engine, err error) (storage.Engine, error) {
	if err == nil && storage.UnwrapEngine(engine) == storage.UnwrapEngine(s.WALEngine) {
		return s.WALEngine, nil
	}
	return engine, err
}

func (s *embeddingQueueStorage) stores() []storage.Engine {
	if manager := s.catalog.Load(); manager != nil {
		return append(manager.ActiveDedicatedGraphStores(), s.WALEngine)
	}
	return []storage.Engine{s.WALEngine}
}

func (s *embeddingQueueStorage) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	engine, err := s.storeForNode(id)
	if err != nil {
		return nil, err
	}
	return engine.GetNode(ctx, id)
}

func (s *embeddingQueueStorage) GetNodeWithoutEmbeddings(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	engine, err := s.storeForNode(id)
	if err != nil {
		return nil, err
	}
	if reader, ok := engine.(storage.NodeWithoutEmbeddingsReader); ok {
		return reader.GetNodeWithoutEmbeddings(ctx, id)
	}
	return engine.GetNode(ctx, id)
}

func (s *embeddingQueueStorage) FindNodeNeedingEmbedding(ctx context.Context) (*storage.Node, error) {
	return s.FindAdmittedEmbeddingCandidate(ctx, nil)
}

// FindAdmittedEmbeddingCandidate looks through the stores in turn. One with a node that
// can't be read now does not hold up the others.
func (s *embeddingQueueStorage) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(storage.NodeID) bool) (*storage.Node, error) {
	stores := s.stores()
	start := 0
	if len(stores) > 1 {
		start = int((s.next.Add(1) - 1) % uint64(len(stores)))
	}
	var unreadable error
	for offset := range stores {
		engine := stores[(start+offset)%len(stores)]
		node, err := storage.FindAdmittedEmbeddingCandidate(ctx, engine, admits)
		if engine != s.WALEngine && errors.Is(err, storage.ErrStorageClosed) {
			continue
		}
		if errors.Is(err, storage.ErrPendingNodeUnreadable) {
			unreadable = err
			continue
		}
		if node != nil || err != nil {
			return node, err
		}
	}
	return nil, unreadable
}

func (s *embeddingQueueStorage) CountPendingEmbeddingIDs(ctx context.Context, accept func([]byte) bool) int {
	count, _ := s.ReadPendingEmbeddingCount(ctx, accept)
	return count
}

func (s *embeddingQueueStorage) ReadPendingEmbeddingCount(ctx context.Context, accept func([]byte) bool) (int, error) {
	count := 0
	for _, engine := range s.stores() {
		pending, err := storage.ReadPendingEmbeddingCount(ctx, engine, accept)
		count += pending
		if err != nil {
			return count, err
		}
	}
	return count, nil
}

// openStoreForNode is storeForNode for what is derived from the nodes: the pending index and
// the vectors of an answer. That goes on while a database is stopped, so that nothing is
// lost.
func (s *embeddingQueueStorage) openStoreForNode(id storage.NodeID) (storage.Engine, error) {
	name, _, _ := splitQualifiedID(string(id))
	if manager := s.catalog.Load(); manager != nil && name != "" {
		return s.shared(manager.OpenGraphStore(name))
	}
	return s.WALEngine, nil
}

func (s *embeddingQueueStorage) MarkNodeEmbedded(id storage.NodeID) {
	engine, err := s.openStoreForNode(id)
	if err == nil {
		if index, ok := engine.(EmbeddingIndexManager); ok {
			index.MarkNodeEmbedded(id)
		}
	}
}

func (s *embeddingQueueStorage) AddToPendingEmbeddings(id storage.NodeID) {
	engine, err := s.openStoreForNode(id)
	if err == nil {
		if index, ok := engine.(interface{ AddToPendingEmbeddings(storage.NodeID) }); ok {
			index.AddToPendingEmbeddings(id)
		}
	}
}

// RefreshPendingEmbeddings refreshes every open store, also after one has failed. That of
// a stopped database is among them: its setting can change meanwhile, and nothing asks
// for a scan when it is started again.
func (s *embeddingQueueStorage) RefreshPendingEmbeddings(ctx context.Context) (int, error) {
	stores := []storage.Engine{s.WALEngine}
	if manager := s.catalog.Load(); manager != nil {
		stores = append(stores, manager.OpenDedicatedGraphStores()...)
	}
	count := 0
	var failed error
	for _, engine := range stores {
		added, err := storage.RefreshPendingEmbeddings(ctx, engine)
		count += added
		if engine != s.WALEngine && errors.Is(err, storage.ErrStorageClosed) {
			continue // its database has been dropped
		}
		failed = errors.Join(failed, err)
	}
	return count, failed
}

func (s *embeddingQueueStorage) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if visit == nil {
		return storage.ErrInvalidData
	}
	if name, _, qualified := strings.Cut(opts.Prefix, ":"); qualified && name != "" {
		engine, err := s.storeForNamespace(name)
		if err != nil {
			return err
		}
		return engine.StreamNodesWithOptions(ctx, opts, visit)
	}
	for _, engine := range s.stores() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var visitErr error
		err := engine.StreamNodesWithOptions(ctx, opts, func(node *storage.Node) error {
			visitErr = visit(node)
			return visitErr
		})
		if errors.Is(visitErr, storage.ErrIterationStopped) {
			return nil
		}
		if visitErr == nil && engine != s.WALEngine && errors.Is(err, storage.ErrStorageClosed) {
			continue
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *embeddingQueueStorage) StreamParkedEmbeddingFailures(ctx context.Context, visit func(storage.NodeID, map[string]any) error) (int, error) {
	count := 0
	for _, engine := range s.stores() {
		if err := ctx.Err(); err != nil {
			return count, err
		}
		streamer, ok := engine.(storage.EmbeddingFailureStreamer)
		if !ok {
			return count, fmt.Errorf("storage engine %T does not support embedding failure scans", engine)
		}
		var visitErr error
		visited, err := streamer.StreamParkedEmbeddingFailures(ctx, func(id storage.NodeID, meta map[string]any) error {
			visitErr = visit(id, meta)
			return visitErr
		})
		count += visited
		if errors.Is(visitErr, storage.ErrIterationStopped) {
			return count, nil
		}
		if visitErr == nil && engine != s.WALEngine && errors.Is(err, storage.ErrStorageClosed) {
			continue
		}
		if err != nil {
			return count, err
		}
	}
	return count, ctx.Err()
}
