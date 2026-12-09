package resolvers

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/catalogadapter"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// This file will not be regenerated automatically.
//
// It serves as dependency injection for your app, add any dependencies you require here.

// Resolver is the root resolver for the GraphQL schema.
// All operations use namespaced storage to ensure proper database isolation.
type Resolver struct {
	// DB is used only for admin operations (embeddings, search stats, etc.)
	// All node/edge operations use namespaced storage via dbManager.
	DB        *nornicdb.DB
	dbManager *multidb.DatabaseManager // Required: provides namespaced storage for all operations
	StartTime time.Time

	// EventBroker manages GraphQL subscriptions
	EventBroker *EventBroker
	// eventSubscriptionErr is returned when opening a graph subscription if
	// storage rejected event registration during resolver construction.
	eventSubscriptionErr error
}

// NewResolver creates a new resolver that uses the default database's
// namespaced storage engine. This ensures all operations executed via GraphQL
// use the correct database namespace.
//
// Parameters:
//   - db: Base database instance (used for admin operations)
//   - dbManager: Database manager (required for namespaced storage)
func NewResolver(db *nornicdb.DB, dbManager *multidb.DatabaseManager) *Resolver {
	if dbManager == nil {
		panic("dbManager is required for GraphQL resolver")
	}

	// Create event broker for GraphQL subscriptions
	broker := NewEventBroker()

	resolver := &Resolver{
		DB:          db,
		dbManager:   dbManager,
		StartTime:   time.Now(),
		EventBroker: broker,
	}

	// Wire up storage events to the broker. Subscription opening reports a
	// registration failure rather than leaving the stream silently empty.
	// Get the underlying storage engine and unwrap layers (NamespacedEngine, WALEngine)
	// to reach the event publisher.
	// Events from all namespaces reach this notifier. The broker tags each event
	// with its database and delivers it only to subscriptions bound to that DB.
	if db != nil {
		underlyingEngine := db.GetStorage()

		// Unwrap NamespacedEngine if present (from db.GetStorage())
		if namespacedEngine, ok := underlyingEngine.(*storage.NamespacedEngine); ok {
			underlyingEngine = namespacedEngine.GetInnerEngine()
		}

		// Unwrap WALEngine if present
		if walEngine, ok := underlyingEngine.(storage.EngineUnwrapper); ok {
			underlyingEngine = walEngine.GetInnerEngine()
		}

		// Helpers expose user-facing IDs while retaining the namespace as the
		// event's database routing key.
		unprefixNodeID := func(id storage.NodeID) storage.NodeID {
			if _, userID, found := strings.Cut(string(id), ":"); found {
				return storage.NodeID(userID)
			}
			return id
		}
		unprefixEdgeID := func(id storage.EdgeID) storage.EdgeID {
			if _, userID, found := strings.Cut(string(id), ":"); found {
				return storage.EdgeID(userID)
			}
			return id
		}

		// Node events
		handlers := storage.EventHandlers{NodeProjection: storage.NodeEventBody, NodeBodyDemand: broker.needsNodeBody}
		handlers.NodeCreated = func(node *storage.Node) {
			database := storage.ExtractNamespaceFromID(string(node.ID))
			// Create a copy with unprefixed ID for GraphQL
			unprefixedNode := *storage.NewNormalEventResultProjection(underlyingEngine).Node(node)
			unprefixedNode.ID = unprefixNodeID(node.ID)
			broker.PublishNodeCreatedInDatabase(database, storageNodeToModel(&unprefixedNode))
		}
		handlers.NodeUpdated = func(node *storage.Node) {
			database := storage.ExtractNamespaceFromID(string(node.ID))
			unprefixedNode := *storage.NewNormalEventResultProjection(underlyingEngine).Node(node)
			unprefixedNode.ID = unprefixNodeID(node.ID)
			broker.PublishNodeUpdatedInDatabase(database, storageNodeToModel(&unprefixedNode))
		}
		handlers.NodeDeleted = func(nodeID storage.NodeID) {
			database := storage.ExtractNamespaceFromID(string(nodeID))
			unprefixedID := unprefixNodeID(nodeID)
			broker.PublishNodeDeletedInDatabase(database, string(unprefixedID))
		}

		// Relationship (edge) events
		handlers.EdgeCreated = func(edge *storage.Edge) {
			database := storage.ExtractNamespaceFromID(string(edge.ID))
			unprefixedEdge := *storage.NewNormalEventResultProjection(underlyingEngine).Edge(edge)
			unprefixedEdge.ID = unprefixEdgeID(edge.ID)
			unprefixedEdge.StartNode = unprefixNodeID(edge.StartNode)
			unprefixedEdge.EndNode = unprefixNodeID(edge.EndNode)
			broker.PublishRelationshipCreatedInDatabase(database, storageEdgeToModel(&unprefixedEdge))
		}
		handlers.EdgeUpdated = func(edge *storage.Edge) {
			database := storage.ExtractNamespaceFromID(string(edge.ID))
			unprefixedEdge := *storage.NewNormalEventResultProjection(underlyingEngine).Edge(edge)
			unprefixedEdge.ID = unprefixEdgeID(edge.ID)
			unprefixedEdge.StartNode = unprefixNodeID(edge.StartNode)
			unprefixedEdge.EndNode = unprefixNodeID(edge.EndNode)
			broker.PublishRelationshipUpdatedInDatabase(database, storageEdgeToModel(&unprefixedEdge))
		}
		handlers.EdgeDeleted = func(edgeID storage.EdgeID) {
			database := storage.ExtractNamespaceFromID(string(edgeID))
			unprefixedID := unprefixEdgeID(edgeID)
			broker.PublishRelationshipDeletedInDatabase(database, string(unprefixedID))
		}
		resolver.eventSubscriptionErr = storage.SubscribeEvents(underlyingEngine, handlers)
	}

	return resolver
}

// getCypherExecutor returns the Cypher executor using the specified database's namespaced storage.
// If database is empty, uses the configured default database (typically "nornic").
// Enforces per-database RBAC: if request context has DatabaseAccessMode, checks CanAccessDatabase(effectiveDb).
func (r *Resolver) getCypherExecutor(ctx context.Context, database string) (*cypher.StorageExecutor, error) {
	effectiveDb, err := r.resolveCypherDatabase(ctx, database)
	if err != nil {
		return nil, err
	}
	mode := auth.RequestDatabaseAccessModeFromContext(ctx)
	if mode != nil && !mode.CanAccessDatabase(effectiveDb) {
		return nil, fmt.Errorf("access to database '%s' is not allowed", effectiveDb)
	}

	storage, err := r.dbManager.GetStorage(effectiveDb)
	if err != nil {
		return nil, fmt.Errorf("database '%s' not found: %w", effectiveDb, err)
	}

	executor := cypher.NewStorageExecutor(storage)
	if err := executor.UseDatabaseStatementCaches(r.dbManager, effectiveDb); err != nil {
		return nil, err
	}
	executor.SetDatabaseManager(&graphqlDatabaseManagerAdapter{ExecutionCatalog: catalogadapter.ForExecution(r.dbManager)})

	// Copy configuration from base DB's executor if available
	if r.DB != nil {
		// System Cypher uses metadata storage, not a data search service.
		// Query and mutation share this canonical namespace-aware setup.
		if effectiveDb != r.dbManager.SystemDatabaseName() {
			if _, err := r.DB.GetOrCreateSearchService(effectiveDb, storage); err != nil {
				return nil, err
			}
			executor.SetSearchServiceResolver(effectiveDb, r.DB.SearchServiceResolver())
		}
		baseExecutor := r.DB.GetCypherExecutor()
		if baseExecutor != nil {
			executor.SetLocalizationRenderer(baseExecutor.GetLocalizationRenderer())
			// Copy embedder for vector search queries (CALL db.index.vector.queryNodes)
			// This ensures GraphQL queries can use string-based vector search
			executor.ShareEmbedderFrom(baseExecutor)
			executor.ShareInferenceManagerFrom(baseExecutor)
		}

		// Wire up embedding callback to use the base DB's embed queue
		// This ensures nodes created via GraphQL get automatically queued for embedding
		embedQueue := r.DB.GetEmbedQueue()
		if embedQueue != nil {
			executor.SetNodeMutatedCallback(func(nodeID string) {
				embedQueue.Enqueue(nodeID)
			})
		}
	}
	return executor, nil
}

func (r *Resolver) resolveCypherDatabase(ctx context.Context, database string) (string, error) {
	if scope := auth.RequestDatabaseScopeFromContext(ctx); scope != nil {
		resolved, allowed := scope.Resolve(database)
		if !allowed {
			return "", fmt.Errorf("access to database '%s' is not allowed", database)
		}
		return resolved, nil
	}
	if database == "" {
		return r.dbManager.DefaultDatabaseName(), nil
	}
	resolved, err := r.dbManager.ResolveDatabase(database)
	if err != nil {
		return "", fmt.Errorf("database '%s' not found: %w", database, err)
	}
	return resolved, nil
}

// authorizeDirectOperation is the boundary for GraphQL operations that may
// return without executing a Cypher statement (including empty inputs).
// Statement-driven fields retain the executor's statement permission owner.
func (r *Resolver) authorizeDirectOperation(ctx context.Context, permissions ...auth.Permission) error {
	database, err := r.resolveCypherDatabase(ctx, "")
	if err != nil {
		return err
	}
	for _, permission := range permissions {
		if !auth.RequestDatabasePermissionAllowed(ctx, database, permission) {
			return &cypher.PermissionDeniedError{Permission: string(permission)}
		}
	}
	return nil
}

// The embedding worker scans base storage across namespaces. Its trigger,
// reset and queue statistics therefore require permission on every database,
// even when the GraphQL request selects just one database.
func (r *Resolver) authorizeEmbeddingWorker(ctx context.Context, regenerate bool) error {
	// Regeneration clears stored embeddings before starting the worker. Like
	// the HTTP regenerate operation, this destructive branch requires admin.
	if request := auth.FineGrainedRequestFromContext(ctx); request != nil {
		action := "embedding.trigger"
		if regenerate {
			action = "embedding.regenerate"
		}
		if !request.Access.AllowsAllDatabases(action) {
			return auth.ErrFineGrainedForbidden
		}
		return nil
	}

	if regenerate {
		if err := r.authorizeDirectOperation(ctx, auth.PermAdmin); err != nil {
			return err
		}
	}
	var denied error
	auth.DatabasePopulationAccess(r.dbManager.ListDatabaseNames(), func(database string) bool {
		if denied != nil {
			return false
		}
		for _, permission := range []auth.Permission{auth.PermRead, auth.PermWrite} {
			if !auth.RequestDatabasePermissionAllowed(ctx, database, permission) {
				denied = &cypher.PermissionDeniedError{Permission: string(permission)}
				return false
			}
		}
		return true
	})
	return denied
}

// readableDatabase is the database a direct GraphQL reader selects, resolved
// as executeCypher resolves it, after the shared direct-read decision.
func (r *Resolver) readableDatabase(ctx context.Context) (string, error) {
	database, err := r.resolveCypherDatabase(ctx, "")
	if err != nil {
		return "", err
	}
	readable := auth.RequestDatabasePermissionAllowed(ctx, database, auth.PermRead)
	if !readable {
		denied := localization.DatabaseAccessDenied(database)
		return "", localization.NewLocalizedError("Neo.ClientError.Security.Forbidden", denied, nil)
	}
	return database, nil
}

// readDatabase is readableDatabase and its storage for search and similarity.
func (r *Resolver) readDatabase(ctx context.Context) (string, storage.Engine, error) {
	database, err := r.readableDatabase(ctx)
	if err != nil {
		return "", nil, err
	}
	// A composite's storage reads every constituent, which this one decision
	// on the composite does not cover; the REST search and similarity routes
	// refuse it the same way.
	if r.dbManager.IsCompositeDatabase(database) {
		return "", nil, fmt.Errorf("search on composite database '%s' is not supported; target a constituent database explicitly", database)
	}
	engine, err := r.dbManager.GetStorage(database)
	if err != nil {
		return "", nil, fmt.Errorf("database '%s' not found: %w", database, err)
	}
	return database, engine, nil
}

// subscriptionSelection retains the requested default selection for live checks,
// and the existing explicit-target requirement for
// composite subscriptions after the shared direct-read decision.
func (r *Resolver) subscriptionSelection(ctx context.Context) (string, error) {
	database, err := r.readableDatabase(ctx)
	if err != nil {
		return "", err
	}
	if r.dbManager.IsCompositeDatabase(database) {
		return "", fmt.Errorf("subscriptions on composite database '%s' are not supported; target a constituent database explicitly", database)
	}
	// The broker binds the canonical database itself. Passing the canonical
	// name here would discard a selected default alias before live checks.
	if auth.RequestDatabaseScopeFromContext(ctx) != nil {
		return "", nil
	}
	return database, nil
}

// executeCypher executes a Cypher query using the specified database's namespaced storage.
// If database is empty, uses the default database.
// Authorization is derived from the Cypher statement and enforced by the executor.
func (r *Resolver) executeCypher(ctx context.Context, query string, params map[string]interface{}, database string) (*nornicdb.CypherResult, error) {
	effectiveDb, err := r.resolveCypherDatabase(ctx, database)
	if err != nil {
		return nil, err
	}
	// The principal's one permission resolver (cypher.PrincipalAccess, which
	// the server attaches to the request): the executor authorizes the
	// statement and every database it selects with it, and the principal's
	// boosted procedure grants come with the request too, as on HTTP and
	// Bolt.
	if allows := auth.RequestEntitlementResolverFromContext(ctx); allows != nil {
		ctx = cypher.WithDatabasePermissionResolver(ctx, effectiveDb, func(database, permission string) bool {
			return allows(database, auth.Permission(permission))
		})
	}
	executor, err := r.getCypherExecutor(ctx, effectiveDb)
	if err != nil {
		return nil, err
	}

	result, err := executor.Execute(cypher.WithClientStatement(ctx), query, params)
	if err != nil {
		return nil, err
	}

	return &nornicdb.CypherResult{
		Columns: result.Columns,
		Rows:    result.Rows,
	}, nil
}

// getStorage returns the default database's namespaced storage engine.
func (r *Resolver) getStorage() (storage.Engine, error) {
	return r.dbManager.GetDefaultStorage()
}
