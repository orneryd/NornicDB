package server

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/bolt"
	nornicConfig "github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/nornicgrpc"
	nornicpb "github.com/orneryd/nornicdb/pkg/nornicgrpc/gen"
	"github.com/orneryd/nornicdb/pkg/qdrantgrpc"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"google.golang.org/grpc"
)

func (s *Server) grpcDatabaseAccessForRoles(roles []string, database string) auth.ResolvedAccess {
	_, access := s.databaseAccessForRoles(roles, database, s.GetDatabaseAccessModeForRoles(roles), true)
	return access
}

func (s *Server) startQdrantGRPC() error {
	s.mu.Lock()
	provider := s.qdrantGRPCServer
	s.mu.Unlock()
	if provider != nil && provider.IsRunning() {
		return nil
	}

	features := s.config.Features
	if features == nil {
		globalConfig := nornicConfig.LoadFromEnv()
		features = &globalConfig.Features
		s.config.Features = features
	}

	if !features.QdrantGRPCEnabled {
		return nil
	}

	dbName := s.dbManager.DefaultDatabaseName()
	storageEngine, err := s.dbManager.GetStorage(dbName)
	if err != nil {
		return fmt.Errorf("qdrant grpc: failed to get storage for database %q: %w", dbName, err)
	}

	searchSvc, err := s.db.GetOrCreateSearchService(dbName, storageEngine)
	if err != nil {
		return fmt.Errorf("qdrant grpc: failed to get search service for database %q: %w", dbName, err)
	}

	baseStorage := s.db.GetBaseStorageForManager()

	cfg := qdrantgrpc.DefaultConfig()
	cfg.Logger = s.config.Logger
	cfg.NativeBackupKey = s.db.NativeBackupWriteKey()
	cfg.Localizer = s.localizer
	if features.QdrantGRPCListenAddr != "" {
		cfg.ListenAddr = features.QdrantGRPCListenAddr
	}
	// If NornicDB-managed embeddings are enabled, prevent Qdrant clients from
	// directly mutating stored vectors to avoid conflicting sources of truth.
	cfg.AllowVectorMutations = !s.config.EmbeddingEnabled
	if features.QdrantGRPCMaxVectorDim > 0 {
		cfg.MaxVectorDim = features.QdrantGRPCMaxVectorDim
	}
	if features.QdrantGRPCMaxBatchPoints > 0 {
		cfg.MaxBatchPoints = features.QdrantGRPCMaxBatchPoints
	}
	if features.QdrantGRPCMaxTopK > 0 {
		cfg.MaxTopK = features.QdrantGRPCMaxTopK
	}
	if features.QdrantGRPCTLSEnabled {
		clientAuthMode, err := bolt.ParseClientAuthMode(features.QdrantGRPCTLSClientAuthMode)
		if err != nil {
			return fmt.Errorf("qdrant grpc: invalid TLS client auth mode: %w", err)
		}
		if features.QdrantGRPCTLSClientCA != "" || clientAuthMode != bolt.ClientAuthNone {
			cfg.TLSConfig, err = bolt.LoadTLSConfigWithClientCA(
				features.QdrantGRPCTLSCert,
				features.QdrantGRPCTLSKey,
				features.QdrantGRPCTLSClientCA,
				clientAuthMode,
			)
		} else {
			cfg.TLSConfig, err = bolt.LoadTLSConfig(features.QdrantGRPCTLSCert, features.QdrantGRPCTLSKey)
		}
		if err != nil {
			return fmt.Errorf("qdrant grpc: failed to load TLS configuration: %w", err)
		}
		if err := s.config.TLSPolicy.ApplyToRotatingServer(cfg.TLSConfig); err != nil {
			return fmt.Errorf("qdrant grpc TLS policy: %w", err)
		}
	}
	if s.config.EmbeddingEnabled {
		cfg.EmbedQuery = s.db.EmbedQuery
		cfg.BindQueryEmbedding = s.db.WithQueryEmbeddingSnapshot
	}
	if len(features.QdrantGRPCMethodPermissions) > 0 {
		overrides := make(map[string]auth.Permission, len(features.QdrantGRPCMethodPermissions))
		for k, v := range features.QdrantGRPCMethodPermissions {
			p, ok := parsePermissionString(v)
			if !ok {
				return fmt.Errorf("qdrant grpc: invalid RBAC permission %q for method %q", v, k)
			}
			overrides[k] = p
		}
		cfg.MethodPermissions = overrides
	}
	// A collection is a database: creating one opens it to the same roles as CREATE DATABASE.
	cfg.DatabaseCreated = s.DatabaseCreated
	// Per-database RBAC: when auth is enabled, gRPC enforces same allowlist + privileges as HTTP/Bolt.
	if s.isRBACEnforced() {
		cfg.DatabaseAccessModeResolver = s.GetDatabaseAccessModeForRoles
		cfg.ResolvedAccessResolver = s.grpcDatabaseAccessForRoles
		cfg.DatabaseOperationAccessResolver = s.databaseAccessForRoles
	}

	searchProvider := func(database string, store storage.Engine) (*search.Service, error) {
		svc, err := s.db.GetOrCreateSearchService(database, store)
		if err != nil {
			return nil, err
		}
		// An intentionally disabled vector service has no hits. Provider
		// failures remain errors, so an unavailable index cannot acknowledge a
		// write or disguise an incomplete search as an empty successful answer.
		if !svc.VectorEnabled() {
			return nil, nil
		}
		return svc, nil
	}

	// A dropped collection's database loses its search index too, as with
	// Cypher's DROP DATABASE.
	cfg.DropDatabase = s.databaseManager().DropDatabase

	grpcServer, err := qdrantgrpc.NewServerWithDatabaseManager(cfg, s.dbManager, baseStorage, searchProvider, s.auth)
	if err != nil {
		return fmt.Errorf("qdrant grpc: failed to initialize server: %w", err)
	}
	// Fine-grained access control admits the same policy Bolt and HTTP use. A nil
	// callback (fine-grained access control not enabled) keeps the RBAC principal.
	grpcServer.SetFineGrainedAdmission(s.FineGrainedAdmission())

	rerankEnabled := searchSvc.RerankerAvailable(s.shutdown.work.Context())
	nornicSearchSvc, err := nornicgrpc.NewService(
		nornicgrpc.Config{
			DefaultDatabase:  dbName,
			MaxLimit:         cfg.MaxTopK,
			RerankEnabled:    rerankEnabled,
			Localizer:        s.localizer,
			Logger:           s.config.Logger,
			OwnerFromContext: qdrantgrpc.AuthenticatedPrincipalID,
			AllowDatabase: func(ctx context.Context, database string) error {
				return grpcServer.AllowDatabaseAccess(ctx, database, false)
			},
			ResolveContinuationDatabase: s.db.ResolveSearchContinuationDatabase,
			DiscardContinuation:         s.db.DiscardSearchContinuation,
			PrepareQueryEmbedding: func(_ context.Context, database string) (nornicgrpc.EmbedQueryFunc, nornicgrpc.ChunkQueryFunc) {
				queryEmbedding := s.db.QueryEmbeddingForDB(database)
				return queryEmbedding.EmbedQuery, queryEmbedding.ChunkQuery
			},
			ResolveDatabase: func(ctx context.Context, database string) (nornicgrpc.DatabaseDependencies, error) {
				store, err := s.dbManager.GetStorage(database)
				if err != nil {
					return nornicgrpc.DatabaseDependencies{}, err
				}
				svc, err := s.db.GetOrCreateSearchService(database, store)
				if err != nil {
					return nornicgrpc.DatabaseDependencies{}, err
				}
				return nornicgrpc.DatabaseDependencies{Searcher: svc}, nil
			},
		},
		nil, nil, // PrepareQueryEmbedding binds both callbacks only for text requests.
		searchSvc,
	)
	if err != nil {
		return fmt.Errorf("qdrant grpc: failed to init nornic search service: %w", err)
	}

	if err := grpcServer.RegisterAdditionalServices(func(gs *grpc.Server) {
		nornicpb.RegisterNornicSearchServer(gs, nornicSearchSvc)
	}); err != nil {
		return fmt.Errorf("qdrant grpc: failed to register nornic search service: %w", err)
	}

	s.mu.Lock()
	if s.shutdown.work.Closing() {
		s.mu.Unlock()
		return ErrServerClosed
	}
	s.qdrantGRPCServer = grpcServer
	s.qdrantCollectionStore = grpcServer.CollectionStore()
	s.mu.Unlock()
	// Publish, then enroll its stop; a refused enrollment stops it now.
	if !s.shutdown.work.OnStop(func() error { s.stopQdrantGRPC(); return nil }) {
		s.stopQdrantGRPC()
		return ErrServerClosed
	}
	if err := grpcServer.Start(); err != nil {
		return fmt.Errorf("qdrant grpc: failed to start: %w", err)
	}

	s.logEvent(context.Background(), slog.LevelInfo, localization.ServerQdrantGRPCEnabledEvent(dbName, grpcServer.Addr()))
	return nil
}

// parsePermissionString maps string IDs to auth.Permission (canonical entitlement IDs from auth/entitlements.go).
func parsePermissionString(v string) (auth.Permission, bool) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case string(auth.PermRead):
		return auth.PermRead, true
	case string(auth.PermWrite):
		return auth.PermWrite, true
	case string(auth.PermCreate):
		return auth.PermCreate, true
	case string(auth.PermDelete):
		return auth.PermDelete, true
	case string(auth.PermAdmin):
		return auth.PermAdmin, true
	case string(auth.PermSchema):
		return auth.PermSchema, true
	case string(auth.PermUserManage):
		return auth.PermUserManage, true
	default:
		return "", false
	}
}

func (s *Server) stopQdrantGRPC() {
	s.mu.Lock()
	provider := s.qdrantGRPCServer
	s.mu.Unlock()
	// RPC callbacks can acquire Server.mu too. Keep it released while the
	// provider waits for their actual completion.
	if provider != nil {
		provider.Stop()
		s.shutdown.work.RecordError("", provider.WaitStopped(context.Background()))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.qdrantGRPCServer == provider {
		s.qdrantGRPCServer = nil
		s.qdrantCollectionStore = nil
	}
}
