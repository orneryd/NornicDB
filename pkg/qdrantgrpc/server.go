// Package qdrantgrpc provides Qdrant-compatible gRPC APIs for NornicDB.
//
// This package enables existing Qdrant SDKs (Python, Go, Rust, etc.) to connect
// to NornicDB without modification by implementing the upstream Qdrant protobuf
// contract (package `qdrant`, pinned to v1.16.x).
//
// NornicDB does not expose any additional “compat” gRPC contract for Qdrant.
// The only public Qdrant surface is the upstream Qdrant protobuf contract.
//
// # Integration with NornicDB Search
//
// This package integrates with the existing search.Service to ensure:
//   - Points added via Qdrant gRPC are searchable via /nornicdb/search
//   - Points added via Cypher are searchable via Qdrant gRPC
//   - A single unified vector index is maintained
//
// # Compatibility
//
// The upstream Qdrant SDK surface currently implements the core methods used by
// qdrant-client (Python) and other SDKs for typical vector workloads:
//   - Collections: Create, Get, List, Delete, Update, CollectionExists
//   - Points: Upsert, Get, Delete, Count, Search, Scroll, payload ops, vector ops
//
// Additional upstream Qdrant RPCs can be added incrementally as needed.
//
// # Data Model Mapping
//
//   - Qdrant Collection → NornicDB database namespace (collection = database)
//   - Qdrant Point → NornicDB Node with embeddings in NamedEmbeddings (supports named vectors)
//   - Qdrant Payload → NornicDB Node properties
//   - Qdrant PointId → NornicDB NodeID (prefixed: qdrant:point:<id>, scoped by database namespace)
//
// # Feature Flag
//
// The Qdrant gRPC endpoint is controlled by a feature flag:
//   - Environment: NORNICDB_QDRANT_GRPC_ENABLED=true
//   - Config: config.Features.QdrantGRPCEnabled = true
//
// # Usage
//
//	// Create server with NornicDB storage and search
//	cfg := qdrantgrpc.DefaultConfig()
//	srv, err := qdrantgrpc.NewServer(cfg, storage, registry, searchService, authenticator)
//	if err != nil {
//		log.Fatal(err)
//	}
//
//	// Start listening
//	if err := srv.Start(); err != nil {
//		log.Fatal(err)
//	}
//	defer srv.Stop()
//
// # ELI12
//
// Think of this like a translator at a restaurant:
//   - Qdrant SDKs "speak Qdrant language" (their API)
//   - NornicDB "speaks NornicDB language" (its internal API)
//   - This server translates between them so they can communicate
//   - When a Qdrant client asks to store a vector, we translate it to NornicDB format
//   - When NornicDB returns results, we translate back to Qdrant format
package qdrantgrpc

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"github.com/orneryd/nornicdb/internal/grpcresponse"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/util"
	"log"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
)

// Config holds configuration for the Qdrant gRPC server.
type Config struct {
	// NativeBackupKey optionally protects native full snapshots.
	NativeBackupKey []byte
	// ListenAddr is the address to listen on (e.g., ":6334")
	ListenAddr string

	// TLSConfig enables TLS transport when non-nil. ClientAuth and ClientCAs
	// control optional mutual TLS authentication.
	TLSConfig *tls.Config

	// Logger receives request completion events at debug for success, warning
	// for client failures, and error for internal/service failures. Production
	// callers should pass their configured logger, e.g. cfg.Logger = logger.
	// Nil uses an info-level text logger on stderr for standalone callers.
	Logger *slog.Logger

	// Localizer renders public protocol messages. Nil preserves source English.
	Localizer *localization.Manager

	// AllowVectorMutations controls whether Qdrant points operations are allowed to
	// directly set/update/delete stored vectors.
	//
	// When NornicDB-managed embeddings are enabled, operators typically want to
	// prevent external clients from overwriting embeddings via the Qdrant API.
	// In that mode, vector mutation endpoints return FailedPrecondition.
	//
	// When NornicDB-managed embeddings are disabled, set this to true to allow
	// Qdrant clients to fully manage vectors.
	AllowVectorMutations bool

	// MaxVectorDim is the maximum allowed vector dimension
	MaxVectorDim int

	// MaxBatchPoints is the maximum points per upsert batch
	MaxBatchPoints int

	// MaxPayloadBytes is the maximum payload size per point
	MaxPayloadBytes int

	// MaxTopK is the maximum results per search
	MaxTopK int

	// MaxFilterClauses is the maximum filter conditions
	MaxFilterClauses int

	// RequestTimeout is the default deadline for requests
	RequestTimeout time.Duration

	// MaxConcurrentStreams per connection
	MaxConcurrentStreams uint32

	// MaxRecvMsgSize in bytes
	MaxRecvMsgSize int

	// MaxSendMsgSize in bytes
	MaxSendMsgSize int

	// EnableReflection enables gRPC server reflection
	EnableReflection bool

	// SnapshotDir is the directory for storing snapshots
	SnapshotDir string

	// EmbedQuery, when set, allows the Qdrant Query API to accept text/inference
	// inputs (e.g. VectorInput.Document) and have NornicDB embed the query text.
	//
	// If nil, those query variants return FailedPrecondition.
	EmbedQuery func(ctx context.Context, text string) ([]float32, error)

	// DropDatabase drops a collection's database together with the state the
	// server derives from it, such as its search index, as Cypher's DROP
	// DATABASE does. nil drops it from the database manager only, which leaves
	// a dropped collection's vectors in its search service.
	DropDatabase func(ctx context.Context, name string) error

	// BindQueryEmbedding captures the provider used by EmbedQuery for a text
	// request. It must preserve an existing binding in nested batch calls.
	// ID and numeric-vector requests never invoke it.
	BindQueryEmbedding func(context.Context) context.Context

	// MethodPermissions optionally overrides the default RBAC requirements for
	// specific RPCs.
	//
	// Keys are of the form "<Service>/<Method>", using the short gRPC service name:
	//   - "Collections/Create"
	//   - "Points/Upsert"
	//   - "Snapshots/List"
	//   - "ServerReflection/ServerReflectionInfo"
	//
	// If a request's method is not found in either this map or the built-in
	// defaults, the request is denied (default-deny).
	MethodPermissions map[string]auth.Permission

	// DatabaseAccessModeResolver, when set, enables per-database (per-collection) RBAC.
	// Collection name = database name. Called with the principal's roles from context;
	// CanAccessDatabase(collectionName) is checked before opening the collection.
	DatabaseAccessModeResolver func(roles []string) auth.DatabaseAccessMode
	// ResolvedAccessResolver, when set, gates read and write RPCs: ResolvedAccess.Write
	// for writes, or ResolvedAccess.Read for reads, must be true.
	ResolvedAccessResolver func(roles []string, dbName string) auth.ResolvedAccess

	// DatabaseOperationAccessResolver explicitly binds a combined selection and
	// permission decision. When set, it replaces the separate permission callback
	// for direct operations; existing resolver configurations retain their contract.
	DatabaseOperationAccessResolver func(roles []string, database string, mode auth.DatabaseAccessMode, write bool) (bool, auth.ResolvedAccess)

	// DatabaseCreated, when set, returns what follows the creation of a
	// collection's database by a principal with these roles. It runs before the
	// request is answered.
	DatabaseCreated func(roles []string) func(ctx context.Context, database string) error
}

// SearchServiceProvider returns a search service configured for the provided database namespace.
// A nil service with nil error means vector search is intentionally disabled;
// a non-nil error means the index is unavailable and must reach the caller.
// When nil, Qdrant point writes still persist but do not update NornicDB search indexes.
type SearchServiceProvider func(database string, store storage.Engine) (*search.Service, error)

// DefaultConfig returns sensible defaults for the Qdrant gRPC server.
func DefaultConfig() *Config {
	return &Config{
		ListenAddr:           ":6334",
		AllowVectorMutations: true,
		MaxVectorDim:         4096,
		MaxBatchPoints:       1000,
		MaxPayloadBytes:      1024 * 1024, // 1MB
		MaxTopK:              1000,
		MaxFilterClauses:     100,
		RequestTimeout:       30 * time.Second,
		MaxConcurrentStreams: 100,
		MaxRecvMsgSize:       64 * 1024 * 1024, // 64MB
		MaxSendMsgSize:       64 * 1024 * 1024, // 64MB
		EnableReflection:     true,
		SnapshotDir:          "./data/qdrant-snapshots",
	}
}

// DatabaseAccessChecker is used by Points, Collections, and Snapshots services to enforce
// per-database (per-collection) RBAC. Collection name = database name.
type DatabaseAccessChecker interface {
	// AllowDatabaseAccess returns nil if the principal in ctx may access the database (read-only if write is false, write if write is true).
	AllowDatabaseAccess(ctx context.Context, database string, write bool) error
	// VisibleDatabases returns the subset of candidates that the principal may see (e.g. for List filtering).
	VisibleDatabases(ctx context.Context, candidates []string) ([]string, error)
}

// Server is the Qdrant-compatible gRPC server.
type Server struct {
	config         *Config
	collections    CollectionStore
	baseStorage    storage.Engine
	searchService  SearchServiceProvider
	authenticator  *auth.Authenticator // Authentication for gRPC requests
	basicAuthCache *auth.BasicAuthCache

	// Per-database RBAC (optional). When set, collection = database and access is checked before each RPC.
	databaseAccessModeResolver      func(roles []string) auth.DatabaseAccessMode
	resolvedAccessResolver          func(roles []string, dbName string) auth.ResolvedAccess
	databaseOperationAccessResolver func([]string, string, auth.DatabaseAccessMode, bool) (bool, auth.ResolvedAccess)

	// Fine-grained admission (optional). When set, an authenticated request is
	// admitted against the fine-grained policy owner instead of the role
	// allowlists. A nil resolver keeps the RBAC principal.
	fineGrainedAdmission func(context.Context, []string) (*auth.FineGrainedRequest, error)

	grpcServer   *grpc.Server
	listener     net.Listener
	listenNative func(string, string) (net.Listener, error)
	register     []func(*grpc.Server)

	mu      sync.RWMutex
	started bool // a server starts once
	// work admits Start and the serving goroutine, joins them on Stop and keeps
	// their outcomes.
	work lifecycle.WorkLifetime
}

// AuthenticatedPrincipalID returns the trusted principal installed by this
// server's authentication interceptor. Auth-disabled requests share anonymous.
func AuthenticatedPrincipalID(ctx context.Context) string {
	claims, _ := ctx.Value(contextKeyClaims{}).(*auth.JWTClaims)
	return auth.PrincipalID(claims)
}

// AllowDatabaseAccess implements DatabaseAccessChecker. Returns PermissionDenied if the principal may not access the database.
func (s *Server) AllowDatabaseAccess(ctx context.Context, database string, write bool) error {
	// A fine-grained principal is admitted by the policy its request carries, not
	// by the role allowlists: which databases it may use, and what it may do in
	// them, is the fine-grained owner's decision.
	if admission := fineGrainedAdmissionFromContext(ctx); admission != nil {
		if admission.allowsDatabase(database) {
			return nil
		}
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantDatabaseAccessDenied(database), grpcresponse.QdrantSourceFallback)
	}
	if s.databaseAccessModeResolver == nil {
		return nil
	}
	if admitted, ok := ctx.Value(contextKeyDatabaseAdmission{}).(*authenticatedUnaryContext); ok && admitted.admitted && admitted.server == s && admitted.database == database && admitted.write == write {
		return nil
	}
	claims, _ := ctx.Value(contextKeyClaims{}).(*auth.JWTClaims)
	var roles []string
	if claims != nil {
		roles = claims.Roles
	}
	mode := s.databaseAccessModeResolver(roles)
	if mode == nil {
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantDatabaseAccessDenied(database), grpcresponse.QdrantSourceFallback)
	}
	var accessible bool
	var access auth.ResolvedAccess
	if s.databaseOperationAccessResolver != nil {
		accessible, access = s.databaseOperationAccessResolver(roles, database, mode, write)
	} else {
		accessible = mode.CanAccessDatabase(database)
		access = auth.ResolvedAccess{Read: true, Write: true}
		if accessible && s.resolvedAccessResolver != nil {
			access = s.resolvedAccessResolver(roles, database)
		}
	}
	if !accessible {
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantDatabaseAccessDenied(database), grpcresponse.QdrantSourceFallback)
	}
	if !write && !access.Read {
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantDatabaseAccessDenied(database), grpcresponse.QdrantSourceFallback)
	}
	if write {
		if !access.Write {
			return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantDatabaseWriteDenied(database), grpcresponse.QdrantSourceFallback)
		}
	}
	return nil
}

// VisibleDatabases implements DatabaseAccessChecker. Returns the subset of candidates the principal may see.
func (s *Server) VisibleDatabases(ctx context.Context, candidates []string) ([]string, error) {
	if admission := fineGrainedAdmissionFromContext(ctx); admission != nil {
		out := make([]string, 0, len(candidates))
		for _, name := range candidates {
			if admission.allowsDatabase(name) {
				out = append(out, name)
			}
		}
		return out, nil
	}
	if s.databaseAccessModeResolver == nil {
		return candidates, nil
	}
	claims, _ := ctx.Value(contextKeyClaims{}).(*auth.JWTClaims)
	var roles []string
	if claims != nil {
		roles = claims.Roles
	}
	mode := s.databaseAccessModeResolver(roles)
	if mode == nil {
		return nil, nil
	}
	out := make([]string, 0, len(candidates))
	for _, name := range candidates {
		if mode.CanSeeDatabase(name) && s.AllowDatabaseAccess(ctx, name, false) == nil {
			out = append(out, name)
		}
	}
	return out, nil
}

// AllowAllDatabaseAccess checks the population a full storage snapshot can
// expose, including ordinary graph databases which are not Qdrant collections.
func (s *Server) AllowAllDatabaseAccess(ctx context.Context) error {
	if s.databaseAccessModeResolver == nil {
		return nil
	}
	var names []string
	if store, ok := s.collections.(*databaseCollectionStore); ok {
		names = store.dbManager.ListDatabaseNames()
	} else if _, checked := s.baseStorage.(storage.NamespaceListerWithError); checked {
		var err error
		names, err = storage.ReadNamespaces(s.baseStorage)
		if err != nil {
			return err
		}
	} else if lister, legacy := s.baseStorage.(storage.NamespaceLister); legacy {
		names = lister.ListNamespaces()
	} else {
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantPermissionDenied(), grpcresponse.QdrantSourceFallback)
	}
	var denied error
	auth.DatabasePopulationAccess(names, func(database string) bool {
		if denied == nil {
			denied = s.AllowDatabaseAccess(ctx, database, false)
			if denied == nil {
				denied = s.AllowDatabaseAccess(ctx, database, true)
			}
		}
		return denied == nil
	})
	return denied
}

// authorizeRequestDatabase covers named and empty/batch requests before the
// service dispatch. Per-statement and child-request checks remain at their
// existing owners when a method can select more than one database.
func (s *Server) authorizeRequestDatabase(ctx context.Context, req interface{}, fullMethod string) error {
	key, _ := methodKey(fullMethod)
	if key == "Snapshots/CreateFull" || key == "Snapshots/ListFull" || key == "Snapshots/DeleteFull" {
		return s.AllowAllDatabaseAccess(ctx)
	}
	if selected, ok := req.(interface{ GetCollectionName() string }); ok {
		permission, known := requiredPermissionForMethod(fullMethod)
		if known {
			write := permission != auth.PermRead && permission != auth.PermAdmin
			// Snapshot deletion has global admin entitlement but a database
			// write effect; snapshot creation/listing read the collection.
			if key == "Snapshots/Delete" {
				write = true
			}
			database := selected.GetCollectionName()
			if err := s.AllowDatabaseAccess(ctx, database, write); err != nil {
				return err
			}
			// The service dispatch is part of this same unary operation. Preserve
			// its admission only for this exact server, selection and operation.
			if request, ok := ctx.Value(contextKeyDatabaseAdmission{}).(*authenticatedUnaryContext); ok && request.server == s {
				request.database, request.write, request.admitted = database, write, true
			}
			return nil
		}
	}
	return nil
}

type contextKeyClaims struct{}

// authenticatedUnaryContext carries the claims and completed admission through
// one unary dispatch, without allocating another context or a per-request map.
// Admission is set before dispatch and immutable while the handler runs. It is
// never installed on streams or retained for subscription delivery.
type contextKeyDatabaseAdmission struct{}
type authenticatedUnaryContext struct {
	context.Context
	server   *Server
	claims   *auth.JWTClaims
	database string
	write    bool
	admitted bool
}

func (c *authenticatedUnaryContext) Value(key interface{}) interface{} {
	switch key.(type) {
	case contextKeyClaims:
		return c.claims
	case contextKeyDatabaseAdmission:
		return c
	default:
		return c.Context.Value(key)
	}
}

// NewServer creates a new Qdrant gRPC server.
//
// Parameters:
//   - config: Server configuration (use DefaultConfig() for sensible defaults)
//   - collections: Collection store (maps collections to database namespaces)
//   - baseStorage: Base storage engine (un-namespaced); used for full snapshots/backups
//   - searchProvider: Optional per-database search service provider
//   - authenticator: Authentication for gRPC requests (can be nil if auth disabled)
//
// Returns the server instance ready to Start().
func NewServer(config *Config, collections CollectionStore, baseStorage storage.Engine, searchProvider SearchServiceProvider, authenticator *auth.Authenticator) (*Server, error) {
	if config == nil {
		config = DefaultConfig()
	}
	if config.Logger == nil {
		config.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	if collections == nil {
		return nil, fmt.Errorf("collection store required")
	}
	// Both exported constructor assemblies pair default storage retirement
	// with complete derived-state retirement. Preserve custom lifecycle hooks.
	if store, ok := collections.(*databaseCollectionStore); ok && store.defaultDrop && searchProvider != nil {
		paired := *store
		paired.defaultDrop = false
		paired.dropDatabase = func(ctx context.Context, name string) error {
			engine, err := store.dbManager.GetStorage(name)
			if err != nil {
				// No live storage means no live index; the DROP owner decides.
				return store.dropDatabase(ctx, name)
			}
			svc, err := searchProvider(name, engine)
			if err != nil {
				return err
			}
			if err := store.dropDatabase(ctx, name); err != nil {
				return err
			}
			if svc != nil {
				return svc.ClearIndexes()
			}
			return nil
		}
		collections = &paired
	}

	srv := &Server{
		config:         config,
		collections:    collections,
		baseStorage:    baseStorage,
		searchService:  searchProvider,
		authenticator:  authenticator,
		basicAuthCache: auth.NewBasicAuthCache(auth.DefaultAuthCacheEntries, auth.DefaultAuthCacheTTL),
		register:       nil,
	}
	// A changed password stops working at once (auth.BasicAuthCache).
	authenticator.OnPasswordChange(srv.basicAuthCache.ForgetUser)
	if config != nil {
		srv.databaseAccessModeResolver = config.DatabaseAccessModeResolver
		srv.resolvedAccessResolver = config.ResolvedAccessResolver
		srv.databaseOperationAccessResolver = config.DatabaseOperationAccessResolver
	}
	return srv, nil
}

// CollectionStore returns the configured collection store.
func (s *Server) CollectionStore() CollectionStore {
	if s == nil {
		return nil
	}
	return s.collections
}

// RegisterAdditionalServices registers additional gRPC services on the same server.
// This must be called before Start().
func (s *Server) RegisterAdditionalServices(fn func(*grpc.Server)) error {
	if fn == nil {
		return fmt.Errorf("registrar is nil")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return fmt.Errorf("cannot register services after start")
	}
	s.register = append(s.register, fn)
	return nil
}

// Start begins listening for gRPC connections.
func (s *Server) Start() error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return fmt.Errorf("server already started or stopped")
	}
	startCtx, startRelease, accepted := s.work.Acquire(context.Background())
	if !accepted {
		s.mu.Unlock()
		return fmt.Errorf("server already started or stopped")
	}
	s.started = true
	callbacks := append([]func(*grpc.Server){}, s.register...)
	s.mu.Unlock()
	defer startRelease()

	// Create listener
	listen := s.listenNative
	if listen == nil {
		listen = net.Listen
	}
	listener, err := listen("tcp", s.config.ListenAddr)
	if err != nil {
		s.work.RecordError("", err)
		s.mu.Lock()
		s.started = false
		s.mu.Unlock()
		return fmt.Errorf("failed to listen on %s: %w", s.config.ListenAddr, err)
	}
	listener = util.ObserveListenerClose(listener, func(err error) {
		s.work.RecordError("gRPC listener close", err)
	})
	s.mu.Lock()
	s.listener = listener
	s.mu.Unlock()

	// Create gRPC server with options
	unaryInterceptors := make([]grpc.UnaryServerInterceptor, 0, 2)
	streamInterceptors := make([]grpc.StreamServerInterceptor, 0, 2)
	unaryInterceptors = append(unaryInterceptors, s.unaryLoggingInterceptor)
	streamInterceptors = append(streamInterceptors, s.streamLoggingInterceptor)

	// Add authentication interceptor if authenticator is provided
	if s.authenticator != nil && s.authenticator.IsSecurityEnabled() {
		unaryInterceptors = append(unaryInterceptors, s.unaryAuthInterceptor)
		streamInterceptors = append(streamInterceptors, s.streamAuthInterceptor)
	}

	opts := []grpc.ServerOption{
		grpc.StatsHandler(searchContinuationStats{}),
		grpc.MaxRecvMsgSize(s.config.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(s.config.MaxSendMsgSize),
		grpc.MaxConcurrentStreams(s.config.MaxConcurrentStreams),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     5 * time.Minute,
			MaxConnectionAge:      30 * time.Minute,
			MaxConnectionAgeGrace: 5 * time.Second,
			Time:                  1 * time.Minute,
			Timeout:               20 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	}
	if s.config.TLSConfig != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(s.config.TLSConfig.Clone())))
	}

	server := grpc.NewServer(opts...)

	var checker DatabaseAccessChecker = s
	if s.databaseAccessModeResolver == nil && s.fineGrainedAdmission == nil {
		checker = nil // no per-database RBAC and no fine-grained admission configured
	}
	collectionsService := NewCollectionsService(s.collections, checker)
	collectionsService.localizer = s.config.Localizer
	if created := s.config.DatabaseCreated; created != nil {
		collectionsService.databaseCreated = func(ctx context.Context, database string) error {
			var roles []string
			if claims, _ := ctx.Value(contextKeyClaims{}).(*auth.JWTClaims); claims != nil {
				roles = claims.Roles
			}
			return created(roles)(ctx, database)
		}
	}
	qpb.RegisterCollectionsServer(server, collectionsService)

	pointsService := NewPointsService(s.config, s.collections, s.searchService, checker)
	qpb.RegisterPointsServer(server, pointsService)

	snapshotsService := NewSnapshotsService(s.config, s.collections, s.baseStorage, s.config.SnapshotDir, checker)
	qpb.RegisterSnapshotsServer(server, snapshotsService)

	for _, fn := range callbacks {
		fn(server)
	}

	// Enable reflection for debugging
	if s.config.EnableReflection {
		reflection.Register(server)
	}

	// Publish and check under the same lock as Stop's read: either Stop sees
	// this server, or Start sees the closed admission and stops it itself.
	s.mu.Lock()
	s.grpcServer = server
	closing := s.work.Closing()
	s.mu.Unlock()
	if closing {
		server.Stop()
		if err := listener.Close(); err != nil {
			s.work.RecordError("", err)
		}
		return fmt.Errorf("server stopped during start")
	}

	// The serving goroutine is a child of this Start's admission.
	_, serveRelease, _ := s.work.Acquire(startCtx)
	go func() {
		defer serveRelease()
		if err := server.Serve(listener); err != nil && err != grpc.ErrServerStopped {
			s.work.RecordError("", err)
			log.Printf("Qdrant gRPC server error: %v", err)
		}
	}()

	log.Printf("✅ Qdrant gRPC server listening on %s", s.config.ListenAddr)
	return nil
}

// Stop gracefully shuts down the server. It is the owner's one stop: the
// first caller signals the transport; every caller joins actual retirement.
func (s *Server) Stop() {
	s.mu.Lock()
	first := s.work.CloseAdmission()
	server := s.grpcServer
	s.mu.Unlock()
	if first {
		s.work.Cancel()
		if server != nil {
			server.GracefulStop()
		}
	}
	<-s.work.BeginStop(s.retire)
}

// retire runs once, after Start and the serving goroutine actually returned.
func (s *Server) retire() error {
	s.mu.Lock()
	s.started = false
	s.mu.Unlock()
	log.Println("Qdrant gRPC server stopped")
	return nil
}

// WaitStopped observes actual transport completion and its serving outcome.
func (s *Server) WaitStopped(ctx context.Context) error {
	return s.work.WaitStopped(ctx)
}

// Addr returns the server's listen address.
func (s *Server) Addr() string {
	s.mu.RLock()
	listener := s.listener
	s.mu.RUnlock()

	if listener != nil {
		return listener.Addr().String()
	}
	return ""
}

// IsRunning returns whether the server is currently running.
func (s *Server) IsRunning() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.started
}

func (s *Server) authorizeMethod(ctx context.Context, fullMethod string, claims *auth.JWTClaims) error {
	required, ok := requiredPermissionForMethod(fullMethod)
	if !ok {
		// Default-deny: unknown method should not be allowed implicitly.
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantPermissionDenied(), grpcresponse.QdrantSourceFallback)
	}
	if s.config != nil && s.config.MethodPermissions != nil {
		if key, ok := methodKey(fullMethod); ok {
			if override, ok := s.config.MethodPermissions[key]; ok {
				required = override
			}
		}
	}
	if hasPermissionFromClaims(claims, required) {
		return nil
	}
	if claims != nil && len(claims.Roles) == 0 {
		return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.AccountWithoutRole(), grpcresponse.QdrantSourceFallback)
	}
	return grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.PermissionDenied, localization.QdrantPermissionDenied(), grpcresponse.QdrantSourceFallback)
}

// authenticate resolves the principal of an authenticated gRPC request. Both
// transports accept Basic credentials first, then a Bearer token or API key; a
// rejected Basic credential falls through to the token headers, as before.
func (s *Server) authenticate(ctx context.Context) (*auth.JWTClaims, error) {
	claims, _, err := s.authenticatePrincipal(ctx)
	return claims, err
}

func (s *Server) authenticatePrincipal(ctx context.Context) (*auth.JWTClaims, *auth.FineGrainedProviderSession, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if ok {
		if authHeaders := md.Get("authorization"); len(authHeaders) > 0 {
			if header := authHeaders[0]; strings.HasPrefix(header, "Basic ") {
				if claims, err := s.handleBasicAuth(ctx, header); err == nil {
					return claims, nil, nil
				}
			}
		}
	}

	// Try Bearer/JWT token extraction
	token, err := s.extractTokenFromMetadata(ctx)
	if err != nil {
		return nil, nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Unauthenticated, localization.QdrantAuthenticationRequired(err.Error()), grpcresponse.QdrantSourceFallback)
	}
	claims, provider, err := s.authenticator.ValidateTokenWithFineGrainedProvider(ctx, token)
	if err != nil {
		return nil, nil, grpcresponse.LocalizedStatus(ctx, s.config.Localizer, codes.Unauthenticated, localization.QdrantInvalidOrExpiredToken(), grpcresponse.QdrantSourceFallback)
	}
	return claims, provider, nil
}

// unaryAuthInterceptor authenticates unary gRPC requests, then admits the
// principal for the requested method (RBAC) and, when the installation enables
// it, for the method's fine-grained action before the request database.
// Supports both Basic Auth (username/password) and Bearer JWT tokens, matching HTTP endpoint behavior.
func (s *Server) unaryAuthInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	// Check if auth is enabled
	if s.authenticator == nil || !s.authenticator.IsSecurityEnabled() {
		return handler(ctx, req)
	}
	claims, provider, err := s.authenticatePrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.authorizeMethod(ctx, info.FullMethod, claims); err != nil {
		return nil, err
	}
	// Add claims to context for use in handlers
	ctx = &authenticatedUnaryContext{Context: ctx, server: s, claims: claims}
	ctx, err = s.admitFineGrained(provider.WithContext(ctx), info.FullMethod, claims)
	if err != nil {
		return nil, err
	}
	if err := s.authorizeRequestDatabase(ctx, req, info.FullMethod); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

// streamAuthInterceptor authenticates streaming gRPC requests with the same
// method and fine-grained admission as unary requests.
// Supports both Basic Auth (username/password) and Bearer JWT tokens, matching HTTP endpoint behavior.
func (s *Server) streamAuthInterceptor(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	// Check if auth is enabled
	if s.authenticator == nil || !s.authenticator.IsSecurityEnabled() {
		return handler(srv, ss)
	}
	ctx := ss.Context()
	claims, provider, err := s.authenticatePrincipal(ctx)
	if err != nil {
		return err
	}
	if err := s.authorizeMethod(ctx, info.FullMethod, claims); err != nil {
		return err
	}
	ctx = context.WithValue(ctx, contextKeyClaims{}, claims)
	ctx, err = s.admitFineGrained(provider.WithContext(ctx), info.FullMethod, claims)
	if err != nil {
		return err
	}
	return handler(srv, &authServerStream{ServerStream: ss, ctx: ctx})
}

func (s *Server) unaryLoggingInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	s.logRequest(ctx, "unary", info.FullMethod, start, err)
	return resp, err
}

func (s *Server) streamLoggingInterceptor(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	start := time.Now()
	err := handler(srv, ss)
	s.logRequest(ss.Context(), "stream", info.FullMethod, start, err)
	return err
}

// logRequest uses the injected level policy before formatting completion fields.
// Protocol/client failures are warnings; service/internal failures are errors.
func (s *Server) logRequest(ctx context.Context, kind, method string, start time.Time, err error) {
	code := status.Code(err)
	level := slog.LevelDebug
	outcome := "success"
	if code != codes.OK {
		level = slog.LevelWarn
		outcome = "failure"
		switch code {
		case codes.Unknown, codes.Internal, codes.DataLoss, codes.Unavailable:
			level = slog.LevelError
		}
	}
	logger := s.config.Logger
	if !logger.Enabled(ctx, level) {
		return
	}
	logger.LogAttrs(ctx, level, "gRPC request completed",
		slog.String("event_id", "qdrant.grpc.request"),
		slog.String("component", "qdrantgrpc"),
		slog.String("rpc_type", kind),
		slog.String("rpc_method", method),
		slog.String("grpc_code", code.String()),
		slog.String("outcome", outcome),
		slog.Duration("duration", time.Since(start)))
}

// handleBasicAuth handles Basic authentication for gRPC requests.
// Matches the behavior of HTTP endpoint Basic Auth.
func (s *Server) handleBasicAuth(ctx context.Context, authHeader string) (*auth.JWTClaims, error) {
	encoded := strings.TrimPrefix(authHeader, "Basic ")
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("invalid basic auth encoding")
	}

	parts := strings.SplitN(string(decoded), ":", 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid basic auth format")
	}

	username, password := parts[0], parts[1]

	if s.basicAuthCache != nil {
		if cached, generation, ok := s.basicAuthCache.GetWithGeneration(username, password); ok {
			// The cache spares the password check only; the roles are the
			// account's current ones (auth.CurrentClaims), as for HTTP and
			// Bolt. A cached account that is gone is checked again in full.
			if current, err := s.authenticator.CurrentBasicClaimsContext(ctx, cached, s.basicAuthCache, generation); err == nil {
				return current, nil
			}
		}
	}

	// Get client IP from metadata if available
	clientIP := "unknown"
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if forwarded := md.Get("x-forwarded-for"); len(forwarded) > 0 {
			clientIP = forwarded[0]
		} else if realIP := md.Get("x-real-ip"); len(realIP) > 0 {
			clientIP = realIP[0]
		}
	}

	// Authenticate and get user
	generation := s.basicAuthCache.Generation()
	_, user, err := s.authenticator.Authenticate(ctx, username, password, clientIP, "gRPC")
	if err != nil {
		return nil, err
	}

	// Convert user to claims
	roles := make([]string, len(user.Roles))
	for i, role := range user.Roles {
		roles[i] = string(role)
	}

	claims := &auth.JWTClaims{
		Sub:      user.ID,
		Username: user.Username,
		Email:    user.Email,
		Roles:    roles,
	}

	if s.basicAuthCache != nil {
		s.basicAuthCache.SetAtGeneration(username, password, claims, generation)
	}

	return claims, nil
}

func hasPermissionFromClaims(claims *auth.JWTClaims, required auth.Permission) bool {
	if claims == nil {
		return false
	}
	for _, roleStr := range claims.Roles {
		role := auth.Role(roleStr)
		perms, ok := auth.RolePermissions[role]
		if !ok {
			continue
		}
		for _, p := range perms {
			if p == required {
				return true
			}
		}
	}
	return false
}

func methodKey(fullMethod string) (string, bool) {
	if fullMethod == "" {
		return "", false
	}

	trimmed := strings.TrimPrefix(fullMethod, "/")
	serviceFull, method, ok := strings.Cut(trimmed, "/")
	if !ok || serviceFull == "" || method == "" {
		return "", false
	}

	// Use short service name (after last '.') for stability.
	serviceShort := serviceFull
	if idx := strings.LastIndexByte(serviceFull, '.'); idx >= 0 && idx+1 < len(serviceFull) {
		serviceShort = serviceFull[idx+1:]
	}
	return serviceShort + "/" + method, true
}

var defaultMethodPermissions = map[string]auth.Permission{
	"Points/DeleteVectorName":                  auth.PermWrite,
	"Points/UpdateBatch":                       auth.PermWrite,
	"Points/RecommendGroups":                   auth.PermRead,
	"Points/CreateFieldIndex":                  auth.PermWrite,
	"Points/CreateVectorName":                  auth.PermWrite,
	"Collections/CreateShardKey":               auth.PermAdmin,
	"Points/QueryBatch":                        auth.PermRead,
	"Points/DeletePayload":                     auth.PermWrite,
	"Collections/CollectionClusterInfo":        auth.PermRead,
	"Collections/ListShardKeys":                auth.PermRead,
	"NornicSearch/SearchText":                  auth.PermRead,
	"Points/SearchGroups":                      auth.PermRead,
	"Collections/DeleteShardKey":               auth.PermAdmin,
	"Collections/UpdateCollectionClusterSetup": auth.PermAdmin,
	"Points/DeleteFieldIndex":                  auth.PermWrite,
	"Points/SearchMatrixOffsets":               auth.PermRead,
	"Points/Query":                             auth.PermRead,
	"Collections/ListCollectionAliases":        auth.PermRead,
	"Collections/ListAliases":                  auth.PermRead,
	"Points/Facet":                             auth.PermRead,
	"Points/SearchMatrixPairs":                 auth.PermRead,
	"Points/QueryGroups":                       auth.PermRead,
	// Collections (admin/DDL-ish)
	"Collections/Create":           auth.PermCreate,
	"Collections/Update":           auth.PermCreate,
	"Collections/UpdateAliases":    auth.PermCreate,
	"Collections/Delete":           auth.PermDelete,
	"Collections/Get":              auth.PermRead,
	"Collections/List":             auth.PermRead,
	"Collections/CollectionExists": auth.PermRead,

	// Points (data plane)
	"Points/Search":         auth.PermRead,
	"Points/SearchBatch":    auth.PermRead,
	"Points/Scroll":         auth.PermRead,
	"Points/Get":            auth.PermRead,
	"Points/Count":          auth.PermRead,
	"Points/Recommend":      auth.PermRead,
	"Points/RecommendBatch": auth.PermRead,
	"Points/Discover":       auth.PermRead,
	"Points/DiscoverBatch":  auth.PermRead,

	"Points/Upsert":           auth.PermWrite,
	"Points/UpdateVectors":    auth.PermWrite,
	"Points/DeleteVectors":    auth.PermWrite,
	"Points/SetPayload":       auth.PermWrite,
	"Points/OverwritePayload": auth.PermWrite,
	"Points/ClearPayload":     auth.PermWrite,

	"Points/Delete": auth.PermDelete,

	// Snapshots are privileged operations.
	"Snapshots/Create":     auth.PermAdmin,
	"Snapshots/CreateFull": auth.PermAdmin,
	"Snapshots/List":       auth.PermAdmin,
	"Snapshots/ListFull":   auth.PermAdmin,
	"Snapshots/Delete":     auth.PermAdmin,
	"Snapshots/DeleteFull": auth.PermAdmin,

	// gRPC reflection is useful for debugging but should be gated.
	"ServerReflection/ServerReflectionInfo": auth.PermAdmin,
}

func requiredPermissionForMethod(fullMethod string) (auth.Permission, bool) {
	key, ok := methodKey(fullMethod)
	if !ok {
		return "", false
	}
	p, ok := defaultMethodPermissions[key]
	return p, ok
}

// extractTokenFromMetadata extracts JWT token from gRPC metadata.
// Supports both "authorization" (Bearer token) and "x-api-key" headers.
func (s *Server) extractTokenFromMetadata(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", fmt.Errorf("no metadata found")
	}

	// Try Authorization header (Bearer token)
	if authHeaders := md.Get("authorization"); len(authHeaders) > 0 {
		authHeader := authHeaders[0]
		if strings.HasPrefix(authHeader, "Bearer ") {
			return strings.TrimPrefix(authHeader, "Bearer "), nil
		}
		// Basic auth is handled separately in handleBasicAuth
	}

	// Try X-API-Key header
	if apiKeys := md.Get("x-api-key"); len(apiKeys) > 0 {
		return apiKeys[0], nil
	}

	return "", fmt.Errorf("no authentication token found in metadata")
}

// authServerStream wraps grpc.ServerStream to provide a custom context.
type authServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (a *authServerStream) Context() context.Context {
	return a.ctx
}

// NewServerWithPersistentRegistry creates a server with a persistent collection registry.
// This is the recommended way to create a production Qdrant gRPC server.
//
// The persistent registry:
//   - Persists collection metadata to storage
//   - Loads existing collections on startup
//
// The search service (if provided):
//   - Indexes points for unified vector search
//   - Enables cross-endpoint search (Qdrant gRPC + /nornicdb/search)
//
// Example:
//
//	storage := badger.NewEngine("./data")
//	searchSvc := search.NewService(storage, search.DefaultVectorDimensions, nil)
//	authenticator := auth.NewAuthenticator(auth.DefaultAuthConfig())
//	srv, registry, err := qdrantgrpc.NewServerWithPersistentRegistry(nil, storage, searchSvc, authenticator)
//	if err != nil {
//		log.Fatal(err)
//	}
//	defer registry.Close()
//	srv.Start()
//
// NewServerWithDatabaseManager wires a Qdrant gRPC server against NornicDB's DatabaseManager.
//
// Collections are created as database namespaces and must contain the required _collection_meta node.
func NewServerWithDatabaseManager(config *Config, dbManager *multidb.DatabaseManager, baseStorage storage.Engine, searchProvider SearchServiceProvider, authenticator *auth.Authenticator) (*Server, error) {
	if dbManager == nil {
		return nil, fmt.Errorf("db manager required")
	}
	var dropDatabase func(ctx context.Context, name string) error
	if config != nil {
		dropDatabase = config.DropDatabase
	}
	collections, err := NewDatabaseCollectionStore(dbManager, dropDatabase)
	if err != nil {
		return nil, err
	}
	return NewServer(config, collections, baseStorage, searchProvider, authenticator)
}
