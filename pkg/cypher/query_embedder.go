package cypher

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// ErrQueryEmbedderClosed reports provider use after the binding's owner stopped.
var ErrQueryEmbedderClosed = errors.New("query embedder binding is closed")

// QueryEmbedderBinding publishes one query provider to every protocol and scope.
// The zero value has no provider. A load takes one atomic snapshot; publication
// replaces both the provider's embedding cache and its result-cache generation.
// It retains no registry of services, executors, caches, or previous providers.
type QueryEmbedderBinding struct {
	current  atomic.Pointer[queryEmbedderState]
	next     atomic.Uint64
	beginUse func(context.Context) (context.Context, func(), error) // the host's admission, when bound
	work     lifecycle.WorkLifetime                                 // the binding's own owner otherwise

	automatic        AutomaticEmbedding // the host's, when bound
	databaseEmbedder DatabaseEmbedder   // the host's choice for each database, when bound
	ownMu            sync.Mutex
	own              map[string]*queryEmbedderState // by database, for those with a provider of their own
}

// DatabaseEmbedder is the host's choice which provider embeds a database's
// texts. The number zero selects the published provider. Otherwise embedder is
// the database's own provider, and no other provider has its number.
type DatabaseEmbedder func(database string) (number uint64, embedder QueryEmbedder)

// SetLifetime binds provider users to their database owner. Configure it during
// construction, before exposing the binding or sharing it with scoped executors.
func (b *QueryEmbedderBinding) SetLifetime(begin func(context.Context) (context.Context, func(), error)) {
	b.beginUse = begin
}

// SetDatabaseEmbedder binds the host's choice which provider embeds a
// database's texts. Configure it during construction, like SetLifetime.
func (b *QueryEmbedderBinding) SetDatabaseEmbedder(choose DatabaseEmbedder) {
	b.databaseEmbedder = choose
}

// SetAutomaticEmbedding binds what apoc.embedding.pause, resume and status act on.
// Configure it during construction, like SetLifetime.
func (b *QueryEmbedderBinding) SetAutomaticEmbedding(automatic AutomaticEmbedding) {
	b.automatic = automatic
}

// LoadForDatabase returns the provider that embeds the database's texts, or nil
// while no provider is available.
func (b *QueryEmbedderBinding) LoadForDatabase(database string) QueryEmbedder {
	if state := b.forDatabase(b.snapshot(), database); state != nil {
		return state.embedder
	}
	return nil
}

// forDatabase returns the state of the database's provider: published, or the
// state for the database's own provider. A database has at most one state of its
// own. Another provider replaces it, together with its cache and its generation.
func (b *QueryEmbedderBinding) forDatabase(published *queryEmbedderState, database string) *queryEmbedderState {
	if published == nil || published.embedder == nil || b.databaseEmbedder == nil || database == "" {
		return published
	}
	// The host may have to build the provider: hold no lock meanwhile.
	number, embedder := b.databaseEmbedder(database)
	b.ownMu.Lock()
	defer b.ownMu.Unlock()
	if number == 0 {
		delete(b.own, database)
		return published
	}
	if state := b.own[database]; state != nil && state.number == number {
		return state
	}
	state := newQueryEmbedderState(embedder, b.next.Add(1))
	state.number = number
	if b.own == nil {
		b.own = make(map[string]*queryEmbedderState)
	}
	b.own[database] = state
	return state
}

// ForgetDatabases releases the state of every database that matches, such as a
// dropped one. If it is used again, it starts with a new state. A lookup that
// is already in progress can still leave its state behind.
func (b *QueryEmbedderBinding) ForgetDatabases(match func(database string) bool) {
	b.ownMu.Lock()
	defer b.ownMu.Unlock()
	maps.DeleteFunc(b.own, func(database string, _ *queryEmbedderState) bool { return match(database) })
}

// BeginUse admits one provider-using operation and returns its cancellation
// context and release function. A host-bound binding admits through its host;
// a standalone binding enrolls the use in its own owner, which Shutdown joins.
// Callers must release before returning, including on errors.
func (b *QueryEmbedderBinding) BeginUse(ctx context.Context) (context.Context, func(), error) {
	if b.beginUse != nil {
		useCtx, release, err := b.beginUse(ctx)
		if err != nil {
			return ctx, nil, err
		}
		return useCtx, release, nil
	}
	ctx, release, accepted := b.work.Acquire(ctx)
	if !accepted {
		return ctx, nil, ErrQueryEmbedderClosed
	}
	return ctx, release, nil
}

// Shutdown stops a standalone binding: it refuses new provider use and joins
// every admitted one, so its caller may then dispose the provider it stored.
// A host-bound binding's users are joined by the host's own stop.
func (b *QueryEmbedderBinding) Shutdown(ctx context.Context) error {
	return b.work.Shutdown(ctx, nil)
}

// Load returns the current provider, or nil while it is unavailable.
func (b *QueryEmbedderBinding) Load() QueryEmbedder {
	if state := b.snapshot(); state != nil {
		return state.embedder
	}
	return nil
}

func (b *QueryEmbedderBinding) snapshot() *queryEmbedderState {
	if b == nil {
		return nil
	}
	return b.current.Load()
}

// Store publishes a provider, including nil to make it unavailable. Old queries
// may finish using their captured snapshot, but their cached results cannot be
// served to a query that captured a different publication.
func (b *QueryEmbedderBinding) Store(embedder QueryEmbedder) {
	b.current.Store(newQueryEmbedderState(embedder, b.next.Add(1)))
}

func newQueryEmbedderState(embedder QueryEmbedder, generation uint64) *queryEmbedderState {
	state := &queryEmbedderState{embedder: embedder, generation: generation}
	if embedder != nil {
		state.cache = make(map[string][]float32, 512)
		state.inflight = make(map[string]*vectorEmbedInflight, 64)
	}
	return state
}

type queryEmbedderState struct {
	embedder   QueryEmbedder
	number     uint64 // the host's number of a database's own provider; zero when published
	generation uint64
	mu         sync.Mutex
	cache      map[string][]float32
	inflight   map[string]*vectorEmbedInflight
}

func (e *StorageExecutor) currentQueryEmbedder() *queryEmbedderState {
	return e.queryEmbedder.snapshot()
}

// QueryEmbedderBinding exposes this executor's publication owner for protocol
// adapters. Capture it at construction, rather than copying a loaded provider.
func (e *StorageExecutor) QueryEmbedderBinding() *QueryEmbedderBinding {
	return e.queryEmbedder
}

// ShareEmbedderFrom binds a scoped executor to its parent's current and future
// query embedder. Call it during construction, before serving requests.
func (e *StorageExecutor) ShareEmbedderFrom(parent *StorageExecutor) {
	if parent != nil && parent.queryEmbedder != nil {
		e.queryEmbedder = parent.queryEmbedder
	}
}

type queryEmbeddingStatementKey struct{}

// statementEmbedders holds the provider state that a statement uses for each
// database. The executions nested in the statement share it, so a change of the
// settings can't mix two models in one statement.
type statementEmbedders struct {
	binding   *QueryEmbedderBinding
	published *queryEmbedderState
	mu        sync.Mutex
	states    map[string]*queryEmbedderState
	unkept    bool // the statement embedded content parts
}

// doNotKeepResult keeps the statement's answer out of the result cache, because it has
// embedded content parts. The cache's key holds the parameters, so it would hold an image
// that somebody only searches with.
func doNotKeepResult(ctx context.Context) {
	if statement, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext); ok && statement.embedders != nil {
		statement.embedders.mu.Lock()
		defer statement.embedders.mu.Unlock()
		statement.embedders.unkept = true
	}
}

// keepsResult reports whether the result cache may keep the statement's answer.
func (s *statementEmbedders) keepsResult() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.unkept
}

func (s *statementEmbedders) get(database string) *queryEmbedderState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.states[database]
}

// keep returns the state the statement already uses for database, or keeps state.
func (s *statementEmbedders) keep(database string, state *queryEmbedderState) *queryEmbedderState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if kept := s.states[database]; kept != nil {
		return kept
	}
	if s.states == nil {
		s.states = make(map[string]*queryEmbedderState, 1)
	}
	s.states[database] = state
	return state
}

// usedEmbedder identifies the provider that embedded a statement's texts in one
// database. Unlike the state it keeps neither the provider nor its cache alive.
type usedEmbedder struct {
	database   string
	generation uint64
}

// used lists the providers that the statement's result depends on.
func (s *statementEmbedders) used() []usedEmbedder {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var used []usedEmbedder
	for database, state := range s.states {
		used = append(used, usedEmbedder{database: database, generation: state.generation})
	}
	return used
}

// uses reports whether the statement would embed with this same provider.
func (s *statementEmbedders) uses(embedder usedEmbedder) bool {
	state := s.resolve(embedder.database)
	return state != nil && state.generation == embedder.generation
}

// queryEmbeddingState returns the provider state of the database this executor
// reads, nil while no provider is available.
func (e *StorageExecutor) queryEmbeddingState(ctx context.Context) *queryEmbedderState {
	return e.databaseEmbeddingState(ctx, storage.DatabaseOf(e.storage))
}

func (e *StorageExecutor) databaseEmbeddingState(ctx context.Context, database string) *queryEmbedderState {
	statement, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	if !ok || statement.binding != e.queryEmbedder {
		return e.queryEmbedder.forDatabase(e.currentQueryEmbedder(), database)
	}
	return statement.embedders.resolve(database)
}

func (s *statementEmbedders) resolve(database string) *queryEmbedderState {
	if s == nil {
		return nil
	}
	if state := s.get(database); state != nil {
		return state
	}
	state := s.binding.forDatabase(s.published, database)
	if state == nil {
		return nil
	}
	return s.keep(database, state)
}

func (e *StorageExecutor) queryEmbedderForStatement(ctx context.Context) QueryEmbedder {
	if state := e.queryEmbeddingState(ctx); state != nil {
		return state.embedder
	}
	return nil
}
