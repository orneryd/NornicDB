package multidb

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"

	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// IsolatedStoreConfig owns physically separate databases on a standalone
// server. Its presence makes isolated storage the default for new catalogs.
type IsolatedStoreConfig struct {
	Create func(context.Context, string, map[string]string) (string, storage.Engine, error)
	Open   func(context.Context, string, string, map[string]string, bool) (storage.Engine, error)
	Drop   func(string) error
	// RetireSearch releases name-bound search state while an accepted drop
	// still fences the name. Shared stores issue their own namespace reset.
	RetireSearch func(name string)
	// DefaultPlaintext permits unencrypted creation when the physical owner
	// has no encryption settings and the request selects none.
	DefaultPlaintext bool
	// ValidateEncryption checks creation options against the physical store.
	ValidateEncryption func(map[string]string, bool) error
}

var ErrPreparedImportDisabled = errors.New("publishing prepared databases is disabled")
var errPreparedAlreadyPublished = errors.New("prepared database already published")

type isolatedStorePublication struct {
	id      string
	engine  storage.Engine
	discard func(string) error
}

// PendingGrant is what a published prepared database still waits for: to be
// opened to the roles of the principal who published it. An entry's value is
// never changed in place.
type PendingGrant struct {
	Roles []string `json:"roles,omitempty"`
}

// PreparedGrantError says that a prepared database is published, but could not
// be opened to its roles. Repeating the publication completes it.
type PreparedGrantError struct{ Err error }

func (e *PreparedGrantError) Error() string {
	return "open prepared database to its roles: " + e.Err.Error()
}
func (e *PreparedGrantError) Unwrap() error { return e.Err }

// PublishPreparedDatabase makes import id the database name and opens it to the
// roles that get it: open is called with the creator's roles.
//
// A repeated request for the same import succeeds without creating anything.
// Publishing, opening and recording that it is open are one step, so of two
// requests at the same time the second waits and finds it done. The request
// that creates the database decides whose roles get it: they are recorded with
// it, and if the request ends in between, whoever repeats it opens the database
// to them and not to the caller's. The callback must durably deduplicate by
// import ID: its commit can succeed even when clearing PendingGrant fails.
func (m *DatabaseManager) PublishPreparedDatabase(ctx context.Context, name, id string, creatorRoles []string, open func(ctx context.Context, roles []string) error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case m.preparedGate <- struct{}{}:
	}
	defer func() { <-m.preparedGate }()
	if err := m.publishPreparedStore(ctx, name, id, &PendingGrant{Roles: slices.Clone(creatorRoles)}); err != nil {
		return err
	}
	pending := m.pendingGrant(name, id)
	if pending == nil {
		return nil
	}
	err := open(ctx, slices.Clone(pending.Roles))
	if err == nil {
		err = m.transitionCatalog(ctx, catalogTransitionPolicy{}, func(candidate *DatabaseManager) error {
			info := candidate.databases[name]
			if info == nil || info.IsolatedStoreID != id || candidate.pendingDrops[name] {
				return ErrDatabaseNotFound
			}
			info.PendingGrant = nil
			return nil
		})
	}
	if err != nil {
		return &PreparedGrantError{Err: err}
	}
	return nil
}

// PreparedGrantPending reports whether name was published from import id and has
// not been opened to its roles yet.
func (m *DatabaseManager) PreparedGrantPending(name, id string) bool {
	return m.pendingGrant(name, id) != nil
}

func (m *DatabaseManager) pendingGrant(name, id string) *PendingGrant {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info := m.databases[name]
	if info == nil || info.IsolatedStoreID != id || m.pendingDrops[name] {
		return nil
	}
	return info.PendingGrant
}

// publishPreparedStore verifies a closed store before the existing catalog
// receipt makes its binding visible. Only that receipt can transfer ownership.
func (m *DatabaseManager) publishPreparedStore(ctx context.Context, name, id string, grant *PendingGrant) error {
	config := m.config.IsolatedStores
	if config == nil || config.Open == nil {
		return ErrPreparedImportDisabled
	}
	if err := storage.ValidateDatabaseNamespace(name); err != nil {
		return err
	}
	publication := &isolatedStorePublication{id: id}
	err := m.transitionCatalog(ctx, catalogTransitionPolicy{
		prepared: publication,
	}, func(candidate *DatabaseManager) error {
		if current := candidate.databases[name]; current != nil && current.IsolatedStoreID == id && id != "" && !candidate.pendingDrops[name] {
			return errPreparedAlreadyPublished
		}
		if err := candidate.addStandardDatabase(DatabaseCreateRequest{Name: name}); err != nil {
			return err
		}
		if err := m.checkSharedNamespace(ctx, name); err != nil {
			return err
		}
		engine, err := config.Open(ctx, name, id, nil, true)
		if err != nil {
			return err
		}
		publication.engine = engine
		candidate.databases[name].IsolatedStoreID = id
		candidate.databases[name].PendingGrant = grant
		return nil
	})
	if errors.Is(err, errPreparedAlreadyPublished) {
		return m.syncCatalogMetadata()
	}
	return err
}

// Legacy offline imports can write a namespace before it has a catalog entry.
func (m *DatabaseManager) checkSharedNamespace(ctx context.Context, name string) error {
	legacy := storage.NewNamespacedEngine(m.inner, name)
	nodes, err := legacy.NodeCount(ctx)
	if err != nil {
		return err
	}
	if nodes != 0 {
		return ErrDatabaseExists
	}
	edges, err := legacy.EdgeCount(ctx)
	if err != nil {
		return err
	}
	if edges != 0 {
		return ErrDatabaseExists
	}
	return nil
}

func (m *DatabaseManager) installIsolatedStore(p *isolatedStorePublication) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.isolatedStoresClosed {
		return storage.ErrStorageClosed
	}
	m.isolatedStores[p.id] = p.engine
	p.engine = nil
	return nil
}

func (m *DatabaseManager) loadIsolatedStores(ctx context.Context) error {
	for name, info := range m.databases {
		if info == nil || info.IsolatedStoreID == "" {
			continue
		}
		config := m.config.IsolatedStores
		if config == nil || config.Open == nil || config.Drop == nil {
			return fmt.Errorf("prepared store for %q is unavailable", name)
		}
		if m.pendingDrops[name] {
			continue
		}
		engine, err := config.Open(ctx, name, info.IsolatedStoreID, info.Options, false)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("Isolated database %q is offline: %v", observability.RedactText(name), observability.RedactError(err))
			continue
		}
		m.isolatedStores[info.IsolatedStoreID] = engine
	}
	return nil
}

// graphStoreLocked resolves the catalog's physical owner. A missing isolated
// store must never resolve to the shared engine.
func (m *DatabaseManager) graphStoreLocked(name string) (storage.Engine, error) {
	return m.storeForDatabaseInfoLocked(m.databases[name])
}

// BackgroundGraphStore returns the physical owner of an already-qualified node, for work on
// it. A stopped database has none (ErrDatabaseOffline), whether its store is its own or the
// shared one. An unavailable dedicated database cannot fall back to the shared root.
func (m *DatabaseManager) BackgroundGraphStore(name string) (storage.Engine, error) {
	return m.physicalGraphStore(name, false)
}

// OpenGraphStore is BackgroundGraphStore, but also returns the store of a stopped
// database, which stays open. It is for the upkeep of what is derived from the nodes, not
// for work on them.
func (m *DatabaseManager) OpenGraphStore(name string) (storage.Engine, error) {
	return m.physicalGraphStore(name, true)
}

// physicalGraphStore tells a database that can't be used now, because it is stopped or its
// store is not open (ErrDatabaseOffline), from one that is not in the catalog or is being
// dropped: its nodes are gone (storage.ErrNotFound).
func (m *DatabaseManager) physicalGraphStore(name string, stopped bool) (storage.Engine, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info := m.databases[name]
	switch {
	case info == nil || m.pendingDrops[name]:
		return nil, storage.ErrNotFound
	case !stopped && !info.online():
		return nil, ErrDatabaseOffline
	}
	return m.storeForDatabaseInfoLocked(info)
}

// online reports whether the database is started, so that queries and background work may
// use its nodes.
func (info *DatabaseInfo) online() bool { return info.Status == "online" }

// ActiveDedicatedGraphStores snapshots online dedicated owners without keeping
// the catalog locked during storage reads or provider calls.
func (m *DatabaseManager) ActiveDedicatedGraphStores() []storage.Engine {
	return m.dedicatedGraphStores(false)
}

// OpenDedicatedGraphStores also has the stores of stopped databases, which stay open. It
// is for the upkeep of what is derived from their nodes, not for work on the nodes.
func (m *DatabaseManager) OpenDedicatedGraphStores() []storage.Engine {
	return m.dedicatedGraphStores(true)
}

func (m *DatabaseManager) dedicatedGraphStores(stopped bool) []storage.Engine {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.isolatedStores) == 0 {
		return nil
	}
	var names []string
	for name, info := range m.databases {
		if info != nil && info.IsolatedStoreID != "" && (stopped || info.online()) && !m.pendingDrops[name] {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	stores := make([]storage.Engine, 0, len(names))
	for _, name := range names {
		if engine, err := m.graphStoreLocked(name); err == nil {
			stores = append(stores, engine)
		}
	}
	return stores
}

func (m *DatabaseManager) storeForDatabaseInfoLocked(info *DatabaseInfo) (storage.Engine, error) {
	if info != nil && info.IsolatedStoreID != "" {
		if store := m.isolatedStores[info.IsolatedStoreID]; store != nil {
			return store, nil
		}
		return nil, ErrDatabaseOffline
	}
	return m.inner, nil
}

func (m *DatabaseManager) dropPreparedOrSharedStore(ctx context.Context, name string) error {
	m.mu.RLock()
	var id string
	if info := m.databases[name]; info != nil {
		id = info.IsolatedStoreID
	}
	store := m.isolatedStores[id]
	m.mu.RUnlock()
	if id == "" {
		_, _, err := storage.DeleteByPrefixWithContext(ctx, m.inner, name+":")
		return err
	}
	if retire := m.config.IsolatedStores.RetireSearch; retire != nil {
		retire(name)
	}
	if store != nil {
		if err := store.Close(); err != nil {
			return err
		}
	}
	if err := m.config.IsolatedStores.Drop(id); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.isolatedStores, id)
	m.mu.Unlock()
	return nil
}

// CloseIsolatedStores releases only dedicated database engines. The serving
// DB's lifetime retains ownership of the shared engine.
func (m *DatabaseManager) CloseIsolatedStores() error {
	m.mu.Lock()
	stores := m.isolatedStores
	m.isolatedStores = nil
	m.isolatedStoresClosed = true
	m.mu.Unlock()
	var result error
	for _, store := range stores {
		result = errors.Join(result, store.Close())
	}
	return result
}
