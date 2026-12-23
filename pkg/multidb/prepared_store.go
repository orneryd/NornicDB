package multidb

import (
	"context"
	"errors"
	"fmt"
	"log"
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

// PublishPreparedDatabase verifies a closed store before the existing catalog
// receipt makes its binding visible. Only that receipt can transfer ownership.
func (m *DatabaseManager) PublishPreparedDatabase(ctx context.Context, name, id string) error {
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

// BackgroundGraphStore returns the physical owner of an already-qualified
// node. An unavailable dedicated database cannot fall back to the shared root.
func (m *DatabaseManager) BackgroundGraphStore(name string) (storage.Engine, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	info := m.databases[name]
	if info != nil && info.IsolatedStoreID != "" {
		if m.pendingDrops[name] || info.Status != "online" {
			return nil, storage.ErrNotFound
		}
		if engine, err := m.storeForDatabaseInfoLocked(info); err == nil {
			return engine, nil
		}
		return nil, storage.ErrNotFound
	}
	return m.inner, nil
}

// ActiveDedicatedGraphStores snapshots online dedicated owners without keeping
// the catalog locked during storage reads or provider calls.
func (m *DatabaseManager) ActiveDedicatedGraphStores() []storage.Engine {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.isolatedStores) == 0 {
		return nil
	}
	var names []string
	for name, info := range m.databases {
		if info != nil && info.IsolatedStoreID != "" && info.Status == "online" && !m.pendingDrops[name] {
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
