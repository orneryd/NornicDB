// Package multidb provides metadata persistence for multi-database support.
package multidb

import (
	"context"
	"errors"
	"time"

	"github.com/orneryd/nornicdb/internal/jsontext"

	"github.com/google/uuid"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

const (
	metadataNodeID = "databases:metadata"
)

// readCatalogMetadataNode reads the catalog metadata node of systemDatabase
// within inner, or storage.ErrNotFound when the store holds none. The
// manager's load and the pre-recovery change-capture load
// (LoadChangeCaptureModes) read this one record, independently of user-facing
// visibility suppression. A hidden catalog still owns persisted database options.
func readCatalogMetadataNode(ctx context.Context, inner storage.Engine, systemDatabase string) (*storage.Node, error) {
	if systemDatabase == "" {
		systemDatabase = DefaultConfig().SystemDatabase
	}
	if err := storage.ValidateDatabaseNamespace(systemDatabase); err != nil {
		return nil, err
	}
	return storage.GetStoredNode(ctx, storage.NewNamespacedEngine(inner, systemDatabase), storage.NodeID(metadataNodeID))
}

func decodeCatalogDatabases(node *storage.Node) (map[string]*DatabaseInfo, error) {
	data, ok := node.Properties["data"].(string)
	if !ok {
		return nil, nil
	}
	var databases map[string]*DatabaseInfo
	if err := jsontext.Unmarshal([]byte(data), &databases); err != nil {
		return nil, localizedError(localization.MultidbMetadataParseFailed(err), err)
	}
	for name, info := range databases {
		if err := storage.ValidateDatabaseNamespace(name); err != nil {
			return nil, err
		}
		if info != nil && info.Name != "" {
			if err := storage.ValidateDatabaseNamespace(info.Name); err != nil {
				return nil, err
			}
		}
	}
	return databases, nil
}

// ReadIsolatedStoreID resolves a database's physical location for offline tools.
// An empty ID means its data is in the root store.
func ReadIsolatedStoreID(ctx context.Context, engine storage.Engine, name string) (string, error) {
	node, err := readCatalogMetadataNode(ctx, engine, "")
	if errors.Is(err, storage.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	databases, err := decodeCatalogDatabases(node)
	if info := databases[name]; info != nil {
		return info.IsolatedStoreID, err
	}
	return "", err
}

// IsolatedStoreDetail contains the nonsecret catalog metadata offline tools
// need to open one physical database store.
type IsolatedStoreDetail struct {
	ID      string
	Options map[string]string
}

// DefaultStoreDetail resolves the configured default before opening embedded
// clients or warming indexes. A pending drop cannot act as an empty shared store.
func DefaultStoreDetail(ctx context.Context, root storage.Engine, name string) (IsolatedStoreDetail, error) {
	catalog := DatabaseManager{inner: root, config: DefaultConfig()}
	if _, err := catalog.loadMetadata(ctx); err != nil {
		return IsolatedStoreDetail{}, err
	}
	if catalog.pendingDrops[name] {
		return IsolatedStoreDetail{}, ErrDatabaseNotFound
	}
	if info := catalog.databases[name]; info != nil {
		return IsolatedStoreDetail{ID: info.IsolatedStoreID, Options: info.Options}, nil
	}
	return IsolatedStoreDetail{}, nil
}

// ReadIsolatedStoreDetails returns the cataloged physical location and
// nonsecret encryption options needed by an offline tool. It never returns
// credentials, which are resolved from the operator's external configuration.
func ReadIsolatedStoreDetails(ctx context.Context, engine storage.Engine) (map[string]IsolatedStoreDetail, error) {
	catalog := DatabaseManager{inner: engine, config: DefaultConfig()}
	if _, err := catalog.loadMetadata(ctx); err != nil {
		return nil, err
	}
	stores := make(map[string]IsolatedStoreDetail)
	for name, info := range catalog.databases {
		if info == nil || info.IsolatedStoreID == "" || catalog.pendingDrops[name] {
			continue
		}
		copyInfo := IsolatedStoreDetail{ID: info.IsolatedStoreID, Options: make(map[string]string, len(info.Options))}
		for key, value := range info.Options {
			copyInfo.Options[key] = value
		}
		stores[name] = copyInfo
	}
	return stores, nil
}

// ReadIsolatedStoreIDs returns the committed dedicated stores for offline
// maintenance. Pending DROP stores are owned by catalog recovery.
func ReadIsolatedStoreIDs(ctx context.Context, engine storage.Engine) (map[string]string, error) {
	details, err := ReadIsolatedStoreDetails(ctx, engine)
	if err != nil {
		return nil, err
	}
	stores := make(map[string]string)
	for name, info := range details {
		stores[name] = info.ID
	}
	return stores, nil
}

// loadMetadata loads database metadata from storage.
func (m *DatabaseManager) loadMetadata(ctx context.Context) (bool, error) {
	node, err := readCatalogMetadataNode(ctx, m.inner, m.config.SystemDatabase)
	if err == storage.ErrNotFound {
		// No existing metadata - start fresh
		return false, nil
	}
	if err != nil {
		return false, err
	}

	m.serverID, _ = node.Properties["server_id"].(string)
	persistedTime := false
	if createdAt, ok := node.Properties["server_created_at"].(string); ok {
		persistedTime = true
		parsed, err := time.Parse(time.RFC3339Nano, createdAt)
		if err != nil {
			return false, err
		}
		m.serverCreatedAt = parsed
	} else {
		m.serverCreatedAt = node.CreatedAt
	}

	databases, err := decodeCatalogDatabases(node)
	if err != nil {
		return false, err
	}
	if databases != nil {
		m.databases = databases
	}
	if encoded, ok := node.Properties["pending_drops"].(string); ok {
		var pending map[string]bool
		if err := jsontext.Unmarshal([]byte(encoded), &pending); err != nil {
			return false, err
		}
		for name, active := range pending {
			if active {
				if err := storage.ValidateDatabaseNamespace(name); err != nil {
					return false, err
				}
				m.transitionPendingDrop(name, true)
			}
		}
	}
	// The startup setting selects the active default. Persisted flags describe
	// the last writer's setting and must not govern SHOW or DROP protection.
	for name, info := range m.databases {
		if info != nil {
			info.IsDefault = name == m.config.DefaultDatabase
		}
	}

	m.rebuildRuntimeConstituents()

	complete := persistedTime && m.serverID != "" && !m.serverCreatedAt.IsZero()
	for _, database := range m.databases {
		if database == nil || database.ID == "" {
			complete = false
			break
		}
	}
	return complete, nil
}

// catalogMetadataNode builds only the detached proposal's persisted image.
func (m *DatabaseManager) catalogMetadataNode() (*storage.Node, error) {
	if m.serverID == "" {
		m.serverID = uuid.NewString()
	}
	if m.serverCreatedAt.IsZero() {
		m.serverCreatedAt = time.Now().UTC()
	}
	for _, database := range m.databases {
		if database.ID == "" {
			database.ID = uuid.NewString()
		}
	}
	// Serialize metadata
	snapshot := make(map[string]*DatabaseInfo, len(m.databases))
	for name, info := range m.databases {
		snapshot[name] = cloneDatabaseInfo(info, false, databaseSnapshotFull)
	}
	data, err := jsontext.Marshal(snapshot)
	if err != nil {
		return nil, localizedError(localization.MultidbMetadataSerializeFailed(err), err)
	}

	pending, err := jsontext.Marshal(m.pendingDrops)
	if err != nil {
		return nil, err
	}

	node := &storage.Node{
		ID:     storage.NodeID(metadataNodeID),
		Labels: []string{"_System", "_Metadata"},
		Properties: map[string]any{
			"data":              string(data),
			"pending_drops":     string(pending),
			"type":              "databases",
			"updated_at":        time.Now().Unix(),
			"server_id":         m.serverID,
			"server_created_at": m.serverCreatedAt.Format(time.RFC3339Nano),
		},
	}

	return node, nil
}

// ServerIdentity returns the persisted installation UUID and creation time.
// They survive manager reloads and are shared by all databases in the installation.
// A read-only legacy store may return an empty ID until upgraded by its writer.
// For example, administrative introspection can use these values for serverID
// and the DBMS creationDate instead of inventing an identity or timestamp.
func (m *DatabaseManager) ServerIdentity() (string, time.Time) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.serverID, m.serverCreatedAt
}

// SystemDatabaseName returns the configured metadata database name.
// For example, dbms.info uses this name rather than assuming it is "system".
func (m *DatabaseManager) SystemDatabaseName() string {
	return m.config.SystemDatabase
}

// DatabaseIdentity returns a database's persisted UUID and creation time.
// Reloading a manager preserves these values; dropping and recreating the
// database creates a new UUID. An unknown database returns empty values.
// For example, SHOW DATABASES uses these values for databaseID and creationTime.
func (m *DatabaseManager) DatabaseIdentity(name string) (string, time.Time) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if database := m.databases[name]; database != nil {
		return database.ID, database.CreatedAt
	}
	return "", time.Time{}
}
