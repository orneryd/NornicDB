package storage

import (
	"context"
	"fmt"

	"github.com/orneryd/hbdb"
)

// loadPersistedSchemas loads all persisted schema definitions from Badger into memory, and
// with them everything the engine keeps of the stored nodes and relationships: the values
// of their indexes and uniqueness rules, the counts and the newest versions (readStore).
//
// This is run during engine startup so:
//   - schema load errors fail fast (instead of silently disabling constraints)
//   - NamespacedEngine.GetSchema() can be error-free while still returning the correct schema
func (b *BadgerEngine) loadPersistedSchemas() error {
	_, err := b.loadPersistedSchemasAndCheck(storeChecks{})
	return err
}

// loadPersistedSchemasAndCheck also returns the reading, with what the checks have found.
func (b *BadgerEngine) loadPersistedSchemasAndCheck(checks storeChecks) (*storeReading, error) {
	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}

	b.resetRelationshipUniqueIndexes()

	var loadedSchemas []loadedSchema

	// Phase 1: read + decode schema definitions. A loader: it reads past a
	// restore's hold (viewHeld).
	if err := b.db.viewHeld(func(txn *badger.Txn) error {
		opts := badgerIteratorOptions()
		opts.Prefix = []byte{prefixSchema}
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := item.Key()

			namespace, ok := parseSchemaNamespaceFromKey(key)
			if !ok || namespace == "" {
				return fmt.Errorf("schema: invalid schema key: %x", key)
			}

			var data []byte
			if err := item.Value(func(val []byte) error {
				data = append([]byte(nil), val...)
				return nil
			}); err != nil {
				return fmt.Errorf("schema: read %q: %w", namespace, err)
			}

			var def SchemaDefinition
			if err := DecodeSchemaDefinition(data, &def); err != nil {
				return fmt.Errorf("schema: decode %q: %w", namespace, err)
			}

			sm := NewSchemaManager()
			// Opening a namespace schema is startup work that owns its own
			// lifetime; it has no caller context to cancel.
			if err := sm.ReplaceFromDefinition(b.work.Context(), &def); err != nil {
				return fmt.Errorf("schema: apply %q: %w", namespace, err)
			}
			b.bindNamespaceSchema(namespace, sm)

			loadedSchemas = append(loadedSchemas, loadedSchema{namespace: namespace, schema: sm, definition: &def})
		}
		return nil
	}); err != nil {
		return nil, err
	}

	// Derived values are read from the stored nodes and relationships before the engine
	// serves queries. This keeps CreateNode() fast (in-memory uniqueness checks), ensures
	// constraints enforce correctly immediately after restart, and spares the first lookup
	// by a relationship index a type-wide scan.
	reading, err := b.readStore(b.work.Context(), loadedSchemas, storeReaders(), checks)
	if err != nil {
		return nil, err
	}
	loadedMap := make(map[string]*SchemaManager, len(loadedSchemas))
	for _, ls := range loadedSchemas {
		loadedMap[ls.namespace] = ls.schema
	}
	b.transitionNamespaceSchema("", schemaNamespaceReplace, loadedMap)
	reading.publish()
	return reading, nil
}

func parseSchemaNamespaceFromKey(key []byte) (string, bool) {
	if len(key) < 2 || key[0] != prefixSchema {
		return "", false
	}
	// Format: prefixSchema + namespace + 0x00
	for i := 1; i < len(key); i++ {
		if key[i] == 0x00 {
			if i == 1 {
				return "", false
			}
			return string(key[1:i]), true
		}
	}
	return "", false
}

// bindNamespaceSchema is the single owner of a schema manager's engine
// binding: persistence and the knowledge-policy changed callback. It runs
// before the manager is published through the schema registry.
func (b *BadgerEngine) bindNamespaceSchema(namespace string, sm *SchemaManager) {
	sm.nativeSchemaOwner = b
	sm.SetPersister(func(def *SchemaDefinition) error {
		return b.persistSchemaDefinition(sm, namespace, def)
	})
	sm.SetKnowledgePolicyChangedHook(func() {
		_ = b.ReconcileDecaySuppression(namespace)
	})
}

// persistSchemaDefinition is the one native schema writer. A bound manager
// already owns WAL admission before taking its locks, even when journaling
// is disabled and the admission carries no journal token. A direct caller
// passes nil and takes the same admission here without holding schema locks.
func (b *BadgerEngine) persistSchemaDefinition(sm *SchemaManager, namespace string, def *SchemaDefinition) error {
	if namespace == "" {
		return fmt.Errorf("schema: namespace is required")
	}
	if def == nil {
		return fmt.Errorf("schema: definition is required")
	}

	blob, err := EncodeSchemaDefinition(def)
	if err != nil {
		return fmt.Errorf("schema: marshal %q: %w", namespace, err)
	}

	// The accepted definition owns completion independently of its request.
	ctx := context.Background()
	if sm != nil {
		if admission := sm.persistAdmission; admission != nil {
			ctx = context.WithValue(ctx, nativeWALKey{}, admission)
		}
	} else if owner := b.schemaWAL; owner != nil {
		selected, admission, err := owner.beginNativeMutation(ctx)
		if err != nil {
			return err
		}
		defer owner.finishNativeMutation(admission)
		ctx = selected
	}
	if err := b.commitEngineWrite(ctx, func(cw *commitWriter) error {
		cw.publishKeys = []any{namespaceWriteKey(namespace)}
		cw.schemaJournal = &SnapshotSchema{Namespace: namespace, Definition: blob}
		return cw.txn.Set(schemaKey(namespace), blob)
	}); err != nil {
		return err
	}
	b.pruneRelationshipUniqueIndexes(namespace, def)
	return nil
}

// GetSchemaForNamespace returns the schema for a specific database namespace.
// If no schema exists yet, an empty schema is created (and will be persisted once mutated).
func (b *BadgerEngine) GetSchemaForNamespace(namespace string) *SchemaManager {
	if namespace == "" {
		namespace = "nornic"
	}

	if sm := b.lookupNamespaceSchema(namespace); sm != nil {
		return sm
	}
	return b.transitionNamespaceSchema(namespace, schemaNamespaceEnsure, nil)
}

// lookupNamespaceSchema returns the existing manager without creating schema state.
func (b *BadgerEngine) lookupNamespaceSchema(namespace string) *SchemaManager {
	b.schemasMu.RLock()
	sm := b.schemas[namespace]
	b.schemasMu.RUnlock()
	return sm
}

type namespaceSchemaTransition uint8

const (
	schemaNamespaceEnsure namespaceSchemaTransition = iota
	schemaNamespaceRetire
	schemaNamespaceReplace
	schemaNamespaceAttachPending
)

// transitionNamespaceSchema is the schema registry's mutation owner. Lookup
// keeps its public read-fast path; creation, namespace retirement, and Restore
// all install or detach managers here under the same registry lock.
func (b *BadgerEngine) transitionNamespaceSchema(namespace string, action namespaceSchemaTransition, replacement map[string]*SchemaManager) *SchemaManager {
	if action == schemaNamespaceRetire {
		b.resetRelationshipUniqueIndexes()
	}
	b.schemasMu.Lock()
	defer b.schemasMu.Unlock()
	switch action {
	case schemaNamespaceRetire:
		if sm := b.schemas[namespace]; sm != nil {
			sm.SetPersister(nil)
			sm.retireIndexes()
			delete(b.schemas, namespace)
		}
		return nil
	case schemaNamespaceReplace:
		for name, sm := range b.schemas {
			if replacement[name] != sm {
				sm.retireIndexes()
			}
		}
		b.schemas = replacement
		fallthrough
	case schemaNamespaceAttachPending:
		// Reload/Restore replaces manager instances; startup creates the
		// buffer after loading persisted managers. Both events bind their
		// existing indexes to the same pending source before serving reads.
		if b.writeBehind != nil {
			for name, schema := range b.schemas {
				schema.attachPendingWrites(b.writeBehind, name)
			}
		}
		return nil
	}
	sm := b.schemas[namespace]
	if sm == nil {
		sm = NewSchemaManager()
		b.bindNamespaceSchema(namespace, sm)
		b.schemas[namespace] = sm
	}
	// Write-behind: attach the commit buffer as this schema's pending-write
	// source so property-index seeks (and ordered / not-null scans) merge
	// acknowledged-but-unflushed nodes. Without it, MATCH (n:User {id: $x})
	// against a fresh index misses users whose commits are still buffered
	// and the following CREATE silently produces nothing (Pokec batched
	// load). Attachment is idempotent and re-tracks pairs on index changes.
	if b.writeBehind != nil {
		sm.attachPendingWrites(b.writeBehind, namespace)
	}
	return sm
}
