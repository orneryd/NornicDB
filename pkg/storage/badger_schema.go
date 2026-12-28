package storage

import (
	"context"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// loadPersistedSchemas loads all persisted schema definitions from Badger into memory.
//
// This is run during engine startup so:
//   - schema load errors fail fast (instead of silently disabling constraints)
//   - NamespacedEngine.GetSchema() can be error-free while still returning the correct schema
func (b *BadgerEngine) loadPersistedSchemas() error {
	if err := b.ensureOpen(false); err != nil {
		return err
	}

	b.resetRelationshipUniqueIndexes()

	type loaded struct {
		namespace  string
		schema     *SchemaManager
		definition *SchemaDefinition
	}
	var loadedSchemas []loaded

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

			loadedSchemas = append(loadedSchemas, loaded{namespace: namespace, schema: sm, definition: &def})
		}
		return nil
	}); err != nil {
		return err
	}

	// Rebuild derived unique-constraint value caches from stored nodes.
	// This keeps CreateNode() fast (in-memory uniqueness checks) and ensures constraints
	// enforce correctly immediately after restart.
	for _, ls := range loadedSchemas {
		if err := b.rebuildUniqueConstraintValues(ls.namespace, ls.schema); err != nil {
			return err
		}
	}
	loadedMap := make(map[string]*SchemaManager, len(loadedSchemas))
	for _, ls := range loadedSchemas {
		loadedMap[ls.namespace] = ls.schema
	}
	b.transitionNamespaceSchema("", schemaNamespaceReplace, loadedMap)
	// A declared relationship equality index is derived data, just like the
	// node unique caches above. Rebuild the bounded retained set before the
	// engine serves queries, so its first lookup does not pay a type-wide scan.
	// Constraint-owned declarations take priority when the retention bound is
	// reached; further definitions keep the complete-scan fallback.
	for _, ls := range loadedSchemas {
		for _, declaration := range declaredRelationshipEqualityIndexes(ls.namespace, ls.definition) {
			if err := b.buildRelationshipPropertyEqualityIndex(b.work.Context(), ls.namespace, declaration.key.relType, declaration.properties, true); err != nil {
				return fmt.Errorf("schema: rebuild relationship equality index %q in %q: %w", declaration.key.relType, ls.namespace, err)
			}
		}
	}

	return nil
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

func (b *BadgerEngine) rebuildUniqueConstraintValues(namespace string, sm *SchemaManager) error {
	if namespace == "" || sm == nil {
		return nil
	}

	// Fast skip: if there are no derived schema caches, there's nothing to rebuild.
	sm.mu.RLock()
	hasUnique := len(sm.uniqueConstraints) > 0
	hasCompositeIndexes := len(sm.compositeIndexes) > 0
	compositeIndexes := make([]*CompositeIndex, 0, len(sm.compositeIndexes))
	for _, idx := range sm.compositeIndexes {
		compositeIndexes = append(compositeIndexes, idx)
	}
	sm.mu.RUnlock()
	if !hasUnique && !hasCompositeIndexes {
		return nil
	}

	// Reset all in-memory derived caches first.
	for _, idx := range compositeIndexes {
		idx.mu.Lock()
		idx.values = make(map[interface{}][]NodeID)
		idx.uniqueValuesComplete.Store(false)
		idx.unfilled.Store(true)
		idx.incompleteValues = nil
		idx.sharedValues, idx.sharedFull, idx.sharedPrefixes = nil, nil, nil
		idx.sortedNonNilKeys = nil
		idx.keysDirty = true
		idx.keyChanges, idx.keyBuild = sortedKeyChanges{}, nil // a running build holds old keys
		idx.orderedRevision++
		idx.fullIndex = make(map[string][]NodeID)
		idx.prefixIndex = make(map[string][]NodeID)
		idx.mu.Unlock()
	}

	prefix := make([]byte, 0, 1+len(namespace)+1)
	prefix = append(prefix, prefixNode)
	prefix = append(prefix, []byte(namespace)...)
	prefix = append(prefix, ':')
	sharedNamed := make(map[nodePropertyKey]bool)

	// Called by loadPersistedSchemas, a loader: it reads past a restore's
	// hold (viewHeld).
	if err := b.db.viewHeld(func(txn *badger.Txn) error {
		opts := badgerIteratorOptions()
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			var raw []byte
			if err := item.Value(func(val []byte) error {
				raw = append([]byte(nil), val...)
				return nil
			}); err != nil {
				return err
			}

			node, err := b.decodeNodeProjected(txn, namespace, raw, nil)
			if err != nil {
				return fmt.Errorf("schema: rebuild unique values: decode node: %w", err)
			}

			if hasUnique {
				for _, label := range node.Labels {
					for propName, propValue := range node.Properties {
						if err := sm.CheckUniqueConstraint(b.work.Context(), label, propName, propValue, node.ID); err != nil {
							if ctxErr := b.work.Context().Err(); ctxErr != nil {
								return fmt.Errorf("schema: rebuild unique values: namespace=%q: %w", namespace, ctxErr)
							}
							// Both nodes and the constraint were accepted when they were written, so
							// they do not keep the store closed. Both are filed as holders of the
							// value below: any other write of it is refused until none is left.
							if key := (nodePropertyKey{label: label, property: propName}); !sharedNamed[key] {
								sharedNamed[key] = true
								holder, _, _, _, _ := sm.LookupUniqueConstraintValue(b.work.Context(), label, propName, propValue)
								b.log.Warn("stored nodes share a value under a UNIQUE constraint; the constraint applies to new writes. This is the first such pair",
									"namespace", namespace, "label", label, "property", propName, "node", holder, "other_node", node.ID)
							}
						}
					}
				}
			}

			if hasCompositeIndexes {
				for _, label := range node.Labels {
					for _, idx := range sm.GetCompositeIndexesForLabel(label) {
						if idx == nil {
							continue
						}
						// IndexNode files arity-1 under values and arity-N
						// under full/prefix, so one pass fills every index. A
						// rebuild carries no request: its keys have the rebuild's
						// own lifetime.
						if err := idx.IndexNode(b.work.Context(), node.ID, node.Properties); err != nil {
							return fmt.Errorf("schema: rebuild composite indexes: namespace=%q index=%q: %w", namespace, idx.Name, err)
						}
					}
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}

	for _, idx := range compositeIndexes {
		idx.markFilled()
	}

	return nil
}

// GetSchemaForNamespace returns the schema for a specific database namespace.
// If no schema exists yet, an empty schema is created (and will be persisted once mutated).
func (b *BadgerEngine) GetSchemaForNamespace(namespace string) *SchemaManager {
	if namespace == "" {
		namespace = "nornic"
	}

	b.schemasMu.RLock()
	if sm := b.schemas[namespace]; sm != nil {
		b.schemasMu.RUnlock()
		return sm
	}
	b.schemasMu.RUnlock()

	return b.transitionNamespaceSchema(namespace, schemaNamespaceEnsure, nil)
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
