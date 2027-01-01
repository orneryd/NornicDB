package storage

import (
	"strings"
	"sync"
	"sync/atomic"
)

// GraphMutationVersionProvider reports a process-local revision of visible
// graph data. It is a cache-invalidation token, not a transaction timestamp or a
// durable snapshot version.
type GraphMutationVersionProvider interface {
	GraphMutationVersion() (version uint64, supported bool)
}

// NamespaceGraphMutationVersionProvider reports graph revisions by database.
type NamespaceGraphMutationVersionProvider interface {
	GraphMutationVersionInNamespace(namespace string) (version uint64, supported bool)
}

type graphMutationVersions struct {
	all         atomic.Uint64
	byNamespace sync.Map // map[string]*atomic.Uint64
}

func (v *graphMutationVersions) changed(namespace string) {
	v.all.Add(1)
	if namespace != "" {
		v.namespaceCounter(namespace).Add(1)
	}
}

func (v *graphMutationVersions) read(namespace string) uint64 {
	if namespace == "" {
		return v.all.Load()
	}
	// Writers count under the entity ID's database, the part before its first
	// ':', so a database named with ':' reads the counter its writes move.
	if database, _, ok := ParseDatabasePrefix(namespace); ok {
		namespace = database
	}
	return v.namespaceCounter(namespace).Load()
}

func (v *graphMutationVersions) changedPrefix(prefix string) {
	v.all.Add(1)
	v.byNamespace.Range(func(key, value any) bool {
		namespace := key.(string)
		if strings.HasPrefix(namespace+":", prefix) || strings.HasPrefix(prefix, namespace+":") {
			value.(*atomic.Uint64).Add(1)
		}
		return true
	})
}

func (v *graphMutationVersions) namespaceCounter(namespace string) *atomic.Uint64 {
	if counter, ok := v.byNamespace.Load(namespace); ok {
		return counter.(*atomic.Uint64)
	}
	counter, _ := v.byNamespace.LoadOrStore(namespace, &atomic.Uint64{})
	return counter.(*atomic.Uint64)
}

func graphMutationVersion(engine Engine, namespace string) (uint64, bool) {
	if namespace != "" {
		provider, ok := engine.(NamespaceGraphMutationVersionProvider)
		if !ok {
			return 0, false
		}
		return provider.GraphMutationVersionInNamespace(namespace)
	}
	provider, ok := engine.(GraphMutationVersionProvider)
	if !ok {
		return 0, false
	}
	return provider.GraphMutationVersion()
}

// ReadGraphMutationVersion reports a storage engine's graph revision. Engines
// that can fail a participant read (CompositeEngine) report that failure instead
// of a revision that silently omits an unavailable constituent; an engine with
// no revision capability reports supported=false and a nil error. Cache owners
// must not publish or reuse a result when this reports an error.
//
// The value is not required to be an Engine: a manager adapter may hand a
// caller any value, and the capability probe is structural.
func ReadGraphMutationVersion(engine any) (uint64, bool, error) {
	if reporter, ok := engine.(interface{ ReadGraphMutationVersion() (uint64, bool, error) }); ok {
		return reporter.ReadGraphMutationVersion()
	}
	if reporter, ok := engine.(GraphMutationVersionProviderWithError); ok {
		return reporter.GraphMutationVersion()
	}
	if provider, ok := engine.(GraphMutationVersionProvider); ok {
		version, supported := provider.GraphMutationVersion()
		return version, supported, nil
	}
	return 0, false, nil
}

// GraphMutationVersion reports all graph mutations published by this engine.
func (b *BadgerEngine) GraphMutationVersion() (uint64, bool) {
	if err := b.pendingNamespaceConflict(""); err != nil {
		return 0, false
	}

	return b.graphMutationVersions.read(""), true
}

// GraphMutationVersionInNamespace reports graph mutations for one database.
func (b *BadgerEngine) GraphMutationVersionInNamespace(namespace string) (uint64, bool) {
	if err := b.pendingNamespaceConflict(namespace); err != nil {
		return 0, false
	}

	return b.graphMutationVersions.read(namespace), true
}

// GraphMutationVersion reports mutations visible through this namespace.
func (n *NamespacedEngine) GraphMutationVersion() (uint64, bool) {
	return graphMutationVersion(n.inner, n.namespace)
}

// GraphMutationVersionInNamespace keeps nested views scoped to their database.
func (n *NamespacedEngine) GraphMutationVersionInNamespace(string) (uint64, bool) {
	return n.GraphMutationVersion()
}

// GraphMutationVersion forwards revision reporting through the WAL wrapper.
func (w *WALEngine) GraphMutationVersion() (uint64, bool) {
	return graphMutationVersion(w.engine, "")
}

// GraphMutationVersionInNamespace forwards database-scoped revision reporting.
func (w *WALEngine) GraphMutationVersionInNamespace(namespace string) (uint64, bool) {
	return graphMutationVersion(w.engine, namespace)
}

// GraphMutationVersion forwards revision reporting through tracing.
func (t *TracedEngine) GraphMutationVersion() (uint64, bool) {
	return graphMutationVersion(t.Engine, "")
}

// GraphMutationVersionInNamespace forwards database-scoped revision reporting.
func (t *TracedEngine) GraphMutationVersionInNamespace(namespace string) (uint64, bool) {
	return graphMutationVersion(t.Engine, namespace)
}

// schemaRevisions numbers the schema changes of the process.
var schemaRevisions atomic.Uint64

// schemaChangedLocked gives the schema a number that no schema has had before.
// REQUIRES: caller holds sm.mu or exclusively owns sm.
func (sm *SchemaManager) schemaChangedLocked() { sm.revision.Store(schemaRevisions.Add(1)) }

// ReadSchemaRevision reports a revision of the indexes and constraints that engine
// shows, as ReadGraphMutationVersion does for its graph: it moves on with every change,
// whoever makes it, and with a schema that takes the place of another one. It is 0 for
// an engine without a schema. For example, a kept list of indexes holds as long as
//
//	revision, err := storage.ReadSchemaRevision(engine)
//
// is the one read before the list.
func ReadSchemaRevision(engine any) (uint64, error) {
	for current := engine; current != nil; {
		if composite, ok := current.(*CompositeEngine); ok {
			// Its schema is made of those of its parts, whose revisions only grow.
			var total uint64
			err := walkReadableConstituents(composite, constituentAccessRequired, func(_ string, part Engine) error {
				revision, err := ReadSchemaRevision(part)
				total += revision
				return err
			})
			return total, err
		}
		wrapper, ok := current.(EngineUnwrapper)
		if !ok {
			break
		}
		inner := wrapper.GetInnerEngine()
		if inner == nil || any(inner) == current {
			break
		}
		current = inner
	}
	if owner, ok := engine.(interface{ GetSchema() *SchemaManager }); ok {
		if schema := owner.GetSchema(); schema != nil {
			return schema.revision.Load(), nil
		}
	}
	return 0, nil
}
