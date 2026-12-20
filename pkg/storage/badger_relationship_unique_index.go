package storage

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/orneryd/nornicdb/internal/jsontext"
)

// Relationship constraint indexes are derived equality indexes, maintained
// by the same committed-edge hooks as the query caches. They reuse the node
// equality index's canonical values; NodeID below is an internal index slot,
// not an entity conversion. Only matching edge IDs are read back and checked.
// The bounded entry count prevents historical schema names retaining indexes.
// At the bound a new definition is not admitted: existing retained indexes are
// never evicted to admit another, so definitions in use do not rebuild each
// other. A definition beyond the bound keeps the complete-scan fallback.
const relationshipUniqueIndexLimit = 16

type relationshipUniqueIndexKey struct{ namespace, relType, properties string }
type relationshipIndexDeclaration struct {
	key        relationshipUniqueIndexKey
	properties []string
}

// declaredRelationshipEqualityIndexes is the single reader of persisted
// declarations that can own retained equality postings. Constraint-owned
// indexes precede standalone ranges when the bounded set is populated.
func declaredRelationshipEqualityIndexes(namespace string, def *SchemaDefinition) []relationshipIndexDeclaration {
	if namespace == "" || def == nil {
		return nil
	}
	seen := make(map[relationshipUniqueIndexKey]struct{})
	var declarations []relationshipIndexDeclaration
	add := func(relationshipType string, properties []string) {
		if relationshipType == "" || len(properties) == 0 {
			return
		}
		key := relationshipUniqueIndexKey{namespace, relationshipType, relationshipPropertyKey(properties)}
		if _, exists := seen[key]; exists {
			return
		}
		seen[key] = struct{}{}
		declarations = append(declarations, relationshipIndexDeclaration{key: key, properties: properties})
	}
	for _, constraint := range def.Constraints {
		if constraint.EffectiveEntityType() == ConstraintEntityRelationship &&
			(constraint.Type == ConstraintUnique || constraint.Type == ConstraintRelationshipKey) {
			add(constraint.Label, constraint.Properties)
		}
	}
	for _, index := range def.RangeIndexes {
		if defaultConstraintEntityType(index.EntityType) != ConstraintEntityRelationship ||
			(index.Kind != "" && index.Kind != IndexKindRange) {
			continue
		}
		properties := index.Properties
		if len(properties) == 0 && index.Property != "" {
			properties = []string{index.Property}
		}
		add(index.Label, properties)
	}
	return declarations
}

// pruneRelationshipUniqueIndexes releases slots for definitions removed by a
// successful schema change. An in-flight build from the prior schema cannot
// republish a dropped entry; surviving retained entries are left intact.
func (b *BadgerEngine) pruneRelationshipUniqueIndexes(namespace string, def *SchemaDefinition) {
	set := &b.relationshipUniqueIndexes
	if !set.active.Load() {
		return
	}
	allowed := make(map[relationshipUniqueIndexKey]struct{})
	for _, declaration := range declaredRelationshipEqualityIndexes(namespace, def) {
		allowed[declaration.key] = struct{}{}
	}
	set.mu.Lock()
	removed := false
	for key := range set.entries {
		if key.namespace == namespace {
			if _, exists := allowed[key]; !exists {
				delete(set.entries, key)
				removed = true
			}
		}
	}
	for key := range set.builds {
		if key.namespace == namespace {
			if _, exists := allowed[key]; !exists {
				delete(set.builds, key)
				removed = true
			}
		}
	}
	if removed {
		set.generation++
		set.active.Store(len(set.entries) > 0 || len(set.builds) > 0)
	}
	set.mu.Unlock()
}

type relationshipUniqueIndex struct {
	key        relationshipUniqueIndexKey
	properties []string
	index      *CompositeIndex
	keys       map[EdgeID][]interface{}
}
type relationshipUniqueIndexBuild struct {
	done       chan struct{}
	generation uint64
	// pending folds committed edge images published while the cold scan is
	// in flight. The builder applies them to its private index under set.mu
	// before publishing, so no committed image is missing from the entry.
	pending map[EdgeID]*Edge
}
type relationshipUniqueIndexSet struct {
	active atomic.Bool
	mu     contextRWMutex
	// entries are completely built retained indexes. builds are per-key
	// in-flight cold builds, counted against the same bound so concurrent
	// builds cannot publish past it.
	entries    map[relationshipUniqueIndexKey]*relationshipUniqueIndex
	builds     map[relationshipUniqueIndexKey]*relationshipUniqueIndexBuild
	generation uint64
}

// Composite/list keys serialize equal-value commits, but remain scan validated.
// ctx is the lifetime the keys are prepared for: preparing a list or map value
// observes that lifetime's cancellation and yields no keys at all rather than a
// partially prepared set.
func relationshipConstraintValueKeys(ctx context.Context, properties []string, values map[string]interface{}, includeComposite bool) ([]interface{}, bool, error) {
	out := make([]interface{}, len(properties))
	for i, p := range properties {
		key, ok, err := indexValueKey(ctx, values[p])
		if err != nil {
			return nil, false, err
		}
		switch v := key.(type) {
		case float64:
			if v != v {
				ok = false
			} // NaN is not an equality/map key.
		case int64, uint64: // an exact integer beyond float64 precision (numericIndexKey)
		case string, bool:
		case compositeIndexKey:
			ok = includeComposite
		default:
			ok = false
		}
		if !ok {
			return nil, false, nil
		}
		out[i] = key
	}
	return out, true, nil
}
func (idx *relationshipUniqueIndex) keyProperties(values []interface{}) map[string]interface{} {
	props := make(map[string]interface{}, len(values))
	for i, p := range idx.properties {
		props[p] = values[i]
	}
	return props
}

func (idx *relationshipUniqueIndex) remove(id EdgeID) {
	idx.index.mu.Lock()
	defer idx.index.mu.Unlock()
	previous, ok := idx.keys[id]
	if !ok {
		return
	}
	idx.index.removeNodeLocked(NodeID(id), idx.keyProperties(previous))
	delete(idx.keys, id)
}

// put replaces one cache entry only after every new posting key is prepared.
// Request-built caches retain the request lifetime; accepted write maintenance
// supplies its own non-cancelable lifetime. No rejected attempt removes an old
// posting or changes the retained key map.
func (idx *relationshipUniqueIndex) put(ctx context.Context, edge *Edge) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var values []interface{}
	var props map[string]interface{}
	if edge.Type == idx.key.relType && strings.HasPrefix(string(edge.ID), idx.key.namespace+":") {
		var ok bool
		var err error
		values, ok, err = relationshipConstraintValueKeys(ctx, idx.properties, edge.Properties, false)
		if err != nil {
			return err
		}
		if ok {
			props = idx.keyProperties(values)
		}
	}
	if err := idx.index.mu.LockContext(ctx); err != nil {
		return err
	}
	defer idx.index.mu.Unlock()
	var keys preparedCompositeNodeKeys
	if props != nil {
		var err error
		err = idx.index.prepareNodeKeys(ctx, props, &keys)
		if err != nil {
			return err
		}
	} else if err := ctx.Err(); err != nil {
		return err
	}
	// Both removal and insertion now form one accepted, locked mutation.
	if previous, exists := idx.keys[edge.ID]; exists {
		idx.index.removeNodeLocked(NodeID(edge.ID), idx.keyProperties(previous))
		delete(idx.keys, edge.ID)
	}
	if props != nil {
		idx.index.applyNodeKeysLocked(NodeID(edge.ID), &keys)
		idx.keys[edge.ID] = values
	}
	return nil
}

// withRelationshipUniqueIndex resolves or cold-builds the exact-value index of
// one (namespace, relationship type, property set) and visits it under set.mu.
// A retained entry is visited immediately. One in-flight build serves every
// waiter for the same key; the scan itself runs outside set.mu, so a cold
// build of one key does not block another key's reads, writes or builds. A
// canceled or reset build publishes nothing. The bound counts retained entries
// and in-flight builds together; when it is reached this reports available
// false and the caller keeps its authoritative complete-scan fallback. The
// visit runs with set.mu held and may acquire the index's own lock.
func (b *BadgerEngine) withRelationshipUniqueIndex(ctx context.Context, key relationshipUniqueIndexKey, properties []string, held bool, visit func(*relationshipUniqueIndex) error) (bool, error) {
	set := &b.relationshipUniqueIndexes
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := set.mu.LockContext(ctx); err != nil {
			return false, err
		}
		if idx := set.entries[key]; idx != nil {
			err := visit(idx)
			set.mu.Unlock()
			return true, err
		}
		if build := set.builds[key]; build != nil {
			set.mu.Unlock()
			select {
			case <-build.done:
			case <-ctx.Done():
				return false, ctx.Err()
			}
			continue
		}
		if len(set.entries)+len(set.builds) >= relationshipUniqueIndexLimit {
			set.mu.Unlock()
			return false, nil
		}
		if set.builds == nil {
			set.builds = make(map[relationshipUniqueIndexKey]*relationshipUniqueIndexBuild)
		}
		build := &relationshipUniqueIndexBuild{done: make(chan struct{}), generation: set.generation}
		set.builds[key] = build
		set.active.Store(true) // Mutations must join publication before the build reads storage.
		set.mu.Unlock()
		if err := b.buildAndPublishRelationshipUniqueIndex(ctx, set, key, properties, held, build); err != nil {
			return false, err
		}
	}
}

// buildAndPublishRelationshipUniqueIndex builds one key from every stored
// relationship of its type outside set.mu and publishes it only if the build
// completed on a live lifetime and the set was not reset meanwhile. Its defer
// removes the in-flight registration and wakes same-key waiters.
func (b *BadgerEngine) buildAndPublishRelationshipUniqueIndex(ctx context.Context, set *relationshipUniqueIndexSet, key relationshipUniqueIndexKey, properties []string, held bool, build *relationshipUniqueIndexBuild) (retErr error) {
	var idx *relationshipUniqueIndex
	defer func() {
		set.mu.Lock()
		if current := set.builds[key]; current == build {
			delete(set.builds, key)
		}
		if retErr == nil && build.generation == set.generation && idx != nil && ctx.Err() == nil {
			for id, edge := range build.pending {
				if edge == nil {
					idx.remove(id)
				} else {
					if err := idx.put(context.Background(), edge); err != nil {
						retErr = err
						break
					}
				}
			}
			build.pending = nil
			if retErr == nil && set.entries[key] == nil && len(set.entries) < relationshipUniqueIndexLimit {
				if set.entries == nil {
					set.entries = make(map[relationshipUniqueIndexKey]*relationshipUniqueIndex)
				}
				set.entries[key] = idx
			}
		}
		set.active.Store(len(set.entries) > 0 || len(set.builds) > 0)
		close(build.done)
		set.mu.Unlock()
	}()
	if hook := getUniqueConstraintScanHook(); hook != nil {
		hook()
	}
	var err error
	idx, err = b.buildRelationshipUniqueIndex(ctx, key, properties, held)
	return err
}

// buildRelationshipUniqueIndex reads every stored relationship of the type
// (including relationships hidden from reads: one hidden from reads still
// holds its value) and files the key's namespace population into a private
// index. It takes no set lock, so unrelated writes and reads proceed while the
// type is read.
func (b *BadgerEngine) buildRelationshipUniqueIndex(ctx context.Context, key relationshipUniqueIndexKey, properties []string, held bool) (*relationshipUniqueIndex, error) {
	read := b.GetStoredEdgesByType
	if held {
		read = b.getStoredEdgesByTypeHeld
	}
	edges, err := read(ctx, key.relType)
	if err != nil {
		return nil, err
	}
	owned := append([]string(nil), properties...)
	idx := &relationshipUniqueIndex{key: key, properties: owned, keys: make(map[EdgeID][]interface{}), index: &CompositeIndex{Properties: append([]string(nil), owned...), values: make(map[interface{}][]NodeID), fullIndex: make(map[string][]NodeID), prefixIndex: make(map[string][]NodeID)}}
	prefix := key.namespace + ":"
	for _, existing := range edges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// The insertion prepares this local cache under the caller's
		// preparation lifetime, so cancellation stops it before the cache is
		// queried or published.
		if !strings.HasPrefix(string(existing.ID), prefix) {
			continue
		}
		if err := idx.put(ctx, existing); err != nil {
			return nil, err
		}
	}
	return idx, nil
}

// relationshipUniqueRetainedIndex returns the currently retained index of one
// key without building it. Pair-bounded lookups use it to decline before
// reading an entire type.
func (b *BadgerEngine) relationshipUniqueRetainedIndex(ctx context.Context, key relationshipUniqueIndexKey) (*relationshipUniqueIndex, error) {
	set := &b.relationshipUniqueIndexes
	if err := set.mu.RLockContext(ctx); err != nil {
		return nil, err
	}
	defer set.mu.RUnlock()
	return set.entries[key], nil
}

// relationshipUniqueCandidates returns the exact-value equality candidates.
// Unsupported keys, a definition beyond the retention bound and namespace-less
// stores use the old complete scan, rather than trusting an incomplete index
// miss. The index is built from every stored relationship of the type: one
// hidden from reads still holds its value. Write-behind and memory decay do
// not disable it: acknowledged buffered writes maintain retained entries at
// acknowledgement, and decay only hides relationships from user reads while
// their stored values remain indexed for integrity validation.
func (b *BadgerEngine) relationshipUniqueCandidates(ctx context.Context, edge *Edge, c Constraint, namespace string) ([]NodeID, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if namespace == "" || len(c.Properties) == 0 {
		return nil, false, nil
	}
	values, supported, err := relationshipConstraintValueKeys(ctx, c.Properties, edge.Properties, false)
	if err != nil {
		return nil, false, err
	}
	if !supported {
		return nil, false, ctx.Err()
	}
	key := relationshipUniqueIndexKey{namespace, edge.Type, relationshipPropertyKey(c.Properties)}
	var ids []NodeID
	available, err := b.withRelationshipUniqueIndex(ctx, key, c.Properties, false, func(idx *relationshipUniqueIndex) error {
		var err error
		ids, err = idx.index.LookupFull(ctx, values...)
		return err
	})
	if err != nil || !available {
		return nil, false, err
	}
	return ids, true, nil
}

// relationshipIndexStateTouched reports whether one committed relationship
// image belongs to key's namespace and relationship type. A cascade deletion
// carries only the relationship ID, so any index holding it must touch it.
func relationshipIndexStateTouched(key relationshipUniqueIndexKey, id EdgeID, pair commitEntityState[*Edge]) bool {
	if !strings.HasPrefix(string(id), key.namespace+":") {
		return false
	}
	if pair.after != nil && pair.after.Type == key.relType {
		return true
	}
	if pair.before != nil && pair.before.Type == key.relType {
		return true
	}
	return pair.before == nil && pair.after == nil
}

// publishRelationshipIndexMembership shares one committed frame with the
// node indexes. Candidate readers cannot meet staged relationship images.
// Retained entries are updated under set.mu, the same lock every reader
// takes, so a lookup never observes committed storage before its posting.
// A matching in-flight cold build records the frame to apply before it
// publishes instead of blocking the commit on another type's scan.
func (b *BadgerEngine) publishRelationshipIndexMembership(states commitStates) {
	set := &b.relationshipUniqueIndexes
	if len(states.edges) == 0 || !set.active.Load() {
		return
	}
	set.mu.Lock()
	defer set.mu.Unlock()
	for key, build := range set.builds {
		for id, pair := range states.edges {
			if !relationshipIndexStateTouched(key, id, pair) {
				continue
			}
			if build.pending == nil {
				build.pending = make(map[EdgeID]*Edge)
			}
			build.pending[id] = pair.after
		}
	}
	for _, idx := range set.entries {
		for id, pair := range states.edges {
			if !relationshipIndexStateTouched(idx.key, id, pair) {
				continue
			}
			edge := pair.after
			if edge == nil {
				idx.remove(id)
			} else {
				// An accepted write carries that write's lifetime, not a request's.
				_ = idx.put(context.Background(), edge)
			}
		}
	}
}

func (b *BadgerEngine) resetRelationshipUniqueIndexes() {
	set := &b.relationshipUniqueIndexes
	set.mu.Lock()
	set.generation++
	set.entries = nil
	set.builds = nil
	set.active.Store(false)
	set.mu.Unlock()
}

func relationshipPropertyKey(properties []string) string {
	data, _ := jsontext.Marshal(properties)
	return string(data)
}
