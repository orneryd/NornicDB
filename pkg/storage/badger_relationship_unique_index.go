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
}
type relationshipUniqueIndexBuild struct {
	properties []string
	done       chan struct{}
	generation uint64
	// A scan can land on any of the accepted images while the build is in
	// flight. Keep their predecessor keys until the builder replaces the
	// scan's image with the final image. No reverse table survives the build.
	pending map[EdgeID]relationshipIndexBuildChange
}

type relationshipIndexBuildChange struct {
	firstBefore *Edge
	moreBefore  []*Edge
	after       *Edge
}
type relationshipUniqueIndexSet struct {
	// registration orders new build admission against cascade index projection.
	// Lock order: registration then mu; no schema or storage read holds both.
	registration contextRWMutex
	active       atomic.Bool
	mu           contextRWMutex
	// entries are completely built retained indexes. builds are per-key
	// in-flight cold builds, counted against the same bound so concurrent
	// builds cannot publish past it.
	entries    map[relationshipUniqueIndexKey]*relationshipUniqueIndex
	builds     map[relationshipUniqueIndexKey]*relationshipUniqueIndexBuild
	generation uint64
}

// Keys of lists, maps, temporal values and durations serialize equal-value commits, but
// these values remain scan validated.
// ctx is the lifetime the keys are prepared for: preparing a list or map value
// observes that lifetime's cancellation and yields no keys at all rather than a
// partially prepared set.
func relationshipConstraintValueKeys(ctx context.Context, properties []string, values map[string]interface{}, includeComposite bool) ([]interface{}, bool, error) {
	out := make([]interface{}, len(properties))
	for i, p := range properties {
		key, ok, err := relationshipConstraintValueKey(ctx, values[p], includeComposite)
		if !ok || err != nil {
			return nil, false, err
		}
		out[i] = key
	}
	return out, true, nil
}

func relationshipConstraintValueKey(ctx context.Context, value interface{}, includeComposite bool) (interface{}, bool, error) {
	key, ok, err := indexValueKey(ctx, value)
	if !ok || err != nil {
		return nil, false, err
	}
	return key, relationshipConstraintKey(key, includeComposite), nil
}

func relationshipConstraintKey(key interface{}, includeComposite bool) bool {
	switch v := key.(type) {
	case float64:
		return v == v // NaN is not an equality/map key.
	case int64, uint64, string, bool:
		return true
	case compositeIndexKey, temporalIndexKey, durationIndexKey:
		return includeComposite
	}
	return false
}

func (idx *relationshipUniqueIndex) prepareEdgeKeys(ctx context.Context, edge *Edge, keys *preparedCompositeNodeKeys) error {
	if edge == nil || edge.Type != idx.key.relType {
		return ctx.Err()
	}
	if len(idx.properties) == 1 {
		var err error
		keys.value, keys.hasValue, err = keyToFile(ctx, edge.Properties[idx.properties[0]])
		if err != nil {
			return err
		}
		keys.hasValue = keys.hasValue && relationshipConstraintKey(keys.value.key, false)
		return ctx.Err()
	}
	values := make([]interface{}, len(idx.properties))
	for i, property := range idx.properties {
		key, ok, err := relationshipConstraintValueKey(ctx, edge.Properties[property], false)
		if !ok || err != nil {
			return err
		}
		values[i] = key
	}
	return idx.index.prepareCanonicalKeys(ctx, values, keys)
}

// replace uses the same prepared posting mutation as node equality indexes.
// Cancellation during either projection leaves the original posting intact.
func (idx *relationshipUniqueIndex) replace(ctx context.Context, id EdgeID, before, after *Edge) error {
	if err := idx.index.mu.LockContext(ctx); err != nil {
		return err
	}
	defer idx.index.mu.Unlock()
	var oldKeys, newKeys preparedCompositeNodeKeys
	if err := idx.prepareEdgeKeys(ctx, before, &oldKeys); err != nil {
		return err
	}
	if err := idx.prepareEdgeKeys(ctx, after, &newKeys); err != nil {
		return err
	}
	idx.index.moveNodeKeysLocked(NodeID(id), &oldKeys, &newKeys)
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
func (b *BadgerEngine) withRelationshipUniqueIndex(ctx context.Context, key relationshipUniqueIndexKey, properties []string, visit func(*relationshipUniqueIndex) error) (bool, error) {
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
		// Only new registration waits for cascade publication; retained lookups,
		// existing builds and their completion keep their ordinary set lock.
		set.mu.Unlock()
		if err := set.registration.LockContext(ctx); err != nil {
			return false, err
		}
		if err := set.mu.LockContext(ctx); err != nil {
			set.registration.Unlock()
			return false, err
		}
		if set.entries[key] != nil || set.builds[key] != nil {
			set.mu.Unlock()
			set.registration.Unlock()
			continue
		}
		if len(set.entries)+len(set.builds) >= relationshipUniqueIndexLimit {
			set.mu.Unlock()
			set.registration.Unlock()
			return false, nil
		}
		if set.builds == nil {
			set.builds = make(map[relationshipUniqueIndexKey]*relationshipUniqueIndexBuild)
		}
		build := &relationshipUniqueIndexBuild{done: make(chan struct{}), generation: set.generation, properties: append([]string(nil), properties...)}
		set.builds[key] = build
		set.active.Store(true) // Mutations must join publication before the build reads storage.
		set.mu.Unlock()
		set.registration.Unlock()
		if err := b.buildAndPublishRelationshipUniqueIndex(ctx, set, key, properties, build); err != nil {
			return false, err
		}
	}
}

// buildAndPublishRelationshipUniqueIndex builds one key from every stored
// relationship of its type outside set.mu and publishes it only if the build
// completed on a live lifetime and the set was not reset meanwhile. Its defer
// removes the in-flight registration and wakes same-key waiters.
func (b *BadgerEngine) buildAndPublishRelationshipUniqueIndex(ctx context.Context, set *relationshipUniqueIndexSet, key relationshipUniqueIndexKey, properties []string, build *relationshipUniqueIndexBuild) (retErr error) {
	var idx *relationshipUniqueIndex
	defer func() {
		set.mu.Lock()
		if current := set.builds[key]; current == build {
			delete(set.builds, key)
		}
		if retErr == nil && build.generation == set.generation && idx != nil && ctx.Err() == nil {
			for id, change := range build.pending {
				if err := idx.applyBuildChange(ctx, id, change); err != nil {
					retErr = err
					break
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
	idx, err = b.buildRelationshipUniqueIndex(ctx, key, properties)
	return err
}

// applyBuildChange removes the posting for whichever predecessor the cold
// scan saw, before inserting the final image. The index is still private.
func (idx *relationshipUniqueIndex) applyBuildChange(ctx context.Context, id EdgeID, change relationshipIndexBuildChange) error {
	for _, before := range change.moreBefore {
		if err := idx.replace(ctx, id, before, nil); err != nil {
			return err
		}
	}
	return idx.replace(ctx, id, change.firstBefore, change.after)
}

// buildRelationshipUniqueIndex reads every stored relationship of the type
// (including relationships hidden from reads: one hidden from reads still
// holds its value) and files the key's namespace population into a private
// index. It takes no set lock, so unrelated writes and reads proceed while the
// type is read.
func (b *BadgerEngine) buildRelationshipUniqueIndex(ctx context.Context, key relationshipUniqueIndexKey, properties []string) (*relationshipUniqueIndex, error) {
	edges, err := b.GetStoredEdgesByType(ctx, key.relType)
	if err != nil {
		return nil, err
	}
	idx := newRelationshipUniqueIndex(key, properties)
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
		if err := idx.replace(ctx, existing.ID, nil, existing); err != nil {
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
	available, err := b.withRelationshipUniqueIndex(ctx, key, c.Properties, func(idx *relationshipUniqueIndex) error {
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
// image belongs to key's namespace and relationship type, including the
// before-image supplied by cascade deletion.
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
	return false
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
			if pair.before == nil {
				pair.before = states.cascadeIndexBefore.indexImage(id)
			}
			if !relationshipIndexStateTouched(key, id, pair) {
				continue
			}
			if build.pending == nil {
				build.pending = make(map[EdgeID]relationshipIndexBuildChange)
			}
			change, exists := build.pending[id]
			if !exists {
				change.firstBefore = pair.before
			} else if pair.before != nil {
				change.moreBefore = append(change.moreBefore, pair.before)
			}
			change.after = pair.after
			build.pending[id] = change
		}
	}
	for _, idx := range set.entries {
		for id, pair := range states.edges {
			if pair.before == nil {
				pair.before = states.cascadeIndexBefore.indexImage(id)
			}
			if !relationshipIndexStateTouched(idx.key, id, pair) {
				continue
			}
			// An accepted write carries that write's lifetime, not a request's.
			_ = idx.replace(context.Background(), id, pair.before, pair.after)
		}
	}
}

// installRelationshipUniqueIndexes retains the indexes that the reading of the store has
// filled for the declared definitions. Constraint-owned declarations take priority when
// the retention bound is reached; further definitions keep the complete-scan fallback.
func (b *BadgerEngine) installRelationshipUniqueIndexes(indexes []*relationshipUniqueIndex) {
	set := &b.relationshipUniqueIndexes
	set.registration.Lock()
	defer set.registration.Unlock()
	set.mu.Lock()
	defer set.mu.Unlock()
	for _, idx := range indexes {
		if set.entries[idx.key] != nil || set.builds[idx.key] != nil || len(set.entries)+len(set.builds) >= relationshipUniqueIndexLimit {
			continue
		}
		if set.entries == nil {
			set.entries = make(map[relationshipUniqueIndexKey]*relationshipUniqueIndex)
		}
		set.entries[idx.key] = idx
	}
	set.active.Store(len(set.entries) > 0 || len(set.builds) > 0)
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
