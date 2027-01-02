package storage

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/ctxsort"
	"github.com/orneryd/nornicdb/pkg/localization"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// CheckUniqueConstraint checks if a value violates a unique constraint.
// ctx owns key preparation and admission; cancellation leaves claims unchanged.
// Returns error if constraint is violated.
func (sm *SchemaManager) CheckUniqueConstraint(ctx context.Context, label, property string, value interface{}, excludeNode NodeID) error {
	key := nodePropertyKey{label: label, property: property}
	var retired *UniqueConstraint
	for {
		if err := sm.mu.RLockContext(ctx); err != nil {
			return err
		}
		constraint := sm.uniqueConstraints[key]
		sm.mu.RUnlock()
		if constraint == nil || constraint == retired {
			return nil // No active constraint remains in this schema.
		}

		view, source, err := sm.beginPendingRead(ctx)
		if err != nil {
			return err
		}
		checked, err := constraint.checkValue(ctx, value, excludeNode, view)
		endPendingRead(source)
		if checked || err != nil {
			return err
		}
		// The selected index retired before the read. Resolve the live
		// constraint after releasing the old write-behind read lease.
		retired = constraint
	}
}

// checkValue reports whether the selected index could validate the claim.
func (constraint *UniqueConstraint) checkValue(ctx context.Context, value interface{}, excludeNode NodeID, view pendingWriteView) (bool, error) {
	valueKey, ok, err := indexValueKey(ctx, value)
	if err != nil || !ok {
		return true, err
	}
	idx := constraint.index
	if err := idx.mu.RLockContext(ctx); err != nil {
		return false, err
	}
	if idx.dropped.Load() {
		idx.mu.RUnlock()
		return false, nil
	}
	for _, existingNode := range idx.values[valueKey] {
		if existingNode != excludeNode && view.keep(existingNode) {
			idx.mu.RUnlock()
			return true, localizedError(localization.StorageSchemaUniqueConstraintViolation(constraint.Label, constraint.Property, value), nil)
		}
	}
	idx.mu.RUnlock()
	pending, err := view.valueMatches(ctx, nil, constraint.Label, constraint.Property, valueKey)
	if err != nil {
		return false, err
	}
	for _, existingNode := range pending {
		if existingNode != excludeNode {
			return true, localizedError(localization.StorageSchemaUniqueConstraintViolation(constraint.Label, constraint.Property, value), nil)
		}
	}
	return true, nil
}

// LookupUniqueConstraintValue returns the node currently registered
// for a single-property uniqueness constraint value, plus whether the values
// cache has been rebuilt from storage and can be trusted for misses. Planners
// may trust absence only when cacheComplete is true; otherwise they must retain
// a scan fallback because the cache may not have been rebuilt from storage yet.
func (sm *SchemaManager) LookupUniqueConstraintValue(ctx context.Context, label, property string, value interface{}) (nodeID NodeID, valueFound bool, constraintExists bool, cacheComplete bool, err error) {
	if err := sm.mu.RLockContext(ctx); err != nil {
		return "", false, false, false, err
	}
	constraint, exists := sm.uniqueConstraints[nodePropertyKey{label: label, property: property}]
	sm.mu.RUnlock()
	if !exists || value == nil {
		return "", false, exists, false, ctx.Err()
	}
	valueKey, ok, err := indexValueKey(ctx, value)
	if err != nil {
		return "", false, false, false, err
	}
	if !ok {
		return "", false, true, false, ctx.Err()
	}
	nodeID, valueFound, cacheComplete, err = sm.lookupUniqueValue(ctx, constraint, label, property, valueKey)
	if err != nil {
		return "", false, false, false, err
	}
	return nodeID, valueFound, true, cacheComplete, nil
}

// lookupUniqueValue returns the node holding valueKey under constraint,
// merged with the pending writes: a registered holder with a pending update
// or delete no longer counts, and a pending node with the value does.
func (sm *SchemaManager) lookupUniqueValue(ctx context.Context, constraint *UniqueConstraint, label, property string, valueKey interface{}) (nodeID NodeID, found bool, cacheComplete bool, err error) {
	view, source, err := sm.beginPendingRead(ctx)
	if err != nil {
		return "", false, false, err
	}
	defer endPendingRead(source)
	idx := constraint.index
	if err := idx.mu.RLockContext(ctx); err != nil {
		return "", false, false, err
	}
	_, incomplete := idx.incompleteValues[valueKey]
	cacheComplete = idx.uniqueValuesComplete.Load() && !incomplete && !idx.dropped.Load()
	for _, holder := range idx.values[valueKey] {
		if view.keep(holder) {
			if found {
				// Damaged or temporarily superseded physical postings must
				// not certify a single holder. Validation can inspect storage.
				cacheComplete = false
				break
			}
			nodeID, found = holder, true
		}
	}
	idx.mu.RUnlock()
	pending, err := view.valueMatches(ctx, nil, label, property, valueKey)
	if err != nil {
		return "", false, false, err
	}
	if len(pending) > 0 {
		if err := ctxsort.Sort(ctx, pending, func(a, b NodeID) int { return strings.Compare(string(a), string(b)) }, false); err != nil {
			return "", false, false, err
		}
		if len(pending) > 1 || found && nodeID != pending[0] {
			cacheComplete = false
		}
		nodeID, found = pending[0], true
	}
	if err := ctx.Err(); err != nil {
		return "", false, false, err
	}
	return nodeID, found, cacheComplete, nil
}

// uniqueConstraintLockKey identifies one (label, property, value) triple for
// the purpose of acquiring a commit-time mutex. Two transactions whose
// pending nodes touch the same (label, property, value) serialize at commit;
// transactions touching disjoint values commit in parallel. The granularity
// is per constrained value, not per constraint.
//
// The value is stored in its canonical comparable form returned by
// indexValueKey so semantically equal but type-distinct values
// (e.g. int and int64) use the same lock and serialize correctly. Values
// that are not comparable cannot acquire a lock; their constraint is still
// validated at commit but without commit-window serialization. (In practice
// every UNIQUE-constrained property in Eshu and Neo4j-compatible workloads
// uses comparable scalar types — strings, ints, floats, bools.)
//
// Lock granularity history: an earlier per-(label, property) design
// effectively serialized every writer touching any value of a constrained
// property. Under bootstrap-index Pass 2 fan-out (8 projector workers + the
// collector + the ingester all writing TerraformResource nodes with
// disjoint uids), this collapsed throughput to single-writer levels — a
// "serialization workaround" in disguise. Per-value locking lets disjoint
// writers commit concurrently while still preventing the silent-overwrite
// race that motivated the lock.
type uniqueConstraintLockKey struct {
	// entityKind zero retains the existing constraint value identity. Entity
	// authority shares this registry and the existing reentrant transaction owner.
	entityKind uint8
	// shared requests read ownership without changing key identity.
	shared bool
	// creator identifies explicit CREATE reservations. They delay MERGE
	// admission but never a peer CREATE's normal commit-time arbitration.
	creator  bool
	entityID string
	label    string
	property string
	value    interface{}
}

// names are what a wait for the key reports as its label and property: an
// entity key is named by its kind and ID.
func (k uniqueConstraintLockKey) names() (label, property string) {
	switch k.entityKind {
	case 1, nodeWriteLockKind:
		return "node", k.entityID
	case 2, edgeWriteLockKind:
		return "relationship", k.entityID
	}
	return k.label, k.property
}

// uniqueConstraintCommitLock is one canonical constraint or entity key's
// authority. Exclusive owners serialize entity mutation and constrained values;
// relationship endpoint readers share the same identity and exclude writers.
// Owners may reacquire their holds. A channel exists only while there are
// waiters, and is closed when the key's eligibility changes.
type uniqueConstraintCommitLock struct {
	recoveryPending bool
	owner           string
	holds           int
	readerOwner     string
	readerHolds     int
	readers         map[string]int
	waiting         *constraintWaiter
	refs            int
	order           uint64
	released        chan struct{}
	// One-based slot during batch registration only, protected by the registry mutex.
	batchSlot int
}

// Registry entries are private to active acquisitions. They return to the pool
// only after the last holder or waiter drops its reference.
var uniqueConstraintLockPool = sync.Pool{New: func() any { return new(uniqueConstraintCommitLock) }}

// Apply the request pool's reuse ceiling to the commit registries too. Go
// maps keep their backing tables even when all entries have been deleted.
const maxReusableCommitKeys = 32768

type uniqueConstraintLockRequest struct {
	key    uniqueConstraintLockKey
	lock   *uniqueConstraintCommitLock
	shared bool
}

// A request batch remains owned by its release closure until the locks are
// released. Bound retained capacity and clear references before reuse.
type uniqueConstraintRequestBatch struct {
	requests []uniqueConstraintLockRequest
}

var uniqueConstraintRequestPool = sync.Pool{New: func() any { return new(uniqueConstraintRequestBatch) }}

func recycleUniqueConstraintRequests(batch *uniqueConstraintRequestBatch, requests []uniqueConstraintLockRequest) {
	if batch == nil {
		return
	}
	clear(requests)
	batch.requests = requests[:0]
	uniqueConstraintRequestPool.Put(batch)
}

// relationshipConstraintLabel is the canonical registry's relationship label
// domain. A relationship constraint's value key is grouped by (this, property,
// value), so a relationship type names its own domain even when a node label
// shares that name, and never shares a node's key.
func relationshipConstraintLabel(relType string) string { return "\x00relationship:" + relType }

// appendConstraintValueKeys projects node and relationship VALUE keys for the
// canonical registry. Entity and endpoint authority belongs to the earlier
// write/prepare owner; unconstrained images append no keys. A relationship
// temporal group is projected exactly as the same node group is, in the
// relationship label domain, so no-overlap writers of one group serialize their
// commit windows and recheck against each other's committed edges.
//
// A node image that is one side of an update names no unique value its other
// side holds too (nodeKeepsValues).
func (sm *SchemaManager) appendConstraintValueKeys(ctx context.Context, keys []uniqueConstraintLockKey, nodes []nodeValueImage, edges []*Edge) ([]uniqueConstraintLockKey, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sm == nil {
		return keys, nil
	}
	var constraints []Constraint
	var err error
	for _, image := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		node := image.node
		if node == nil || len(node.Properties) == 0 {
			continue
		}
		constraints, err = sm.constraintsForLabelsInto(ctx, constraints, node.Labels)
		if err != nil {
			return nil, err
		}
		for _, c := range constraints {
			if c.EffectiveEntityType() != ConstraintEntityNode {
				continue
			}
			// A temporal key names a group whose members change while the key
			// does not, so it is always locked.
			if image.other != nil && (c.Type == ConstraintUnique || c.Type == ConstraintNodeKey) {
				kept, err := nodeKeepsValues(ctx, c.Label, image.other, node, c.Properties...)
				if err != nil {
					return nil, err
				}
				if kept {
					continue
				}
			}
			if key, ok, err := constraintPropertyLockKey(ctx, c, c.Label, node.Properties); err != nil {
				return nil, err
			} else if ok {
				if keys == nil {
					keys = make([]uniqueConstraintLockKey, 0, len(nodes))
				}
				keys = append(keys, key)
			}
		}
	}
	for _, edge := range edges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if edge == nil || len(edge.Properties) == 0 {
			continue
		}
		constraints, err = sm.constraintsForLabelsInto(ctx, constraints, []string{edge.Type})
		if err != nil {
			return nil, err
		}
		label := relationshipConstraintLabel(edge.Type)
		for _, c := range constraints {
			if c.EffectiveEntityType() != ConstraintEntityRelationship {
				continue
			}
			switch c.Type {
			case ConstraintUnique, ConstraintRelationshipKey:
				values, ok, err := relationshipConstraintValueKeys(ctx, c.Properties, edge.Properties, true)
				if err != nil {
					return nil, err
				}
				if !ok || len(values) == 0 {
					continue
				}
				var key interface{} = values[0]
				if len(values) > 1 {
					composite, err := NewCompositeKey(ctx, values...)
					if err != nil {
						return nil, err
					}
					key = composite.Hash
				}
				keys = append(keys, uniqueConstraintLockKey{label: label, property: relationshipPropertyKey(c.Properties), value: key})
			case ConstraintTemporal:
				key, ok, err := constraintPropertyLockKey(ctx, c, label, edge.Properties)
				if err != nil {
					return nil, err
				}
				if ok {
					keys = append(keys, key)
				}
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return keys, nil
}

// nodeValueImage is a node image whose constrained values a write takes or
// frees. other is the image on the other side of the same update, nil for a
// create, a delete or a write that did not read its predecessor.
type nodeValueImage struct{ node, other *Node }

// takenNodeValues are the final node images of a commit, each with the image it
// replaces: a commit takes the values of the first that the second does not hold.
func (states commitStates) takenNodeValues() []nodeValueImage {
	images := make([]nodeValueImage, 0, len(states.nodes))
	for _, pair := range states.nodes {
		if pair.after != nil {
			images = append(images, nodeValueImage{node: pair.after, other: pair.before})
		}
	}
	return images
}

// nodeKeepsValues is the one decision that an update from before to after
// leaves the uniquely constrained values of properties under label on its node.
// The value locks, the publication keys and the registered claims all ask it.
//
// A kept value needs no lock of its own. The update holds the node's exclusive
// identity key and validates its predecessor under it, so nobody else can take
// the value from the node before the commit ends, and publication retires only
// values an update frees. A peer that wants it therefore finds its committed
// holder without waiting. That holds only for a value which validation finds
// equal on both sides (compareValues) and which locks and claims file under one
// key (indexValueKey). Either may be the stricter one: {k: 1} and {k: 1.0} share
// a key and are different values for validation. Whatever is not certain is not
// kept.
func nodeKeepsValues(ctx context.Context, label string, before, after *Node, properties ...string) (bool, error) {
	if before == nil || after == nil || len(properties) == 0 || !hasLabel(before.Labels, label) || !hasLabel(after.Labels, label) {
		return false, nil
	}
	for _, property := range properties {
		old, next := before.Properties[property], after.Properties[property]
		if old == nil || next == nil || !compareValues(old, next) {
			return false, nil
		}
		oldKey, keyed, err := indexValueKey(ctx, old)
		if err != nil || !keyed || !reflexiveIndexKey(oldKey) {
			return false, err
		}
		nextKey, keyed, err := indexValueKey(ctx, next)
		if err != nil || !keyed || oldKey != nextKey {
			return false, err
		}
	}
	return true, nil
}

// constraintPropertyLockKey is the canonical group key projection for a
// constraint, from one entity image's property map: node commit and MERGE
// admission and relationship commits share it, so a relationship constraint
// needs no fabricated Node. label is the key's domain: the constraint's node
// label, or relationshipConstraintLabel of the edge type for a relationship
// constraint, so the two domains never share a key. Composite constraints lock
// one tuple, never its columns, under the hash the constraint's composite index
// files that tuple under.
func constraintPropertyLockKey(ctx context.Context, c Constraint, label string, properties map[string]interface{}) (uniqueConstraintLockKey, bool, error) {
	if err := ctx.Err(); err != nil {
		return uniqueConstraintLockKey{}, false, err
	}
	var keyed []string
	switch {
	case (c.Type == ConstraintUnique || c.Type == ConstraintNodeKey) && len(c.Properties) > 0:
		keyed = c.Properties
	case c.Type == ConstraintTemporal && len(c.Properties) >= 3:
		keyed = c.Properties[:len(c.Properties)-2]
	default:
		return uniqueConstraintLockKey{}, false, nil
	}
	// Preserve TEMPORAL's raw whole-key hash for composite list-bearing keys.
	if c.Type == ConstraintTemporal && len(keyed) > 1 {
		if spec, ok := splitTemporalKeySpec(c.Properties); ok {
			value, missing := spec.keyValue(properties)
			if missing == "" && spec.composite() && spec.listBearing(value) {
				return uniqueConstraintLockKey{label: label, property: string(c.Type) + ":" + strings.Join(keyed, ","), value: spec.keyHash(value)}, true, nil
			}
		}
	}
	if len(keyed) == 1 {
		value, ok, err := constraintLockValue(ctx, properties, keyed[0])
		if err != nil {
			return uniqueConstraintLockKey{}, false, err
		}
		return uniqueConstraintLockKey{label: label, property: keyed[0], value: value}, ok, nil
	}
	values := make([]interface{}, len(keyed))
	for i, property := range keyed {
		if err := ctx.Err(); err != nil {
			return uniqueConstraintLockKey{}, false, err
		}
		value, ok, err := constraintLockValue(ctx, properties, property)
		if err != nil {
			return uniqueConstraintLockKey{}, false, err
		}
		if !ok {
			return uniqueConstraintLockKey{}, false, nil
		}
		values[i] = value
	}
	composite, err := NewCompositeKey(ctx, values...)
	if err != nil {
		return uniqueConstraintLockKey{}, false, err
	}
	return uniqueConstraintLockKey{label: label, property: string(c.Type) + ":" + strings.Join(keyed, ","), value: composite.Hash}, true, nil
}

// constraintLockValue is properties' canonical value of prop for a constraint
// key lock; ok is false when the property is missing, null or not comparable
// (no key to lock). ctx is the lifetime of the caller the key is prepared for,
// so preparing a list or map value observes that lifetime's cancellation.
func constraintLockValue(ctx context.Context, properties map[string]interface{}, prop string) (interface{}, bool, error) {
	rawValue, has := properties[prop]
	if !has || rawValue == nil {
		return nil, false, nil
	}
	return indexValueKey(ctx, rawValue)
}

// acquireUniqueConstraintCommitLocks acquires exact UNIQUE value locks for
// owner in a deterministic order and returns a release function.
// Deterministic ordering eliminates the AB-BA deadlock risk when two
// batches both touch overlapping sets of constrained values. A lock owner
// already holds (a MERGE key its transaction locked, #961) is taken again
// without waiting, and released with this release.
//
// Duplicate keys in the input are deduplicated. An empty input returns a
// no-op release function so callers can safely defer the result regardless
// of whether locks were acquired.
//
// Exclusive value locks guard the entire commit window for their value —
// validateAllConstraints, badgerTx.Commit, and the ApplyUniqueValue call
// that publishes the committed value to the constraint cache — so a
// subsequent transaction touching the same value always observes a coherent
// cache. Transactions touching disjoint values always acquire disjoint locks.
// Registry entries count both holders and waiters and are evicted when that
// count reaches zero, bounding memory by active commit demand rather than the
// historical graph cardinality.
//
// A wait that would close a cycle of owners waiting for each other fails with
// ErrDeadlock, and a wait ends with ctx's error when ctx ends. The locks
// taken so far are released either way.
func (sm *SchemaManager) acquireUniqueConstraintCommitLocks(ctx context.Context, owner string, keys []uniqueConstraintLockKey) (func(), error) {
	return sm.acquireUniqueConstraintLocks(ctx, owner, keys, nil)
}

// acquireUniqueConstraintLocks is acquireUniqueConstraintCommitLocks with
// owner's waits for keys other owners hold waiting as wait says: MERGE
// admission's also end at the server's transaction timeout (mergeKeyWait).
func (sm *SchemaManager) acquireUniqueConstraintLocks(ctx context.Context, owner string, keys []uniqueConstraintLockKey, wait *uniqueKeyLockWait) (func(), error) {
	if len(keys) == 0 {
		return func() {}, nil
	}
	const minRequestPoolKeys, maxRequestPoolKeys = 64, maxReusableCommitKeys
	var requestBatch *uniqueConstraintRequestBatch
	var requests []uniqueConstraintLockRequest
	if len(keys) >= minRequestPoolKeys && len(keys) <= maxRequestPoolKeys {
		requestBatch = uniqueConstraintRequestPool.Get().(*uniqueConstraintRequestBatch)
		if cap(requestBatch.requests) < len(keys) {
			requestBatch.requests = make([]uniqueConstraintLockRequest, 0, len(keys))
		}
		requests = requestBatch.requests[:0]
	} else {
		requests = make([]uniqueConstraintLockRequest, 0, len(keys))
	}
	// The registry already has one entry per distinct key. Use it to combine
	// modes instead of building a second full-key map for each acquisition.
	sm.uniqueConstraintCommitLocksMu.Lock()
	if sm.uniqueConstraintCommitLocks == nil {
		sm.uniqueConstraintCommitLocks = make(map[uniqueConstraintLockKey]*uniqueConstraintCommitLock, min(len(keys), maxReusableCommitKeys))
	}
	if len(sm.uniqueConstraintCommitLocks) == 0 {
		sm.uniqueConstraintCommitOrder = 0
	}
	for _, k := range keys {
		shared := k.shared
		k.shared = false // mode is not part of the identity: writes conflict with reads.
		if !lockableUniqueConstraintKey(k) {
			continue
		}
		lock := sm.referenceUniqueConstraintLockLocked(k)
		if lock.batchSlot != 0 {
			lock.refs-- // the first occurrence owns this batch's reference
			index := lock.batchSlot - 1
			// One owner requesting both modes takes exclusive ownership.
			requests[index].shared = requests[index].shared && shared
			continue
		}
		requests = append(requests, uniqueConstraintLockRequest{key: k, shared: shared, lock: lock})
		lock.batchSlot = len(requests)
	}
	for i := range requests {
		requests[i].lock.batchSlot = 0
	}
	sm.uniqueConstraintCommitLocksMu.Unlock()
	if len(requests) == 0 {
		recycleUniqueConstraintRequests(requestBatch, requests)
		return func() {}, nil
	}

	sort.Slice(requests, func(i, j int) bool {
		return requests[i].lock.order < requests[j].lock.order
	})

	// Keep the registry mutex across a short run of keys instead of handing
	// it off once per key. A blocked key still yields the mutex immediately
	// and other writers can enter the registry between runs.
	const requestsPerTurn = 32
	for next := 0; next < len(requests); {
		end := min(next+requestsPerTurn, len(requests))
		sm.uniqueConstraintCommitLocksMu.Lock()
		for ; next < end; next++ {
			if err := sm.waitForUniqueConstraintLockLocked(ctx, owner, requests[next], wait); err != nil {
				sm.uniqueConstraintCommitLocksMu.Unlock()
				sm.releaseUniqueConstraintLocks(owner, requests[:next], requests[next:])
				recycleUniqueConstraintRequests(requestBatch, requests)
				return nil, err
			}
		}
		sm.uniqueConstraintCommitLocksMu.Unlock()
	}
	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			sm.releaseUniqueConstraintLocks(owner, requests, nil)
			recycleUniqueConstraintRequests(requestBatch, requests)
		})
	}, nil
}

// referenceUniqueConstraintLockLocked retains the canonical registry entry for
// one key. Both transaction-lifetime entity locks and commit-time constraint
// batches use this owner, so allocation, ordering and reference counts agree.
// Caller holds uniqueConstraintCommitLocksMu and has initialized the registry.
func (sm *SchemaManager) referenceUniqueConstraintLockLocked(key uniqueConstraintLockKey) *uniqueConstraintCommitLock {
	lock := sm.uniqueConstraintCommitLocks[key]
	if lock == nil {
		sm.uniqueConstraintCommitOrder++
		if sm.uniqueConstraintCommitOrder == 0 {
			panic("UNIQUE commit lock order overflow")
		}
		lock = uniqueConstraintLockPool.Get().(*uniqueConstraintCommitLock)
		lock.order = sm.uniqueConstraintCommitOrder
		sm.uniqueConstraintCommitLocks[key] = lock
		if len(sm.uniqueConstraintCommitLocks) > maxReusableCommitKeys {
			sm.discardLockTableWhenIdle = true
		}
	}
	lock.refs++
	return lock
}

// lockableUniqueConstraintKey reports whether k can key a constraint lock.
// Non-reflexive comparable values such as NaN cannot be safely used as
// registry map keys: a lookup or delete with the same value would never find
// them, so the shared index key reflexivity predicate declines them.
func lockableUniqueConstraintKey(k uniqueConstraintLockKey) bool {
	return reflexiveIndexKey(k.value)
}

// Endpoint keys usually have a single reader. Keep that owner inline and
// allocate the extra-reader map only when commits actually overlap on a key.
func (lock *uniqueConstraintCommitLock) readerCount() int {
	n := len(lock.readers)
	if lock.readerOwner != "" {
		n++
	}
	return n
}

func (lock *uniqueConstraintCommitLock) readerHoldsFor(owner string) int {
	if lock.readerOwner == owner {
		return lock.readerHolds
	}
	return lock.readers[owner]
}

func (lock *uniqueConstraintCommitLock) addReader(owner string) {
	if lock.readerOwner == owner {
		lock.readerHolds++
		return
	}
	if n := lock.readers[owner]; n > 0 {
		lock.readers[owner] = n + 1
		return
	}
	if lock.readerOwner == "" {
		lock.readerOwner, lock.readerHolds = owner, 1
		return
	}
	if lock.readers == nil {
		lock.readers = make(map[string]int)
	}
	lock.readers[owner]++
}

func (lock *uniqueConstraintCommitLock) removeReader(owner string) bool {
	if lock.readerOwner == owner {
		lock.readerHolds--
		if lock.readerHolds == 0 {
			lock.readerOwner = ""
			return true
		}
		return false
	}
	if n := lock.readers[owner]; n > 1 {
		lock.readers[owner] = n - 1
	} else if n == 1 {
		delete(lock.readers, owner)
		return true
	}
	return false
}

// constraintWaiter is allocated only on contention. The registry mutex
// protects the queue, including cancellation and deadlock cleanup.
type constraintWaiter struct {
	owner  string
	shared bool
	next   *constraintWaiter
}

// blockedBy checks incompatible predecessors in queue order. A consecutive
// group of endpoint readers may acquire together. Existing holders must
// be able to finish (including upgrades) ahead of their own waiters.
func (lock *uniqueConstraintCommitLock) blockedBy(owner string, shared bool, visit func(string) bool) bool {
	for w := lock.waiting; w != nil && w.owner != owner; w = w.next {
		if (!shared || !w.shared) && (visit == nil || visit(w.owner)) {
			return true
		}
	}
	return false
}

// signalUniqueConstraintLock wakes existing waiters while the registry is held.
func signalUniqueConstraintLock(lock *uniqueConstraintCommitLock) {
	if lock.released != nil {
		close(lock.released)
		lock.released = nil
	}
}

// waitForUniqueConstraintLock owns one key in exclusive or shared mode. The
// latter is only used for relationship endpoints, which must be stable against
// node mutation but can be read concurrently by independent relationships.
// While another owner holds the key it waits as wait says
// (awaitUniqueConstraintLock).
func (sm *SchemaManager) waitForUniqueConstraintLock(ctx context.Context, owner string, request uniqueConstraintLockRequest, wait *uniqueKeyLockWait) error {
	sm.uniqueConstraintCommitLocksMu.Lock()
	defer sm.uniqueConstraintCommitLocksMu.Unlock()
	return sm.waitForUniqueConstraintLockLocked(ctx, owner, request, wait)
}

// waitForUniqueConstraintLockLocked enters and returns with the registry mutex
// held. It releases the mutex while another owner blocks the requested key.
func (sm *SchemaManager) waitForUniqueConstraintLockLocked(ctx context.Context, owner string, request uniqueConstraintLockRequest, wait *uniqueKeyLockWait) error {
	lock := request.lock
	var clock uniqueKeyLockClock
	var waiting *constraintWaiter
	clearWait := func(cancelled bool) {
		if waiting == nil {
			return
		}
		delete(sm.uniqueConstraintLockWaits, owner)
		delete(sm.uniqueConstraintLockWaitShared, owner)
		link := &lock.waiting
		for *link != waiting {
			link = &(*link).next
		}
		*link = waiting.next
		waiting = nil
		// A cancelled predecessor may have been the only blocker.
		if cancelled {
			signalUniqueConstraintLock(lock)
		}
	}
	for {
		ownReader := lock.readerHoldsFor(owner) > 0
		ownWriter := lock.owner == owner
		canAcquire := false
		if request.shared {
			canAcquire = lock.owner == "" || ownWriter
		} else {
			canAcquire = ownWriter || (lock.owner == "" && (lock.readerCount() == 0 || lock.readerCount() == 1 && ownReader))
		}
		if canAcquire && lock.waiting != nil && !ownReader && !ownWriter {
			canAcquire = !lock.blockedBy(owner, request.shared, nil)
		}
		if lock.recoveryPending && !ownWriter && !(request.shared && ownReader) {
			clearWait(true)
			return ErrConflict
		}
		if canAcquire {
			clearWait(false)
			if request.shared {
				lock.addReader(owner)
			} else {
				lock.owner = owner
				lock.holds++
			}
			return nil
		}
		if waiting == nil {
			if sm.uniqueConstraintLockWaits == nil {
				sm.uniqueConstraintLockWaits = make(map[string]*uniqueConstraintCommitLock)
			}
			if sm.uniqueConstraintLockWaitShared == nil {
				sm.uniqueConstraintLockWaitShared = make(map[string]bool)
			}
			sm.uniqueConstraintLockWaits[owner] = lock
			sm.uniqueConstraintLockWaitShared[owner] = request.shared
			waiting = &constraintWaiter{owner: owner, shared: request.shared}
			link := &lock.waiting
			for *link != nil {
				link = &(*link).next
			}
			*link = waiting
			// A later lock acquisition adds its own wait-for edges and checks
			// for cycles then. Waking this waiter cannot create a new edge;
			// rechecking every queued predecessor at each handoff makes a
			// contended queue superlinear while holding the registry mutex.
			if sm.uniqueConstraintLockWaitClosesCycleLocked(owner, lock, request.shared) {
				clearWait(true)
				label, property := request.key.names()
				return localizedError(localization.StorageTransactionDeadlockDetected(label, property), ErrDeadlock)
			}
		}
		if lock.released == nil {
			lock.released = make(chan struct{})
		}
		released := lock.released
		sm.uniqueConstraintCommitLocksMu.Unlock()
		if hook := uniqueKeyLockWaitHook.Load(); hook != nil {
			(*hook)()
		}
		if err := sm.awaitUniqueConstraintLock(ctx, owner, request, released, wait, &clock); err != nil {
			sm.uniqueConstraintCommitLocksMu.Lock()
			clearWait(true)
			return err
		}
		sm.uniqueConstraintCommitLocksMu.Lock()
	}
}

// uniqueConstraintLockWaitClosesCycleLocked follows every conflicting owner,
// including earlier waiters whose turn must come before this request.
func (sm *SchemaManager) uniqueConstraintLockWaitClosesCycleLocked(owner string, lock *uniqueConstraintCommitLock, shared bool) bool {
	seen := make(map[string]bool)
	var visitOwner func(string) bool
	var visitLock func(string, *uniqueConstraintCommitLock, bool) bool
	visitOwner = func(holder string) bool {
		if holder == owner {
			return true
		}
		if seen[holder] {
			return false
		}
		seen[holder] = true
		if next := sm.uniqueConstraintLockWaits[holder]; next != nil {
			return visitLock(holder, next, sm.uniqueConstraintLockWaitShared[holder])
		}
		return false
	}
	visitLock = func(waiter string, target *uniqueConstraintCommitLock, read bool) bool {
		if target.owner != "" && target.owner != waiter && visitOwner(target.owner) {
			return true
		}
		if !read {
			if reader := target.readerOwner; reader != "" && reader != waiter && visitOwner(reader) {
				return true
			}
			for reader := range target.readers {
				if reader != waiter && visitOwner(reader) {
					return true
				}
			}
		}
		if target.readerHoldsFor(waiter) == 0 && target.owner != waiter {
			return target.blockedBy(waiter, read, visitOwner)
		}
		return false
	}
	return visitLock(owner, lock, shared)
}

// releaseUniqueConstraintLocks releases owner's hold on each of held and drops
// the registry references of held and unacquired.
func (sm *SchemaManager) releaseUniqueConstraintLocks(owner string, held, unacquired []uniqueConstraintLockRequest) {
	sm.uniqueConstraintCommitLocksMu.Lock()
	defer sm.uniqueConstraintCommitLocksMu.Unlock()
	for i := len(held) - 1; i >= 0; i-- {
		sm.releaseUniqueConstraintHoldLocked(owner, held[i])
	}
	for _, requests := range [2][]uniqueConstraintLockRequest{held, unacquired} {
		for _, request := range requests {
			sm.dropUniqueConstraintLockReferenceLocked(request)
		}
	}
}

// releaseUniqueConstraintHoldLocked releases owner's hold on request's key
// and wakes its waiters when the key became available to them.
func (sm *SchemaManager) releaseUniqueConstraintHoldLocked(owner string, request uniqueConstraintLockRequest) {
	lock := request.lock
	changed := false
	if request.shared {
		changed = lock.removeReader(owner)
	} else if lock.owner == owner && lock.holds > 0 {
		lock.holds--
		if lock.holds == 0 {
			lock.owner = ""
			changed = true
		}
	}
	if lock.owner == "" && lock.readerCount() == 0 {
		lock.recoveryPending = false
	}
	if changed {
		signalUniqueConstraintLock(lock)
	}
}

// dropUniqueConstraintLockReferenceLocked drops request's registry reference
// and evicts the entry its last holder or waiter left.
func (sm *SchemaManager) dropUniqueConstraintLockReferenceLocked(request uniqueConstraintLockRequest) {
	request.lock.refs--
	if request.lock.refs == 0 && sm.uniqueConstraintCommitLocks[request.key] == request.lock {
		delete(sm.uniqueConstraintCommitLocks, request.key)
		*request.lock = uniqueConstraintCommitLock{}
		if !sm.discardLockTableWhenIdle {
			uniqueConstraintLockPool.Put(request.lock)
		} else if len(sm.uniqueConstraintCommitLocks) == 0 {
			sm.uniqueConstraintCommitLocks = nil
			sm.discardLockTableWhenIdle = false
		}
	}
}

// engineWriteLockOwners numbers the lock owners of direct engine writes,
// which aren't transactions.
var engineWriteLockOwners atomic.Uint64

// newEngineWriteLockOwner returns a lock owner for one direct engine write.
func newEngineWriteLockOwner() string {
	return "engine-write-" + strconv.FormatUint(engineWriteLockOwners.Add(1), 10)
}

// mergeAdmissionKey couples the canonical commit lock with the constraint
// whose current equality index supplies the node to catch up to. A composite
// lock's value is the tuple's full key hash in that index.
type mergeAdmissionKey struct {
	lock             uniqueConstraintLockKey
	properties       []string
	labels           []string // of the pattern, not only the constraint's
	waitedForCreator bool
}

// found names what a MERGE of the pattern with props finds its node by.
func (key mergeAdmissionKey) found(props map[string]interface{}) *MutationReadNames {
	return &MutationReadNames{Properties: slices.Sorted(maps.Keys(props)), Labels: slices.Sorted(slices.Values(key.labels))}
}

func (sm *SchemaManager) uniqueMergeKeys(ctx context.Context, labels []string, props map[string]interface{}) ([]mergeAdmissionKey, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sm == nil || len(props) == 0 {
		return nil, nil
	}
	var keys []mergeAdmissionKey
	constraints, err := sm.GetConstraintsForLabels(ctx, labels)
	if err != nil {
		return nil, err
	}
	for _, c := range constraints {
		if c.EffectiveEntityType() != ConstraintEntityNode || (c.Type != ConstraintUnique && c.Type != ConstraintNodeKey) {
			continue
		}
		key, ok, err := constraintPropertyLockKey(ctx, c, c.Label, props)
		if err != nil {
			return nil, err
		}
		if !ok || !lockableUniqueConstraintKey(key) {
			continue
		}
		keys = append(keys, mergeAdmissionKey{lock: key, properties: c.Properties, labels: labels})
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return keys, nil
}

// HasUniqueValueTracking reports whether any unique constraint exists whose
// values are tracked in the unique-value cache. When false, callers can skip
// per-value ApplyUniqueValue work entirely.
func (sm *SchemaManager) HasUniqueValueTracking() bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.uniqueConstraints) > 0
}

// UniqueValueAction identifies the authority of a claim publication and the
// transition applied to the canonical (label, property, value) claim.
type UniqueValueAction uint8

const (
	// ValidatedUniqueClaim assigns the value to nodeID unconditionally: a
	// current, validated logical mutation is the authoritative owner.
	ValidatedUniqueClaim UniqueValueAction = iota
	// RecoveredUniqueClaim assigns the value to nodeID only while no other
	// node holds it: historical WAL images can precede a later directly
	// persisted owner.
	RecoveredUniqueClaim
	// RetiredUniqueClaim deletes the value only while nodeID is its current
	// holder. Supply the stored node being retired, not a newly looked-up
	// holder: replay of an older deletion must preserve a later writer's claim
	// to the same value.
	RetiredUniqueClaim
)

// ApplyUniqueValue is the single owner of canonical unique-value claim
// publication: it resolves the (label, property) constraint and its value-key
// projection, then applies action to the claim under the owning constraint's
// mutex. It is a programming error to pass an action outside the declared
// UniqueValueAction constants, so that case panics instead of being treated
// as a publication mode.
//
// Atomic publication retires all predecessor claims with RetiredUniqueClaim
// before acquiring final claims, so key transfers do not depend on mutation
// order. A nil or non-indexable value, or an unconstrained (label, property)
// pair, is a no-op. ctx owns preparation and admission; an error leaves the
// current claim unchanged. Accepted publication supplies its completion lifetime.
//
// Example usage:
//
//	// Publish one current, validated claim.
//	err := schema.ApplyUniqueValue(ctx, "User", "email", "alice@example.com", node.ID, storage.ValidatedUniqueClaim)
//
//	// Retire the claim held by the stored node being deleted.
//	err = schema.ApplyUniqueValue(ctx, "User", "email", "alice@example.com", node.ID, storage.RetiredUniqueClaim)
func (sm *SchemaManager) ApplyUniqueValue(ctx context.Context, label, property string, value any, nodeID NodeID, action UniqueValueAction) error {
	if action != ValidatedUniqueClaim && action != RecoveredUniqueClaim && action != RetiredUniqueClaim {
		panic(fmt.Sprintf("storage: ApplyUniqueValue: unknown UniqueValueAction %d", action))
	}

	if err := sm.mu.RLockContext(ctx); err != nil {
		return err
	}
	key := nodePropertyKey{label: label, property: property}
	constraint, exists := sm.uniqueConstraints[key]
	sm.mu.RUnlock()

	if !exists {
		return nil
	}
	return constraint.applyValue(ctx, sm, value, nodeID, action)
}

// applyValue owns key preparation and atomic mutation of one selected claim.
// The caller has validated action or supplies a known canonical action. What it files is put in by
// hand: commits go through replaceNode.
func (constraint *UniqueConstraint) applyValue(ctx context.Context, sm *SchemaManager, value any, nodeID NodeID, action UniqueValueAction) error {
	// Prepare the complete key and acquire admission before changing a claim.
	// Accepted publication callers explicitly supply their completion lifetime.
	filing, ok, err := keyToFile(ctx, value)
	if err != nil {
		return err
	}
	valueKey := filing.key
	if !ok || equalToNothing(valueKey) || !reflexiveIndexKey(valueKey) {
		return ctx.Err()
	}
	idx := constraint.index
	if err := idx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer idx.mu.Unlock()
	switch action {
	case ValidatedUniqueClaim:
		for ids := idx.values[valueKey]; len(ids) != 0 && (len(ids) != 1 || ids[0] != nodeID); ids = idx.values[valueKey] {
			idx.unfileValueLocked(ids[0], valueKey)
		}
	case RecoveredUniqueClaim:
		if ids := idx.values[valueKey]; len(ids) != 0 && (len(ids) != 1 || ids[0] != nodeID) {
			return nil
		}
	case RetiredUniqueClaim:
		idx.unfileValueLocked(nodeID, valueKey)
		return nil
	}
	sm.putInByHandLocked(idx)
	idx.fileValueLocked(nodeID, filing)
	return nil
}

// retireUniqueValuesByNodePrefix publishes a bulk node deletion to the same
// derived claims ordinary node commits maintain. The caller holds exclusive
// lifecycle write authority, so no writer can reclaim a value during removal.
// Definitions and completeness are unchanged: only owners actually deleted by
// the successful primary-key prefix drop lose their entries.
func (sm *SchemaManager) retireUniqueValuesByNodePrefix(prefix string) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	for _, constraint := range sm.uniqueConstraints {
		idx := constraint.index
		idx.mu.Lock()
		changed := false
		for value, holders := range idx.values {
			for i := len(holders) - 1; i >= 0; i-- {
				if holder := holders[i]; strings.HasPrefix(string(holder), prefix) {
					idx.unfileValueLocked(holder, value)
					changed = true
				}
			}
		}
		if changed {
			// Bulk prefix deletion carries no per-posting history frame.
			// Older snapshots must read storage instead of these postings.
			idx.filledAt.Store(nodeIndexFills.Add(1))
		}
		idx.mu.Unlock()
	}
}

// markCommitOwnerRecoveryPending wakes the existing registry's waiters. They
// must relinquish lifecycle admission instead of blocking safe repair behind
// a durable command whose native attempt already rolled back.
func (sm *SchemaManager) markCommitOwnerRecoveryPending(owner string) {
	sm.uniqueConstraintCommitLocksMu.Lock()
	defer sm.uniqueConstraintCommitLocksMu.Unlock()
	for _, lock := range sm.uniqueConstraintCommitLocks {
		if (lock.owner == owner || lock.readerHoldsFor(owner) > 0) && !lock.recoveryPending {
			lock.recoveryPending = true
			signalUniqueConstraintLock(lock)
		}
	}
}
