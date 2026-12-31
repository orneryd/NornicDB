package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/util"
)

type temporalRefreshTarget struct {
	constraint Constraint
	desc       temporalIndexDescriptor
	keyValue   interface{}
}

type temporalIndexDescriptor struct {
	namespace string
	label     string
	keyProp   string
	startProp string
	endProp   string
	keyHash   string
}

// temporalConstraintForLookup finds the single-key temporal constraint on label
// whose properties are exactly (keyProp, startProp, endProp). Composite-key
// constraints are not addressable by one key property.
func temporalConstraintForLookup(ctx context.Context, schema *SchemaManager, label, keyProp, startProp, endProp string) (Constraint, bool, error) {
	if schema == nil {
		return Constraint{}, false, nil
	}
	constraints, err := schema.GetConstraintsForLabels(ctx, []string{label}, ConstraintTemporal)
	if err != nil {
		return Constraint{}, false, err
	}
	for _, c := range constraints {
		if len(c.Properties) != 3 {
			continue
		}
		if c.Label == label && c.Properties[0] == keyProp && c.Properties[1] == startProp && c.Properties[2] == endProp {
			return c, true, nil
		}
	}
	return Constraint{}, false, nil
}

func temporalConstraintsForLabels(ctx context.Context, schema *SchemaManager, labels []string) ([]Constraint, error) {
	if schema == nil {
		return nil, nil
	}
	constraints, err := schema.GetConstraintsForLabels(ctx, labels, ConstraintTemporal)
	if err != nil {
		return nil, err
	}
	out := constraints[:0]
	for _, c := range constraints {
		if indexesNodeHistory(c) {
			out = append(out, c)
		}
	}
	return out, nil
}

// indexesNodeHistory tells whether nodes have entries in the temporal indexes because of
// this constraint.
func indexesNodeHistory(c Constraint) bool {
	if c.Type != ConstraintTemporal || c.EffectiveEntityType() != ConstraintEntityNode {
		return false
	}
	_, ok := splitTemporalKeySpec(c.Properties)
	return ok
}

// temporalDatabase is a database with at least one such constraint: only nodes with one of
// these labels have entries, and only these properties decide about them.
type temporalDatabase struct {
	namespace  string
	labels     map[string]struct{}
	properties []string
}

func (b *BadgerEngine) temporalDatabases(ctx context.Context) ([]temporalDatabase, error) {
	b.schemasMu.RLock()
	schemas := maps.Clone(b.schemas)
	b.schemasMu.RUnlock()
	var databases []temporalDatabase
	for _, namespace := range slices.Sorted(maps.Keys(schemas)) {
		database := temporalDatabase{namespace: namespace, labels: make(map[string]struct{})}
		schema := schemas[namespace]
		if err := schema.mu.RLockContext(ctx); err != nil {
			return nil, err
		}
		for _, c := range schema.constraints {
			if indexesNodeHistory(c) {
				database.labels[c.Label] = struct{}{}
				database.properties = append(database.properties, c.Properties...)
			}
		}
		schema.mu.RUnlock()
		if len(database.labels) > 0 {
			databases = append(databases, database)
		}
	}
	return databases, nil
}

// makeTemporalDescriptor builds the index descriptor of one grouping key of a
// temporal constraint. Single-key constraints produce the same descriptor (and
// so the same persisted index keys) as before composite keys were supported;
// composite keys join their property names with temporalKeyPropSeparator and
// hash the []interface{} key value as a composite key.
func makeTemporalDescriptor(namespace string, c Constraint, keyValue interface{}) temporalIndexDescriptor {
	spec, _ := splitTemporalKeySpec(c.Properties)
	return temporalIndexDescriptor{
		namespace: namespace,
		label:     c.Label,
		keyProp:   spec.indexKeyProp(),
		startProp: spec.startProp,
		endProp:   spec.endProp,
		keyHash:   spec.keyHash(keyValue),
	}
}

func encodeTemporalSortTime(t time.Time) []byte {
	buf := make([]byte, 8)
	// Open starts use the lowest sort position. Existing finite encodings and
	// the history-key layout remain byte-for-byte unchanged.
	if t.IsZero() {
		return buf
	}
	value := uint64(t.UTC().UnixNano()) ^ (1 << 63)
	binary.BigEndian.PutUint64(buf, value)
	return buf
}

func temporalHistoryPrefix(desc temporalIndexDescriptor) []byte {
	key := make([]byte, 0, util.SafePreallocSum(2, len(desc.namespace)+len(desc.label)+len(desc.keyProp)+len(desc.startProp)+len(desc.endProp)+len(desc.keyHash), 6))
	key = append(key, prefixTemporalIndex)
	key = append(key, []byte(desc.namespace)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.label)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.keyProp)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.startProp)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.endProp)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.keyHash)...)
	key = append(key, 0x00)
	return key
}

func temporalHistoryKey(desc temporalIndexDescriptor, start time.Time, nodeID NodeID) []byte {
	key := temporalHistoryPrefix(desc)
	key = append(key, encodeTemporalSortTime(start)...)
	key = append(key, 0x00)
	key = append(key, []byte(nodeID)...)
	return key
}

func temporalCurrentKey(desc temporalIndexDescriptor) []byte {
	key := make([]byte, 0, util.SafePreallocSum(2, len(desc.namespace)+len(desc.label)+len(desc.keyProp)+len(desc.startProp)+len(desc.endProp)+len(desc.keyHash), 6))
	key = append(key, prefixTemporalHead)
	key = append(key, []byte(desc.namespace)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.label)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.keyProp)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.startProp)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.endProp)...)
	key = append(key, 0x00)
	key = append(key, []byte(desc.keyHash)...)
	return key
}

func extractNodeIDFromTemporalHistoryKey(key []byte, prefixLen int) NodeID {
	offset := prefixLen + 8 + 1
	if offset >= len(key) {
		return ""
	}
	return NodeID(key[offset:])
}

// temporalNodeState returns the grouping key value (see temporalKeySpec) and
// validity window of node under temporal constraint c; ok is false when the
// key is incomplete or the start is not a temporal value.
func temporalNodeState(node *Node, c Constraint) (interface{}, time.Time, time.Time, bool, bool) {
	spec, ok := splitTemporalKeySpec(c.Properties)
	if node == nil || !ok {
		return nil, time.Time{}, time.Time{}, false, false
	}
	keyValue, missing := spec.keyValue(node.Properties)
	if missing != "" {
		return nil, time.Time{}, time.Time{}, false, false
	}
	interval, ok := spec.interval(node.Properties)
	if !ok {
		return nil, time.Time{}, time.Time{}, false, false
	}
	return keyValue, interval.start, interval.end, interval.hasEnd, true
}

// TemporalWindow returns the time in which node is the valid version of its key under
// temporal constraint c. ok is false when c says nothing of this node, which then is
// current at any time (IsCurrentTemporalNode).
func TemporalWindow(node *Node, c Constraint) (start, end time.Time, hasEnd, ok bool) {
	if node == nil || c.Type != ConstraintTemporal || c.EffectiveEntityType() != ConstraintEntityNode || !hasLabel(node.Labels, c.Label) {
		return time.Time{}, time.Time{}, false, false
	}
	_, start, end, hasEnd, ok = temporalNodeState(node, c)
	return start, end, hasEnd, ok
}

// temporalKeyValuesEqual compares two grouping key values of constraint c.
func temporalKeyValuesEqual(c Constraint, a, b interface{}) bool {
	spec, ok := splitTemporalKeySpec(c.Properties)
	return ok && spec.keyEqual(a, b)
}

func temporalTargetForNode(namespace string, node *Node, c Constraint) (temporalRefreshTarget, time.Time, bool) {
	keyValue, start, _, _, ok := temporalNodeState(node, c)
	if !ok {
		return temporalRefreshTarget{}, time.Time{}, false
	}
	return temporalRefreshTarget{
		constraint: c,
		desc:       makeTemporalDescriptor(namespace, c, keyValue),
		keyValue:   keyValue,
	}, start, true
}

func temporalTargetMapKey(target temporalRefreshTarget) string {
	return string(temporalCurrentKey(target.desc))
}

func mergeTemporalTargets(targets map[string]temporalRefreshTarget, target temporalRefreshTarget) {
	if targets == nil {
		return
	}
	targets[temporalTargetMapKey(target)] = target
}

func (b *BadgerEngine) loadNodeForTemporalTxn(txn *badger.Txn, nodeID NodeID, withEmbeddings bool) (*Node, error) {
	item, err := txn.Get(nodeKey(nodeID))
	if err == badger.ErrKeyNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var node *Node
	err = item.Value(func(val []byte) error {
		var decodeErr error
		if withEmbeddings {
			node, decodeErr = b.decodeNodeWithEmbeddings(txn, val, nodeID)
		} else {
			node, decodeErr = b.decodeNodeProjected(txn, namespaceForNodeID(nodeID), val, nil)
		}
		return decodeErr
	})
	if err != nil {
		return nil, err
	}
	return node, nil
}

func nodeMatchesTemporalLookup(node *Node, c Constraint, keyValue interface{}, asOf time.Time) bool {
	if node == nil {
		return false
	}
	value, start, end, hasEnd, ok := temporalNodeState(node, c)
	if !ok || !temporalKeyValuesEqual(c, value, keyValue) {
		return false
	}
	if !start.IsZero() && asOf.Before(start) {
		return false
	}
	if hasEnd && !asOf.Before(end) {
		return false
	}
	return true
}

// temporalHistorySelection describes either an as-of body lookup or the two
// neighbours needed by overlap validation, within the caller's transaction.
type temporalHistorySelection struct {
	at             time.Time
	exclude        map[NodeID]struct{}
	excludeNodeID  NodeID
	withEmbeddings bool
	adjacent       bool
	latest         func(*Node) (bool, error)
	touched        map[NodeID]bool
	ctx            context.Context
}

// visitTemporalHistoryNodeInTxn owns history traversal and retained-body
// materialization. It skips missing/excluded bodies before validating periods;
// an adjacent search shares the backward scan and adds a bounded forward scan.
func (b *BadgerEngine) visitTemporalHistoryNodeInTxn(txn *badger.Txn, target temporalRefreshTarget, selection temporalHistorySelection) (*Node, *Node, error) {
	prefix := temporalHistoryPrefix(target.desc)
	var encoded, seek []byte
	if selection.latest == nil {
		encoded = encodeTemporalSortTime(selection.at)
		seek = append(append([]byte{}, prefix...), encoded...)
		seek = append(seek, 0xFF)
	}
	var previous, next *Node
	forward := false
	accept := func(item *badger.Item) (bool, error) {
		if err := selection.ctx.Err(); err != nil {
			return false, err
		}
		id := extractNodeIDFromTemporalHistoryKey(item.Key(), len(prefix))
		_, excluded := selection.exclude[id]
		if id == "" || excluded || selection.touched[id] || (selection.excludeNodeID != "" && id == selection.excludeNodeID) {
			return true, nil
		}
		node, err := b.loadNodeForTemporalTxn(txn, id, selection.withEmbeddings)
		if err != nil {
			return false, err
		}
		if node == nil {
			return true, nil
		}
		if selection.latest != nil {
			return selection.latest(node)
		}
		if selection.adjacent {
			key, start, _, _, ok := temporalNodeState(node, target.constraint)
			if !ok || !temporalKeyValuesEqual(target.constraint, key, target.keyValue) || (forward && start.Before(selection.at)) {
				return true, nil
			}
		} else if !nodeMatchesTemporalLookup(node, target.constraint, target.keyValue, selection.at) {
			return true, nil
		}
		if forward {
			next = node
		} else {
			previous = node
		}
		return false, nil
	}
	if selection.latest == nil {
		if err := descendingPrefixKeys(txn, prefix, seek, accept); err != nil {
			return nil, nil, err
		}
		if !selection.adjacent {
			return previous, nil, nil
		}
	}
	forward = true
	opts := badgerPrefixIteratorOptions(prefix)
	it := txn.NewIterator(opts)
	defer it.Close()
	if selection.latest != nil {
		seek = prefix
	} else {
		seek = append(append([]byte{}, prefix...), encoded...)
	}
	for it.Seek(seek); it.ValidForPrefix(prefix); it.Next() {
		if err := selection.ctx.Err(); err != nil {
			return nil, nil, err
		}
		more, err := accept(it.Item())
		if err != nil {
			return nil, nil, err
		}
		if !more {
			break
		}
	}
	return previous, next, nil
}

func (b *BadgerEngine) writeTemporalIndexForNodeInTxn(txn *badger.Txn, namespace string, node *Node, c Constraint) (temporalRefreshTarget, error) {
	target, start, ok := temporalTargetForNode(namespace, node, c)
	if !ok {
		return temporalRefreshTarget{}, nil
	}
	if err := txn.Set(temporalHistoryKey(target.desc, start, node.ID), []byte{}); err != nil {
		return temporalRefreshTarget{}, err
	}
	return target, nil
}

func (b *BadgerEngine) deleteTemporalIndexForNodeInTxn(txn *badger.Txn, namespace string, node *Node, c Constraint) (temporalRefreshTarget, error) {
	target, start, ok := temporalTargetForNode(namespace, node, c)
	if !ok {
		return temporalRefreshTarget{}, nil
	}
	if err := txn.Delete(temporalHistoryKey(target.desc, start, node.ID)); err != nil && err != badger.ErrKeyNotFound {
		return temporalRefreshTarget{}, err
	}
	return target, nil
}

// applyTemporalIndexesForNodeChangeInTxn maintains the temporal index of one
// direct node write inside that write's publishing transaction. Its work is
// preparation: it runs before the commit finishes and before the write's
// publication is decided, exactly as a transaction commit's temporal index
// preparation does. ctx is therefore that write's own preparation lifetime
// (the write context its caller holds), not a
// lifetime chosen here: a canceled write stops at the schema admission this
// discovery waits on and installs nothing.
func (b *BadgerEngine) applyTemporalIndexesForNodeChangeInTxn(ctx context.Context, txn *badger.Txn, namespace string, schema *SchemaManager, oldNode, newNode *Node) error {
	targets := make(map[string]temporalRefreshTarget)
	if oldNode != nil {
		constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, oldNode.Labels)
		if discoveryErr != nil {
			return discoveryErr
		}
		for _, c := range constraints {
			target, err := b.deleteTemporalIndexForNodeInTxn(txn, namespace, oldNode, c)
			if err != nil {
				return err
			}
			if target.constraint.Name != "" {
				mergeTemporalTargets(targets, target)
			}
		}
	}
	if newNode != nil {
		constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, newNode.Labels)
		if discoveryErr != nil {
			return discoveryErr
		}
		for _, c := range constraints {
			target, err := b.writeTemporalIndexForNodeInTxn(txn, namespace, newNode, c)
			if err != nil {
				return err
			}
			if target.constraint.Name != "" {
				mergeTemporalTargets(targets, target)
			}
		}
	}
	return b.refreshTemporalCurrentPointers(ctx, &batchWriter{txn: txn}, targets, temporalPointerState{readTxn: txn, at: time.Now().UTC()})
}

func (b *BadgerEngine) GetTemporalNodeAsOfInNamespace(ctx context.Context, namespace, label, keyProp string, keyValue interface{}, validFromProp, validToProp string, asOf time.Time) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := b.pendingNamespaceConflict(namespace); err != nil {
		return nil, err
	}

	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}
	schema := b.GetSchemaForNamespace(namespace)
	// Schema discovery and point/history reads use the requesting context.
	constraint, ok, discoveryErr := temporalConstraintForLookup(ctx, schema, label, keyProp, validFromProp, validToProp)
	if discoveryErr != nil {
		return nil, discoveryErr
	}
	if !ok {
		return nil, nil
	}
	spec, _ := splitTemporalKeySpec(constraint.Properties)
	if spec.listBearing(keyValue) {
		return b.temporalListNodeAsOfInNamespace(ctx, namespace, constraint, keyValue, asOf, true)
	}
	target := temporalRefreshTarget{
		constraint: constraint,
		desc:       makeTemporalDescriptor(namespace, constraint, keyValue),
		keyValue:   keyValue,
	}
	var node *Node
	err := b.withReadView(ctx, nil, func(txn *badger.Txn) error {
		item, err := txn.Get(temporalCurrentKey(target.desc))
		if err == nil {
			var currentID NodeID
			if err := item.Value(func(val []byte) error {
				currentID = NodeID(append([]byte(nil), val...))
				return nil
			}); err != nil {
				return err
			}
			currentNode, err := b.loadNodeForTemporalTxn(txn, currentID, true)
			if err != nil {
				return err
			}
			if nodeMatchesTemporalLookup(currentNode, target.constraint, keyValue, asOf) {
				node = currentNode
				return nil
			}
		} else if err != badger.ErrKeyNotFound {
			return err
		}
		node, _, err = b.visitTemporalHistoryNodeInTxn(txn, target, temporalHistorySelection{ctx: ctx, at: asOf, withEmbeddings: true})
		return err
	})
	if err != nil {
		return nil, err
	}
	return node, nil
}

func qualifyTemporalNodeID(namespace string, nodeID NodeID) NodeID {
	if nodeID == "" || namespace == "" {
		return nodeID
	}
	if dbName, _, ok := ParseDatabasePrefix(string(nodeID)); ok && dbName == namespace {
		return nodeID
	}
	return NodeID(namespace + ":" + string(nodeID))
}

func (b *BadgerEngine) currentTemporalNodeByScanInNamespace(ctx context.Context, namespace string, constraint Constraint, keyValue interface{}, asOf time.Time) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The scan is the canonical non-authoritative lookup for this request.
	nodes, err := b.GetNodesByLabel(ctx, constraint.Label)
	if err != nil {
		return nil, err
	}
	queryprofile.EntityPopulation(ctx, queryprofile.KindNodeByLabelScan, constraint.Label, nodes)
	var best *Node
	var bestStart time.Time
	for _, candidate := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if candidate == nil {
			continue
		}
		dbName, _, ok := ParseDatabasePrefix(string(candidate.ID))
		if !ok || dbName != namespace {
			continue
		}
		if !nodeMatchesTemporalLookup(candidate, constraint, keyValue, asOf) {
			continue
		}
		_, start, _, _, ok := temporalNodeState(candidate, constraint)
		if !ok {
			continue
		}
		if best == nil || start.After(bestStart) {
			best = candidate
			bestStart = start
		}
	}
	return best, nil
}

// temporalListNodeAsOfInNamespace shares the existing descending history reader
// across list as-of/current lookups. A current hint can hide a later historical
// holder when an upgrade merges overlapping old-format list histories.
func (b *BadgerEngine) temporalListNodeAsOfInNamespace(ctx context.Context, namespace string, constraint Constraint, keyValue interface{}, asOf time.Time, withEmbeddings bool) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.writeBehindEnabled() || !b.temporalIndexAuthoritative(b.GetSchemaForNamespace(namespace), constraint) {
		node, err := b.currentTemporalNodeByScanInNamespace(ctx, namespace, constraint, keyValue, asOf)
		if err != nil || node == nil || !withEmbeddings {
			return node, err
		}
		return b.GetNode(ctx, node.ID)
	}
	target := temporalRefreshTarget{constraint: constraint, desc: makeTemporalDescriptor(namespace, constraint, keyValue), keyValue: keyValue}
	var node *Node
	err := b.withReadView(ctx, nil, func(txn *badger.Txn) error {
		var err error
		node, _, err = b.visitTemporalHistoryNodeInTxn(txn, target, temporalHistorySelection{ctx: ctx, at: asOf, withEmbeddings: withEmbeddings})
		return err
	})
	return node, err
}

// IsCurrentTemporalNodeInNamespace reports whether the given temporal node is the live/current version.
func (b *BadgerEngine) IsCurrentTemporalNodeInNamespace(ctx context.Context, namespace string, node *Node, asOf time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := b.pendingNamespaceConflict(namespace); err != nil {
		return false, err
	}

	if err := b.ensureOpen(false); err != nil {
		return false, err
	}
	if node == nil {
		return false, nil
	}
	schema := b.GetSchemaForNamespace(namespace)
	// Schema discovery and point/history reads use the requesting context.
	constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, node.Labels)
	if discoveryErr != nil {
		return false, discoveryErr
	}
	if len(constraints) == 0 {
		return true, nil
	}
	qualifiedID := qualifyTemporalNodeID(namespace, node.ID)
	matched := false
	for _, constraint := range constraints {
		keyValue, _, _, _, ok := temporalNodeState(node, constraint)
		if !ok {
			continue
		}
		matched = true
		target := temporalRefreshTarget{
			constraint: constraint,
			desc:       makeTemporalDescriptor(namespace, constraint, keyValue),
			keyValue:   keyValue,
		}
		var current *Node
		var err error
		spec, _ := splitTemporalKeySpec(constraint.Properties)
		if spec.listBearing(keyValue) {
			current, err = b.temporalListNodeAsOfInNamespace(ctx, namespace, constraint, keyValue, asOf, false)
		} else {
			err = b.withReadView(ctx, nil, func(txn *badger.Txn) error {
				item, err := txn.Get(temporalCurrentKey(target.desc))
				if err == nil {
					var currentID NodeID
					if err := item.Value(func(val []byte) error {
						currentID = NodeID(append([]byte(nil), val...))
						return nil
					}); err != nil {
						return err
					}
					currentNode, err := b.loadNodeForTemporalTxn(txn, currentID, false)
					if err != nil {
						return err
					}
					if nodeMatchesTemporalLookup(currentNode, target.constraint, target.keyValue, asOf) {
						current = currentNode
						return nil
					}
				} else if err != badger.ErrKeyNotFound {
					return err
				}
				current, _, err = b.visitTemporalHistoryNodeInTxn(txn, target, temporalHistorySelection{ctx: ctx, at: asOf})
				return err
			})
		}
		if err != nil {
			return false, err
		}
		if current == nil && nodeMatchesTemporalLookup(node, constraint, keyValue, asOf) {
			current, err = b.currentTemporalNodeByScanInNamespace(ctx, namespace, constraint, keyValue, asOf)
			if err != nil {
				return false, err
			}
		}
		if current == nil || current.ID != qualifiedID {
			return false, nil
		}
	}
	if !matched {
		return true, nil
	}
	return true, nil
}

// IsCurrentTemporalNode reports whether the given temporal node is the live/current version.
func (b *BadgerEngine) IsCurrentTemporalNode(ctx context.Context, node *Node, asOf time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if node == nil {
		return false, nil
	}
	namespace, _, ok := ParseDatabasePrefix(string(node.ID))
	if !ok {
		return true, nil
	}
	return b.IsCurrentTemporalNodeInNamespace(ctx, namespace, node, asOf)
}

func (b *BadgerEngine) clearBadgerPrefix(ctx context.Context, prefix byte) error {
	if !b.work.Enter() {
		return ErrStorageClosed
	}
	defer b.work.Leave()
	wb := b.db.NewWriteBatch(ctx)
	defer wb.Cancel()
	prefixBytes := []byte{prefix}
	err := b.withView(func(txn *badger.Txn) error {
		opts := badgerIteratorOptions()
		opts.Prefix = prefixBytes
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(prefixBytes); it.ValidForPrefix(prefixBytes); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := append([]byte(nil), it.Item().Key()...)
			if err := wb.Delete(key); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return wb.Flush()
}

// temporalRebuildView is the read side of one temporal rebuild pass: the schema
// the pass derives from, the stored node it reads, and the current-version
// pointer it decodes. It owns no write. A pass reads through this view and
// hands each derived entry to its own write owner -- the engine's maintenance
// transaction (rebuildTemporalNodeInTxn) or a schema statement's buffered
// writes (stageTemporalRebuildNodeInTxn) -- so the key construction, target
// choice and current-version choice exist once, while physical write effects
// are unreachable from the schema-staging path.
type temporalRebuildView struct {
	engine      *BadgerEngine
	physical    *badger.Txn
	transaction *BadgerTransaction
}

// physicalTemporalRebuild reads through the maintenance transaction txn.
func (b *BadgerEngine) physicalTemporalRebuild(txn *badger.Txn) temporalRebuildView {
	return temporalRebuildView{engine: b, physical: txn}
}

func (view temporalRebuildView) schema(namespace string) *SchemaManager {
	if view.transaction != nil {
		return view.transaction.temporalRebuildSchema(namespace)
	}
	return view.engine.GetSchemaForNamespace(namespace)
}

func (view temporalRebuildView) stored(ctx context.Context, id NodeID) (*Node, error) {
	if view.transaction != nil {
		return view.transaction.storedNodeWithoutVectors(ctx, id)
	}
	return view.engine.loadNodeForTemporalTxn(view.physical, id, false)
}

func (view temporalRebuildView) current(key []byte) (NodeID, bool, error) {
	if view.transaction != nil {
		return view.transaction.temporalRebuildCurrentPointer(key)
	}
	return readTemporalCurrentPointer(view.physical, key)
}

// readTemporalCurrentPointer owns decoding the physical pointer in either view.
// A staged caller holds its transaction lock before borrowing the snapshot.
func readTemporalCurrentPointer(txn *badger.Txn, key []byte) (NodeID, bool, error) {
	item, err := txn.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var current NodeID
	if err := item.Value(func(value []byte) error {
		current = NodeID(append([]byte(nil), value...))
		return nil
	}); err != nil {
		return "", false, err
	}
	return current, true, nil
}

// temporalRebuildEntry is one constraint's derived writes for one node: the
// history key the node gains and, when the node is that key's current version,
// the current-version key and the value it takes. A node of any number of
// temporal constraints yields these one at a time, so the constraint count
// costs no per-node slice of entries.
type temporalRebuildEntry struct {
	history   []byte
	current   []byte
	currentID []byte
}

// temporalRebuildPlan derives one node's entries through a view, one constraint
// at a time: the caller writes the entry it was handed before asking for the
// next, so the derivation holds at most one constraint's keys.
type temporalRebuildPlan struct {
	view        temporalRebuildView
	constraints []Constraint
	namespace   string
	node        *Node
	asOf        time.Time
	next        int
}

// plan reads the node's temporal constraints once and keeps the derivation
// state of the entries that follow. A node the pass cannot index (nil, an
// unprefixed ID, no temporal constraint) yields an empty plan.
func (view temporalRebuildView) plan(ctx context.Context, node *Node, asOf time.Time) (temporalRebuildPlan, error) {
	if node == nil {
		return temporalRebuildPlan{}, nil
	}
	namespace, _, ok := ParseDatabasePrefix(string(node.ID))
	if !ok {
		return temporalRebuildPlan{}, nil
	}
	constraints, discoveryErr := temporalConstraintsForLabels(ctx, view.schema(namespace), node.Labels)
	if discoveryErr != nil {
		return temporalRebuildPlan{}, discoveryErr
	}
	return temporalRebuildPlan{
		view:        view,
		constraints: constraints,
		namespace:   namespace,
		node:        node,
		asOf:        asOf,
	}, nil
}

// nextEntry derives the next constraint's entry; ok is false once the node's
// constraints are exhausted. It reads the key's recorded current version and,
// when one is recorded, the stored node that holds it, and hands the entry back
// with a current-version write only when the node replaces it: a recorded
// version that starts at least as late stays current.
func (p *temporalRebuildPlan) nextEntry(ctx context.Context) (temporalRebuildEntry, bool, error) {
	for p.next < len(p.constraints) {
		if err := ctx.Err(); err != nil {
			return temporalRebuildEntry{}, false, err
		}
		constraint := p.constraints[p.next]
		p.next++
		target, start, ok := temporalTargetForNode(p.namespace, p.node, constraint)
		if !ok {
			continue
		}
		entry := temporalRebuildEntry{history: temporalHistoryKey(target.desc, start, p.node.ID)}
		if !nodeMatchesTemporalLookup(p.node, constraint, target.keyValue, p.asOf) {
			return entry, true, nil
		}
		currentKey := temporalCurrentKey(target.desc)
		existingID, hasCurrent, err := p.view.current(currentKey)
		if err != nil {
			return temporalRebuildEntry{}, false, err
		}
		if hasCurrent {
			existingNode, err := p.view.stored(ctx, existingID)
			if err != nil {
				return temporalRebuildEntry{}, false, err
			}
			if existingNode != nil {
				_, existingStart, _, _, ok := temporalNodeState(existingNode, constraint)
				if ok && !start.After(existingStart) {
					return entry, true, nil
				}
			}
		}
		entry.current = currentKey
		entry.currentID = []byte(p.node.ID)
		return entry, true, nil
	}
	return temporalRebuildEntry{}, false, nil
}

// rebuildTemporalNodeInTxn indexes one stored node for a temporal rebuild or a
// label backfill, writing the entries the plan derives to the maintenance
// transaction txn. Its writes are this maintenance pass's own: the physical key
// writes below are reachable only from the callers that hold the maintenance
// acquisition, RebuildTemporalIndexes and backfillTemporalIndexForLabel. ctx is
// that write's own lifetime, the rebuild context its caller passed, so a
// canceled rebuild stops at the schema admission this discovery waits on
// instead of continuing on a lifetime nobody can cancel.
func (b *BadgerEngine) rebuildTemporalNodeInTxn(ctx context.Context, txn *badger.Txn, node *Node, asOf time.Time) error {
	plan, err := b.physicalTemporalRebuild(txn).plan(ctx, node, asOf)
	if err != nil {
		return err
	}
	for {
		entry, ok, err := plan.nextEntry(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if err := txn.Set(entry.history, []byte{}); err != nil {
			return err
		}
		if entry.current == nil {
			continue
		}
		if err := txn.Set(entry.current, entry.currentID); err != nil {
			return err
		}
	}
}

const temporalRebuildBatch = 256

// rebuildTemporalDatabase indexes the nodes of one database that a temporal constraint
// applies to.
func (b *BadgerEngine) rebuildTemporalDatabase(ctx context.Context, database temporalDatabase, asOf time.Time) error {
	var batch []*Node
	write := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
			for _, node := range batch {
				if err := b.rebuildTemporalNodeInTxn(ctx, txn, node, asOf); err != nil {
					return err
				}
			}
			return nil
		})
		batch = batch[:0]
		return err
	}
	// The store's own nodes, every one (no decay filter): StreamStoredNodes on b.
	if err := b.StreamNodesWithOptions(ctx, StreamNodesOptions{Prefix: database.namespace + ":", Projection: database.properties}, func(node *Node) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !slices.ContainsFunc(node.Labels, func(label string) bool { _, ruled := database.labels[label]; return ruled }) {
			return nil
		}
		maintenancePause(pauseTemporalRebuildNode)
		if batch = append(batch, node); len(batch) < temporalRebuildBatch {
			return nil
		}
		return write()
	}); err != nil {
		return err
	}
	return write()
}

// RebuildTemporalIndexes recreates the temporal history and current-pointer indexes from
// stored nodes. Where no temporal constraint exists there is nothing to index, and no
// node is read.
func (b *BadgerEngine) RebuildTemporalIndexes(ctx context.Context) error {
	if err := b.ensureOpen(false); err != nil {
		return err
	}
	// The index is replaced wholesale from the stored nodes: a maintenance
	// write (beginMaintenanceWrite), so every write-behind commit
	// acknowledged before it is applied first and no write runs across it.
	lifecycle, err := b.beginMaintenanceWrite(ctx, nil)
	if err != nil {
		return err
	}
	defer lifecycle.finish()
	// The index is cleared and refilled below: until that finishes no
	// constraint's index may be trusted to be complete.
	b.temporalIndexReady.Store(false)
	b.resetTemporalIndexCompleteness()
	// A failed rebuild must not leave a current-format marker that a later
	// clean shutdown could certify over partially cleared/refilled indexes.
	if err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		return txn.Delete(temporalIndexFormatKey)
	}); err != nil {
		return err
	}
	if err := b.clearBadgerPrefix(ctx, prefixTemporalIndex); err != nil {
		return err
	}
	if err := b.clearBadgerPrefix(ctx, prefixTemporalHead); err != nil {
		return err
	}
	asOf := time.Now().UTC()
	databases, err := b.temporalDatabases(ctx)
	if err != nil {
		return err
	}
	for _, database := range databases {
		step := BeginStartStep(b.log, "rebuilding the temporal indexes", nil, "database", database.namespace)
		err := b.rebuildTemporalDatabase(ctx, database, asOf)
		step.End()
		if err != nil {
			return err
		}
	}
	// Every node of every temporal constraint is indexed now, in the current
	// key format; the per-schema runtime marks are superseded.
	if err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		return txn.Set(temporalIndexFormatKey, temporalIndexFormatCurrent)
	}); err != nil {
		return err
	}
	b.resetTemporalIndexCompleteness()
	b.temporalIndexReady.Store(true)
	return nil
}

// temporalIndexFormatKey records the key format of the stored temporal
// history index. Format 4 adds canonical list tokens to format 2's stable scalar
// digests and makes equal composite/list-bearing keys share one whole-key hash.
// Older list histories/current pointers must be rebuilt before trust, including
// after a clean shutdown. Pure-scalar hash bytes are unchanged.
var (
	temporalIndexFormatKey     = []byte{prefixMVCCMeta, prefixMVCCMetaTemporalIndexFormat}
	temporalIndexFormatCurrent = []byte{4}
)

// temporalIndexFormatIsCurrent reports whether the stored temporal index was
// built in the current key format.
func (b *BadgerEngine) temporalIndexFormatIsCurrent() (bool, error) {
	current := false
	err := b.withView(func(txn *badger.Txn) error {
		item, err := txn.Get(temporalIndexFormatKey)
		if err == badger.ErrKeyNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(v []byte) error {
			current = bytes.Equal(v, temporalIndexFormatCurrent)
			return nil
		})
	})
	return current, err
}

// resetTemporalIndexCompleteness drops the runtime completeness marks of
// every loaded schema.
func (b *BadgerEngine) resetTemporalIndexCompleteness() {
	b.schemasMu.RLock()
	schemas := make([]*SchemaManager, 0, len(b.schemas))
	for _, sm := range b.schemas {
		schemas = append(schemas, sm)
	}
	b.schemasMu.RUnlock()
	for _, sm := range schemas {
		sm.mu.Lock()
		sm.temporalIndexCompleteKeys = nil
		sm.temporalIndexIncompleteKeys = nil
		sm.mu.Unlock()
	}
}

type temporalPruneCandidate struct {
	id    NodeID
	start time.Time
	end   time.Time
}

type temporalPruneGroup struct {
	key        interface{}
	candidates []temporalPruneCandidate
}

// PruneTemporalHistory removes older closed temporal versions according to opts.
func (b *BadgerEngine) PruneTemporalHistory(ctx context.Context, opts TemporalPruneOptions) (int64, error) {
	if err := b.ensureOpen(false); err != nil {
		return 0, err
	}
	if opts.MaxVersionsPerKey <= 0 && opts.MinRetentionAge <= 0 {
		return 0, nil
	}
	now := time.Now().UTC()
	groups := make(map[string][]*temporalPruneGroup)
	err := StreamStoredNodes(ctx, b, StreamNodesOptions{WithEmbeddings: true}, func(node *Node) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if node == nil {
			return nil
		}
		namespace, _, ok := ParseDatabasePrefix(string(node.ID))
		if !ok {
			return nil
		}
		schema := b.GetSchemaForNamespace(namespace)
		constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, node.Labels)
		if discoveryErr != nil {
			return discoveryErr
		}
		for _, constraint := range constraints {
			keyValue, start, end, hasEnd, ok := temporalNodeState(node, constraint)
			if !ok || !hasEnd {
				continue
			}
			target := temporalRefreshTarget{
				constraint: constraint,
				desc:       makeTemporalDescriptor(namespace, constraint, keyValue),
				keyValue:   keyValue,
			}
			bucket := temporalTargetMapKey(target)
			var group *temporalPruneGroup
			for _, existing := range groups[bucket] {
				if temporalKeyValuesEqual(constraint, existing.key, keyValue) {
					group = existing
					break
				}
			}
			if group == nil {
				group = &temporalPruneGroup{key: keyValue}
				groups[bucket] = append(groups[bucket], group)
			}
			group.candidates = append(group.candidates, temporalPruneCandidate{
				id:    node.ID,
				start: start,
				end:   end,
			})
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	cutoff := time.Time{}
	if opts.MinRetentionAge > 0 {
		cutoff = now.Add(-opts.MinRetentionAge)
	}
	deleteIDs := make(map[NodeID]struct{})
	for _, bucket := range groups {
		for _, group := range bucket {
			candidates := group.candidates
			sort.Slice(candidates, func(i, j int) bool {
				return candidates[i].start.After(candidates[j].start)
			})
			keptClosed := 0
			for _, candidate := range candidates {
				if !cutoff.IsZero() && candidate.end.After(cutoff) {
					continue
				}
				if opts.MaxVersionsPerKey > 0 && keptClosed < opts.MaxVersionsPerKey {
					keptClosed++
					continue
				}
				deleteIDs[candidate.id] = struct{}{}
			}
		}
	}
	var deleted int64
	for nodeID := range deleteIDs {
		if err := ctx.Err(); err != nil {
			return deleted, err
		}
		if err := b.DeleteNode(ctx, nodeID); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

func (tx *BadgerTransaction) bufferTemporalIndexWrites(ctx context.Context) (map[string]temporalRefreshTarget, error) {
	targets := make(map[string]temporalRefreshTarget)
	for _, op := range tx.operations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch op.Type {
		case OpCreateNode:
			if op.Node == nil {
				continue
			}
			dbName, _, ok := ParseDatabasePrefix(string(op.Node.ID))
			if !ok {
				continue
			}
			schema := tx.engine.GetSchemaForNamespace(dbName)
			constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, op.Node.Labels)
			if discoveryErr != nil {
				return nil, discoveryErr
			}
			for _, c := range constraints {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				target, start, ok := temporalTargetForNode(dbName, op.Node, c)
				if !ok {
					continue
				}
				tx.bufferSet(temporalHistoryKey(target.desc, start, op.Node.ID), []byte{})
				mergeTemporalTargets(targets, target)
			}
		case OpUpdateNode:
			if op.OldNode != nil {
				dbName, _, ok := ParseDatabasePrefix(string(op.OldNode.ID))
				if ok {
					schema := tx.engine.GetSchemaForNamespace(dbName)
					constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, op.OldNode.Labels)
					if discoveryErr != nil {
						return nil, discoveryErr
					}
					for _, c := range constraints {
						if err := ctx.Err(); err != nil {
							return nil, err
						}
						target, start, ok := temporalTargetForNode(dbName, op.OldNode, c)
						if !ok {
							continue
						}
						tx.bufferDelete(temporalHistoryKey(target.desc, start, op.OldNode.ID))
						mergeTemporalTargets(targets, target)
					}
				}
			}
			if op.Node != nil {
				dbName, _, ok := ParseDatabasePrefix(string(op.Node.ID))
				if ok {
					schema := tx.engine.GetSchemaForNamespace(dbName)
					constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, op.Node.Labels)
					if discoveryErr != nil {
						return nil, discoveryErr
					}
					for _, c := range constraints {
						if err := ctx.Err(); err != nil {
							return nil, err
						}
						target, start, ok := temporalTargetForNode(dbName, op.Node, c)
						if !ok {
							continue
						}
						tx.bufferSet(temporalHistoryKey(target.desc, start, op.Node.ID), []byte{})
						mergeTemporalTargets(targets, target)
					}
				}
			}
		case OpDeleteNode:
			if op.OldNode == nil {
				continue
			}
			dbName, _, ok := ParseDatabasePrefix(string(op.OldNode.ID))
			if !ok {
				continue
			}
			schema := tx.engine.GetSchemaForNamespace(dbName)
			constraints, discoveryErr := temporalConstraintsForLabels(ctx, schema, op.OldNode.Labels)
			if discoveryErr != nil {
				return nil, discoveryErr
			}
			for _, c := range constraints {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				target, start, ok := temporalTargetForNode(dbName, op.OldNode, c)
				if !ok {
					continue
				}
				tx.bufferDelete(temporalHistoryKey(target.desc, start, op.OldNode.ID))
				mergeTemporalTargets(targets, target)
			}
		}
	}
	return targets, nil
}

// temporalPointerState keeps direct transaction reads and commit-overlay reads
// explicit while both publish through the same target and batch-writer owner.
type temporalPointerState struct {
	readTxn *badger.Txn
	at      time.Time
	pending map[NodeID]*Node
	deleted map[NodeID]struct{}
}

// refreshTemporalCurrentPointers recomputes the current-version pointer of
// every temporal key the commit touched, writing through the commit writer w
// (see Commit); each pointer is its own unit.
func (b *BadgerEngine) refreshTemporalCurrentPointers(ctx context.Context, w *batchWriter, targets map[string]temporalRefreshTarget, state temporalPointerState) error {
	if len(targets) == 0 {
		return nil
	}
	now := state.at
	if now.IsZero() {
		now = time.Now().UTC()
	}
	publish := func(target temporalRefreshTarget, id NodeID) error {
		currentKey := temporalCurrentKey(target.desc)
		return w.write(ctx, func(txn *badger.Txn) error {
			if id == "" {
				err := txn.Delete(currentKey)
				if err == badger.ErrKeyNotFound {
					return nil
				}
				return err
			}
			return txn.Set(currentKey, []byte(id))
		})
	}
	// The direct operation already holds its transaction and target map. Keep
	// each result on the stack instead of allocating commit-overlay maps.
	if state.readTxn != nil {
		for _, target := range targets {
			if err := ctx.Err(); err != nil {
				return err
			}
			node, _, err := b.visitTemporalHistoryNodeInTxn(state.readTxn, target, temporalHistorySelection{ctx: ctx, at: now})
			if err != nil {
				return err
			}
			var id NodeID
			if node != nil {
				id = node.ID
			}
			if err := publish(target, id); err != nil {
				return err
			}
		}
		return nil
	}
	exclude := make(map[NodeID]struct{}, util.SafePreallocSum(len(state.deleted), len(state.pending)))
	for nodeID := range state.deleted {
		exclude[nodeID] = struct{}{}
	}
	for nodeID := range state.pending {
		exclude[nodeID] = struct{}{}
	}

	// The current pending version of each target: one pass over the pending
	// nodes, keyed like the targets, instead of a pass per target (which made
	// a commit of n temporal nodes O(n^2)).
	type pendingCurrent struct {
		id    NodeID
		start time.Time
	}
	bestPending := make(map[string]pendingCurrent)
	for _, node := range state.pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		if node == nil {
			continue
		}
		namespace, _, ok := ParseDatabasePrefix(string(node.ID))
		if !ok {
			continue
		}
		constraints, discoveryErr := temporalConstraintsForLabels(ctx, b.GetSchemaForNamespace(namespace), node.Labels)
		if discoveryErr != nil {
			return discoveryErr
		}
		for _, c := range constraints {
			target, _, ok := temporalTargetForNode(namespace, node, c)
			if !ok {
				continue
			}
			key := temporalTargetMapKey(target)
			if _, wanted := targets[key]; !wanted {
				continue
			}
			_, start, end, hasEnd, ok := temporalNodeState(node, c)
			if !ok || (!start.IsZero() && now.Before(start)) || (hasEnd && !now.Before(end)) {
				continue
			}
			if best, seen := bestPending[key]; !seen || start.After(best.start) {
				bestPending[key] = pendingCurrent{id: node.ID, start: start}
			}
		}
	}

	// The current committed version of each target the transaction has no
	// current pending version for. The transaction's own nodes are excluded,
	// so this reads committed history only, through one read-only view: an
	// iterator on the commit's write batch would sort all of its pending
	// writes for every target.
	current := make(map[string]NodeID, len(targets))
	for key, p := range bestPending {
		current[key] = p.id
	}
	if len(current) < len(targets) {
		read := func(txn *badger.Txn) error {
			for key, target := range targets {
				if _, done := current[key]; done {
					continue
				}
				node, _, err := b.visitTemporalHistoryNodeInTxn(txn, target, temporalHistorySelection{ctx: ctx, at: now, exclude: exclude})
				if err != nil {
					return err
				}
				if node != nil {
					current[key] = node.ID
				}
			}
			return nil
		}
		if err := b.withView(read); err != nil {
			return err
		}
	}

	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := publish(target, current[temporalTargetMapKey(target)]); err != nil {
			return err
		}
	}
	return nil
}
