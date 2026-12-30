package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// The passes over the store that readStore replaced, as they were (88a3ec7020). The
// reading has to find what they found (TestStoreReadingFindsWhatThePassesFound).

func (b *BadgerEngine) referenceUniqueValues(namespace string, sm *SchemaManager) error {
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

func (b *BadgerEngine) referenceCounts() (nodes, edges storedCounts, err error) {
	var nodeCount, edgeCount int64
	namespaceNodeCounts := make(map[string]int64)
	namespaceEdgeCounts := make(map[string]int64)

	// A loader: it reads past a restore's hold (viewHeld).
	err = b.db.viewHeld(func(txn *badger.Txn) error {
		// Count nodes
		nodePrefix := []byte{prefixNode}
		nodeIt := txn.NewIterator(badgerPrefixIteratorOptions(nodePrefix))
		defer nodeIt.Close()

		for nodeIt.Seek(nodePrefix); nodeIt.ValidForPrefix(nodePrefix); nodeIt.Next() {
			nodeCount++
			key := nodeIt.Item().Key()
			if len(key) <= 1 {
				continue
			}
			if ns, ok := namespacePrefixFromID(string(key[1:])); ok {
				namespaceNodeCounts[ns]++
			}
		}

		// Count edges
		edgePrefix := []byte{prefixEdge}
		edgeIt := txn.NewIterator(badgerPrefixIteratorOptions(edgePrefix))
		defer edgeIt.Close()

		for edgeIt.Seek(edgePrefix); edgeIt.ValidForPrefix(edgePrefix); edgeIt.Next() {
			edgeCount++
			key := edgeIt.Item().Key()
			if len(key) <= 1 {
				continue
			}
			if ns, ok := namespacePrefixFromID(string(key[1:])); ok {
				namespaceEdgeCounts[ns]++
			}
		}

		return nil
	})

	return storedCounts{nodeCount, namespaceNodeCounts}, storedCounts{edgeCount, namespaceEdgeCounts}, err
}

func (b *BadgerEngine) referenceVersions(namespace string) (uint64, int64, error) {
	if namespace == "" {
		return 0, 0, nil
	}
	namespacePrefix := []byte(namespace + ":")
	var maxSeq uint64
	var maxTS int64

	track := func(version MVCCVersion) {
		if version.CommitSequence > maxSeq {
			maxSeq = version.CommitSequence
		}
		if ts := version.CommitTimestamp.UTC().UnixNano(); ts > maxTS {
			maxTS = ts
		}
	}

	err := b.withView(func(txn *badger.Txn) error {
		for _, prefix := range []byte{prefixNode, prefixEdge} {
			// Seek to this namespace so a first write never walks other
			// databases' primary keys while recovering its MVCC floors.
			scanPrefix := append([]byte{prefix}, namespacePrefix...)
			it := txn.NewIterator(badgerPrefixIteratorOptions(scanPrefix))
			for it.Seek(scanPrefix); it.ValidForPrefix(scanPrefix); it.Next() {
				key := it.Item().Key()
				if prefix == prefixNode {
					head, err := b.loadNodeMVCCHeadInTxn(txn, NodeID(string(key[1:])))
					if errors.Is(err, ErrNotFound) {
						continue
					}
					if err != nil {
						it.Close()
						return err
					}
					track(head.Version)
					track(head.FloorVersion)
					continue
				}
				head, err := b.loadEdgeMVCCHeadInTxn(txn, EdgeID(string(key[1:])))
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					it.Close()
					return err
				}
				track(head.Version)
				track(head.FloorVersion)
			}
			it.Close()
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return maxSeq, maxTS, nil
}

// referenceRelationshipIndex reads one relationship type through its index, in the order
// of the numbers, and decodes every relationship whole.
func (b *BadgerEngine) referenceRelationshipIndex(t testing.TB, key relationshipUniqueIndexKey, properties []string) (*relationshipUniqueIndex, error) {
	t.Helper()
	idx := newRelationshipUniqueIndex(key, properties)
	err := b.db.viewHeld(func(txn *badger.Txn) error {
		it := txn.NewIterator(badgerPrefixIteratorOptions(edgeTypeIndexPrefix(key.relType)))
		defer it.Close()
		var ids []EdgeID
		for it.Rewind(); it.Valid(); it.Next() {
			if number, ok := extractEdgeNumIDFromEdgeTypeKey(it.Item().KeyCopy(nil)); ok {
				if id, ok := b.idDict.lookupEdgeIDByNum(number); ok {
					ids = append(ids, id)
				}
			}
		}
		for _, id := range ids {
			item, err := txn.Get(edgeKey(id))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			require.NoError(t, err)
			var edge *Edge
			if err := item.Value(func(body []byte) error {
				var err error
				edge, err = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(id), body, id)
				return err
			}); err != nil {
				return err
			}
			if strings.HasPrefix(string(id), key.namespace+":") {
				require.NoError(t, idx.replace(t.Context(), id, nil, edge))
			}
		}
		return nil
	})
	return idx, err
}

// rebuildUniqueConstraintValues fills the indexes of one schema by the reading of the store.
func (b *BadgerEngine) rebuildUniqueConstraintValues(namespace string, sm *SchemaManager) error {
	_, err := b.readStore(b.work.Context(), []loadedSchema{{namespace: namespace, schema: sm}}, storeReaders(), storeChecks{})
	return err
}

// referenceLabelCounts counts the labels of the nodes as an opening after a kill did.
func (b *BadgerEngine) referenceLabelCounts(t testing.TB) map[string]int64 {
	t.Helper()
	counts := make(map[string]int64)
	require.NoError(t, b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{prefixNode}))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			nodeID := NodeID(it.Item().KeyCopy(nil)[1:])
			namespace, _, ok := ParseDatabasePrefix(string(nodeID))
			if !ok {
				continue
			}
			if err := it.Item().Value(func(body []byte) error {
				labels, err := decodeStoredNodeLabels(body)
				for _, label := range uniqueLabels(labels) {
					counts[namespace+"\x00"+label]++
				}
				return err
			}); err != nil {
				return err
			}
		}
		return nil
	}))
	return counts
}

// referenceTypeCounts counts the relationships as an opening after a kill did.
func (b *BadgerEngine) referenceTypeCounts(t testing.TB) *edgeTypeCountSnapshot {
	t.Helper()
	counts := newEdgeTypeCountSnapshot()
	require.NoError(t, b.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{prefixEdge}))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			id := EdgeID(it.Item().KeyCopy(nil)[1:])
			namespace, _, ok := ParseDatabasePrefix(string(id))
			if !ok {
				continue
			}
			if err := it.Item().Value(func(body []byte) error {
				edge, err := b.decodeEdgeBodyWithID(txn, namespace, body, id)
				if err != nil || edge.Type == "" {
					return nil // not counted
				}
				counts.types[namespaceEdgeType{namespace: namespace, edgeType: edge.Type}]++
				for _, end := range []struct {
					id     NodeID
					counts map[namespaceEdgeTypeLabel]int64
				}{{edge.StartNode, counts.startLabels}, {edge.EndNode, counts.endLabels}} {
					labels, err := b.readNodeLabelsIfPresentInTxn(txn, end.id)
					if err != nil {
						return err
					}
					for _, label := range uniqueLabels(labels) {
						end.counts[namespaceEdgeTypeLabel{namespace: namespace, label: label, edgeType: edge.Type}]++
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}))
	return counts
}

// referenceRebuildHeads does what every start after a kill did: it takes all heads away,
// writes one for everything that has version records, that of the newest one, and gives
// everything stored that then has none, or a deleted one, a new version.
func (b *BadgerEngine) referenceRebuildHeads(t testing.TB) error {
	t.Helper()
	ctx := context.Background()
	for kind := range headKinds {
		if err := b.clearBadgerPrefix(ctx, kind.heads()); err != nil {
			return err
		}
	}
	type rebuilt struct {
		id   string
		head MVCCHead
	}
	for kind := range headKinds {
		var heads []rebuilt
		if err := b.db.View(func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{kind.records()}))
			defer it.Close()
			for it.Rewind(); it.Valid(); it.Next() {
				key := it.Item().KeyCopy(nil)
				id, known, err := kind.recordID(b, key)
				if err != nil {
					return err
				}
				if !known {
					continue
				}
				version, err := extractMVCCVersionFromKey(key)
				if err != nil {
					return err
				}
				record, err := kind.newest(b, txn, id, false, key)
				if err != nil {
					return err
				}
				if n := len(heads); n > 0 && heads[n-1].id == id {
					heads[n-1].head.Version, heads[n-1].head.Tombstoned = version, record.deleted
					continue
				}
				heads = append(heads, rebuilt{id, MVCCHead{Version: version, Tombstoned: record.deleted, FloorVersion: version}})
			}
			return nil
		}); err != nil {
			return err
		}
		write := func(id string, head MVCCHead) error {
			return b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
				key, err := kind.headKey(b, txn, id)
				if err != nil {
					return err
				}
				encoded, err := encodeMVCCHead(head)
				if err != nil {
					return err
				}
				return txn.Set(key, encoded)
			})
		}
		written := make(map[string]MVCCHead)
		for _, rebuilt := range heads {
			if err := write(rebuilt.id, rebuilt.head); err != nil {
				return err
			}
			written[rebuilt.id] = rebuilt.head
		}
		type stored struct {
			id string
			at time.Time
		}
		var bodies []stored
		if err := b.db.View(func(txn *badger.Txn) error {
			it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{kind.bodies()}))
			defer it.Close()
			for it.Rewind(); it.Valid(); it.Next() {
				id := string(it.Item().KeyCopy(nil)[1:])
				at, err := kind.lastChanged(b, txn, id, it.Item())
				if err != nil {
					return err
				}
				if at.IsZero() {
					at = time.Now()
				}
				bodies = append(bodies, stored{id, at})
			}
			return nil
		}); err != nil {
			return err
		}
		for _, body := range bodies {
			head, some := written[body.id]
			if some && !head.Tombstoned {
				continue
			}
			if err := b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
				version, err := b.allocateHistoricalMVCCVersion(ctx, txn, namespaceForNodeID(NodeID(body.id)), body.at)
				if err != nil {
					return err
				}
				next := MVCCHead{Version: version, FloorVersion: head.FloorVersion}
				key, err := kind.headKey(b, txn, body.id)
				if err != nil {
					return err
				}
				encoded, err := encodeMVCCHead(next)
				if err != nil {
					return err
				}
				return txn.Set(key, encoded)
			}); err != nil {
				return err
			}
		}
	}
	return nil
}
