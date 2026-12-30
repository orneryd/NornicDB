package storage

import (
	"errors"
	"fmt"
	"strings"
	"testing"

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
	_, err := b.readStore(b.work.Context(), []loadedSchema{{namespace: namespace, schema: sm}}, storeReaders())
	return err
}
