package storage

import (
	"context"
	"github.com/dgraph-io/badger/v4"
)

// ReadNodeForEmbedding returns an owned input and the body revision used for
// conditional writeback. Excluded properties take precedence over included
// properties. An unfiltered claim retains the full-node contract.
func ReadNodeForEmbedding(ctx context.Context, engine Engine, id NodeID, include, exclude []string) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(include) != 0 || len(exclude) != 0 {
		switch e := engine.(type) {
		case *BadgerEngine:
			return e.readEmbeddingInput(ctx, id, include, exclude)
		case *MemoryEngine:
			return e.readEmbeddingInput(ctx, id, include, exclude)
		case *WALEngine:
			return ReadNodeForEmbedding(ctx, e.engine, id, include, exclude)
		case *NamespacedEngine:
			node, err := ReadNodeForEmbedding(ctx, e.inner, e.PrefixNodeID(id), include, exclude)
			if err != nil {
				return nil, err
			}
			return e.toUserNode(node, nodeUserView{owned: true}), nil
		}
	}
	node, err := engine.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	node, err = SnapshotNodeForEmbedding(ctx, node)
	if err != nil || node == nil || len(include) == 0 && len(exclude) == 0 {
		return node, err
	}
	return selectedEmbeddingBody(node, embeddingInclude(include), propertyProjectionSet(exclude)), nil
}

// Empty inclusion selects all properties except the explicit exclusions.
func embeddingInclude(keys []string) map[string]struct{} {
	if len(keys) == 0 {
		return nil
	}
	return propertyProjectionSet(keys)
}

func selectedProperty(name string, include, exclude map[string]struct{}) bool {
	if exclude != nil {
		if _, excluded := exclude[name]; excluded {
			return false
		}
	}
	if include == nil {
		return true
	}
	_, included := include[name]
	return included
}

func selectedEmbeddingBody(node *Node, include, exclude map[string]struct{}) *Node {
	src := *node
	src.Properties = nil
	result := copyNodeWithoutEmbeddings(&src)
	result.Properties = make(map[string]any)
	for name, value := range node.Properties {
		if selectedProperty(name, include, exclude) {
			result.Properties[name], _ = ownRetainedValue(value)
		}
	}
	return result
}

func (b *BadgerEngine) readEmbeddingInput(ctx context.Context, id NodeID, keys, omit []string) (*Node, error) {
	include, exclude := embeddingInclude(keys), propertyProjectionSet(omit)
	subset := func(node *Node) *Node { return selectedEmbeddingBody(node, include, exclude) }
	// A visibility predicate may depend on an omitted property. Decide visibility
	// against the complete revision before projecting the caller's result.
	if b.decayEnabled && b.visibilityFiltered() {
		node, err := b.getNodeSnapshot(ctx, id, true)
		if err != nil {
			return nil, err
		}
		return subset(node), nil
	}
	return b.getNodeByID(ctx, id, visibleRead, func(txn *badger.Txn, item *badger.Item) (*Node, error) {
		node, physical, err := b.readPhysicalNodeSelection(txn, item, id, include, exclude, nil, nil, true)
		if err != nil {
			return nil, err
		}
		if !physical {
			err = item.Value(func(data []byte) error {
				var err error
				node, err = b.decodeSelectedNode(txn, namespaceForNodeID(id), data, include, exclude)
				return err
			})
			if err != nil {
				return nil, err
			}
		}
		node, err = b.loadNodeEmbeddingState(embeddingRecordReader{txn: txn}, node, id, false)
		if node != nil {
			node.ChunkEmbeddings = nil
			node.NamedEmbeddings = nil
		}
		return node, err
	}, subset, nodeReadCacheWorkerProjection)
}
