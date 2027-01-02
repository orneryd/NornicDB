package storage

import (
	"context"
	"github.com/orneryd/hbdb"
)

// ReadNodeForEmbedding returns an owned input and the body revision used for
// conditional writeback. Excluded properties take precedence over included
// properties. An unfiltered claim retains the full-node contract.
func ReadNodeForEmbedding(ctx context.Context, engine Engine, id NodeID, include, exclude []string) (*Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	filtered := len(include) != 0 || len(exclude) != 0
	switch e := ConcreteEngine(engine).(type) {
	case *BadgerEngine:
		if filtered {
			return e.readEmbeddingInput(ctx, id, include, exclude)
		}
		return e.getNodeSnapshot(ctx, id, true)
	case *MemoryEngine:
		if filtered {
			return e.readEmbeddingInput(ctx, id, include, exclude)
		}
		return e.getNodeSnapshot(ctx, id, true)
	case *WALEngine:
		return ReadNodeForEmbedding(ctx, e.engine, id, include, exclude)
	case *NamespacedEngine:
		node, err := ReadNodeForEmbedding(ctx, e.inner, e.PrefixNodeID(id), include, exclude)
		if err != nil {
			return nil, err
		}
		return e.toUserNode(node, nodeUserView{owned: true}), nil
	}
	node, err := engine.GetNode(ctx, id)
	if err != nil || node == nil {
		return node, err
	}
	if state := node.runtimeState(); state.embeddingOwner != nil && state.embeddingRevision.isZero() {
		// A freshly written cache entry has no physical revision. Let its
		// owner bind that revision, then reacquire the caller-visible view
		// through the decorator, which may filter fields or deny the read.
		if _, err := SnapshotNodeForEmbedding(ctx, node); err != nil {
			return nil, err
		}
		node, err = engine.GetNode(ctx, id)
		if err != nil || node == nil {
			return node, err
		}
		if node.EmbeddingRevision().isZero() {
			return nil, ErrEmbeddingSourceChanged
		}
	}
	if !filtered {
		return copyNode(node), nil
	}
	return selectedEmbeddingBody(node, embeddingInclude(include), propertyProjectionSet(exclude)), nil
}

// EmbeddingInputNow answers whether a node that ReadNodeForEmbedding has read is still what
// is stored, so that it may be sent. That is so if its body has the same version, whatever of
// it is sent: a text, its pieces or its properties. It takes the lookup of one key and reads
// no body. After any committed write the error is ErrEmbeddingSourceChanged, also if engine
// is another store by now, or ErrNotFound. An engine without versions can only say whether
// the node is still there.
//
// A version belongs to its store: one that has been restored can give it to another body.
// Whoever keeps nodes across a restore must drop those of that store.
func EmbeddingInputNow(ctx context.Context, engine Engine, node *Node) error {
	state := node.runtimeState()
	store := state.embeddingOwner
	if store == nil {
		stored, err := engine.GetNode(ctx, node.ID)
		if err == nil && stored == nil {
			return ErrNotFound
		}
		return err
	}
	if now, ok := UnwrapEngine(engine).(*BadgerEngine); ok && now != store {
		return ErrEmbeddingSourceChanged
	}
	same, err := store.embeddingRevisionIsCurrent(ctx, state.embeddingOwnerID, state.embeddingRevision)
	if err == nil && !same {
		return ErrEmbeddingSourceChanged
	}
	return err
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
	result.takeSelectionOfBody(copySelectedEmbeddingProperties(node.Properties, include, exclude), node)
	return result
}

func copySelectedEmbeddingProperties(properties map[string]any, include, exclude map[string]struct{}) map[string]any {
	if properties == nil {
		return nil
	}
	if include != nil {
		result := make(map[string]any, min(len(include), len(properties)))
		for name := range include {
			value, exists := properties[name]
			_, excluded := exclude[name]
			if exists && !excluded {
				result[name], _ = ownRetainedValue(value)
			}
		}
		return result
	}
	result := make(map[string]any)
	for name, value := range properties {
		if selectedProperty(name, include, exclude) {
			result[name], _ = ownRetainedValue(value)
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
		node, err := b.readSelectedEmbeddingState(txn, item, id, include, exclude, nil)
		if node != nil {
			node.ChunkEmbeddings = nil
			node.NamedEmbeddings = nil
		}
		return node, err
	}, subset, nodeReadCacheWorkerProjection)
}

// readSelectedEmbeddingState evaluates the selected properties and the
// authoritative sidecar metadata in one snapshot. Keep named vectors until
// eligibility is settled. Only the worker input read strips them.
func (b *BadgerEngine) readSelectedEmbeddingState(txn *badger.Txn, item *badger.Item, id NodeID, include, exclude map[string]struct{}, resolver *projectedTokenResolver) (*Node, error) {
	node, err := b.readSelectedNodeBody(txn, item, id, include, exclude, resolver)
	if err != nil {
		return nil, err
	}
	return b.loadNodeEmbeddingState(embeddingRecordReader{txn: txn}, node, id, false)
}

// readSelectedNodeBody decodes selected fields in the pinned item. Projected
// stores can read their ranges directly; ordinary bodies skip unselected values.
func (b *BadgerEngine) readSelectedNodeBody(txn *badger.Txn, item *badger.Item, id NodeID, include, exclude map[string]struct{}, resolver *projectedTokenResolver) (*Node, error) {
	var node *Node
	var physical bool
	var err error
	if include != nil || exclude != nil {
		node, physical, err = b.readPhysicalNodeSelection(txn, item, id, include, exclude, nil, resolver, true)
	}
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
	return node, nil
}
