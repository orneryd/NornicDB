package storage

import (
	"context"
	"reflect"
)

// ReadAdjacencyWindow returns a prefix of ids in input order, bounded by the
// retained edge bytes. An oversized first source is returned on its own. A
// nil window means the engine needs its ordinary single-source read path.
func ReadAdjacencyWindow(ctx context.Context, engine Engine, request AdjacentEdgeRead, ids []NodeID, budget int64) ([][]*Edge, error) {
	return readAdjacencyWindow(ctx, engine, request, ids, budget, nil)
}

// projection is the view immediately outside engine. Carry it down to the
// native reader so freshly decoded edges can be converted in place.
func readAdjacencyWindow(ctx context.Context, engine Engine, request AdjacentEdgeRead, ids []NodeID, budget int64, projection *NamespacedEngine) ([][]*Edge, error) {
	switch owner := engine.(type) {
	case *NamespacedEngine:
		edges, err := readAdjacencyWindow(ctx, owner.inner, request, qualifiedNodeIDs(owner.scope, ids), budget, owner)
		if err != nil || edges == nil || projection == nil {
			return edges, err
		}
		for i := range edges {
			edges[i], err = projection.toUserEdgesInNamespace(ctx, edges[i], false, false)
			if err != nil {
				return nil, err
			}
		}
		return edges, nil
	case *WALEngine:
		return readAdjacencyWindow(ctx, owner.engine, request, ids, budget, projection)
	case *BadgerEngine:
		return owner.readAdjacencyWindow(ctx, request, ids, budget, projection)
	default:
		inner := adjacencyWindowInner(engine)
		if inner == nil {
			return nil, nil
		}
		return readAdjacencyWindow(ctx, inner, request, ids, budget, projection)
	}
}

// A wrapper must expressly own native adjacency reads. An embedded forwarding
// method cannot authorize a read that skips its outer policy.
func adjacencyWindowInner(engine Engine) Engine {
	wrapper, ok := engine.(interface {
		AdjacencyWindowOwner() Engine
		EngineUnwrapper
	})
	if !ok || reflect.ValueOf(engine).Kind() != reflect.Pointer || wrapper.AdjacencyWindowOwner() != engine {
		return nil
	}
	inner := wrapper.GetInnerEngine()
	if inner == engine {
		return nil
	}
	return inner
}

func (b *BadgerEngine) readAdjacencyWindow(ctx context.Context, request AdjacentEdgeRead, ids []NodeID, budget int64, projection *NamespacedEngine) (results [][]*Edge, err error) {
	if len(ids) == 0 || budget <= 0 || request.Node != "" || request.Other != "" || request.ProbeFirst || (request.Headers && b.visibilityFiltered()) ||
		request.ReadPolicy != SnapshotEdgeMatch || (request.Direction != AdjacentOutgoing && request.Direction != AdjacentIncoming) {
		return nil, nil
	}
	scope := namespaceForNodeID(ids[0])
	for _, id := range ids {
		if id == "" || namespaceForNodeID(id) != scope {
			return nil, nil
		}
	}

	adjGen, edgeGen := b.adjCacheGen.current(), b.edgeCacheGen.current()
	// Pending writes require per-source overlay capture in the ordinary owner.
	busy := false
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
		busy = w != nil
	}, readViewOptions{scope: scope})
	if err != nil {
		return nil, err
	}
	defer view.Close()
	if busy {
		return nil, nil
	}

	family := prefixIncomingIndex
	outgoing := request.Direction == AdjacentOutgoing
	if outgoing {
		family = prefixOutgoingIndex
	}
	err = recoverBadgerClosedPanic(func() error {
		cursor := view.txn.NewIterator(badgerPrefixIteratorOptions([]byte{family}))
		defer cursor.Close()
		properties := projectedNodeDecoder{b: b, txn: view.txn, namespace: scope, bindings: make(map[uint64]projectedProperty)}
		reader := nativeAdjacencyReader{
			engine: b, visibility: visibleRead, view: view, adjGen: adjGen, edgeGen: edgeGen,
			adjacencyCursor: cursor, propertyScan: &properties, namespace: projection,
		}
		side := &reader.in
		if outgoing {
			side = &reader.out
		}
		results = make([][]*Edge, 0, len(ids))
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			request.Node = id
			reader.request = request
			*side = adjacencyDirection{}
			reader.physicalBytes = 0
			edges, err := reader.read(ctx, outgoing)
			if err != nil {
				return err
			}
			if projection != nil {
				budget -= reader.physicalBytes
			} else {
				for _, edge := range edges {
					budget -= EstimateEdgeReadCacheBytes(edge)
				}
			}
			if budget < 0 && len(results) != 0 {
				break
			}
			results = append(results, edges)
			if budget < 0 {
				break
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// A suppression can become visible while the window is being read. Let
	// the ordinary path apply the current policy before any headers escape.
	if request.Headers && b.visibilityFiltered() {
		return nil, nil
	}
	return results, nil
}
