package storage

import (
	"context"
	"reflect"
)

// ReadAdjacencyWindow returns a prefix of ids in input order, bounded by the
// retained edge bytes. An oversized first source is returned on its own. A
// nil window means the engine needs its ordinary single-source read path.
func ReadAdjacencyWindow(ctx context.Context, engine Engine, request AdjacentEdgeRead, ids []NodeID, budget int64) ([][]*Edge, error) {
	switch owner := engine.(type) {
	case *NamespacedEngine:
		edges, err := ReadAdjacencyWindow(ctx, owner.inner, request, qualifiedNodeIDs(owner.scope, ids), budget)
		if err != nil || edges == nil {
			return edges, err
		}
		for i := range edges {
			edges[i], err = owner.toUserEdgesInNamespace(ctx, edges[i], false, false)
			if err != nil {
				return nil, err
			}
		}
		return edges, nil
	case *WALEngine:
		return ReadAdjacencyWindow(ctx, owner.engine, request, ids, budget)
	case *BadgerEngine:
		return owner.readAdjacencyWindow(ctx, request, ids, budget)
	default:
		wrapper, ok := engine.(interface {
			// A policy wrapper must expressly own this route. An embedded
			// forwarding method has no authority to skip a wrapper's reads.
			AdjacencyWindowOwner() Engine
			EngineUnwrapper
		})
		if !ok || reflect.ValueOf(engine).Kind() != reflect.Pointer || wrapper.AdjacencyWindowOwner() != engine {
			return nil, nil
		}
		inner := wrapper.GetInnerEngine()
		if inner == engine {
			return nil, nil
		}
		return ReadAdjacencyWindow(ctx, inner, request, ids, budget)
	}
}

func (b *BadgerEngine) readAdjacencyWindow(ctx context.Context, request AdjacentEdgeRead, ids []NodeID, budget int64) (results [][]*Edge, err error) {
	if len(ids) == 0 || budget <= 0 || request.Node != "" || request.Other != "" || request.Headers || request.ProbeFirst ||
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
		reader := nativeAdjacencyReader{engine: b, visibility: visibleRead, view: view, adjGen: adjGen, edgeGen: edgeGen, adjacencyCursor: cursor}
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
			edges, err := reader.read(ctx, outgoing)
			if err != nil {
				return err
			}
			for _, edge := range edges {
				budget -= EstimateEdgeReadCacheBytes(edge)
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
	return results, nil
}
