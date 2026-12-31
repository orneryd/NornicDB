package storage

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
)

type packedEdgeRow struct {
	number uint64
	id     EdgeID
	record []byte
}

// PackedEdgeWindow keeps compact records under a single committed snapshot.
// It materializes each source on demand. Use the window from one goroutine and
// close it when the traversal ends.
type PackedEdgeWindow struct {
	outgoing     bool
	owner        *BadgerEngine
	view         *badgerReadView
	scope        *NamespacedEngine
	rows         map[uint64][]packedEdgeRow
	scan         projectedNodeDecoder
	propertyMaps borrowedPropertyMaps
}

// borrowedPropertyMaps retains only small map containers across a borrowing window. The
// decoder admits small property bodies, and at most 1024 maps can be
// outstanding even when one source has a large number of neighbors.
type borrowedPropertyMaps struct {
	maps []map[string]any
	used int
}

func (p *borrowedPropertyMaps) take(size int) map[string]any {
	const maxMaps = 1024
	if p.used == maxMaps {
		return nil
	}
	if p.used == len(p.maps) {
		p.maps = append(p.maps, make(map[string]any, size))
	}
	properties := p.maps[p.used]
	p.used++
	return properties
}

func (p *borrowedPropertyMaps) reset() {
	for _, properties := range p.maps[:p.used] {
		clear(properties)
	}
	p.used = 0
}

// ReusePropertyMaps starts a borrowing window. The property maps returned by
// subsequent Source calls are valid only until the next ReusePropertyMaps or
// Close. Call it after all consumers of the previous window have finished.
// Only callers that never expose or retain those maps may opt in.
func (r *PackedEdgeWindow) ReusePropertyMaps() {
	r.propertyMaps.reset()
	r.scan.borrowedMaps = &r.propertyMaps
}

// OpenPackedEdgeWindow tries to read one dense type into bounded compact
// postings. Nil selects ordinary adjacency. The caller owns Close and must
// discard the window if its statement's graph revision changes.
func OpenPackedEdgeWindow(ctx context.Context, engine Engine, request AdjacentEdgeRead, budget int64) (*PackedEdgeWindow, error) {
	var scope *NamespacedEngine
	for {
		switch owner := engine.(type) {
		case *NamespacedEngine:
			if scope != nil {
				return nil, nil
			}
			scope, engine = owner, owner.inner
		case *WALEngine:
			engine = owner.engine
		case *BadgerEngine:
			if scope == nil {
				return nil, nil
			}
			return owner.openPackedEdgeWindow(ctx, scope, request, budget)
		default:
			engine = adjacencyWindowInner(engine)
			if engine == nil {
				return nil, nil
			}
		}
	}
}

func (b *BadgerEngine) openPackedEdgeWindow(ctx context.Context, scope *NamespacedEngine, request AdjacentEdgeRead, budget int64) (*PackedEdgeWindow, error) {
	if b.visibilityFiltered() || b.checksIndexTombstones(visibleRead) || budget <= 0 || len(request.Types) != 1 ||
		request.Node != "" || request.Other != "" || request.Headers || request.ProbeFirst || request.ReadPolicy != SnapshotEdgeMatch ||
		(request.Direction != AdjacentIncoming && request.Direction != AdjacentOutgoing) {
		return nil, nil
	}
	var busy bool
	namespace := strings.TrimSuffix(scope.nodeScope(), ":")
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) { busy = w != nil }, readViewOptions{scope: namespace})
	if err != nil {
		return nil, err
	}
	if busy {
		view.Close()
		return nil, nil
	}
	r := &PackedEdgeWindow{
		owner: b, view: view, scope: scope, rows: make(map[uint64][]packedEdgeRow),
		outgoing: request.Direction == AdjacentOutgoing,
		scan:     projectedNodeDecoder{b: b, txn: view.txn, namespace: namespace, bindings: make(map[uint64]projectedProperty)},
	}
	var complete bool
	err = recoverBadgerClosedPanic(func() error {
		prefix := edgeKey(EdgeID(scope.nodeScope()))
		it := view.txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		var buffer []byte
		for it.Rewind(); it.Valid(); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			item := it.Item()
			key := item.Key()
			if len(key) <= 1 {
				continue
			}
			if err := item.Value(func(record []byte) error {
				matched, known := adjacencyEntryTypeMatches(record, request.Types)
				if known && !matched {
					return nil
				}
				var header Edge
				start, end, _, err := decodeEdgeCompactHeaderInto(record, edgeFormatCompactV2, &header)
				if err != nil {
					// The primary scan is speculative. The ordinary index
					// owns errors for bodies the query actually visits.
					return ErrIterationStopped
				}
				if header.Type != request.Types[0] {
					return nil
				}
				id := EdgeID(key[1:])
				number, ok := b.idDict.lookupEdgeNumID(id)
				if !ok {
					return nil
				}
				const block = 256 << 10
				need := len(record)
				if cap(buffer)-len(buffer) < need {
					chunk := max(need, block)
					budget -= int64(chunk)
					if budget < 0 {
						return ErrIterationStopped
					}
					buffer = make([]byte, 0, chunk)
				}
				// Charge the row and its ID as well as the block above,
				// leaving room for spare slice capacity and the source map.
				budget -= int64(96 + len(id))
				if budget < 0 {
					return ErrIterationStopped
				}
				offset := len(buffer)
				buffer = append(buffer, record...)
				source := start
				if !r.outgoing {
					source = end
				}
				r.rows[source] = append(r.rows[source], packedEdgeRow{number: number, id: id, record: buffer[offset:len(buffer):len(buffer)]})
				return nil
			}); err != nil {
				return err
			}
		}
		complete = true
		return nil
	})
	if !complete {
		r.Close()
		if errors.Is(err, ErrIterationStopped) {
			return nil, nil
		}
		return nil, err
	}
	for _, rows := range r.rows {
		if err := ctx.Err(); err != nil {
			r.Close()
			return nil, err
		}
		slices.SortFunc(rows, func(a, b packedEdgeRow) int {
			return cmp.Compare(a.number, b.number)
		})
	}
	return r, nil
}

// Available reports whether relationship visibility still permits this read.
// The traversal checks this before and after each window, along with the
// graph revision that admitted the pinned source.
func (r *PackedEdgeWindow) Available() bool {
	return r.view != nil && !r.owner.visibilityFiltered() && !r.owner.checksIndexTombstones(visibleRead)
}

// Source decodes the packed records for one source. Records stay in the
// captured read view so property and endpoint tokens resolve together.
func (r *PackedEdgeWindow) Source(ctx context.Context, id NodeID) ([]*Edge, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.view == nil {
		return nil, ErrStorageClosed
	}
	physical := r.scope.PrefixNodeID(id)
	number, ok := r.owner.idDict.lookupNodeNumID(physical)
	if !ok {
		return nil, nil
	}
	rows := r.rows[number]
	edges := make([]*Edge, 0, len(rows))
	err := recoverBadgerClosedPanic(func() error {
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			edge, err := r.owner.decodeEdgeBodyWithID(r.view.txn, r.scan.namespace, row.record, row.id, compactEdgeProjection{AnyEndpoints: true, propertyScan: &r.scan})
			if err != nil {
				return err
			}
			if edge != nil && attachedAt(edge, physical, r.outgoing) && r.scope.hasEdgePrefix(edge.ID) {
				edges = append(edges, r.scope.toUserEdge(edge, edge))
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return edges, nil
}

// Close releases the read view and all retained records.
func (r *PackedEdgeWindow) Close() {
	if r.view != nil {
		r.view.Close()
		r.view = nil
		r.rows = nil
		r.propertyMaps.reset()
		r.propertyMaps = borrowedPropertyMaps{}
		r.scan = projectedNodeDecoder{}
	}
}
