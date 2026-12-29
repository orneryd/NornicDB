package storage

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// EdgeTypeStreamer is an optional extension interface for visiting the
// relationships of one type one at a time, without first materializing them
// into a slice. It is the edge counterpart of ProjectedLabelNodeReader.
//
// Engines that wrap another engine forward the stream (merging their own
// pending state, e.g. AsyncEngine's unflushed writes, or filtering to their
// database, e.g. NamespacedEngine). The callback must treat the edge as
// read-only; returning an error stops the stream and that error is returned.
//
// Example:
//
//	err := storage.StreamEdgesByType(ctx, engine, "KNOWS", func(e *storage.Edge) error {
//		counts[e.StartNode]++
//		return nil
//	})
type EdgeTypeStreamer interface {
	StreamEdgesByType(ctx context.Context, edgeType string, visit func(*Edge) error) error
}

// ScopedEdgeTypeStreamer is EdgeTypeStreamer within one database. The edge
// type index is shared by every database on the server, so an unscoped stream
// decodes the type's edges of all databases; a scoped stream skips another
// database's index entries before reading their edge records. scope is the
// database's ID prefix ("db:"); "" streams every database.
//
// Like ScopedLabelNodeReader, a wrapper that cannot pass the scope down falls
// back to the unscoped stream, so callers keep filtering by database.
type ScopedEdgeTypeStreamer interface {
	StreamEdgesByTypeInScope(ctx context.Context, scope, edgeType string, visit func(*Edge) error) error
}

// StreamEdgesByType visits every relationship of edgeType visible through
// engine, one at a time.
//
// It uses EdgeTypeStreamer when engine implements it. Otherwise it falls back
// to engine.GetEdgesByType(edgeType) and visits the returned slice: that
// fallback still reads only the one relationship type through the type index,
// never the whole graph (AllEdges), but it holds the type's edges in memory at
// once. Engines on hot paths (Badger, WAL, Async, Namespaced, Composite and the
// transaction wrappers) implement the streaming interface.
func StreamEdgesByType(ctx context.Context, engine Engine, edgeType string, visit func(*Edge) error) error {
	if engine == nil || visit == nil {
		return ErrInvalidData
	}
	if streamer, ok := engine.(EdgeTypeStreamer); ok {
		return streamer.StreamEdgesByType(ctx, edgeType, visit)
	}
	return visitEdgeSlice(ctx, func(edgeType string) ([]*Edge, error) {
		return engine.GetEdgesByType(ctx, edgeType)
	}, edgeType, visit)
}

// streamEdgesByTypeInScope is the scoped stream of an inner engine for the
// wrapping engines: the scoped stream when the inner engine has it, the
// unscoped stream (or GetEdgesByType) otherwise.
func streamEdgesByTypeInScope(ctx context.Context, engine Engine, scope, edgeType string, visit func(*Edge) error) error {
	if engine == nil || visit == nil {
		return ErrInvalidData
	}
	if scoped, ok := engine.(ScopedEdgeTypeStreamer); ok {
		return scoped.StreamEdgesByTypeInScope(ctx, scope, edgeType, visit)
	}
	return StreamEdgesByType(ctx, engine, edgeType, visit)
}

func visitEdgeSlice(ctx context.Context, load func(string) ([]*Edge, error), edgeType string, visit func(*Edge) error) error {
	edges, err := load(edgeType)
	if err != nil {
		return err
	}
	for _, edge := range edges {
		if err := ctx.Err(); err != nil {
			return err
		}
		if edge == nil {
			continue
		}
		if err := visit(edge); err != nil {
			return err
		}
	}
	return nil
}

// edgeIDInScope reports whether id belongs to the database scope ("" is every
// database).
func edgeIDInScope(id EdgeID, scope string) bool {
	return scope == "" || strings.HasPrefix(string(id), scope)
}

// ============================================================================
// BadgerEngine
// ============================================================================

// StreamEdgesByType iterates the edge type index in one read transaction and
// decodes one edge record at a time (EdgeTypeStreamer).
func (b *BadgerEngine) StreamEdgesByType(ctx context.Context, edgeType string, visit func(*Edge) error) error {
	return b.StreamEdgesByTypeInScope(ctx, "", edgeType, visit)
}

// StreamEdgesByTypeInScope is StreamEdgesByType within one database
// (ScopedEdgeTypeStreamer). Index entries of edges outside scope are skipped
// after resolving the edge ID from the in-memory ID dictionary, before their
// records are read or decoded. An empty edgeType streams every edge, matching
// GetEdgesByType("").
func (b *BadgerEngine) StreamEdgesByTypeInScope(ctx context.Context, scope, edgeType string, visit func(*Edge) error) error {
	return b.streamEdgesByTypeInScope(ctx, scope, edgeType, visibleRead, visit)
}

// StreamStoredEdgesByType is StreamEdgesByType for integrity work: it also
// visits the relationships the visibility layer hides (StoredEntityReader).
func (b *BadgerEngine) StreamStoredEdgesByType(ctx context.Context, edgeType string, visit func(*Edge) error) error {
	return b.streamEdgesByTypeInScope(ctx, "", edgeType, storedRead, visit)
}

func (b *BadgerEngine) streamEdgesByTypeInScope(ctx context.Context, scope, edgeType string, v readVisibility, visit func(*Edge) error) error {
	return b.streamEdgesByTypeInScopeWithBodies(ctx, scope, edgeType, v, visit, nil)
}

func (b *BadgerEngine) streamEdgesByTypeInScopeWithBodies(ctx context.Context, scope, edgeType string, v readVisibility, visit func(*Edge) error, body storedEdgeBodyVisitor) error {
	if visit == nil {
		return ErrInvalidData
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurScan)
	if err := b.ensureOpen(false); err != nil {
		return err
	}

	// Write-behind overlay: acknowledged-but-unflushed edges replace or
	// shadow committed rows for their IDs and are visited after the scan.
	// An empty edgeType streams every edge, so it uses the whole-buffer
	// edge overlay. The capture runs inside the read view, so the overlay and
	// the committed rows are one point; the scan body that merges them is
	// shared with the pinned stored snapshot.
	overlay := &capturedEdges{}
	var captureErr error
	capture := func(w *WriteBehindBuffer) {
		if err := overlay.capture(ctx, b, w, v, scope, edgeType); err != nil {
			captureErr = err
		}
	}
	view, err := b.captureReadView(ctx, capture, readViewOptions{scope: scope, scopeKind: readPrefixScope})
	if err != nil {
		return err
	}
	if captureErr != nil {
		view.Close() // the canceled capture retires the scan
		return captureErr
	}
	return b.streamEdgesByTypeInScopeAtView(ctx, view.readAndClose, overlay, scope, edgeType, v, visit, body)
}

// streamEdgesByTypeInScopeAtView is the one capture+merge body of a scoped edge
// type scan: the candidates of one read view, with the write-behind edges
// captured at that same point shadowing their committed rows and visited after
// the scan. streamEdgesByTypeInScopeWithBodies reads the engine's current point;
// the pinned stored snapshot source reads its own, with the same visibility,
// scope and optional body consumer. overlay is the capture taken with this view.
func (b *BadgerEngine) streamEdgesByTypeInScopeAtView(ctx context.Context, read scanRead, overlay *capturedEdges, scope, edgeType string, v readVisibility, visit func(*Edge) error, body storedEdgeBodyVisitor) error {
	nowNanos := DecayScoringTime()
	emit := func(edge *Edge) error {
		if edge == nil || b.filterEntityByDecay(v, edge, nowNanos) {
			return nil
		}
		if len(overlay.touched) > 0 && overlay.touched[edge.ID] {
			return nil // the overlay shadows committed rows for this ID
		}
		return visit(edge)
	}
	err := read(ctx, func(txn *badger.Txn) error {
		if edgeType == "" {
			var offer storedEdgeBodyVisitor
			if body != nil && v == storedRead {
				offer = func(txn *badger.Txn, id EdgeID, data []byte) (bool, error) {
					if overlay.touched[id] {
						return true, nil
					}
					return body(txn, id, data)
				}
			}
			return b.streamAllEdgesInScopeTxnWithBodies(ctx, txn, scope, emit, offer)
		}
		prefix := edgeTypeIndexPrefix(edgeType)
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		checkTombstones := b.checksIndexTombstones(v)
		var point badger.PointReader
		properties := projectedNodeDecoder{b: b, txn: txn, namespace: strings.TrimSuffix(scope, ":"), bindings: make(map[uint64]projectedProperty)}
		for it.Rewind(); it.Valid(); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := it.Item().Key()
			edgeNum, ok := extractEdgeNumIDFromEdgeTypeKey(key)
			if !ok {
				continue
			}
			edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
			if !ok || edgeID == "" || !edgeIDInScope(edgeID, scope) {
				continue
			}
			if checkTombstones && hasIndexTombstone(txn, it.Item().KeyCopy(nil)) {
				continue
			}
			edge, err := b.readEdgeInTxnWithScratch(txn, &point, edgeID, &properties)
			if err != nil {
				return err
			}
			if err := emit(edge); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, e := range overlay.edges {
		if !edgeIDInScope(e.ID, scope) {
			continue
		}
		if err := visit(copyEdge(e)); err != nil {
			return err
		}
	}
	return nil
}

// readEdgeInTxn decodes one edge record; a missing record is (nil, nil).
func (b *BadgerEngine) readEdgeInTxn(txn *badger.Txn, edgeID EdgeID) (*Edge, error) {
	return b.readEdgeInTxnWithScratch(txn, nil, edgeID, nil)
}

func (b *BadgerEngine) readEdgeInTxnWithScratch(txn *badger.Txn, reader *badger.PointReader, edgeID EdgeID, properties *projectedNodeDecoder) (*Edge, error) {
	var item *badger.Item
	var err error
	if reader == nil {
		item, err = txn.Get(edgeKey(edgeID))
	} else {
		item, err = reader.Get(txn, edgeKey(edgeID))
	}
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return b.decodeEdgeItem(txn, item, edgeID, properties)
}

// storedEdgeBodyVisitor consumes a borrowed body inside Item.Value, or returns
// false to request the ordinary strict reader. The caller owns visibility and
// captured-overlay shadowing before it offers a body to this optional consumer.
// txn is the read view the body came from: the consumer resolves every binding
// the body stores (node identities, property names) in that same physical view.
type storedEdgeBodyVisitor func(*badger.Txn, EdgeID, []byte) (bool, error)

func (b *BadgerEngine) streamAllEdgesInScopeTxnWithBodies(ctx context.Context, txn *badger.Txn, scope string, emit func(*Edge) error, body storedEdgeBodyVisitor) error {
	prefix := []byte{prefixEdge}
	if scope != "" {
		prefix = edgeKey(EdgeID(scope))
	}
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := it.Item().Key()
		if len(key) <= 1 {
			continue
		}
		edgeID := EdgeID(key[1:])
		var edge *Edge
		var handled bool
		if err := it.Item().Value(func(val []byte) error {
			if body != nil {
				var err error
				handled, err = body(txn, edgeID, val)
				if err != nil || handled {
					return err
				}
			}
			var decodeErr error
			edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), val, edgeID)
			return decodeErr
		}); err != nil {
			return err
		}
		if handled {
			continue
		}
		if err := emit(edge); err != nil {
			return err
		}
	}
	return nil
}

// streamEdgesByTypeAtSnapshotWithView reads scoped type candidates and bodies
// from the supplied physical snapshot using the requested visibility policy.
func (b *BadgerEngine) streamEdgesByTypeAtSnapshotWithView(ctx context.Context, scope, edgeType string, version MVCCVersion, view func(func(*badger.Txn) error) error, v readVisibility, visit func(*Edge) error) error {
	if err := b.pendingPrefixConflict(scope); err != nil {
		return err
	}

	deregister, view, err := b.beginMVCCHistoryRead(ctx, version, view)
	if err != nil {
		return err
	}
	defer deregister()
	return view(func(txn *badger.Txn) error {
		if edgeType == "" {
			return b.iterateEdgesAtInTxn(ctx, txn, version, v, func(edge *Edge) error {
				if edge == nil || !edgeIDInScope(edge.ID, scope) {
					return nil
				}
				return visit(edge)
			}, scope)
		}
		prefix := edgeTypeIndexPrefix(edgeType)
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			edgeNum, ok := extractEdgeNumIDFromEdgeTypeKey(it.Item().Key())
			if !ok {
				continue
			}
			edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
			if !ok || edgeID == "" || !edgeIDInScope(edgeID, scope) {
				continue
			}
			edge, getErr := b.getEdgeAtInTxn(txn, edgeID, version, mvccEntityRead{visibility: v})
			if getErr == ErrNotFound || getErr == ErrNotVisibleAtSnapshot {
				continue
			}
			if getErr != nil {
				return getErr
			}
			if edge != nil && edge.Type == edgeType {
				if err := visit(edge); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// ============================================================================
// Wrapping engines
// ============================================================================

// StreamEdgesByType forwards the type stream to the underlying engine.
func (w *WALEngine) StreamEdgesByType(ctx context.Context, edgeType string, visit func(*Edge) error) error {
	return StreamEdgesByType(ctx, w.engine, edgeType, visit)
}

// StreamEdgesByTypeInScope forwards a scoped type stream (ScopedEdgeTypeStreamer).
func (w *WALEngine) StreamEdgesByTypeInScope(ctx context.Context, scope, edgeType string, visit func(*Edge) error) error {
	return streamEdgesByTypeInScope(ctx, w.engine, scope, edgeType, visit)
}

// StreamEdgesByType forwards the type stream to the traced engine.
func (t *TracedEngine) StreamEdgesByType(ctx context.Context, edgeType string, visit func(*Edge) error) error {
	return StreamEdgesByType(ctx, t.Engine, edgeType, visit)
}

// StreamEdgesByTypeInScope forwards a scoped type stream (ScopedEdgeTypeStreamer).
func (t *TracedEngine) StreamEdgesByTypeInScope(ctx context.Context, scope, edgeType string, visit func(*Edge) error) error {
	return streamEdgesByTypeInScope(ctx, t.Engine, scope, edgeType, visit)
}

// detachedTypeStream is limited to the native decoder and transparent
// forwarders. The native scan decodes committed bodies and copies buffered
// ones. Other streams may visit shared images under their read-only contract.
func detachedTypeStream(engine Engine) bool {
	for {
		switch owner := engine.(type) {
		case *BadgerEngine, *MemoryEngine:
			return true
		case *WALEngine:
			engine = owner.engine
		case *TracedEngine:
			engine = owner.Engine
		default:
			return false
		}
	}
}

// StreamEdgesByType streams this namespace's edges of edgeType with
// user-facing (unprefixed) IDs. The inner stream is scoped to the namespace,
// so other databases' edges are skipped before they are decoded.
func (n *NamespacedEngine) StreamEdgesByType(ctx context.Context, edgeType string, visit func(*Edge) error) error {
	if visit == nil {
		return ErrInvalidData
	}
	detached := detachedTypeStream(n.inner)
	return streamEdgesByTypeInScope(ctx, n.inner, n.nodeScope(), edgeType, func(edge *Edge) error {
		if edge == nil || !n.hasEdgePrefix(edge.ID) {
			return nil
		}
		var destination *Edge
		if detached {
			destination = edge
		}
		return visit(n.toUserEdge(edge, destination))
	})
}

// StreamEdgesByType streams deduplicated edges of edgeType from the readable
// constituents, one constituent at a time.
func (c *CompositeEngine) StreamEdgesByType(ctx context.Context, edgeType string, visit func(*Edge) error) error {
	if visit == nil {
		return ErrInvalidData
	}
	for _, alias := range c.getConstituentsForRead() {
		engine, err := c.getConstituent(alias)
		if err != nil {
			return err
		}
		var visitErr error
		err = StreamEdgesByType(ctx, engine, edgeType, func(edge *Edge) error {
			if edge == nil {
				return nil
			}
			if err := visit(c.sourceEdge(alias, engine, edge)); err != nil {
				visitErr = err
				return err
			}
			return nil
		})
		if visitErr != nil {
			return visitErr
		}
		if err != nil {
			return localizedError(localization.StorageCompositeConstituentQueryFailed(alias, err), err)
		}
	}
	return nil
}

var (
	_ ScopedEdgeTypeStreamer = (*BadgerEngine)(nil)
	_ ScopedEdgeTypeStreamer = (*WALEngine)(nil)
	_ ScopedEdgeTypeStreamer = (*TracedEngine)(nil)
	_ EdgeTypeStreamer       = (*NamespacedEngine)(nil)
	_ EdgeTypeStreamer       = (*CompositeEngine)(nil)
	_ EdgeTypeStreamer       = (*BadgerTransaction)(nil)
)
