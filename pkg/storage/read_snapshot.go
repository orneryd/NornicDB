package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// ReadSnapshotter opens one consistent view of storage. Every read through
// the snapshot sees the store as of one point, acknowledged write-behind
// entries included, until Close. A search index build reads its whole
// baseline (nodes and relationships) through one snapshot, so the baseline
// is a state the store actually had.
type ReadSnapshotter interface {
	OpenReadSnapshot(ctx context.Context) (ReadSnapshotView, error)
}

// ReadSnapshotView is a consistent view of storage opened by OpenReadSnapshot.
// Its reads may run one after another, each seeing the same point. Close
// releases it; reads after Close fail.
type ReadSnapshotView interface {
	IterateNodes(fn func(*Node) bool) error
	StreamEdges(ctx context.Context, fn func(*Edge) error) error
	Close()
}

// SearchNodeSnapshot builds a searchable population from a pinned snapshot,
// reporting unreadable record bodies separately from scan failures.
type SearchNodeSnapshot interface {
	IterateSearchNodes(ctx context.Context, fn func(*Node) bool) (skipped int, err error)
}

// SkippedNodeSnapshot is a SearchNodeSnapshot that also tells which nodes it leaves out:
// skip is called with the ID of each. It returns ErrNotImplemented, before it visits any
// node, when the snapshot below it cannot tell; IterateSearchNodes is then the way.
type SkippedNodeSnapshot interface {
	SearchNodeSnapshot
	IterateSearchNodesSkipping(ctx context.Context, fn func(*Node) bool, skip func(NodeID)) error
}

// storedBodyDecodeError identifies a structural error in one stored body.
// A storage access or I/O failure is not a reason to skip a record.
type storedBodyDecodeError struct{ cause error }

func (e *storedBodyDecodeError) Error() string { return e.cause.Error() }
func (e *storedBodyDecodeError) Unwrap() error { return e.cause }

// EntityReadSnapshot materializes procedure output from the same committed
// capture as its admitted scoring inputs. It uses native stream hydration and
// visibility, rather than current caches or a later live point read.
type EntityReadSnapshot interface {
	ReadSnapshotView
	ReadNode(context.Context, NodeID) (*Node, error)
	ReadEdge(context.Context, EdgeID) (*Edge, error)
}

type readSnapshotEntityKey struct{}

// OpenEntityReadSnapshot opens the canonical snapshot for one entity kind.
// Capturing a node request never constructs the relationship overlay, and vice
// versa. Unsupported views leave their caller on its original acquisition.
func OpenEntityReadSnapshot(ctx context.Context, engine any, relationships bool) (EntityReadSnapshot, error) {
	ctx = context.WithValue(ctx, readSnapshotEntityKey{}, relationships)
	snapshot, err := OpenReadSnapshot(ctx, engine)
	if err != nil {
		return nil, err
	}
	reader, ok := snapshot.(EntityReadSnapshot)
	if !ok {
		snapshot.Close()
		return nil, ErrReadSnapshotUnsupported
	}
	return reader, nil
}

type readSnapshotPrefixKey struct{}

// badgerReadSnapshot is BadgerEngine's ReadSnapshotView: a long-lived read
// view of the storage capture owner (captureReadView) and the write-behind
// overlay captured with it. The view holds only its registered read
// timestamp between scans, which keeps compaction from discarding a version
// it can see until Close; each scan opens its own transaction at it.
type badgerReadSnapshot struct {
	prefix       string
	b            *BadgerEngine
	view         *badgerReadView
	overlayNodes []*Node
	nodesTouched map[NodeID]bool
	overlayEdges []*Edge
	edgesTouched map[EdgeID]bool
}

// OpenReadSnapshot captures a long-lived read view and, at the same point,
// the whole write-behind overlay (captureReadView).
func (b *BadgerEngine) OpenReadSnapshot(ctx context.Context) (ReadSnapshotView, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}
	prefix, _ := ctx.Value(readSnapshotPrefixKey{}).(string)
	snap := &badgerReadSnapshot{b: b, prefix: prefix}
	var captureErr error
	relationships, oneKind := ctx.Value(readSnapshotEntityKey{}).(bool)
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
		// Nodes are read whatever their visibility, relationships as visible
		// reads see them, as their stored rows below.
		if !oneKind || !relationships {
			pendingNodes, err := b.readBufferedEntities(ctx, w, storedRead, bufferedEntityRead{kind: bufferedNodes, prefix: prefix})
			if err != nil {
				captureErr = err
				return
			}
			snap.overlayNodes, snap.nodesTouched = pendingNodes.nodes, pendingNodes.nodesTouched
		}
		if !oneKind || relationships {
			pendingEdges, err := b.readBufferedEntities(ctx, w, visibleRead, bufferedEntityRead{kind: bufferedEdges, prefix: prefix})
			if err != nil {
				captureErr = err
				return
			}
			snap.overlayEdges, snap.edgesTouched = pendingEdges.edges, pendingEdges.edgesTouched
		}
	}, readViewOptions{longLived: true, scope: prefix, scopeKind: readPrefixScope})
	if err != nil {
		return nil, err
	}
	if captureErr != nil {
		view.Close()
		return nil, captureErr
	}
	snap.view = view
	return snap, nil
}

// IterateNodes is BadgerEngine.IterateNodes at the snapshot, with the
// write-behind overlay merged as StreamEdges merges it: a buffered node
// shadows its committed row and is visited after the scan. The rows are
// hydrated by the native scan's own reader, so a captured image is the one
// that scan would emit.
func (s *badgerReadSnapshot) IterateNodes(fn func(*Node) bool) error {
	// IterateNodes has no caller context; this synchronous public boundary
	// owns the scan's non-cancellable completion lifetime.
	return s.iterateNodes(context.Background(), fn, nil)
}

func (s *badgerReadSnapshot) IterateSearchNodes(ctx context.Context, fn func(*Node) bool) (skipped int, err error) {
	err = s.IterateSearchNodesSkipping(ctx, fn, func(NodeID) { skipped++ })
	return skipped, err
}

func (s *badgerReadSnapshot) IterateSearchNodesSkipping(ctx context.Context, fn func(*Node) bool, skip func(NodeID)) error {
	return s.iterateNodes(ctx, fn, skip)
}

// iterateNodes visits the nodes of the snapshot. With skip it reads them for a search
// population, and leaves out those whose body cannot be decoded.
func (s *badgerReadSnapshot) iterateNodes(ctx context.Context, fn func(*Node) bool, skip func(NodeID)) error {
	opts := StreamNodesOptions{WithEmbeddings: true}
	admission := nodeBodyCacheAdmit
	if skip != nil {
		// Population visits each body once. Reuse matching snapshots but do
		// not duplicate the decoded batch or evict hot point reads on a miss.
		admission = nodeBodyCacheNoAdmit
	}
	stopped := false
	err := s.view.withView(ctx, func(txn *badger.Txn) error {
		prefix := append([]byte{prefixNode}, s.prefix...)
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			key := it.Item().Key()
			if len(key) <= 1 {
				continue
			}
			nodeID := NodeID(key[1:])
			if s.nodesTouched[nodeID] {
				continue // the write-behind overlay shadows this committed row
			}
			node, err := s.b.readStreamNodeItem(ctx, txn, it.Item(), opts, admission, nil, 0, false)
			if err != nil {
				if skip != nil {
					var decodeErr *storedBodyDecodeError
					if errors.As(err, &decodeErr) {
						skip(nodeID)
						continue
					}
				}
				return fmt.Errorf("scanning node %q: %w", nodeID, err)
			}
			if node == nil {
				continue
			}
			if !fn(node) {
				stopped = true
				return nil
			}
		}
		return nil
	})
	if err != nil || stopped {
		return err
	}
	for _, node := range s.overlayNodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !fn(copyNode(node)) {
			return nil
		}
	}
	return ctx.Err()
}

// StreamEdges is BadgerEngine.StreamEdges at the snapshot, with the
// write-behind overlay captured when the snapshot was opened.
func (s *badgerReadSnapshot) StreamEdges(ctx context.Context, fn func(*Edge) error) error {
	nowNanos := DecayScoringTime()
	err := s.view.withView(ctx, func(txn *badger.Txn) error {
		prefix := append([]byte{prefixEdge}, s.prefix...)
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := it.Item().Key()
			var edgeID EdgeID
			if len(key) > 1 {
				edgeID = EdgeID(key[1:])
			}
			if s.edgesTouched[edgeID] {
				continue // the write-behind overlay shadows this committed row
			}
			edge, err := s.b.readStreamEdgeItem(txn, it.Item())
			if err != nil {
				return err
			}
			if edge == nil || s.b.filterEntityByDecay(visibleRead, edge, nowNanos) {
				continue
			}
			if err := fn(edge); err != nil {
				if err == ErrIterationStopped {
					return errSnapshotScanStopped
				}
				return err
			}
		}
		return nil
	})
	if err == errSnapshotScanStopped {
		return nil
	}
	if err != nil {
		return err
	}
	for _, edge := range s.overlayEdges {
		if err := fn(copyEdge(edge)); err != nil {
			if err == ErrIterationStopped {
				return nil
			}
			return err
		}
	}
	return nil
}

// errSnapshotScanStopped ends a snapshot scan the caller stopped, before the
// overlay is visited.
var errSnapshotScanStopped = &snapshotScanStopped{}

type snapshotScanStopped struct{}

func (*snapshotScanStopped) Error() string { return "storage: snapshot scan stopped" }

// Close releases the snapshot's read view; later reads fail. It waits for a
// scan in progress and is idempotent (badgerReadView.Close).
func (s *badgerReadSnapshot) Close() { s.view.Close() }

// ErrReadSnapshotUnsupported reports an engine that cannot open a read
// snapshot (CompositeEngine and RemoteEngine span other stores). A search
// build over it does not queue live writes: they wait for the build.
var ErrReadSnapshotUnsupported = errors.New("storage: read snapshots are not supported by this engine")

// OpenReadSnapshot opens a read snapshot of engine, or returns
// ErrReadSnapshotUnsupported when engine has no ReadSnapshotter.
func OpenReadSnapshot(ctx context.Context, engine any) (ReadSnapshotView, error) {
	if snapshotter, ok := engine.(ReadSnapshotter); ok {
		return snapshotter.OpenReadSnapshot(ctx)
	}
	// Use the existing committed-view resolver, including its namespace and
	// malformed-chain policy. Do not introduce another accessor walk here or
	// in a consumer. The canonical namespace wrapper applies each translation.
	if source, ok := engine.(Engine); ok {
		if view, proven := resolveEventView(source); proven {
			var captured Engine = view.publisher
			for depth := view.depth - 1; depth >= 0; depth-- {
				captured = NewNamespacedEngine(captured, view.namespaces[depth])
			}
			return OpenReadSnapshot(ctx, captured)
		}
	}
	return nil, ErrReadSnapshotUnsupported
}

// OpenReadSnapshot forwards to the engine the WAL writes through: the WAL
// applies every write to it before acknowledging, so it holds no other
// state a read could see.
func (w *WALEngine) OpenReadSnapshot(ctx context.Context) (ReadSnapshotView, error) {
	return OpenReadSnapshot(ctx, w.engine)
}

// OpenReadSnapshot forwards to the traced engine.
func (t *TracedEngine) OpenReadSnapshot(ctx context.Context) (ReadSnapshotView, error) {
	return OpenReadSnapshot(ctx, t.Engine)
}

// OpenReadSnapshot opens the inner engine's snapshot and scopes it to this
// namespace, translating IDs as IterateNodes and StreamEdges do.
func (n *NamespacedEngine) OpenReadSnapshot(ctx context.Context) (ReadSnapshotView, error) {
	prefix, _ := ctx.Value(readSnapshotPrefixKey{}).(string)
	ctx = context.WithValue(ctx, readSnapshotPrefixKey{}, string(n.PrefixNodeID(NodeID(prefix))))

	inner, err := OpenReadSnapshot(ctx, n.inner)
	if err != nil {
		return nil, err
	}
	snapshot := &namespacedReadSnapshot{inner: inner, n: n}
	if reader, ok := inner.(EntityReadSnapshot); ok {
		return &namespacedEntityReadSnapshot{namespacedReadSnapshot: snapshot, reader: reader}, nil
	}
	return snapshot, nil
}

type namespacedReadSnapshot struct {
	inner ReadSnapshotView
	n     *NamespacedEngine
}

func (s *namespacedReadSnapshot) IterateNodes(fn func(*Node) bool) error {
	return s.inner.IterateNodes(func(node *Node) bool {
		if node == nil || !s.n.hasNodePrefix(node.ID) {
			return true
		}
		return fn(s.n.toUserNode(node, nodeUserView{}))
	})
}

func (s *namespacedReadSnapshot) IterateSearchNodes(ctx context.Context, fn func(*Node) bool) (int, error) {
	iterator, ok := s.inner.(SearchNodeSnapshot)
	if !ok {
		return 0, s.IterateNodes(fn)
	}
	return iterator.IterateSearchNodes(ctx, func(node *Node) bool {
		if node == nil || !s.n.hasNodePrefix(node.ID) {
			return true
		}
		return fn(s.n.toUserNode(node, nodeUserView{}))
	})
}

func (s *namespacedReadSnapshot) IterateSearchNodesSkipping(ctx context.Context, fn func(*Node) bool, skip func(NodeID)) error {
	iterator, ok := s.inner.(SkippedNodeSnapshot)
	if !ok {
		return ErrNotImplemented
	}
	return iterator.IterateSearchNodesSkipping(ctx, func(node *Node) bool {
		if node == nil || !s.n.hasNodePrefix(node.ID) {
			return true
		}
		return fn(s.n.toUserNode(node, nodeUserView{}))
	}, func(id NodeID) {
		if s.n.hasNodePrefix(id) {
			skip(NodeID(strings.TrimPrefix(string(id), s.n.scope)))
		}
	})
}

func (s *namespacedReadSnapshot) StreamEdges(ctx context.Context, fn func(*Edge) error) error {
	return s.inner.StreamEdges(ctx, func(edge *Edge) error {
		if edge == nil || !s.n.hasEdgePrefix(edge.ID) {
			return nil
		}
		return fn(s.n.toUserEdge(edge, nil))
	})
}

func (s *namespacedReadSnapshot) Close() { s.inner.Close() }

// SupportsReadSnapshot reports whether engine can open a read snapshot, by
// opening one and closing it at once (a read-timestamp registration).
func SupportsReadSnapshot(ctx context.Context, engine any) bool {
	snapshot, err := OpenReadSnapshot(ctx, engine)
	if err != nil {
		return false
	}
	snapshot.Close()
	return true
}
