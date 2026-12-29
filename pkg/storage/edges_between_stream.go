package storage

// Repair context adoption: storage-format-owners lane (Codex), 1 November 2026.

import (
	"context"
	"errors"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// EdgeMatchReadPolicy selects the committed view used for relationship matching.
// Ordinary reads retain their transaction snapshot; MERGE resolves against the
// current committed population before its mutation owner acquires write locks.
type EdgeMatchReadPolicy uint8

const (
	SnapshotEdgeMatch EdgeMatchReadPolicy = iota
	CurrentEdgeMatch
)

// validateEdgeMatchRead is shared by the dispatch function and native methods,
// including methods that wrap the predicate or have no constituents to visit.
func validateEdgeMatchRead(ctx context.Context, match func(*Edge) bool, policy EdgeMatchReadPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if match == nil || (policy != SnapshotEdgeMatch && policy != CurrentEdgeMatch) {
		return ErrInvalidData
	}
	return nil
}

// EdgesBetweenMatcher finds the edges of one type from a start node to an
// end node that satisfy a predicate over some of their properties: a
// relationship MERGE with bound endpoints compares every candidate's
// identity properties, and Neo4j's Expand(Into) reads just those.
//
// match sees each candidate with its ID, Type, StartNode, EndNode and at
// least the listed properties it has; the candidate is valid only during the
// call, and match must not change or keep it. The edges it accepts are
// returned whole, as a between adjacent-edge request returns them, from the
// same read.
type EdgesBetweenMatcher interface {
	MatchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error)
}

// MatchEdgesBetween is engine's EdgesBetweenMatcher, or the between
// adjacent-edge request and
// the same filter for an engine without one: both give the same edges.
func MatchEdgesBetween(ctx context.Context, engine Engine, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error) {
	if err := validateEdgeMatchRead(ctx, match, policy); err != nil {
		return nil, err
	}
	if matcher, ok := engine.(EdgesBetweenMatcher); ok {
		return matcher.MatchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy)
	}
	// The tracing decorator retains its operation span around capability dispatch.
	switch wrapped := engine.(type) {
	case *TracedEngine:
		span := wrapped.startOperation("nornicdb.storage.MatchEdgesBetween", "edge")
		defer span.End()
		return MatchEdgesBetween(ctx, wrapped.Engine, startID, endID, edgeType, properties, match, policy)

	}
	edges, err := engine.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Direction: AdjacentBetween, Node: startID, Other: endID})
	if err != nil {
		return nil, err
	}
	return filterEdgesBetween(ctx, edges, startID, endID, edgeType, properties, match)
}

// filterEdgesBetween returns the edges of edges from startID to endID of
// type edgeType that match accepts, shown their properties projected.
func filterEdgesBetween(ctx context.Context, edges []*Edge, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool) ([]*Edge, error) {
	var matched []*Edge
	var cancel bulkReadCancellation
	for _, edge := range edges {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		if edge == nil || edge.StartNode != startID || edge.EndNode != endID || edge.Type != edgeType {
			continue
		}
		if match((QueryResultProjection{}).Edge(edge, properties)) {
			matched = append(matched, edge)
		}
	}
	return matched, ctx.Err()
}

// EdgePairEquality describes a declared equality key, for example a
// relationship MERGE matching a source identifier between two known nodes.
type EdgePairEquality struct {
	Properties []string
	Values     []interface{}
}

// Match narrows the committed portion of a current pair read, without
// changing its transaction overlay or sharing a hint with nested reads.
// The predicate must still test all properties. Nil, historical reads and
// unknown decorators retain their own complete pair matcher.
func (q *EdgePairEquality) Match(ctx context.Context, store EdgesBetweenMatcher, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error) {
	if q != nil && policy == CurrentEdgeMatch {
		switch engine := store.(type) {
		case *BadgerTransaction:
			return engine.matchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy, q)
		case *BadgerEngine:
			return engine.matchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy, q)
		case *NamespacedEngine:
			return engine.matchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy, q)
		case *WALEngine:
			if inner, ok := engine.engine.(EdgesBetweenMatcher); ok {
				return q.Match(ctx, inner, startID, endID, edgeType, properties, match, policy)
			}
		}
	}
	return store.MatchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy)
}

// pairExceedsPostings compares a typed adjacency with a small equality
// posting without reading values or decoding any relationship bodies.
func (b *BadgerEngine) pairExceedsPostings(from, to NodeID, kind string, count int) (bool, error) {
	start, ok := b.idDict.lookupNodeNumID(from)
	if !ok {
		return false, nil
	}
	end, ok := b.idDict.lookupNodeNumID(to)
	if !ok {
		return false, nil
	}
	prefix := typedEdgeBetweenIndexPrefix(start, end, kind)
	larger := false
	err := b.withView(func(txn *badger.Txn) error {
		opts := badgerPrefixIteratorOptions(prefix)
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
			if count == 0 {
				larger = true
				break
			}
			count--
		}
		return nil
	})
	return larger, err
}

// MatchEdgesBetween matches the engine's edges between two nodes. Under
// write-behind it overlays the buffer the same way a between adjacent-edge
// request does: a
// buffered endpoint delete hides committed rows, a buffered edge delete
// hides that row, and buffered live edges of the type are appended
// (PR #1043 read-overlay parity — MERGE identity reads).
func (b *BadgerEngine) MatchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error) {
	return b.matchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy, nil)
}

func (b *BadgerEngine) matchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy, seek *EdgePairEquality) ([]*Edge, error) {
	if err := validateEdgeMatchRead(ctx, match, policy); err != nil {
		return nil, err
	}
	// ctx is the caller's read context: it owns admission and the read capture,
	// so a canceled MERGE identity read never answers with candidates.
	if err := b.pendingReadConflict(readNodePairScope, "", []NodeID{endID, startID}, ctx); err != nil {
		return nil, err
	}

	if b.writeBehind == nil {
		if seek != nil {
			if ns := namespaceForNodeID(startID); ns != "" && ns == namespaceForNodeID(endID) {
				edges, handled, err := b.lookupEdgesByPropertyEquality(ctx, ns, edgeType, seek.Properties, seek.Values, startID, endID)
				if err != nil {
					return nil, err
				}
				if handled {
					return filterEdgesBetween(ctx, edges, startID, endID, edgeType, properties, match)
				}
			}
		}
		return b.committedMatchEdgesBetween(ctx, startID, endID, edgeType, properties, match)
	}
	var live []*Edge
	var suppressed map[EdgeID]struct{}
	var sourceDeleted, targetDeleted bool
	var captureErr error
	view, err := b.captureReadView(ctx, func(w *WriteBehindBuffer) {
		pendingBetween, err := b.readBufferedEntities(ctx, w, visibleRead, bufferedEntityRead{kind: bufferedBetween, source: startID, target: endID})
		if err != nil {
			captureErr = err
			return
		}
		live, suppressed, sourceDeleted, targetDeleted = pendingBetween.edges, pendingBetween.suppressed, pendingBetween.sourceDeleted, pendingBetween.targetDeleted
	}, readViewOptions{scope: namespaceForNodeID(startID)})
	if err != nil {
		return nil, err
	}
	if captureErr != nil {
		view.Close()
		return nil, captureErr
	}
	defer view.Close()
	if sourceDeleted || targetDeleted {
		return nil, nil
	}
	matched, err := b.committedMatchEdgesBetween(ctx, startID, endID, edgeType, properties, func(edge *Edge) bool {
		if _, dead := suppressed[edge.ID]; dead {
			return false
		}
		return match(edge)
	}, view.withView)
	if err != nil {
		return nil, err
	}
	for _, e := range live {
		if e == nil || e.Type != edgeType {
			continue
		}
		if match((QueryResultProjection{}).Edge(e, properties)) {
			matched = append(matched, copyEdge(e))
		}
	}
	return matched, nil
}

// committedMatchEdgesBetween reads the typed edge-between set index, matches
// each candidate from the edge cache or, on a miss, from its decoded header and
// only the requested properties, and returns the accepted ones whole. A pair with no set-index entry at all may
// predate the index: its legacy outgoing index is read as a between
// adjacent-edge request
// reads it.
func (b *BadgerEngine) committedMatchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, views ...func(context.Context, func(*badger.Txn) error) error) ([]*Edge, error) {
	if startID == "" || endID == "" {
		return nil, ErrInvalidID
	}
	if match == nil {
		return nil, ErrInvalidData
	}
	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}
	startNum, startOK := b.idDict.lookupNodeNumID(startID)
	endNum, endOK := b.idDict.lookupNodeNumID(endID)
	if !startOK || !endOK {
		return nil, nil
	}
	include := propertyProjectionSet(properties)
	var matched []*Edge
	indexed := false
	read := func(txn *badger.Txn) error {
		checkTombstones := b.decayEnabled && !b.revealAll.Load()
		nowNanos := DecayScoringTime()
		prefix := typedEdgeBetweenIndexPrefix(startNum, endNum, edgeType)
		opts := badgerPrefixIteratorOptions(prefix)
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
			indexed = true
			if checkTombstones && hasIndexTombstone(txn, it.Item().Key()) {
				continue
			}
			var edgeID EdgeID
			if err := it.Item().Value(func(val []byte) error {
				edgeID = EdgeID(val)
				return nil
			}); err != nil {
				return err
			}
			if edgeID == "" {
				continue
			}
			// A cached body is the committed edge GetEdge would return:
			// match it without reading or decoding (the cache is read-only;
			// a match is returned as a copy).
			if cached, hit := b.cacheLoadEdgeForRead(edgeID, txn.ReadTs()); hit && b.writeBehind == nil {
				if cached.StartNode != startID || cached.EndNode != endID || cached.Type != edgeType ||
					b.filterEntityByDecay(visibleRead, cached, nowNanos) || !match(cached) {
					continue
				}
				matched = append(matched, copyEdge(cached))
				continue
			}
			item, err := txn.Get(edgeKey(edgeID))
			if errors.Is(err, badger.ErrKeyNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := item.Value(func(data []byte) error {
				candidate, _, _, err := b.decodeEdgeCompactV2(txn, namespaceForEdgeID(edgeID), data, compactEdgeProjection{Start: startNum, End: endNum, Include: include})
				if err != nil {
					return err
				}
				if candidate == nil {
					return nil
				}
				candidate.ID, candidate.StartNode, candidate.EndNode = edgeID, startID, endID
				if candidate.Type != edgeType || b.filterEntityByDecay(visibleRead, candidate, nowNanos) || !match(candidate) {
					return nil
				}
				edge, err := b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), data, edgeID)
				if err != nil {
					return err
				}
				matched = append(matched, edge)
				return nil
			}); err != nil {
				return err
			}
		}
		if !indexed {
			// Other edges between the pair mean it is indexed.
			pairIt := txn.NewIterator(badgerPrefixIteratorOptions(edgeBetweenIndexPrefix(startNum, endNum)))
			defer pairIt.Close()
			pairIt.Rewind()
			indexed = pairIt.Valid()
		}
		return nil
	}
	var err error
	if len(views) > 0 {
		err = views[0](ctx, read)
	} else {
		err = b.withView(read)
	}
	if err != nil || indexed {
		return matched, err
	}
	// Keep the lifetime selected by the context-free matcher entry through
	// its legacy scan and metadata repair.
	legacy, err := b.edgesBetweenFromLegacyOutgoingIndex(ctx, startID, endID, edgeType, views...)
	if err != nil {
		return nil, err
	}
	if len(legacy) > 0 && len(views) == 0 {
		// A borrowed view may be historical; its rows cannot repair current indexes.
		_ = b.selfHealEdgeBetweenIndexes(ctx, legacy)
	}
	return filterEdgesBetween(ctx, legacy, startID, endID, edgeType, properties, match)
}

// MatchEdgesBetween matches the engine's edges as this transaction sees
// them: its deleted edges are gone, and its created or updated ones replace
// the stored versions, as in a between adjacent-edge request.
func (tx *BadgerTransaction) MatchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error) {
	return tx.matchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy, nil)
}

func (tx *BadgerTransaction) matchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy, seek *EdgePairEquality) ([]*Edge, error) {
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return nil, err
	}
	if err := validateEdgeMatchRead(ctx, match, policy); err != nil {
		return nil, err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, err
	}
	if err := tx.pinNamespaceFromIDLocked(string(startID)); err != nil {
		return nil, err
	}
	if err := tx.pinNamespaceFromIDLocked(string(endID)); err != nil {
		return nil, err
	}
	pendingEdges, err := writeOwnedReadImagesLocked(ctx, tx.pendingEdges, tx.deletedEdges, &tx.entityLocks.readImages.edges, &tx.entityLocks, edgeWriteLockKind, tx.engine.GetStoredEdge)
	if err != nil {
		return nil, err
	}
	include := func(edge *Edge) bool {
		if _, deleted := tx.deletedEdges[edge.ID]; deleted {
			return false
		}
		if _, pending := pendingEdges[edge.ID]; pending {
			return false
		}
		return match(edge)
	}
	var matched []*Edge
	latest, locked := tx.adjacencyReadAuthorityLocked(startID)
	switch {
	case policy == CurrentEdgeMatch || latest:
		matched, err = tx.engine.matchEdgesBetween(ctx, startID, endID, edgeType, properties, include, policy, seek)
	case tx.readsPinnedSnapshotBodyLocked():
		// The native set index and projected bodies belong to the same pinned
		// physical snapshot, so rejected candidates need no whole-body copy.
		matched, err = tx.engine.committedMatchEdgesBetween(ctx, startID, endID, edgeType, properties, include, func(_ context.Context, read func(*badger.Txn) error) error {
			return tx.withSnapshotViewLocked(read)
		})
	default:
		// An explicitly historical logical cut cannot use the current-body
		// set index. The canonical MVCC reader owns that version.
		request := AdjacentEdgeRead{Direction: AdjacentBetween, Node: startID, Other: endID, Types: []string{edgeType}}
		var committed []*Edge
		committed, err = tx.getCommittedAdjacentEdgesLocked(ctx, request)
		if err == nil {
			matched, err = filterEdgesBetween(ctx, committed, startID, endID, edgeType, properties, include)
		}
	}
	if err == nil && locked {
		for _, edge := range matched {
			markCurrentReadEdge(edge)
		}
		err = tx.recordLatestEndpointsLocked(ctx, startID, matched, locked)
	}
	if err != nil {
		return nil, err
	}
	now := DecayScoringTime()
	// MERGE asks for an exact directed pair and type. The staged pair index
	// avoids revisiting every pending relationship for each new lookup.
	adjacent, err := tx.pendingBetweenOverlayLocked(ctx, startID, endID, edgeType)
	if err != nil {
		return nil, err
	}
	for _, edge := range adjacent {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if edge == nil || edge.StartNode != startID || edge.EndNode != endID || edge.Type != edgeType || tx.engine.filterEntityByDecay(visibleRead, edge, now) {
			continue
		}
		if match((QueryResultProjection{}).Edge(edge, properties)) {
			matched = append(matched, markCurrentReadEdge(copyEdge(edge)))
		}
	}
	for _, edge := range matched {
		tx.markWriteOwnedReadOriginLocked(edge)
		if err := tx.noteDeliveredLocked(ctx, edge, nil, policy == CurrentEdgeMatch || latest); err != nil {
			return nil, err
		}
	}
	return matched, nil
}

// MatchEdgesBetween matches the engine's edges with this namespace's IDs.
func (n *NamespacedEngine) MatchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error) {
	return n.matchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy, nil)
}

func (n *NamespacedEngine) matchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy, seek *EdgePairEquality) ([]*Edge, error) {
	if err := validateEdgeMatchRead(ctx, match, policy); err != nil {
		return nil, err
	}
	// The predicate sees the canonical user projection the returned edges use,
	// written into one reused destination so no candidate allocates a view.
	var candidate Edge
	admit := func(edge *Edge) bool {
		if !n.hasEdgePrefix(edge.ID) {
			return false
		}
		return match(n.toUserEdge(edge, &candidate))
	}
	from, to := n.PrefixNodeID(startID), n.PrefixNodeID(endID)
	var edges []*Edge
	var err error
	if inner, ok := n.inner.(EdgesBetweenMatcher); seek != nil && ok {
		edges, err = seek.Match(ctx, inner, from, to, edgeType, properties, admit, policy)
	} else {
		edges, err = MatchEdgesBetween(ctx, n.inner, from, to, edgeType, properties, admit, policy)
	}
	if err != nil {
		return nil, err
	}
	for i, edge := range edges {
		edges[i] = n.toUserEdge(edge, nil)
	}
	return edges, nil
}

// MatchEdgesBetween delegates to the underlying engine.
func (w *WALEngine) MatchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error) {
	return MatchEdgesBetween(ctx, w.engine, startID, endID, edgeType, properties, match, policy)
}

// MatchEdgesBetween matches the edges of every readable constituent, each
// once, as a between adjacent-edge request reads them.
func (c *CompositeEngine) MatchEdgesBetween(ctx context.Context, startID, endID NodeID, edgeType string, properties []string, match func(*Edge) bool, policy EdgeMatchReadPolicy) ([]*Edge, error) {
	if err := validateEdgeMatchRead(ctx, match, policy); err != nil {
		return nil, err
	}
	seen := make(map[EdgeID]struct{})
	var matched []*Edge
	for _, alias := range c.getConstituentsForRead() {
		engine, err := c.getConstituent(alias)
		if err != nil {
			return nil, err
		}
		edges, err := MatchEdgesBetween(ctx, engine, startID, endID, edgeType, properties, func(edge *Edge) bool {
			if _, dup := seen[edge.ID]; dup {
				return false
			}
			return match(edge)
		}, policy)
		if err != nil {
			return nil, localizedError(localization.StorageCompositeConstituentQueryFailed(alias, err), err)
		}
		for _, edge := range edges {
			if _, dup := seen[edge.ID]; dup {
				continue
			}
			seen[edge.ID] = struct{}{}
			matched = append(matched, edge)
		}
	}
	return matched, nil
}
