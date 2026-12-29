package storage

import (
	"context"
	"errors"
	"time"

	"github.com/dgraph-io/badger/v4"
)

const (
	maxSnapshotLabelPrefixStreams   = 8
	maxSnapshotLabelPrefixNodes     = 64
	maxSnapshotLabelPrefixNodeBytes = 4 << 10
	maxSnapshotLabelPrefixBytes     = 256 << 10
	maxSnapshotPrefixNodeCacheNodes = 128
	maxSnapshotPrefixNodeCacheBytes = 256 << 10
	maxSnapshotEdgeCacheEntries     = 128
	maxSnapshotEdgeCacheBytes       = 256 << 10
	// Committed-label cache (snapshotNodeLabels) gets its own budget: a
	// UNWIND batch resolves thousands of distinct endpoints and edge-batch
	// validation reads each endpoint's labels once; seeding that cache from
	// the MATCH's own body reads (getCommittedNodeLocked) removes the second
	// read only when the cache can hold the batch. Labels are a few tens of
	// bytes, so 8K entries / 1 MiB is cheap per transaction.
	maxSnapshotNodeLabelCacheNodes = 8192
	maxSnapshotNodeLabelCacheBytes = 1 << 20
	// maxSnapshotLabelPopulationBytes is what the label populations of one
	// transaction hold together (snapshotLabelPopulation).
	maxSnapshotLabelPopulationBytes = 32 << 20
)

// snapshotLabelPopulation collects the nodes of one label stream, whole or
// projected, for the transaction's later streams of the same label with the same
// properties. One population never has more nodes than the label cache holds;
// all populations of the transaction together never have more bytes than
// maxSnapshotLabelPopulationBytes. A stream beyond that is not kept: the next one
// walks the same pinned snapshot again, and a write reads its node's old version
// from there.
type snapshotLabelPopulation struct {
	nodes   []*Node
	bytes   int64
	refused bool
}

// add keeps node, or gives the whole population up. Caller holds tx.mu.
func (p *snapshotLabelPopulation) add(tx *BadgerTransaction, node *Node) {
	if p.refused {
		return
	}
	p.bytes += EstimateNodeReadCacheBytes(node)
	if len(p.nodes) >= maxSnapshotNodeLabelCacheNodes {
		p.nodes, p.refused = nil, true
	} else if p.fits(tx) {
		p.nodes = append(p.nodes, node)
	}
}

// fits reports whether the transaction still has room for the population, and
// gives it up otherwise. It is asked for each node and once more when the
// population is stored: a stream started by the visitor has stored its own by
// then. Caller holds tx.mu.
func (p *snapshotLabelPopulation) fits(tx *BadgerTransaction) bool {
	if p.bytes > maxSnapshotLabelPopulationBytes-tx.snapshotLabelPopulationBytes {
		p.nodes, p.refused = nil, true
	}
	return !p.refused
}

// storeSnapshotLabelPrefixLocked retains a stopped label stream for the rest
// of this pinned snapshot, so the statement's next read of the same label
// resumes from it. A snapshot that refuses the population (a node outside the
// cache's shape, a sidecar-bearing node, or the byte/node bound) keeps its
// ordinary read instead: the refusal itself is not a failure, so it reports
// no error. A sidecar probe the snapshot cannot answer is a read failure and
// is returned.
//
// Caller must hold tx.mu.
func (tx *BadgerTransaction) storeSnapshotLabelPrefixLocked(ctx context.Context, txn *badger.Txn, key snapshotLabelCacheKey, nodes []*Node, indexNodesByID bool) error {
	if tx.comparisonRead {
		return nil
	}
	if len(nodes) == 0 || len(nodes) > maxSnapshotLabelPrefixNodes {
		return nil
	}
	previous, exists := tx.snapshotLabelPrefixNodes[key]
	if exists && len(previous) >= len(nodes) {
		return nil
	}
	if !exists && len(tx.snapshotLabelPrefixNodes) >= maxSnapshotLabelPrefixStreams {
		return nil
	}

	bytes := 0
	var sizes [maxSnapshotLabelPrefixNodes]int
	for index, node := range nodes {
		nodeBytes, ok := snapshotLabelPrefixNodeBytes(node)
		if !ok || nodeBytes > maxSnapshotLabelPrefixBytes-bytes {
			return nil
		}
		// A node whose embedding state lives in the worker sidecar key space
		// has a clean body but must be excluded from the snapshot caches
		// like any other embedded node: cached entries are body-only and
		// would be served without the sidecar embeddings.
		sidecar, err := tx.nodeHasEmbeddingSidecar(ctx, txn, node.ID)
		if err != nil {
			return err
		}
		if sidecar {
			return nil
		}
		sizes[index] = nodeBytes
		bytes += nodeBytes
	}
	previousBytes := tx.snapshotLabelPrefixNodeBytes[key]
	if tx.snapshotLabelPrefixBytes-previousBytes > maxSnapshotLabelPrefixBytes-bytes {
		return nil
	}
	if tx.snapshotLabelPrefixNodes == nil {
		tx.snapshotLabelPrefixNodes = make(map[snapshotLabelCacheKey][]*Node, maxSnapshotLabelPrefixStreams)
		tx.snapshotLabelPrefixNodeBytes = make(map[snapshotLabelCacheKey]int, maxSnapshotLabelPrefixStreams)
	}
	tx.snapshotLabelPrefixNodes[key] = append([]*Node(nil), nodes...)
	tx.snapshotLabelPrefixNodeBytes[key] = bytes
	tx.snapshotLabelPrefixBytes += bytes - previousBytes
	if indexNodesByID {
		if tx.snapshotPrefixNodeByID == nil {
			tx.snapshotPrefixNodeByID = make(map[NodeID]*Node, len(nodes))
			tx.snapshotPrefixNodeBytesByID = make(map[NodeID]int, len(nodes))
		}
		for index, node := range nodes {
			tx.cacheValidatedSnapshotPrefixNodeByIDLocked(node, sizes[index])
		}
	}
	return nil
}

func (tx *BadgerTransaction) committedNodeLabelsLocked(ctx context.Context, identifier NodeID) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A node the transaction reads as last committed (under its lock, or as
	// the other end of a locked node's last committed relationship read)
	// keeps its last committed labels here too: relationship creates and
	// deletes maintain the stored positional counts from them (NOR-213).
	if tx.readsLiveWriteBehindLocked() || tx.readsNodeLastCommittedLocked(identifier) {
		node, err := tx.engine.getNodeProjected(ctx, identifier, []string{}, storedRead)
		if err != nil {
			return nil, err
		}
		return node.Labels, nil
	}
	if labels, cached := tx.snapshotNodeLabels[identifier]; cached {
		return labels, nil
	}
	node, err := tx.getCommittedNodeProjectedLocked(ctx, identifier, projectedNodeRead{properties: []string{}, visibility: storedRead})
	if err != nil {
		return nil, err
	}
	return tx.cacheCommittedNodeLabelsLocked(node), nil
}

func (tx *BadgerTransaction) cacheCommittedNodeLabelsLocked(node *Node) []string {
	if tx.comparisonRead {
		return node.Labels
	}
	if labels, cached := tx.snapshotNodeLabels[node.ID]; cached {
		return labels
	}
	available := maxSnapshotNodeLabelCacheBytes - tx.snapshotNodeLabelBytes
	for _, label := range node.Labels {
		if len(label) > available {
			return node.Labels
		}
		available -= len(label)
	}
	if len(tx.snapshotNodeLabels) < maxSnapshotNodeLabelCacheNodes {
		if tx.snapshotNodeLabels == nil {
			tx.snapshotNodeLabels = make(map[NodeID][]string)
		}
		labels := append([]string(nil), node.Labels...)
		tx.snapshotNodeLabels[node.ID] = labels
		tx.snapshotNodeLabelBytes = maxSnapshotNodeLabelCacheBytes - available
		return labels
	}
	return node.Labels
}

// nodeHasEmbeddingSidecar reports whether nodeID has a worker sidecar
// metadata record visible in txn. A nil txn (test call sites) skips the probe.
//
// The probe asks the transaction's own snapshot proof first: a pinned snapshot
// whose whole embedding range holds no record has no sidecar for any node it
// contains, so the per-node missing-key lookup is skipped for that snapshot
// instead of being paid once per candidate. A snapshot below the proof's read
// count and a snapshot that holds an embedding record both keep the ordinary
// lookup. A missing key is the answer "no sidecar", never an error; a real
// read failure is returned. Caller holds tx.mu.
func (tx *BadgerTransaction) nodeHasEmbeddingSidecar(ctx context.Context, txn *badger.Txn, nodeID NodeID) (bool, error) {
	if txn == nil {
		return false, nil
	}
	absent, err := tx.embeddingAbsence.recordsAbsent(ctx, txn)
	if err != nil {
		return false, err
	}
	if absent {
		return false, nil
	}
	if _, err := txn.Get(embeddingMetaKey(nodeID)); err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// cacheSnapshotPrefixNodeByIDLocked admits one point-read body to the bounded
// snapshot prefix cache. A body the cache refuses (its shape, its size, or a
// sidecar-bearing node that must be re-read so embedding hydration runs) is
// simply not admitted: that refusal reports no error. A sidecar probe the
// snapshot cannot answer is a read failure and is returned. Caller holds
// tx.mu.
func (tx *BadgerTransaction) cacheSnapshotPrefixNodeByIDLocked(ctx context.Context, txn *badger.Txn, node *Node) error {
	if tx.comparisonRead {
		return nil
	}
	nodeBytes, ok := snapshotLabelPrefixNodeBytes(node)
	if !ok || nodeBytes > maxSnapshotPrefixNodeCacheBytes {
		return nil
	}
	sidecar, err := tx.nodeHasEmbeddingSidecar(ctx, txn, node.ID)
	if err != nil {
		return err
	}
	if sidecar {
		return nil
	}
	tx.cacheValidatedSnapshotPrefixNodeByIDLocked(node, nodeBytes)
	return nil
}

func (tx *BadgerTransaction) cacheValidatedSnapshotPrefixNodeByIDLocked(node *Node, nodeBytes int) {
	if tx.comparisonRead {
		return
	}
	if _, exists := tx.snapshotPrefixNodeByID[node.ID]; exists {
		return
	}
	if tx.snapshotPrefixNodeByID == nil {
		tx.snapshotPrefixNodeByID = make(map[NodeID]*Node, maxSnapshotPrefixNodeCacheNodes)
		tx.snapshotPrefixNodeBytesByID = make(map[NodeID]int, maxSnapshotPrefixNodeCacheNodes)
	}
	for len(tx.snapshotPrefixNodeOrder) >= maxSnapshotPrefixNodeCacheNodes ||
		tx.snapshotPrefixNodeBytes > maxSnapshotPrefixNodeCacheBytes-nodeBytes {
		oldest := tx.snapshotPrefixNodeOrder[0]
		tx.snapshotPrefixNodeOrder[0] = ""
		tx.snapshotPrefixNodeOrder = tx.snapshotPrefixNodeOrder[1:]
		tx.snapshotPrefixNodeBytes -= tx.snapshotPrefixNodeBytesByID[oldest]
		delete(tx.snapshotPrefixNodeBytesByID, oldest)
		delete(tx.snapshotPrefixNodeByID, oldest)
	}
	tx.snapshotPrefixNodeOrder = append(tx.snapshotPrefixNodeOrder, node.ID)
	tx.snapshotPrefixNodeBytesByID[node.ID] = nodeBytes
	tx.snapshotPrefixNodeBytes += nodeBytes
	tx.snapshotPrefixNodeByID[node.ID] = node
}

func (tx *BadgerTransaction) clearSnapshotLabelPrefixLocked(key snapshotLabelCacheKey) {
	if bytes, exists := tx.snapshotLabelPrefixNodeBytes[key]; exists {
		tx.snapshotLabelPrefixBytes -= bytes
		delete(tx.snapshotLabelPrefixNodeBytes, key)
		delete(tx.snapshotLabelPrefixNodes, key)
	}
	if len(tx.snapshotLabelPrefixNodes) == 0 {
		tx.snapshotLabelPrefixNodes = nil
		tx.snapshotLabelPrefixNodeBytes = nil
		tx.snapshotLabelPrefixBytes = 0
	}
}

func snapshotLabelPrefixNodeBytes(node *Node) (int, bool) {
	if node == nil || node.RuntimeMetadata().EmbeddingsStoredSeparately || len(node.NamedEmbeddings) > 0 || len(node.ChunkEmbeddings) > 0 || len(node.EmbedMeta) > 0 {
		return 0, false
	}
	bytes := 64 + len(node.ID)
	for _, label := range node.Labels {
		bytes += len(label)
		if bytes > maxSnapshotLabelPrefixNodeBytes {
			return 0, false
		}
	}
	for key, value := range node.Properties {
		valueBytes, ok := snapshotLabelPrefixValueBytes(value, 0)
		if !ok || len(key) > maxSnapshotLabelPrefixNodeBytes-bytes || valueBytes > maxSnapshotLabelPrefixNodeBytes-bytes-len(key) {
			return 0, false
		}
		bytes += len(key) + valueBytes
	}
	return bytes, true
}

func snapshotLabelPrefixValueBytes(value interface{}, depth int) (int, bool) {
	if depth > 8 {
		return 0, false
	}
	switch typed := value.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return 8, true
	case time.Time:
		return 24, true
	case string:
		return len(typed), true
	case []byte:
		return len(typed), true
	case []string:
		total := 16
		for _, item := range typed {
			if len(item) > maxSnapshotLabelPrefixNodeBytes-total {
				return 0, false
			}
			total += len(item)
		}
		return total, true
	case []int:
		return 16 + len(typed)*8, len(typed) <= maxSnapshotLabelPrefixNodeBytes/8
	case []int32:
		return 16 + len(typed)*4, len(typed) <= maxSnapshotLabelPrefixNodeBytes/4
	case []int64:
		return 16 + len(typed)*8, len(typed) <= maxSnapshotLabelPrefixNodeBytes/8
	case []float64:
		return 16 + len(typed)*8, len(typed) <= maxSnapshotLabelPrefixNodeBytes/8
	case []float32:
		return 16 + len(typed)*4, len(typed) <= maxSnapshotLabelPrefixNodeBytes/4
	case []bool:
		return 16 + len(typed), len(typed) <= maxSnapshotLabelPrefixNodeBytes
	case []interface{}:
		total := 16
		for _, item := range typed {
			itemBytes, ok := snapshotLabelPrefixValueBytes(item, depth+1)
			if !ok || itemBytes > maxSnapshotLabelPrefixNodeBytes-total {
				return 0, false
			}
			total += itemBytes
		}
		return total, true
	case map[string]interface{}:
		total := 32
		for key, item := range typed {
			itemBytes, ok := snapshotLabelPrefixValueBytes(item, depth+1)
			if !ok || len(key) > maxSnapshotLabelPrefixNodeBytes-total || itemBytes > maxSnapshotLabelPrefixNodeBytes-total-len(key) {
				return 0, false
			}
			total += len(key) + itemBytes
		}
		return total, true
	default:
		return 0, false
	}
}

func (tx *BadgerTransaction) cacheSnapshotEdgeByIDLocked(edge *Edge) {
	if tx.comparisonRead {
		return
	}
	edgeBytes, ok := snapshotEdgeBytes(edge)
	if !ok || edgeBytes > maxSnapshotEdgeCacheBytes {
		return
	}
	if _, exists := tx.snapshotEdgeByID[edge.ID]; exists {
		return
	}
	if tx.snapshotEdgeByID == nil {
		tx.snapshotEdgeByID = make(map[EdgeID]*Edge, maxSnapshotEdgeCacheEntries)
		tx.snapshotEdgeBytesByID = make(map[EdgeID]int, maxSnapshotEdgeCacheEntries)
	}
	for len(tx.snapshotEdgeOrder) >= maxSnapshotEdgeCacheEntries || tx.snapshotEdgeBytes > maxSnapshotEdgeCacheBytes-edgeBytes {
		oldest := tx.snapshotEdgeOrder[0]
		tx.snapshotEdgeOrder[0] = ""
		tx.snapshotEdgeOrder = tx.snapshotEdgeOrder[1:]
		tx.snapshotEdgeBytes -= tx.snapshotEdgeBytesByID[oldest]
		delete(tx.snapshotEdgeBytesByID, oldest)
		delete(tx.snapshotEdgeByID, oldest)
	}
	tx.snapshotEdgeOrder = append(tx.snapshotEdgeOrder, edge.ID)
	tx.snapshotEdgeBytesByID[edge.ID] = edgeBytes
	tx.snapshotEdgeBytes += edgeBytes
	tx.snapshotEdgeByID[edge.ID] = copyEdge(edge)
}

func snapshotEdgeBytes(edge *Edge) (int, bool) {
	if edge == nil || edge.ID == "" || edge.StartNode == "" || edge.EndNode == "" {
		return 0, false
	}
	bytes := 96 + len(edge.ID) + len(edge.StartNode) + len(edge.EndNode) + len(edge.Type)
	for key, value := range edge.Properties {
		valueBytes, ok := snapshotLabelPrefixValueBytes(value, 0)
		if !ok || len(key) > maxSnapshotLabelPrefixNodeBytes-bytes || valueBytes > maxSnapshotLabelPrefixNodeBytes-bytes-len(key) {
			return 0, false
		}
		bytes += len(key) + valueBytes
	}
	if bytes > maxSnapshotLabelPrefixNodeBytes {
		return 0, false
	}
	return bytes, true
}

func (tx *BadgerTransaction) getAllCommittedNodesLocked(ctx context.Context) ([]*Node, error) {
	if tx.readTS.IsZero() || tx.readsLiveWriteBehindLocked() {
		// Write-behind reads are read-committed: the flusher may land a
		// buffered commit after the pinned snapshot, so read the latest
		// (overlaid) view instead.
		return tx.engine.AllNodes(ctx)
	}
	return tx.engine.getNodesByLabelVisibleAtWithView(ctx, "", "", tx.readTS, tx.withSnapshotViewLocked)
}

const (
	snapshotAdjacencyCacheMaxNodes   = 128
	snapshotAdjacencyCacheMaxEdgeIDs = 64
)

type snapshotAdjacencyCache struct {
	edgeIDsByNode map[NodeID][]EdgeID
	nodeOrder     []NodeID
}

func (cache *snapshotAdjacencyCache) load(nodeID NodeID) ([]EdgeID, bool) {
	edgeIDs, ok := cache.edgeIDsByNode[nodeID]
	return edgeIDs, ok
}

func (cache *snapshotAdjacencyCache) store(nodeID NodeID, edgeIDs []EdgeID) {
	if len(edgeIDs) > snapshotAdjacencyCacheMaxEdgeIDs {
		return
	}
	if cache.edgeIDsByNode == nil {
		cache.edgeIDsByNode = make(map[NodeID][]EdgeID, snapshotAdjacencyCacheMaxNodes)
	}
	if _, exists := cache.edgeIDsByNode[nodeID]; exists {
		return
	}
	if len(cache.nodeOrder) == snapshotAdjacencyCacheMaxNodes {
		delete(cache.edgeIDsByNode, cache.nodeOrder[0])
		copy(cache.nodeOrder, cache.nodeOrder[1:])
		cache.nodeOrder[len(cache.nodeOrder)-1] = nodeID
	} else {
		cache.nodeOrder = append(cache.nodeOrder, nodeID)
	}
	cache.edgeIDsByNode[nodeID] = edgeIDs
}

func (cache *snapshotAdjacencyCache) clear() {
	cache.edgeIDsByNode = nil
	cache.nodeOrder = nil
}

// getCommittedAdjacentEdgesLocked returns the committed edges one request lists
// at the transaction's view. Under an active snapshot (non-zero read timestamp)
// it resolves against the directional visible-at adjacency index so the cost is
// O(deg(nodeID)) rather than O(E). Pending transaction writes are merged by the
// caller.
func (tx *BadgerTransaction) getCommittedAdjacentEdgesLocked(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error) {
	// Write-behind reads are read-committed: the flusher may land a buffered
	// commit after the pinned snapshot, and buffered-but-unflushed edges are
	// invisible to the pinned view. Read the latest overlaid engine view
	// instead (PR #1043 read-overlay parity). A write-owned node also
	// sees the latest committed adjacency after a later commit (NOR-213).
	latest, locked := tx.adjacencyReadAuthorityLocked(request.Node)
	if latest || request.ReadPolicy == CurrentEdgeMatch {
		edges, err := tx.engine.ReadAdjacentEdges(ctx, request)
		if err != nil {
			return nil, err
		}
		// The engine's current read may borrow immutable cache images. A native
		// transaction returns mutable caller-owned records, just as its pinned
		// reader does; SET/rollback must never edit the retained engine image.
		for at, edge := range edges {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			edges[at] = copyEdge(edge)
			if locked {
				markCurrentReadEdge(edges[at])
			}
		}
		if locked || request.ReadPolicy == CurrentEdgeMatch {
			if err := tx.recordLatestEndpointsLocked(ctx, request.Node, edges, locked); err != nil {
				return nil, err
			}
		}
		return edges, err
	}
	var (
		edges []*Edge
		err   error
	)
	if tx.snapshotDeregister != nil && !tx.comparisonRead {
		edges, err = tx.readCachedSnapshotAdjacentEdgesLocked(ctx, request)
	} else {
		edges, err = tx.engine.readAdjacentEdgesAtWithView(ctx, request, tx.readTS, tx.withSnapshotViewLocked)
	}
	if err == nil && locked {
		// The locked node's snapshot-current read is its last-committed read:
		// the returned relationships and other ends carry that authority.
		for _, edge := range edges {
			markCurrentReadEdge(edge)
		}
		if err := tx.recordLatestEndpointsLocked(ctx, request.Node, edges, locked); err != nil {
			return nil, err
		}
	}
	return edges, err
}

// readCachedSnapshotAdjacentEdgesLocked reads the relationships one request
// lists at the pinned snapshot, reusing and filling the per-transaction
// adjacency cache without materializing the adjacency twice.
//
// A relationship whose current adjacency entry names a requested type is
// answered from that entry when its MVCC head in the snapshot view is live and
// not newer than the read version: no later write can have changed it, so the
// entry's type and endpoints are the read version's and, for a header request,
// its record is not read at all. An entry whose current header is in effect and
// names another type is excluded without a history read. Every other
// relationship is resolved from its snapshot record, so a stale current header
// is never taken as evidence of a historical type. The adjacency cache is
// filled only after the whole view succeeds: a partial edge ID list would make
// a later read of the same node report a truncated adjacency as complete.
func (tx *BadgerTransaction) readCachedSnapshotAdjacentEdgesLocked(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error) {
	var cache *snapshotAdjacencyCache
	switch request.Direction {
	case AdjacentOutgoing, AdjacentBetween:
		cache = &tx.snapshotOutgoingAdjacency
	case AdjacentIncoming:
		cache = &tx.snapshotIncomingAdjacency
	case AdjacentBoth:
		return readBothAdjacentEdges(ctx, request, func(direction AdjacentEdgeRead) ([]*Edge, error) {
			return tx.readCachedSnapshotAdjacentEdgesLocked(ctx, direction)
		})
	default:
		return nil, ErrInvalidData
	}
	if request.Headers && !tx.engine.visibilityFiltered() && tx.relationshipSnapshotCurrentLocked() {
		// The same physical snapshot can use the current header kernel while
		// relationship membership is still at its cut. A node-only peer
		// commit cannot change these headers. Certify again after acquisition:
		// a relationship publication leaves the historical reader authoritative.
		edges, err := tx.engine.adjacentEdgeHeadersCommitted(ctx, request, func(_ context.Context, read func(*badger.Txn) error) error {
			return tx.withSnapshotViewLocked(read)
		})
		if err != nil {
			return nil, err
		}
		if tx.relationshipSnapshotCurrentLocked() {
			return edges, nil
		}
	}

	edgeIDs, cached := cache.load(request.Node)
	edges := make([]*Edge, 0, len(edgeIDs))
	err := tx.withSnapshotViewLocked(func(snapshot *badger.Txn) error {
		var err error
		if !cached {
			prefix := tx.engine.mvccOutgoingAdjacencyPrefixString(request.Node)
			if request.Direction == AdjacentIncoming {
				prefix = tx.engine.mvccIncomingAdjacencyPrefixString(request.Node)
			}
			edgeIDs, err = tx.engine.collectVisibleAdjacencyEdgeIDsInTxn(ctx, snapshot, prefix, tx.readTS)
			if err != nil {
				return err
			}
			edges = make([]*Edge, 0, len(edgeIDs))
		}
		// The current headers are the snapshot's own: an entry whose header is
		// in effect at the read version decides its relationship, and a
		// requested type it does not name excludes it.
		var headers map[EdgeID]*Edge
		var decided map[EdgeID]struct{}
		if request.Headers || len(request.Types) > 0 || request.Other != "" {
			headers, decided, err = tx.engine.adjacentSnapshotHeadersInTxn(ctx, snapshot, request, tx.readTS)
			if err != nil {
				return err
			}
		}
		for _, edgeID := range edgeIDs {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, excluded := decided[edgeID]; excluded {
				continue
			}
			if request.Headers {
				if header := headers[edgeID]; header != nil {
					edges = append(edges, header)
					continue
				}
			}
			var edge *Edge
			decayStable := !tx.engine.visibilityFiltered()
			if cachedEdge, ok := tx.snapshotEdgeByID[edgeID]; ok && decayStable {
				edge = copyEdge(cachedEdge)
			} else {
				var edgeErr error
				edge, edgeErr = tx.engine.getEdgeAtInTxn(snapshot, edgeID, tx.readTS, mvccEntityRead{visibility: visibleRead})
				if edgeErr == ErrNotFound || edgeErr == ErrNotVisibleAtSnapshot {
					continue
				}
				if edgeErr != nil {
					return edgeErr
				}
				if decayStable {
					tx.cacheSnapshotEdgeByIDLocked(edge)
				}
			}
			if !request.admits(edge) {
				continue
			}
			// An entry that cannot decide the request at the read version leaves the
			// snapshot record as the answer; the caller reads no properties itself.
			edges = append(edges, edge)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !cached {
		cache.store(request.Node, edgeIDs)
	}
	return edges, nil
}

// withSnapshotViewLocked keeps every snapshot read on the same physical Badger
// version. The MVCC namespace sequence alone can include an uncommitted peer's
// reservation. Fresh Views would admit that peer halfway through this reader.
// The separate read-only transaction does not enlarge the writer's SSI read set.
func (tx *BadgerTransaction) withSnapshotViewLocked(read func(*badger.Txn) error) error {
	if tx.namespace != "" && tx.engine != nil {
		if err := tx.engine.pendingNamespaceConflict(tx.namespace); err != nil {
			return err
		}
	}

	tx.observed = true
	if tx.snapshotTx != nil {
		// The pinned reader belongs to a Badger handle the engine may have closed
		// since this transaction began; the engine closed outcome is returned
		// through the same owner that converts a closed handle panic (NOR-358).
		return recoverBadgerClosedPanic(func() error { return read(tx.snapshotTx) })
	}
	// Legacy manually constructed transactions lack a lifetime-pinned reader.
	return tx.engine.withView(read)
}

// snapshotHeadConflict is the one rule for whether a peer's head of entity
// id was published after this transaction's cut: its version is newer than
// the boundary (snapshotIsolationConflict), or it is in the cut's copy of the
// reservation ledger and neither the transaction's snapshot nor its buffer
// prefix holds it (publishedBeforeCut). The same rule answers for a peer the
// write-behind flusher has replayed and for one that committed to Badger
// itself (mvccReservations). Without write-behind it also compares physical
// publication versions: namespace MVCC reservations can predate this reader
// even when their data commits later. A separate read transaction preserves
// the existing consumer conflict shape without adding planning reads to the
// writer's Badger SSI set.
func (tx *BadgerTransaction) snapshotHeadConflict(kind bufferedEntityKind, id string, version MVCCVersion) (bool, error) {
	if tx.snapshotIsolationConflict(version) {
		return true, nil
	}
	if tx.inflightAtBegin.holds(tx.namespace, version) {
		seen, err := tx.publishedBeforeCut(kind, id, version)
		if err != nil {
			return false, err
		}
		if !seen {
			return true, nil
		}
	}
	key := tx.mvccHeadKey(kind, id)
	// The physical-version guard exists for peers that committed after the
	// pinned snapshot. Under write-behind the flusher is the only writer
	// landing heads mid-transaction and its heads are backdated to ACK
	// time, so the MVCC comparison above is authoritative and the
	// physical-version check would report false conflicts.
	if tx.snapshotTx == nil || key == nil || tx.readsLiveWriteBehindLocked() {
		return false, nil
	}
	var changed bool
	err := tx.engine.withView(func(view *badger.Txn) error {
		var err error
		changed, err = tx.snapshotHeadConflictInView(view, key, version)
		return err
	})
	return changed, err
}

func (tx *BadgerTransaction) snapshotHeadConflictInView(view *badger.Txn, key []byte, version MVCCVersion) (bool, error) {
	if tx.snapshotIsolationConflict(version) {
		return true, nil
	}
	if tx.snapshotTx == nil || key == nil || tx.readsLiveWriteBehindLocked() {
		return false, nil
	}
	item, err := view.Get(key)
	if err == badger.ErrKeyNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return item.Version() > tx.snapshotTx.ReadTs(), nil
}

// snapshotHeadVersionConflict is snapshotHeadConflict for a head whose
// physical version the caller already read.
func (tx *BadgerTransaction) snapshotHeadVersionConflict(kind bufferedEntityKind, id string, version MVCCVersion, physicalVersion uint64) (bool, error) {
	if tx.snapshotIsolationConflict(version) {
		return true, nil
	}
	if tx.inflightAtBegin.holds(tx.namespace, version) {
		seen, err := tx.publishedBeforeCut(kind, id, version)
		if err != nil {
			return false, err
		}
		if !seen {
			return true, nil
		}
	}
	return tx.snapshotTx != nil && !tx.readsLiveWriteBehindLocked() && physicalVersion > tx.snapshotTx.ReadTs(), nil
}

// mvccHeadKey is the head key of entity id for the physical-version check.
func (tx *BadgerTransaction) mvccHeadKey(kind bufferedEntityKind, id string) []byte {
	if kind == bufferedEdgeEntity {
		return tx.engine.mvccEdgeHeadKeyStringLookup(EdgeID(id))
	}
	return tx.engine.mvccNodeHeadKeyStringLookup(NodeID(id))
}

// publishedBeforeCut reports whether this transaction's cut already holds
// version of entity id: its buffer prefix acknowledged it, or its physical
// snapshot holds that head. A version in the cut's copy of the reservation
// ledger that the cut does not hold was published after the cut.
func (tx *BadgerTransaction) publishedBeforeCut(kind bufferedEntityKind, id string, version MVCCVersion) (bool, error) {
	if tx.beginPresence.holdsVersion(tx.namespace, version) {
		return true, nil
	}
	if tx.snapshotTx == nil {
		return false, nil
	}
	var head MVCCHead
	var err error
	if kind == bufferedEdgeEntity {
		head, err = tx.engine.loadEdgeMVCCHeadInTxn(tx.snapshotTx, EdgeID(id))
	} else {
		head, err = tx.engine.loadNodeMVCCHeadInTxn(tx.snapshotTx, NodeID(id))
	}
	if err == ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return head.Version.CommitSequence == version.CommitSequence, nil
}
