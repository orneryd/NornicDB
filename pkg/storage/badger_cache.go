package storage

import (
	"container/list"
	"maps"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/util"
)

// =============================================================================
// BADGER ENGINE CACHE INVARIANTS + INVALIDATION
// =============================================================================
//
// This module centralizes cache writes/invalidations for BadgerEngine.
//
// Invariants:
//   - Full and query node images share a byte budget, including hydrated
//     vector payloads. Query reads keep their lightweight decoded image
//     instead of deep-copying a full cached image's stored chunks.
//   - Cached images and returned images are detached, so callers cannot
//     mutate cached state.
//   - Edge type cache is an acceleration structure for GetEdgesByType and must
//     be invalidated whenever edges of a type are created/deleted OR when an
//     edge changes its Type.
//   - Cached node/edge counts are maintained on successful mutations to keep
//     Stats() O(1).
//
// Durable write scopes revoke affected cache entries before the physical
// timestamp becomes readable. The commit writer installs one final body per
// key after derived publication. cacheOn* retains index/count transitions;
// cacheFill* admits read images against their captured source version.

type nodeBodyCacheEntry struct {
	// nil coverage means a complete body; otherwise it includes known-absent keys.
	coverage    map[string]struct{}
	current     bool // admitted by a latest point read; durable writes revoke this entry
	itemVersion uint64
	readTs      uint64 // physical snapshot that supplied this body
	node        *Node
	bytes       int64
	lruElement  *list.Element
	referenced  atomic.Bool
}

// cacheGeneration orders a read cache's fills against its writes (#1024).
// A read fills the cache with what it read after its read ends, so without
// it a read that started before a write could put back the version that
// write had just cached or removed, and later reads would return it. Every
// write to the cache (an entity written, deleted or invalidated) advances
// the generation while holding the cache's lock; a read captures it before
// it opens its view and, under the same lock, fills only if it hasn't
// moved.
type cacheGeneration struct{ n atomic.Uint64 }

func (g *cacheGeneration) current() uint64 { return g.n.Load() }

// advance records a write; the caller holds the cache's lock.
func (g *cacheGeneration) advance() { g.n.Add(1) }

// copyNodeForReadCache avoids copying an image that cannot fit the byte
// budget. Cache admission itself is serialized in putNodeLocked.
func (b *BadgerEngine) copyNodeForReadCache(node *Node) *Node {
	if node == nil || EstimateNodeReadCacheBytes(node) > b.nodeReadCacheLimit() {
		return nil
	}
	cached := copyNode(node)
	cached.setCurrentReadOrigin(false)
	return cached
}

// cacheStoreNode caches an eligible node as written (a write: see
// cacheGeneration). An ineligible replacement still invalidates every older
// image, including a query image from before this write.
func (b *BadgerEngine) cacheStoreNode(node *Node, source uint64) {
	if node == nil {
		return
	}
	b.cacheStoreNodeImage(node, b.copyNodeForReadCache(node), source)
}

// cacheStoreNodeImage admits a detached cache body. A commit's private final
// image may supply an independently copied body that shares its immutable
// chunk slices; ordinary callers continue to supply a fully deep copy.
func (b *BadgerEngine) cacheStoreNodeImage(node, cached *Node, source uint64) {
	// Prepare immutable state before publication. Ordinary cache-hit copies
	// inherit this same owner record without allocating another one.
	if cached != nil {
		state := cached.runtimeState()
		state.currentReadOrigin = false
		state.writeOwnedReadOrigin = false
		state.handed, state.partial = nil, false
		state.embeddingOwner, state.embeddingOwnerID = b, node.ID
		state.embeddingRevision, state.embeddingAttempt = EmbeddingBodyRevision{}, nil
		cached.setRuntimeState(state)
	}
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < b.durableCaches.nodeFloor(node.ID) {
		return
	}
	b.nodeCacheGen.lockInvalidation(&b.nodeCacheMu)
	b.deleteNodeReadCacheLocked(node.ID, nodeReadCacheQuery)
	if cached != nil {
		b.putNodeLocked(cached, nodeReadCacheFull)
	} else {
		b.deleteNodeReadCacheLocked(node.ID, nodeReadCacheFull)
	}
	b.nodeCacheMu.Unlock()
	b.cacheDeleteNode(node.ID, nodeCacheBodyOnly)
}

// cacheFillNode caches node as read by a read that captured gen before it
// read; a write since then means node may be stale, and it isn't cached.
// The read owns node, so it copies before taking either cache admission lock.
func (b *BadgerEngine) cacheFillNode(gen uint64, node *Node, mode nodeReadCacheMode, source uint64) {
	if node == nil {
		return
	}
	cached := b.copyNodeForReadCache(node)
	if cached == nil {
		return
	}
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < b.durableCaches.nodeFloor(node.ID) {
		return
	}
	b.nodeCacheMu.Lock()
	if b.nodeCacheGen.current() != gen {
		b.nodeCacheMu.Unlock()
		return
	}
	if mode == nodeReadCacheQuery {
		if full := b.nodeCache[node.ID]; full == nil || len(full.ChunkEmbeddings) > 0 {
			b.putNodeLocked(cached, nodeReadCacheQuery)
		}
		b.nodeCacheMu.Unlock()
		return
	}
	b.putNodeLocked(cached, nodeReadCacheFull)
	b.nodeCacheMu.Unlock()
	b.cacheDeleteNode(node.ID, nodeCacheBodyOnly)
}

// cacheFillLabelNodes offers the cache the query images a scan of a label
// read: those of the label's nodes the cache held no image of. ids are the
// label's nodes.
//
// One image always finds room, because putNodeLocked makes it by removing
// others, the label's own among them. So the images of a label that are
// together more than the byte budget would only push each other out, and
// every scan would read them again. The cache therefore admits the offered
// images, each as cacheFillNode admits one, only when its budget holds the
// label's query images together: the ones it holds of ids now and the
// offered ones, counted as putNodeLocked counts them. Otherwise it admits
// none and reports false.
//
// The count is of what the cache holds when it is asked. An image it has
// evicted or invalidated is no longer counted, so a label that fits is
// admitted again after either, and a label is refused only when its images
// are in fact more than the budget.
func (b *BadgerEngine) cacheFillLabelNodes(gen uint64, ids []NodeID, offered []*Node, source uint64) bool {
	limit := b.nodeReadCacheLimit()
	var bytes int64
	fresh := make(map[NodeID]struct{}, len(offered))
	for _, node := range offered {
		fresh[node.ID] = struct{}{}
		if bytes += EstimateNodeReadCacheBytes(node); bytes > limit {
			return false
		}
	}
	b.nodeCacheMu.RLock()
	for _, id := range ids {
		if _, again := fresh[id]; again {
			continue
		}
		if image := b.queryNodeCache[id]; image != nil {
			if bytes += EstimateNodeReadCacheBytes(image); bytes > limit {
				break
			}
		}
	}
	b.nodeCacheMu.RUnlock()
	if bytes > limit {
		return false
	}
	for _, node := range offered {
		b.cacheFillNode(gen, node, nodeReadCacheQuery, source)
	}
	return true
}

// putNodeLocked stores an already-copied body in the selected cache while the
// caller holds nodeCacheMu. A full read may coexist with a lightweight query
// image; a write invalidates that image before entering this owner.
func (b *BadgerEngine) putNodeLocked(copied *Node, mode nodeReadCacheMode) {
	bytes := EstimateNodeReadCacheBytes(copied)
	limit := b.nodeReadCacheLimit()
	if bytes > limit {
		b.deleteNodeReadCacheLocked(copied.ID, mode)
		return
	}
	b.removeNodeReadCacheImageLocked(copied.ID, mode)
	// Evict individual immutable images instead of clearing every hot node
	// when one large vector payload reaches the budget.
	// Starting a map iterator can scan a large, sparsely populated cache even
	// when the first loop body immediately breaks. Prove room before entering
	// either iterator; eviction and its accounting remain owned by this path.
	if b.nodeCacheBytes+bytes > limit || (b.nodeCacheMaxEntries > 0 && len(b.nodeCache) >= b.nodeCacheMaxEntries && mode != nodeReadCacheQuery) {
		for id := range b.nodeCache {
			if b.nodeCacheBytes+bytes <= limit && (b.nodeCacheMaxEntries <= 0 || len(b.nodeCache) < b.nodeCacheMaxEntries || mode == nodeReadCacheQuery) {
				break
			}
			b.removeNodeReadCacheImageLocked(id, nodeReadCacheFull)
		}
		b.shrinkNodeReadCacheLocked(nodeReadCacheFull)
	}
	if b.nodeCacheBytes+bytes > limit || (b.nodeCacheMaxEntries > 0 && len(b.queryNodeCache) >= b.nodeCacheMaxEntries && mode == nodeReadCacheQuery) {
		for id := range b.queryNodeCache {
			if b.nodeCacheBytes+bytes <= limit && (b.nodeCacheMaxEntries <= 0 || len(b.queryNodeCache) < b.nodeCacheMaxEntries || mode != nodeReadCacheQuery) {
				break
			}
			b.removeNodeReadCacheImageLocked(id, nodeReadCacheQuery)
		}
		b.shrinkNodeReadCacheLocked(nodeReadCacheQuery)
	}
	if mode == nodeReadCacheQuery {
		if b.queryNodeCache == nil {
			b.queryNodeCache = make(map[NodeID]*Node)
		}
		b.queryNodeCache[copied.ID] = copied
		b.queryNodeCachePeak = max(b.queryNodeCachePeak, len(b.queryNodeCache))
		b.nodeCacheBytes += bytes
		return
	}
	if b.nodeCache == nil {
		b.nodeCache = make(map[NodeID]*Node)
	}
	b.nodeCache[copied.ID] = copied
	b.nodeCachePeak = max(b.nodeCachePeak, len(b.nodeCache))
	b.nodeCacheBytes += bytes
}

func (b *BadgerEngine) nodeReadCacheLimit() int64 {
	if b.nodeCacheMaxBytes > 0 {
		return b.nodeCacheMaxBytes
	}
	return defaultBadgerNodeCacheMaxBytes
}

// EstimateNodeReadCacheBytes estimates the resident bytes of a decoded node,
// including typed property lists and all embeddings. Use this cost for caches
// and scan batches retaining complete rows, e.g. batchBytes +=
// storage.EstimateNodeReadCacheBytes(node).
func EstimateNodeReadCacheBytes(node *Node) int64 {
	return EstimateNodeBytes(node, util.EstimateCacheValueBytes)
}

// EstimateNodeBytes is that formula with size for the values of the properties.
func EstimateNodeBytes(node *Node, size func(any) int64) int64 {
	if node == nil {
		return 0
	}
	bytes := estimateNodeBodyBytes(node, size)
	for _, chunk := range node.ChunkEmbeddings {
		bytes += 24 + int64(len(chunk))*4
	}
	for name, vector := range node.NamedEmbeddings {
		bytes += 48 + int64(len(name)) + int64(len(vector))*4
	}
	return bytes
}

// deleteNodeReadCacheLocked completes a standalone removal under nodeCacheMu.
func (b *BadgerEngine) deleteNodeReadCacheLocked(id NodeID, mode nodeReadCacheMode) {
	if b.removeNodeReadCacheImageLocked(id, mode) {
		b.shrinkNodeReadCacheLocked(mode)
	}
}

// removeNodeReadCacheImageLocked accounts for an eviction or replacement.
// Batched callers shrink the affected table once after the removals.
func (b *BadgerEngine) removeNodeReadCacheImageLocked(id NodeID, mode nodeReadCacheMode) bool {
	cache := b.nodeCache
	if mode == nodeReadCacheQuery {
		cache = b.queryNodeCache
	}
	node, present := cache[id]
	if !present {
		return false
	}
	if node != nil {
		b.nodeCacheBytes -= EstimateNodeReadCacheBytes(node)
	}
	delete(cache, id)
	return true
}

func (b *BadgerEngine) shrinkNodeReadCacheLocked(mode nodeReadCacheMode) {
	if mode == nodeReadCacheQuery {
		shrinkCacheMap(&b.queryNodeCache, &b.queryNodeCachePeak)
		return
	}
	shrinkCacheMap(&b.nodeCache, &b.nodeCachePeak)
}

func (b *BadgerEngine) resetNodeReadCachesLocked() {
	b.nodeCache = nil
	b.queryNodeCache = nil
	b.nodeCachePeak, b.queryNodeCachePeak = 0, 0
	b.nodeCacheBytes = 0
}

// nodeReadCacheImageLocked selects an immutable current-value image. A query
// read never borrows hydrated chunks from a full image: its first read decodes
// the lightweight storage image, and subsequent point/label reads reuse that
// query image. A read of the body alone (nodeReadCacheProjection: labels,
// properties and metadata, with no vector returned) is served by either
// image, since both hold the body: the two caches share one byte budget, and
// the query image can be what is left of a node. The caller holds nodeCacheMu
// for reading.
func (b *BadgerEngine) nodeReadCacheImageLocked(id NodeID, mode nodeReadCacheMode) (*Node, bool) {
	if mode == nodeReadCacheQuery {
		if query, found := b.queryNodeCache[id]; found {
			return query, true
		}
	}
	node, found := b.nodeCache[id]
	if found && mode == nodeReadCacheQuery && len(node.ChunkEmbeddings) > 0 {
		return nil, false
	}
	if !found && mode == nodeReadCacheProjection {
		node, found = b.queryNodeCache[id]
	}
	return node, found
}

// cacheLoadQueryNode returns a caller-owned copy of id's GetQueryNode entry,
// including any in-memory vectors.
// Cached query images are immutable, so their copies can be made after the
// map lookup releases its read lock.
func (b *BadgerEngine) cacheLoadQueryNode(id NodeID) (*Node, bool) {
	b.nodeCacheMu.RLock()
	cached, ok := b.queryNodeCache[id]
	b.nodeCacheMu.RUnlock()
	if !ok {
		return nil, false
	}
	return copyNode(cached), true
}

type nodeBodyCacheRead struct {
	version  uint64
	node     *Node
	missing  []string
	complete bool
}

func (b *BadgerEngine) cacheLoadNodeBody(id NodeID, itemVersion uint64, properties []string, access nodeBodyAccess) (*Node, bool) {
	read := b.readNodeBodyCache(id, itemVersion, properties, access, false, false)
	return read.node, read.complete
}

// readNodeBodyCache can retain covered fields while listing exactly the missing
// fields of a wider projection. Complete-body callers never accept partials.
func (b *BadgerEngine) readNodeBodyCache(id NodeID, itemVersion uint64, properties []string, access nodeBodyAccess, allowPartial, currentOnly bool) nodeBodyCacheRead {
	if id == "" {
		return nodeBodyCacheRead{}
	}
	b.nodeBodyCacheMu.RLock()
	entry, ok := b.nodeBodyCache[id]
	if !ok || entry.node == nil || (currentOnly && !entry.current) || (!currentOnly && entry.itemVersion != itemVersion) {
		b.nodeBodyCacheMu.RUnlock()
		if ok && !currentOnly {
			b.nodeBodyCacheMu.Lock()
			if current := b.nodeBodyCache[id]; current == entry {
				b.deleteNodeBodyCacheEntryLocked(id, entry)
			}
			b.nodeBodyCacheMu.Unlock()
		}
		return nodeBodyCacheRead{}
	}
	var missing []string
	if entry.coverage != nil {
		if properties == nil {
			b.nodeBodyCacheMu.RUnlock()
			return nodeBodyCacheRead{}
		}
		for _, name := range properties {
			if _, covered := entry.coverage[name]; !covered {
				if !allowPartial {
					b.nodeBodyCacheMu.RUnlock()
					return nodeBodyCacheRead{}
				}
				missing = append(missing, name)
			}
		}
	}
	entry.referenced.Store(true)
	node := entry.node
	// A lazy fill must always own its result before merging freshly decoded data.
	if access != nodeBodyBorrowed || len(missing) > 0 {
		node = projectCachedNodeForRead(node, properties, true)
	}
	b.nodeBodyCacheMu.RUnlock()
	return nodeBodyCacheRead{version: entry.itemVersion, node: node, missing: missing, complete: len(missing) == 0}
}

// markNodeBodyCurrent uses the same generation and durable source-floor proof
// as current-value point-cache publication. Snapshot fills never grant this bit.
// The entry is still revoked by the canonical durable invalidation owner.
func (b *BadgerEngine) markNodeBodyCurrent(id NodeID, version, source, generation uint64) {
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < b.durableCaches.nodeFloor(id) || generation != b.nodeCacheGen.current() {
		return
	}
	b.nodeBodyCacheMu.Lock()
	if entry := b.nodeBodyCache[id]; entry != nil && entry.itemVersion == version {
		entry.current = true
	}
	b.nodeBodyCacheMu.Unlock()
}

// nodeBodyCacheable reports whether a decoded body can be cached without
// loss. A cached body carries no vectors, and a hit hydrates only the chunk
// vectors the codec stored under their own keys (loadNodeEmbeddingState).
// Named vectors always live inline in the body, and chunk vectors do unless
// the codec moved them out, so a body holding either of those is never
// cached: every read decodes it again, as reads did before the cache.
func nodeBodyCacheable(node *Node) bool {
	if len(node.NamedEmbeddings) > 0 {
		return false
	}
	return len(node.ChunkEmbeddings) == 0 || node.RuntimeMetadata().EmbeddingsStoredSeparately
}

// projectedLabelBodyAdmission shares the scan's existing population decision.
// Unknown counts keep normal admission; a known oversized population must not
// churn the body cache on each full walk.
func (b *BadgerEngine) projectedLabelBodyAdmission(labelled int64) bool {
	return labelled < 0 || b.nodeCacheMaxEntries <= 0 || labelled <= int64(b.nodeCacheMaxEntries)
}

// pinnedBodyAtCut returns a detached complete body, or for a private image one
// that refers to the cached texts and lists, only when the same
// physical snapshot supplied it. A different cut must establish the item
// version again, even if no invalidation has been observed.
func (b *BadgerEngine) pinnedBodyAtCut(id NodeID, readTs uint64, private bool) *Node {
	b.nodeBodyCacheMu.RLock()
	entry := b.nodeBodyCache[id]
	if entry == nil || readTs == 0 || entry.readTs != readTs || entry.coverage != nil || entry.itemVersion == 0 || entry.itemVersion > readTs || entry.node == nil || entry.node.RuntimeMetadata().EmbeddingsStoredSeparately {
		b.nodeBodyCacheMu.RUnlock()
		return nil
	}
	entry.referenced.Store(true)
	node, version := entry.node, entry.itemVersion
	b.nodeBodyCacheMu.RUnlock()
	var result *Node
	if private {
		result = privateBody(node)
	} else {
		result = projectCachedNodeForRead(node, nil, true)
	}
	b.bindNodeReadSource(result, id, version)
	return result
}

// admitPinnedBody gives the oldest body a second chance at capacity.
// A miss advances the clock by at most one hot entry, then skips the fill.
// Otherwise a walk just larger than the cache would age the entire clock
// on its first miss, then replace every entry just before its next use.
// This is only a hint. cacheStoreNodeBody still enforces both limits and
// the durable read floor under its own locks.
func (b *BadgerEngine) admitPinnedBody(id NodeID) bool {
	b.nodeBodyCacheMu.Lock()
	defer b.nodeBodyCacheMu.Unlock()
	if b.nodeCacheMaxEntries <= 0 || len(b.nodeBodyCache) < b.nodeCacheMaxEntries || b.nodeBodyCache[id] != nil {
		return true
	}
	return !b.giveBodySecondChanceLocked()
}

func (b *BadgerEngine) giveBodySecondChanceLocked() bool {
	oldest := b.nodeBodyCacheLRU.Back()
	if oldest == nil || len(b.nodeBodyCache) <= 1 {
		return false
	}
	entry := b.nodeBodyCache[oldest.Value.(NodeID)]
	if entry == nil || !entry.referenced.Swap(false) {
		return false
	}
	b.nodeBodyCacheLRU.MoveToFront(oldest)
	return true
}

func (b *BadgerEngine) cacheStoreNodeBody(id NodeID, itemVersion uint64, node *Node, source uint64, projection ...[]string) {
	b.keepNodeBody(id, itemVersion, node, source, false, projection...)
}

// keepNodeBody is cacheStoreNodeBody; with private, node is a private image,
// whose texts and lists the entry refers to instead of copying them.
func (b *BadgerEngine) keepNodeBody(id NodeID, itemVersion uint64, node *Node, source uint64, private bool, projection ...[]string) {
	if id == "" || node == nil {
		return
	}
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < b.durableCaches.nodeFloor(id) {
		return
	}
	if !nodeBodyCacheable(node) {
		return
	}
	var cached *Node
	if private {
		cached = privateBody(node)
	} else {
		cached = copyNodeWithoutEmbeddings(node)
	}
	var coverage map[string]struct{}
	if len(projection) > 0 && projection[0] != nil {
		// The physical identity belongs to the immutable cached image. Bind it
		// once here rather than rebuilding runtime records on every cache hit.
		b.bindNodeReadSource(cached, id, itemVersion)
		coverage = make(map[string]struct{}, len(projection[0]))
		for _, name := range projection[0] {
			coverage[strings.Clone(name)] = struct{}{}
		}
	}
	b.nodeBodyCacheMu.Lock()
	previous := b.nodeBodyCache[id]
	if previous != nil && previous.itemVersion == itemVersion && coverage != nil {
		if previous.coverage == nil {
			b.nodeBodyCacheMu.Unlock()
			return
		}
		// One entity/version entry accumulates all fields read so far, including
		// known-absent keys. Cached values are immutable; caller results are copies.
		for name := range previous.coverage {
			coverage[name] = struct{}{}
		}
		if cached.Properties == nil {
			cached.Properties = make(map[string]any, len(previous.node.Properties))
		}
		for name, value := range previous.node.Properties {
			if _, present := cached.Properties[name]; !present {
				cached.Properties[name] = value
			}
		}
	}
	retainedBytes := estimateNodeBodyCacheBytes(cached) + 8 // physical read timestamp
	if coverage != nil {
		retainedBytes += 64
		for name := range coverage {
			retainedBytes += int64(32 + len(name))
		}
	}
	if retainedBytes > b.nodeBodyCacheMaxBytes {
		b.nodeBodyCacheMu.Unlock()
		return
	}
	if previous != nil {
		b.removeNodeBodyCacheEntryLocked(id, previous)
	}
	entry := &nodeBodyCacheEntry{readTs: source, itemVersion: itemVersion, node: cached, bytes: retainedBytes, coverage: coverage}
	if previous != nil && previous.itemVersion == itemVersion {
		entry.current = previous.current
	}
	entry.referenced.Store(true)
	entry.lruElement = b.nodeBodyCacheLRU.PushFront(id)
	if b.nodeBodyCache == nil {
		b.nodeBodyCache = make(map[NodeID]*nodeBodyCacheEntry)
	}
	b.nodeBodyCache[id] = entry
	b.nodeBodyCachePeak = max(b.nodeBodyCachePeak, len(b.nodeBodyCache))
	b.nodeBodyCacheBytes += retainedBytes
	for (b.nodeCacheMaxEntries > 0 && len(b.nodeBodyCache) > b.nodeCacheMaxEntries) ||
		(b.nodeBodyCacheMaxBytes > 0 && b.nodeBodyCacheBytes > b.nodeBodyCacheMaxBytes) {
		oldest := b.nodeBodyCacheLRU.Back()
		if oldest == nil {
			break
		}
		oldestID := oldest.Value.(NodeID)
		oldestEntry := b.nodeBodyCache[oldestID]
		if b.giveBodySecondChanceLocked() {
			continue
		}
		b.removeNodeBodyCacheEntryLocked(oldestID, oldestEntry)
	}
	shrinkCacheMap(&b.nodeBodyCache, &b.nodeBodyCachePeak)
	b.nodeBodyCacheMu.Unlock()
}

// deleteNodeBodyCacheEntryLocked completes a standalone removal under
// nodeBodyCacheMu. Admission uses the removal owner directly and shrinks
// after replacing the entry and evicting to the budget.
func (b *BadgerEngine) deleteNodeBodyCacheEntryLocked(id NodeID, entry *nodeBodyCacheEntry) {
	b.removeNodeBodyCacheEntryLocked(id, entry)
	shrinkCacheMap(&b.nodeBodyCache, &b.nodeBodyCachePeak)
}

func (b *BadgerEngine) removeNodeBodyCacheEntryLocked(id NodeID, entry *nodeBodyCacheEntry) {
	delete(b.nodeBodyCache, id)
	if entry == nil {
		return
	}
	b.nodeBodyCacheBytes -= entry.bytes
	if b.nodeBodyCacheBytes < 0 {
		b.nodeBodyCacheBytes = 0
	}
	if entry.lruElement != nil {
		b.nodeBodyCacheLRU.Remove(entry.lruElement)
	}
}

func estimateNodeBodyCacheBytes(node *Node) int64 {
	return estimateNodeBodyBytes(node, util.EstimateCacheValueBytes)
}

func estimateNodeBodyBytes(node *Node, size func(any) int64) int64 {
	if node == nil {
		return 0
	}
	bytes := int64(128 + len(node.ID))
	for _, label := range node.Labels {
		bytes += int64(16 + len(label))
	}
	return bytes + estimateEntityPropertyBytes(node.Properties, size) + estimateEntityPropertyBytes(node.EmbedMeta, size)
}

// EstimateEdgeReadCacheBytes estimates a decoded relationship's resident body,
// including typed property lists. Like EstimateNodeReadCacheBytes, it is used
// by an owner retaining an image through a cache, batch or read callback.
func EstimateEdgeReadCacheBytes(edge *Edge) int64 {
	return estimateEdgeBodyBytes(edge, util.EstimateCacheValueBytes)
}

func estimateEdgeBodyBytes(edge *Edge, size func(any) int64) int64 {
	if edge == nil {
		return 0
	}
	bytes := int64(160 + len(edge.ID) + len(edge.StartNode) + len(edge.EndNode) + len(edge.Type))
	return bytes + estimateEntityPropertyBytes(edge.Properties, size)
}

func estimateEntityPropertyBytes(properties map[string]any, size func(any) int64) int64 {
	var bytes int64
	for key, value := range properties {
		bytes += int64(32+len(key)) + size(value)
	}
	return bytes
}

// cacheLoadEdge returns the cached edge pointer if present.
//
// The pointer is shared with the cache and any other caller that took a
// hit since the last write. Callers MUST treat the returned edge as
// immutable; any mutation must clone via CopyEdge first. The cached body
// is replaced wholesale on UpdateEdge / CreateEdge and dropped on
// DeleteEdge, so a stable read keeps observing the value at the moment
// of the cache hit even if a concurrent writer races.
//
// This is the hot path for BFS traversals (shortestPath, variable-length
// MATCH). Profiling showed a per-hit copyEdge was ~33% of the warm
// shortestPath benchmark. None of the current Get*Edges callers mutate
// the returned edges, so sharing is correct.
func (b *BadgerEngine) cacheLoadEdge(id EdgeID) (*Edge, bool) {
	b.edgeCacheMu.RLock()
	cached, ok := b.edgeCache[id]
	b.edgeCacheMu.RUnlock()
	if !ok || cached == nil {
		return nil, false
	}
	return cached, true
}

// cacheLoadEdgeForRead keeps the cache shortcut inside its source view. A
// newer final image must never replace a body in an older captured transaction.
func (b *BadgerEngine) cacheLoadEdgeForRead(id EdgeID, readTs uint64) (*Edge, bool) {
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	b.edgeCacheMu.RLock()
	defer b.edgeCacheMu.RUnlock()
	version := b.edgeCacheSources[id].readTs
	edge := b.edgeCache[id]
	// Every installed image already passed its source floor, and durability
	// removes affected entries before publication. A coarsened fill floor
	// must not reject an unrelated entry that remains valid in this view.
	return edge, edge != nil && version != 0 && version <= readTs
}

// cacheStoreEdge inserts edge into the per-engine edge body cache as written
// (a write: see cacheGeneration). Stores a deep copy so callers cannot
// mutate the cached state.
func (b *BadgerEngine) cacheStoreEdge(edge *Edge, source uint64) {
	if edge == nil {
		return
	}
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < b.durableCaches.edgeFloor(edge.ID) {
		return
	}
	b.edgeCacheGen.lockInvalidation(&b.edgeCacheMu)
	b.putEdgeLocked(edge, 0, source)
	b.edgeCacheMu.Unlock()
}

// cacheFillEdge caches edge as read by a read that captured gen before it
// read, unless the edge cache was written since.
func (b *BadgerEngine) cacheFillEdge(gen uint64, edge *Edge, source uint64) {
	b.cacheFillEdgeAtVersion(gen, edge, 0, source)
}

func (b *BadgerEngine) cacheFillEdgeAtVersion(gen uint64, edge *Edge, version uint64, source uint64) {
	if edge == nil {
		return
	}
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	readTs := source
	if readTs < b.durableCaches.edgeFloor(edge.ID) {
		return
	}
	b.edgeCacheMu.Lock()
	if b.edgeCacheGen.current() == gen {
		b.putEdgeLocked(edge, version, readTs)
	}
	b.edgeCacheMu.Unlock()
}

// Keep the admission charge with the physical version and read cut. Removing
// an image never has to walk a large property list again under edgeCacheMu.
type edgeCacheSource struct {
	version uint64
	readTs  uint64
	bytes   int64
}

// makeRelationshipCacheRoom evicts complete entries only when necessary.
// The caller holds the cache lock and has already removed the old image.
// The removal callback also retires the entry's charge and provenance.
func makeRelationshipCacheRoom[K comparable, V any](entries map[K]V, countLimit int, used *int64, available int64, remove func(K)) {
	fits := func() bool { return *used <= available && (countLimit <= 0 || len(entries) < countLimit) }
	if fits() {
		return
	}
	for key := range entries {
		remove(key)
		if fits() {
			break
		}
	}
}

// putEdgeLocked replaces an immutable relationship image under edgeCacheMu.
// Invalidate the old image even when its replacement cannot be admitted.
func (b *BadgerEngine) putEdgeLocked(edge *Edge, version uint64, source uint64) {
	b.deleteEdgeLocked(edge.ID)
	cost := estimateEdgeBodyBytes(edge, util.EstimateCacheValueBytes)
	limit := b.nodeReadCacheLimit()
	if cost > limit {
		return
	}
	makeRelationshipCacheRoom(b.edgeCache, b.edgeCacheMaxItems, &b.edgeCacheBytes, limit-cost, b.deleteEdgeLocked)
	if b.edgeCache == nil {
		b.edgeCache = make(map[EdgeID]*Edge)
	}
	if b.edgeCacheSources == nil {
		b.edgeCacheSources = make(map[EdgeID]edgeCacheSource)
	}
	cached := copyEdge(edge)
	cached.currentReadOrigin = false
	cached.writeOwnedReadOrigin = false
	cached.handed = nil
	b.edgeCache[edge.ID] = cached
	b.edgeCacheSources[edge.ID] = edgeCacheSource{version: version, readTs: source, bytes: cost}
	b.edgeCacheBytes += cost
	b.edgeCachePeak = max(b.edgeCachePeak, len(b.edgeCache))
	b.shrinkEdgeCacheLocked()
}

// Shrink the body and provenance maps together under edgeCacheMu.
func (b *BadgerEngine) shrinkEdgeCacheLocked() {
	if cacheMapNeedsShrink(b.edgeCachePeak, len(b.edgeCache)) {
		b.edgeCachePeak = len(b.edgeCache)
		b.edgeCache = compactCacheMap(b.edgeCache)
		b.edgeCacheSources = compactCacheMap(b.edgeCacheSources)
	}
}

func (b *BadgerEngine) deleteEdgeLocked(id EdgeID) {
	b.edgeCacheBytes -= b.edgeCacheSources[id].bytes
	delete(b.edgeCache, id)
	delete(b.edgeCacheSources, id)
}

// lockInvalidation begins the mutation owned by this cache generation. The
// caller releases mu after its typed cache changes are complete.
func (generation *cacheGeneration) lockInvalidation(mu *sync.RWMutex) {
	mu.Lock()
	generation.advance()
}

// cacheDeleteEdge drops an edge from the body cache. Called from the edge
// mutation lifecycle hooks below.
func (b *BadgerEngine) cacheDeleteEdge(id EdgeID) {
	if id == "" {
		return
	}
	b.edgeCacheGen.lockInvalidation(&b.edgeCacheMu)
	b.deleteEdgeLocked(id)
	b.shrinkEdgeCacheLocked()
	b.edgeCacheMu.Unlock()
}

// cacheInvalidateEdges clears the entire edge body cache. Used by bulk
// delete and other callers that can't enumerate affected IDs cheaply.
func (b *BadgerEngine) cacheInvalidateEdges() {
	b.edgeCacheGen.lockInvalidation(&b.edgeCacheMu)
	b.edgeCache = nil
	b.edgeCacheSources = nil
	b.edgeCachePeak, b.edgeCacheBytes = 0, 0
	b.edgeCacheMu.Unlock()
}

// edgeTypeCacheFill admits a complete type result only if its captured
// generation and durable read cut are still current.
func (b *BadgerEngine) edgeTypeCacheFill(gen uint64, edgeType string, edges []*Edge, source uint64) {
	// Charge the entire result before taking the publication locks. Decline
	// oversized scans as a unit, never a prefix of the matching edges.
	limit := b.nodeReadCacheLimit()
	cost := int64(24+len(edgeType)) + 8*int64(cap(edges))
	for _, edge := range edges {
		if cost > limit {
			return
		}
		cost += estimateEdgeBodyBytes(edge, util.EstimateCacheValueBytes)
	}
	if cost > limit {
		return
	}
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < max(b.durableCaches.all, b.durableCaches.types[edgeType]) {
		return
	}
	b.edgeTypeCacheMu.Lock()
	defer b.edgeTypeCacheMu.Unlock()
	if b.edgeTypeCacheGen.current() != gen {
		return
	}
	b.deleteEdgeTypeLocked(edgeType)
	makeRelationshipCacheRoom(b.edgeTypeCache, b.edgeTypeCacheMaxTypes, &b.edgeTypeCacheBytes, limit-cost, b.deleteEdgeTypeLocked)
	if b.edgeTypeCache == nil {
		b.edgeTypeCache = make(map[string][]*Edge)
	}
	if b.edgeTypeCacheCosts == nil {
		b.edgeTypeCacheCosts = make(map[string]int64)
	}
	b.edgeTypeCacheCosts[edgeType] = cost
	b.edgeTypeCacheBytes += cost
	b.edgeTypeCache[edgeType] = edges
	b.edgeTypeCachePeak = max(b.edgeTypeCachePeak, len(b.edgeTypeCache))
	b.shrinkEdgeTypeCacheLocked()
}

func (b *BadgerEngine) shrinkEdgeTypeCacheLocked() {
	if cacheMapNeedsShrink(b.edgeTypeCachePeak, len(b.edgeTypeCache)) {
		b.edgeTypeCachePeak = len(b.edgeTypeCache)
		b.edgeTypeCache = compactCacheMap(b.edgeTypeCache)
		b.edgeTypeCacheCosts = compactCacheMap(b.edgeTypeCacheCosts)
	}
}

func (b *BadgerEngine) deleteEdgeTypeLocked(edgeType string) {
	b.edgeTypeCacheBytes -= b.edgeTypeCacheCosts[edgeType]
	delete(b.edgeTypeCacheCosts, edgeType)
	delete(b.edgeTypeCache, edgeType)
}

// InvalidateEdgeTypeCache removes the selected types, or clears the entire
// type cache when called with no arguments. Explicit empty types are no-ops.
// For example, InvalidateEdgeTypeCache("KNOWS") invalidates only KNOWS.
func (b *BadgerEngine) InvalidateEdgeTypeCache(edgeTypes ...string) {
	if len(edgeTypes) > 0 {
		nonempty := false
		for _, edgeType := range edgeTypes {
			if edgeType != "" {
				nonempty = true
				break
			}
		}
		if !nonempty {
			return
		}
	}
	b.edgeTypeCacheGen.lockInvalidation(&b.edgeTypeCacheMu)
	if len(edgeTypes) == 0 {
		b.edgeTypeCache = nil
		b.edgeTypeCacheCosts = nil
		b.edgeTypeCachePeak, b.edgeTypeCacheBytes = 0, 0
	} else {
		for _, edgeType := range edgeTypes {
			if edgeType != "" {
				b.deleteEdgeTypeLocked(edgeType)
			}
		}
		b.shrinkEdgeTypeCacheLocked()
	}
	b.edgeTypeCacheMu.Unlock()
}

// invalidateEdgeTypeCacheByPrefix revokes whole-type results that include a
// relationship removed by a prefix DROP. Only warm results need inspection.
// The advancing cache generation prevents pre-DROP reads from refilling them.
func (b *BadgerEngine) invalidateEdgeTypeCacheByPrefix(prefix string) {
	b.edgeTypeCacheGen.lockInvalidation(&b.edgeTypeCacheMu)
	defer b.edgeTypeCacheMu.Unlock()

	for edgeType, edges := range b.edgeTypeCache {
		for _, edge := range edges {
			if strings.HasPrefix(string(edge.ID), prefix) {
				b.deleteEdgeTypeLocked(edgeType)
				break
			}
		}
	}
	b.shrinkEdgeTypeCacheLocked()
}

// Single-type traversals retain only complete committed ID postings.
// Keep the two directions separate so publication can retire the changed
// directions without sweeping the cache or dropping an unaffected posting.
const maxTypedAdjacencyPostingsPerNode = 8

type typedAdjacencyDirection struct {
	node     NodeID
	outgoing bool
}

type typedAdjacencyKey struct {
	node     NodeID
	outgoing bool
	kind     string
}
type typedAdjacencyIDs struct {
	kind   string
	ids    []EdgeID
	source uint64
	bytes  int64
}

func (b *BadgerEngine) typedAdjCacheLoad(key typedAdjacencyKey, readTs uint64) ([]EdgeID, bool) {
	b.adjCacheMu.RLock()
	defer b.adjCacheMu.RUnlock()
	return b.typedAdjCacheLoadLocked(key, readTs)
}

func (b *BadgerEngine) typedAdjCacheLoadLocked(key typedAdjacencyKey, readTs uint64) ([]EdgeID, bool) {
	for _, entry := range b.typedAdjCache[typedAdjacencyDirection{key.node, key.outgoing}] {
		if entry.kind == key.kind && entry.source <= readTs {
			return entry.ids, true
		}
	}
	return nil, false
}

func (b *BadgerEngine) deleteTypedAdjLocked(direction typedAdjacencyDirection) {
	for _, entry := range b.typedAdjCache[direction] {
		b.typedAdjBytes -= entry.bytes
	}
	delete(b.typedAdjCache, direction)
}

func (b *BadgerEngine) putTypedAdjLocked(key typedAdjacencyKey, ids []EdgeID, source uint64) {
	limit := b.nodeReadCacheLimit() / 16
	// Include spare capacity in the bounded per-node slice in the charge.
	cost := int64(224 + len(key.node) + len(key.kind))
	for _, id := range ids {
		cost += 16 + int64(len(id))
	}
	if cost > limit {
		return
	}
	if b.typedAdjCache == nil {
		b.typedAdjCache = make(map[typedAdjacencyDirection][]typedAdjacencyIDs)
	}
	direction := typedAdjacencyDirection{key.node, key.outgoing}
	entries := b.typedAdjCache[direction]
	// Decline overflow without disturbing warm postings. Evicting even one
	// FIFO entry on a cyclic nine-type traversal would miss on every read.
	if len(entries)+len(b.typedAdjCache[typedAdjacencyDirection{key.node, !key.outgoing}]) >= maxTypedAdjacencyPostingsPerNode {
		return
	}
	for _, entry := range entries {
		if entry.kind == key.kind {
			// Another reader already installed this complete posting.
			return
		}
	}
	countLimit := b.adjCacheMaxNodes
	if len(entries) > 0 {
		countLimit = 0 // Adding a type to this direction consumes no new slot.
	}
	makeRelationshipCacheRoom(b.typedAdjCache, countLimit, &b.typedAdjBytes, limit-cost, b.deleteTypedAdjLocked)
	direction.node = NodeID(strings.Clone(string(key.node)))
	entry := typedAdjacencyIDs{kind: strings.Clone(key.kind), ids: append([]EdgeID(nil), ids...), source: source, bytes: cost}
	b.typedAdjCache[direction] = append(b.typedAdjCache[direction], entry)
	b.typedAdjBytes += cost
	b.adjCachePeaks.typed = max(b.adjCachePeaks.typed, len(b.typedAdjCache))
	shrinkCacheMap(&b.typedAdjCache, &b.adjCachePeaks.typed)
}

// adjCacheLoad returns one direction's cached IDs. A small complete posting
// already in memory is cheaper than a cold scan. Large all-type lists would
// repeatedly hydrate unrelated bodies, so single-type reads build their own
// posting once instead. The caller still checks each returned edge's type.
func (b *BadgerEngine) adjCacheLoad(nodeID NodeID, outgoing bool, types ...string) ([]EdgeID, bool) {
	b.adjCacheMu.RLock()
	defer b.adjCacheMu.RUnlock()
	if len(types) == 1 {
		if ids, ok := b.typedAdjCacheLoadLocked(typedAdjacencyKey{nodeID, outgoing, types[0]}, ^uint64(0)); ok {
			return ids, true
		}
	}
	cache := b.incomingAdjCache
	if outgoing {
		cache = b.outgoingAdjCache
	}
	ids, ok := cache[nodeID]
	if len(types) == 1 && len(ids) > snapshotAdjacencyCacheMaxEdgeIDs {
		return nil, false
	}
	return ids, ok
}

// adjCacheStore owns directional cache admission and the durable read floor.
// It copies IDs only after both generation and source timestamp remain valid.
func (b *BadgerEngine) adjCacheStore(gen uint64, nodeID NodeID, ids []EdgeID, source uint64, outgoing bool, types ...string) {
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < max(b.durableCaches.all, b.durableCaches.adjacency[nodeID]) {
		return
	}
	b.adjCacheMu.Lock()
	defer b.adjCacheMu.Unlock()
	if b.adjCacheGen.current() != gen {
		return
	}
	if len(types) == 1 {
		b.putTypedAdjLocked(typedAdjacencyKey{nodeID, outgoing, types[0]}, ids, source)
		return
	}
	cache, peak := &b.incomingAdjCache, &b.adjCachePeaks.incoming
	if outgoing {
		cache, peak = &b.outgoingAdjCache, &b.adjCachePeaks.outgoing
	}
	if b.adjCacheMaxNodes > 0 && len(*cache) >= b.adjCacheMaxNodes {
		if _, exists := (*cache)[nodeID]; !exists {
			*cache = nil
		}
	}
	if *cache == nil {
		*cache = make(map[NodeID][]EdgeID)
		*peak = 0
	}
	cached := make([]EdgeID, len(ids))
	copy(cached, ids)
	(*cache)[nodeID] = cached
	*peak = max(*peak, len(*cache))
}

// Targeted invalidation removes postings, but Go maps retain their backing
// tables. Rebuild a substantially drained table from live entries, preserving
// small maps for frequently mutated nodes and amortizing the copy over deletes.
func cacheMapNeedsShrink(peak, live int) bool {
	const minPeak = 1024
	return peak >= minPeak && live <= peak/8
}

func compactCacheMap[K comparable, V any](cache map[K]V) map[K]V {
	if len(cache) == 0 {
		return nil
	}
	next := make(map[K]V, len(cache))
	maps.Copy(next, cache)
	return next
}

func shrinkCacheMap[K comparable, V any](cache *map[K]V, peak *int) {
	if cacheMapNeedsShrink(*peak, len(*cache)) {
		*peak = len(*cache)
		*cache = compactCacheMap(*cache)
	}
}

func (b *BadgerEngine) shrinkAdjacencyCachesLocked() {
	shrinkCacheMap(&b.outgoingAdjCache, &b.adjCachePeaks.outgoing)
	shrinkCacheMap(&b.incomingAdjCache, &b.adjCachePeaks.incoming)
	shrinkCacheMap(&b.typedAdjCache, &b.adjCachePeaks.typed)
}

// adjCacheInvalidateForEdge drops only start's outgoing and end's incoming
// postings. Publication supplies both the old and new physical directions
// for a move. A self-loop invalidates both directions on one node.
func (b *BadgerEngine) adjCacheInvalidateForEdge(start, end NodeID) {
	b.adjCacheGen.lockInvalidation(&b.adjCacheMu)
	delete(b.outgoingAdjCache, start)
	delete(b.incomingAdjCache, end)
	b.deleteTypedAdjLocked(typedAdjacencyDirection{start, true})
	b.deleteTypedAdjLocked(typedAdjacencyDirection{end, false})
	b.shrinkAdjacencyCachesLocked()
	b.adjCacheMu.Unlock()
}

// adjCacheInvalidate drops the selected nodes in both directions, or clears
// all adjacency when called with no IDs. Explicit empty IDs remain no-ops;
// a full invalidation of empty maps advances the generation without allocating.
func (b *BadgerEngine) adjCacheInvalidate(ids ...NodeID) {
	if len(ids) > 0 {
		nonempty := false
		for _, id := range ids {
			if id != "" {
				nonempty = true
				break
			}
		}
		if !nonempty {
			return
		}
	}
	b.adjCacheGen.lockInvalidation(&b.adjCacheMu)
	if len(ids) == 0 {
		b.typedAdjCache, b.typedAdjBytes = nil, 0
		b.outgoingAdjCache, b.incomingAdjCache = nil, nil
		b.adjCachePeaks.outgoing, b.adjCachePeaks.incoming, b.adjCachePeaks.typed = 0, 0, 0
	} else {
		for _, id := range ids {
			if id != "" {
				delete(b.outgoingAdjCache, id)
				delete(b.incomingAdjCache, id)
				b.deleteTypedAdjLocked(typedAdjacencyDirection{id, true})
				b.deleteTypedAdjLocked(typedAdjacencyDirection{id, false})
			}
		}
		b.shrinkAdjacencyCachesLocked()
	}
	b.adjCacheMu.Unlock()
}

func (b *BadgerEngine) labelCacheGetFirst(label string) (NodeID, bool) {
	if label == "" {
		return "", false
	}
	b.labelFirstNodeCacheMu.RLock()
	id, ok := b.labelFirstNodeCache[label]
	b.labelFirstNodeCacheMu.RUnlock()
	return id, ok
}

// labelCacheSetFirst caches the first node of label a read captured gen
// before reading, unless the label cache was written since (cacheGeneration).
func (b *BadgerEngine) labelCacheSetFirst(gen uint64, label string, id NodeID, source uint64) {
	if label == "" || id == "" {
		return
	}
	b.durableCaches.mu.Lock()
	defer b.durableCaches.mu.Unlock()
	if source < max(b.durableCaches.all, b.durableCaches.labels[label]) {
		return
	}
	b.labelFirstNodeCacheMu.Lock()
	defer b.labelFirstNodeCacheMu.Unlock()
	if b.labelFirstCacheGen.current() != gen {
		return
	}
	if b.labelFirstCacheMax > 0 && len(b.labelFirstNodeCache) >= b.labelFirstCacheMax {
		if _, exists := b.labelFirstNodeCache[label]; !exists {
			b.labelFirstNodeCache = nil
		}
	}
	if b.labelFirstNodeCache == nil {
		b.labelFirstNodeCache = make(map[string]NodeID)
		b.labelFirstCachePeak = 0
	}
	b.labelFirstNodeCache[label] = id
	b.labelFirstCachePeak = max(b.labelFirstCachePeak, len(b.labelFirstNodeCache))
}

// labelCacheDropStaleFirst drops label's cached first node id, which a read
// that captured gen found gone. It returns the generation the read keeps:
// still current when nothing else wrote the cache since gen, so the read
// may cache the first node it finds instead; otherwise stale.
func (b *BadgerEngine) labelCacheDropStaleFirst(gen uint64, label string, id NodeID) uint64 {
	b.labelFirstNodeCacheMu.Lock()
	defer b.labelFirstNodeCacheMu.Unlock()
	if cached, ok := b.labelFirstNodeCache[label]; ok && cached == id {
		delete(b.labelFirstNodeCache, label)
		shrinkCacheMap(&b.labelFirstNodeCache, &b.labelFirstCachePeak)
	}
	unchanged := b.labelFirstCacheGen.current() == gen
	b.labelFirstCacheGen.advance()
	if unchanged {
		return b.labelFirstCacheGen.current()
	}
	return gen
}

func (b *BadgerEngine) labelCacheInvalidateForNodeLabels(labels []string, nodeID NodeID) {
	if len(labels) == 0 || nodeID == "" {
		return
	}
	b.labelFirstNodeCacheMu.Lock()
	b.labelFirstCacheGen.advance()
	for _, label := range labels {
		if cached, ok := b.labelFirstNodeCache[label]; ok && cached == nodeID {
			delete(b.labelFirstNodeCache, label)
		}
	}
	shrinkCacheMap(&b.labelFirstNodeCache, &b.labelFirstCachePeak)
	b.labelFirstNodeCacheMu.Unlock()
}

func (b *BadgerEngine) labelCacheInvalidateForRemovedLabels(oldLabels, newLabels []string, nodeID NodeID) {
	if len(oldLabels) == 0 || nodeID == "" {
		return
	}
	if len(newLabels) == 0 {
		b.labelCacheInvalidateForNodeLabels(oldLabels, nodeID)
		return
	}

	newSet := make(map[string]struct{}, len(newLabels))
	for _, label := range newLabels {
		newSet[label] = struct{}{}
	}

	b.labelFirstNodeCacheMu.Lock()
	b.labelFirstCacheGen.advance()
	for _, label := range oldLabels {
		if _, ok := newSet[label]; ok {
			continue
		}
		if cached, ok := b.labelFirstNodeCache[label]; ok && cached == nodeID {
			delete(b.labelFirstNodeCache, label)
		}
	}
	shrinkCacheMap(&b.labelFirstNodeCache, &b.labelFirstCachePeak)
	b.labelFirstNodeCacheMu.Unlock()
}

type nodeCacheSelection uint8

const (
	nodeCacheBodyOnly nodeCacheSelection = iota
	nodeCacheAllForms
)

// cacheDeleteNode owns removal of one node's cached representations. The
// body-only selection preserves point-cache entries and their generation.
func (b *BadgerEngine) cacheDeleteNode(id NodeID, selection nodeCacheSelection) {
	if id == "" {
		return
	}
	if selection == nodeCacheAllForms {
		b.nodeCacheGen.lockInvalidation(&b.nodeCacheMu)
		b.deleteNodeReadCacheLocked(id, nodeReadCacheFull)
		b.deleteNodeReadCacheLocked(id, nodeReadCacheQuery)
		b.nodeCacheMu.Unlock()
	}
	b.nodeBodyCacheMu.Lock()
	if entry, ok := b.nodeBodyCache[id]; ok {
		b.deleteNodeBodyCacheEntryLocked(id, entry)
	}
	b.nodeBodyCacheMu.Unlock()
}

// cacheStoreWrittenNode caches node as a write just committed it, except a
// node still waiting for its managed embedding: the embed worker may store
// the embedding before this runs (a large transaction's commit fires its
// cache updates one by one after it is visible), and caching the written copy
// over it would hide the embedding from every read until the entry is
// evicted. Such a node's entry is dropped instead, and the next read loads
// it from storage.
func (b *BadgerEngine) cacheStoreWrittenNode(node *Node, source uint64) {
	if node != nil && b.shouldIndexPendingEmbed(node) {
		b.cacheDeleteNode(node.ID, nodeCacheAllForms)
		return
	}
	b.cacheStoreNode(node, source)
}

// cacheStoreCommittedNode receives the writer's private final stored
// image. The commit frame and notification payload have separate ownership;
// no caller can mutate these chunk slices after publication. Keep the body
// detached while sharing its unchanged vectors with the cache image.
func (b *BadgerEngine) cacheStoreCommittedNode(node *Node, source uint64, bulkCreate bool) {
	if node == nil {
		return
	}
	if b.shouldIndexPendingEmbed(node) {
		b.cacheDeleteNode(node.ID, nodeCacheAllForms)
		return
	}
	// A bulk import of named vectors would otherwise duplicate the corpus
	// in the read cache before the first lookup. Admit these on demand.
	// Still publish the invalidation under the same version fence.
	var cached *Node
	if (!bulkCreate || len(node.NamedEmbeddings) == 0) && EstimateNodeReadCacheBytes(node) <= b.nodeReadCacheLimit() {
		cached = copyNodeWithChunks(node, node.ChunkEmbeddings)
	}
	b.cacheStoreNodeImage(node, cached, source)
}

func (b *BadgerEngine) addNamespaceNodeCount(id NodeID, delta int64) {
	prefix, ok := namespacePrefixFromID(string(id))
	if !ok {
		return
	}
	b.namespaceCountsMu.Lock()
	b.namespaceNodeCounts[prefix] += delta
	b.namespaceCountsMu.Unlock()
}

func (b *BadgerEngine) addNamespaceEdgeCount(id EdgeID, delta int64) {
	prefix, ok := namespacePrefixFromID(string(id))
	if !ok {
		return
	}
	b.namespaceCountsMu.Lock()
	b.namespaceEdgeCounts[prefix] += delta
	b.namespaceCountsMu.Unlock()
}

// EstimateEdgeBytes is EstimateNodeBytes for a relationship.
func EstimateEdgeBytes(edge *Edge, size func(any) int64) int64 {
	return estimateEdgeBodyBytes(edge, size)
}
