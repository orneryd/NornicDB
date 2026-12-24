package storage

import (
	"context"
	"errors"
	"maps"
)

// lockedImageCache holds the last committed read image of the entities whose
// write locks this transaction holds after a peer commit (entityWriteLock.latest).
// No writer can commit a locked entity while the transaction holds its lock, so
// an image read once stays current for the transaction's lifetime. Own staged
// writes and deletes still shadow these images in every overlay.
type lockedImageCache[ID ~string, T any] struct {
	images map[ID]T
	// loaded is the number of entityWriteLocks.held entries whose latest lock
	// images have been placed in images. held is append-only until release.
	loaded int
}

// lockedReadImages are the per-projection cached read images and edge endpoint
// indexes of a transaction's held latest write locks (N152-872).
type lockedReadImages struct {
	edges        lockedImageCache[EdgeID, *Edge]
	edgeAdjacent map[NodeID]map[EdgeID]*Edge
	edgeBetween  map[pendingBetweenKey]map[EdgeID]*Edge

	nodes        lockedImageCache[NodeID, *Node]
	nodeMetadata lockedImageCache[NodeID, *Node]
}

// indexLockedEdgeReadImage records edge in the locked endpoint and pair
// indexes once, when its locked latest image is cached. Own staged writes and
// deletes shadow the cached entry by ID at every read.
func indexLockedEdgeReadImage(locks *entityWriteLocks, edge *Edge) {
	if edge == nil {
		return
	}
	images := &locks.readImages
	if images.edgeAdjacent == nil {
		images.edgeAdjacent = make(map[NodeID]map[EdgeID]*Edge)
		images.edgeBetween = make(map[pendingBetweenKey]map[EdgeID]*Edge)
	}
	indexPendingEdge(images.edgeAdjacent, edge)
	indexPendingBetween(images.edgeBetween, edge)
}

// rememberLockedEdgeReadImageLocked caches the latest committed image
// LockEdgeForWrite already read while holding the entity's write lock. The
// caller owns edge and may apply its change to it, so the cache keeps a copy.
func (tx *BadgerTransaction) rememberLockedEdgeReadImageLocked(ctx context.Context, id EdgeID, edge *Edge) error {
	if edge == nil {
		return nil
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if tx.Status != TxStatusActive {
		return nil
	}
	cache := &tx.entityLocks.readImages.edges
	if _, cached := cache.images[id]; cached {
		return nil
	}
	if cache.images == nil {
		cache.images = make(map[EdgeID]*Edge)
	}
	image := markCurrentReadEdge(copyEdge(edge))
	cache.images[id] = image
	indexLockedEdgeReadImage(&tx.entityLocks, image)
	return nil
}

// rememberLockedNodeReadImageLocked is rememberLockedEdgeReadImageLocked for
// the full stored node image LockNodeForWrite read. A metadata projection has
// its own cache because it deliberately omits separately stored chunk vectors.
func (tx *BadgerTransaction) rememberLockedNodeReadImageLocked(ctx context.Context, id NodeID, node *Node) error {
	if node == nil {
		return nil
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if tx.Status != TxStatusActive {
		return nil
	}
	cache := &tx.entityLocks.readImages.nodes
	if _, cached := cache.images[id]; cached {
		return nil
	}
	if cache.images == nil {
		cache.images = make(map[NodeID]*Node)
	}
	cache.images[id] = markCurrentReadNode(copyNode(node))
	return nil
}

// loadLockedReadImagesLocked reads each held latest lock image of kind that is
// not yet cached, once. A lock entry already present in cache (seeded while
// its lock was acquired) is skipped. Caller holds the transaction mutex.
func loadLockedReadImagesLocked[ID ~string, T any](
	ctx context.Context,
	pending map[ID]T,
	deleted map[ID]struct{},
	cache *lockedImageCache[ID, T],
	locks *entityWriteLocks,
	kind uint8,
	read func(context.Context, ID) (T, error),
) error {
	for {
		at := cache.loaded
		if at >= len(locks.held) {
			return nil
		}
		held := locks.held[at]
		if !held.latest || held.request.key.entityKind != kind {
			cache.loaded = at + 1
			continue
		}
		id := ID(held.request.key.entityID)
		if _, ok := pending[id]; ok {
			cache.loaded = at + 1
			continue
		}
		if _, gone := deleted[id]; gone {
			cache.loaded = at + 1
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, cached := cache.images[id]; cached {
			cache.loaded = at + 1
			continue
		}
		image, err := read(ctx, id)
		if err != nil {
			return err
		}
		markCurrentReadValue(image)
		cache.loaded = at + 1
		if cache.images == nil {
			cache.images = make(map[ID]T)
		}
		cache.images[id] = image
		if kind == edgeWriteLockKind {
			if edge, ok := any(image).(*Edge); ok {
				indexLockedEdgeReadImage(locks, edge)
			}
		}
	}
}

// ensureLockedReadContextLocked preserves the cancellation contract of a read
// whose locked images are already cached: a canceled read that would compose
// at least one unstaged locked image still returns the context error.
func ensureLockedReadContextLocked[ID ~string, T any](
	ctx context.Context,
	pending map[ID]T,
	deleted map[ID]struct{},
	cache *lockedImageCache[ID, T],
) error {
	if err := ctx.Err(); err != nil {
		for id := range cache.images {
			if _, ok := pending[id]; ok {
				continue
			}
			if _, gone := deleted[id]; gone {
				continue
			}
			return err
		}
	}
	return nil
}

// readDiscoveredNodeReadImagesLocked reads the nodes a write-owned adjacency
// read discovered after the snapshot (newEndpoints). They hold no write lock,
// so another transaction can still commit them; each read observes the latest
// committed image just as the point-read authority it granted does.
func readDiscoveredNodeReadImagesLocked[ID ~string, T any](
	ctx context.Context,
	pending map[ID]T,
	deleted map[ID]struct{},
	locks *entityWriteLocks,
	read func(context.Context, ID) (T, error),
) (map[ID]T, error) {
	if len(locks.newEndpoints) == 0 {
		return nil, nil
	}
	var discovered map[ID]T
	for id := range locks.newEndpoints {
		key := ID(id)
		if held := locks.find(entityWriteLockKey(bufferedNodeEntity, string(id))); held != nil && held.latest {
			continue
		}
		if _, ok := pending[key]; ok {
			continue
		}
		if _, gone := deleted[key]; gone {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		image, err := read(ctx, key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		markCurrentReadValue(image)
		if discovered == nil {
			discovered = make(map[ID]T)
		}
		discovered[key] = image
	}
	return discovered, nil
}

// writeOwnedReadImagesLocked composes staged writes with committed images whose
// write locks advanced this transaction past its snapshot. A no-op mutation can
// hold such a lock without staging a write; its image must still shadow the old
// snapshot in collections, as it already does in point reads. These are read
// images only: they never enter pending writes, WAL, claims or mutation counts.
// Each locked image is read once and cached for the transaction; the caller
// supplies the projection cache its reads use. Caller holds the transaction
// mutex. Ordinary reads return pending unchanged.
func writeOwnedReadImagesLocked[ID ~string, T any](ctx context.Context, pending map[ID]T, deleted map[ID]struct{}, cache *lockedImageCache[ID, T], locks *entityWriteLocks, kind uint8, read func(context.Context, ID) (T, error)) (map[ID]T, error) {
	if err := loadLockedReadImagesLocked(ctx, pending, deleted, cache, locks, kind, read); err != nil {
		return nil, err
	}
	if err := ensureLockedReadContextLocked(ctx, pending, deleted, cache); err != nil {
		return nil, err
	}
	var discovered map[ID]T
	if kind == nodeWriteLockKind {
		var err error
		discovered, err = readDiscoveredNodeReadImagesLocked(ctx, pending, deleted, locks, read)
		if err != nil {
			return nil, err
		}
	}
	if len(discovered) == 0 && len(cache.images) == 0 {
		return markCurrentReadImages(pending), nil
	}
	if len(discovered) == 0 && len(pending) == 0 && len(deleted) == 0 {
		// Every cached image was unstaged when loaded and pending/deleted stay
		// non-empty once they shadow one (pending edges leave only by delete),
		// so the cache itself is the read-only overlay.
		return markCurrentReadImages(cache.images), nil
	}
	images := maps.Clone(pending)
	added := false
	for id, image := range cache.images {
		if _, ok := pending[id]; ok {
			continue
		}
		if _, gone := deleted[id]; gone {
			continue
		}
		if images == nil {
			images = make(map[ID]T)
		}
		images[id] = image
		added = true
	}
	for id, image := range discovered {
		if _, ok := pending[id]; ok {
			continue
		}
		if _, gone := deleted[id]; gone {
			continue
		}
		if images == nil {
			images = make(map[ID]T)
		}
		images[id] = image
		added = true
	}
	if !added {
		return markCurrentReadImages(pending), nil
	}
	return markCurrentReadImages(images), nil
}

// visitRefreshedWriteOwnedReadImagesLocked visits only unstaged images that have
// advanced beyond the snapshot. Indexed reads already cover staged writes.
func visitRefreshedWriteOwnedReadImagesLocked[ID ~string, T any](ctx context.Context, pending map[ID]T, deleted map[ID]struct{}, cache *lockedImageCache[ID, T], locks *entityWriteLocks, kind uint8, read func(context.Context, ID) (T, error), visit func(ID, T)) error {
	if err := loadLockedReadImagesLocked(ctx, pending, deleted, cache, locks, kind, read); err != nil {
		return err
	}
	if err := ensureLockedReadContextLocked(ctx, pending, deleted, cache); err != nil {
		return err
	}
	if kind == nodeWriteLockKind {
		discovered, err := readDiscoveredNodeReadImagesLocked(ctx, pending, deleted, locks, read)
		if err != nil {
			return err
		}
		for id, image := range discovered {
			visit(id, image)
		}
	}
	for id, image := range cache.images {
		if _, ok := pending[id]; ok {
			continue
		}
		if _, gone := deleted[id]; gone {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		visit(id, image)
	}
	return nil
}
