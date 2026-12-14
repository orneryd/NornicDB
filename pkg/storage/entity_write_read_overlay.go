package storage

import (
	"context"
	"errors"
	"maps"
)

// writeOwnedReadImagesLocked composes staged writes with committed images whose
// write locks advanced this transaction past its snapshot. A no-op mutation can
// hold such a lock without staging a write; its image must still shadow the old
// snapshot in collections, as it already does in point reads. These are read
// images only: they never enter pending writes, WAL, claims or mutation counts.
// Caller holds the transaction mutex. Ordinary reads return pending unchanged.
func writeOwnedReadImagesLocked[ID ~string, T any](ctx context.Context, pending map[ID]T, deleted map[ID]struct{}, locks *entityWriteLocks, kind uint8, read func(context.Context, ID) (T, error)) (map[ID]T, error) {
	var images map[ID]T
	err := visitRefreshedWriteOwnedReadImagesLocked(ctx, pending, deleted, locks, kind, read, func(id ID, image T) {
		if images == nil {
			images = maps.Clone(pending)
			if images == nil {
				images = make(map[ID]T)
			}
		}
		images[id] = image
	})
	if err != nil {
		return nil, err
	}
	if images == nil {
		return pending, nil
	}
	return images, nil
}

// visitRefreshedWriteOwnedReadImagesLocked visits only unstaged images that have
// advanced beyond the snapshot. Indexed reads already cover staged writes.
func visitRefreshedWriteOwnedReadImagesLocked[ID ~string, T any](ctx context.Context, pending map[ID]T, deleted map[ID]struct{}, locks *entityWriteLocks, kind uint8, read func(context.Context, ID) (T, error), visit func(ID, T)) error {
	visitImage := func(id ID) error {
		if _, ok := pending[id]; ok {
			return nil
		}
		if _, gone := deleted[id]; gone {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		image, err := read(ctx, id)
		if err != nil {
			return err
		}
		visit(id, image)
		return nil
	}
	if kind == nodeWriteLockKind {
		for id := range locks.newEndpoints {
			if held := locks.find(entityWriteLockKey(bufferedNodeEntity, string(id))); held != nil && held.latest {
				continue
			}
			// Unlike lock holders, a discovered node can disappear.
			if err := visitImage(ID(id)); err != nil && !errors.Is(err, ErrNotFound) {
				return err
			}
		}
	}
	if locks.latest != 0 {
		for _, held := range locks.held {
			if held.latest && held.request.key.entityKind == kind {
				if err := visitImage(ID(held.request.key.entityID)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
