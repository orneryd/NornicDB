package search

import (
	"context"
	"errors"
	"fmt"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Every read of a node or relationship that decides whether a candidate is a hit,
// or that reads a hit, goes through ReadHit (one), ReadHits (many) or
// selectHits (many, only as far as they are needed). They are the one place that
// tells an entity that is gone or hidden, which the search leaves out, from a read
// that failed, which ends the search: it has no answer then, not a part of one
// either, and neither another search nor a new scan may stand in for it.

var errHitRead = errors.New("search hit read failed")

// HitReadError is the error of a search that could not read a candidate or a hit,
// err being the cause. A cancelled search returns the cancellation itself.
func HitReadError(ctx context.Context, err error) error {
	if canceled := ctx.Err(); canceled != nil {
		return canceled
	}
	if IsHitReadError(err) {
		return err
	}
	return fmt.Errorf("%w: %w", errHitRead, err)
}

// IsHitReadError reports whether err ended a search because a candidate or a hit
// could not be read. A caller with another way to answer must not take it then.
func IsHitReadError(err error) bool { return errors.Is(err, errHitRead) }

// ReadHit reads the entity id with read. It returns nil without an error when the
// entity is gone or hidden.
func ReadHit[ID ~string, T any](ctx context.Context, id ID, read func(context.Context, ID) (*T, error)) (*T, error) {
	entity, err := read(ctx, id)
	if canceled := ctx.Err(); canceled != nil {
		return nil, canceled
	}
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, HitReadError(ctx, err)
	}
	return entity, nil
}

// ReadHitEndpoints resolves a ranked relationship's endpoint slots by kind.
// The caller supplies its admitted view and node hit reader: native filters
// require full nodes while statement projection can use metadata images.
// Hidden or missing endpoints are null, never typed nil pointers.
func ReadHitEndpoints(ctx context.Context, edge *storage.Edge, store storage.Engine, readNode func(storage.NodeID) (*storage.Node, error)) (any, any, error) {
	read := func(id storage.NodeID) (any, error) {
		if rid, ok := storage.ParseEdgeEndpointID(id); ok {
			parent, err := ReadHit(ctx, rid, store.GetEdge)
			queryprofile.EntityReadResult(queryprofile.Access(ctx, queryprofile.KindRelationshipByIDSeek, ""), parent, err)
			if parent == nil || err != nil {
				return nil, err
			}
			return parent, nil
		}
		node, err := readNode(id)
		if node == nil || err != nil {
			return nil, err
		}
		return node, nil
	}
	start, err := read(edge.StartNode)
	if err != nil {
		return nil, nil, err
	}
	end, err := read(edge.EndNode)
	if err != nil {
		return nil, nil, err
	}
	return start, end, nil
}

// ReadHits reads the entities ids with read. One that is gone or hidden is missing
// from the result.
func ReadHits[ID ~string, T any](ctx context.Context, ids []ID, read func(context.Context, []ID) (map[ID]*T, error)) (map[ID]*T, error) {
	entities, err := read(ctx, ids)
	if canceled := ctx.Err(); canceled != nil {
		return nil, canceled
	}
	if err != nil {
		return nil, HitReadError(ctx, err)
	}
	return entities, nil
}

// selectHits reads selection with read. A node that is gone or hidden is not
// visited. answered is false when the engine cannot select, and the caller then
// reads whole nodes.
func selectHits(ctx context.Context, selection storage.NodeSelection, read func(context.Context, storage.NodeSelection, func(position int, node *storage.Node) error) error, visit func(position int, node *storage.Node)) (answered bool, err error) {
	err = read(ctx, selection, func(position int, node *storage.Node) error {
		visit(position, node)
		return nil
	})
	if canceled := ctx.Err(); canceled != nil {
		return true, canceled
	}
	if errors.Is(err, storage.ErrNotImplemented) {
		return false, nil
	}
	if err != nil {
		return true, HitReadError(ctx, err)
	}
	return true, nil
}

// readHitNode is ReadHit for a whole node without its embeddings.
func (s *Service) readHitNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return ReadHit(ctx, id, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
		return s.readNodeImage(ctx, id, metadataNodeImage)
	})
}
