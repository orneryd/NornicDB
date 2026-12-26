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
// selectHits (many, only as far as they are needed). ReadHitNodes is made of them
// and reads the nodes of a search's hits and candidates, unless their vectors are
// needed too. They are the one place that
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

// MaxRankings bounds how often the indexes are asked for one page whose hits turn out to
// be gone. Every time they name others, as the ones that are gone have left them.
const MaxRankings = 8

// hitsPresent reports which of the hits that selection names exist and are visible in
// source, without reading them. answered is false when source cannot tell.
func hitsPresent(ctx context.Context, source any, selection storage.NodeSelection) (present []bool, answered bool, err error) {
	selection.Presence = true
	present = make([]bool, len(selection.IDs))
	answered, err = readHitSelection(ctx, source, selection, func(position int, _ *storage.Node) { present[position] = true })
	return present, answered, err
}

// ReadHitNodes reads the nodes of the hits ids from source, an engine or a snapshot,
// together, without their embeddings and only as far as read and properties ask, in
// the order of ids. One that is gone or hidden is nil. A source that cannot read a
// part of a node gives whole ones for HitNodeProperties. answered is false when it
// cannot read many either.
func ReadHitNodes(ctx context.Context, source any, ids []storage.NodeID, read HitNodeRead, properties []string) (nodes []*storage.Node, answered bool, err error) {
	engine, _ := source.(storage.Engine)
	nodes = make([]*storage.Node, len(ids))
	selected := func(properties []string) (bool, error) {
		return readHitSelection(ctx, source, storage.NodeSelection{IDs: ids, Properties: properties}, func(position int, node *storage.Node) {
			nodes[position] = node
		})
	}
	switch read {
	case HitNodeIdentity:
		var present []bool
		if present, answered, err = hitsPresent(ctx, source, storage.NodeSelection{IDs: ids}); !answered || err != nil {
			break
		}
		identities := identityNodes(storage.DatabaseOf(engine), len(ids))
		for index, id := range ids {
			if present[index] {
				identities[index].ID = id
				nodes[index] = &identities[index]
			}
		}
	case HitNodeProperties:
		if answered, err = selected(append([]string{}, properties...)); answered || err != nil {
			break
		}
		fallthrough
	default:
		var batch map[storage.NodeID]*storage.Node
		batch, err = ReadHits(ctx, ids, func(ctx context.Context, ids []storage.NodeID) (found map[storage.NodeID]*storage.Node, err error) {
			found, answered, err = optionalBatchNodesWithoutEmbeddings(ctx, source, ids)
			return found, err
		})
		for index, id := range ids {
			nodes[index] = batch[id]
		}
		if err == nil && !answered && read == HitNodeWhole {
			answered, err = selected(nil)
		}
	}
	if err != nil || !answered {
		return nil, answered, err
	}
	return nodes, true, nil
}

// readHitSelection is selectHits for the nodes of a search's hits, or of the
// candidates of a filter. The profile counts the nodes storage returned, as for a
// batch of whole nodes: not those only remembered from an earlier read, and none
// of a read that failed.
func readHitSelection(ctx context.Context, source any, selection storage.NodeSelection, visit func(position int, node *storage.Node)) (answered bool, err error) {
	var remembered []bool
	if recheck := selection.Recheck; recheck != nil {
		selection.Recheck = func(known []bool) {
			recheck(known)
			remembered = known
		}
	}
	read := int64(0)
	answered, err = selectHits(ctx, selection, func(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
		reader, ok := source.(storage.NodeSelectionReader)
		if !ok {
			return storage.ErrNotImplemented
		}
		return reader.ReadNodeSelection(ctx, selection, visit)
	}, func(position int, node *storage.Node) {
		if remembered == nil || !remembered[position] {
			read++
		}
		visit(position, node)
	})
	if err != nil {
		read = 0
	}
	if answered && len(selection.IDs) > 0 {
		queryprofile.Access(ctx, queryprofile.KindNodeBatchByIDSeek, "").Add(read, 1)
	}
	return answered, err
}

// readNodes is ReadHitNodes from the store the request reads. What that cannot read
// together is read one by one.
func (s *Service) readNodes(ctx context.Context, ids []storage.NodeID, read HitNodeRead, properties []string) ([]*storage.Node, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	nodes, answered, err := ReadHitNodes(ctx, s.searchReadEngine(ctx), ids, read, properties)
	if answered || err != nil {
		return nodes, err
	}
	return ReadHitsSingly(ctx, ids, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
		return s.readNodeImage(ctx, id, metadataNodeImage)
	})
}

// ReadHitsSingly is ReadHit for the hits ids, one after the other, in their order: for
// what no read of many gives, or a store that reads them only so.
func ReadHitsSingly(ctx context.Context, ids []storage.NodeID, read func(context.Context, storage.NodeID) (*storage.Node, error)) ([]*storage.Node, error) {
	nodes := make([]*storage.Node, len(ids))
	for index, id := range ids {
		var err error
		if nodes[index], err = ReadHit(ctx, id, read); err != nil {
			return nil, err
		}
	}
	return nodes, nil
}

// readHitNode is ReadHit for a whole node without its embeddings.
func (s *Service) readHitNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return ReadHit(ctx, id, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
		return s.readNodeImage(ctx, id, metadataNodeImage)
	})
}
