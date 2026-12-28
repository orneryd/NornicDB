package storage

import (
	"context"
)

// LabelNodeIDLookupEngine is an optional interface for engines that can return
// node IDs for a label without decoding full nodes.
//
// The IDs are candidates: no body is read, so a node that is hidden from the caller
// (suppressed, faded, or not visible with its rights) can be among them. Whoever uses an
// ID as a node reads it, and leaves it out when it is not found.
//
// Labels match exactly: names are case-sensitive, as in Neo4j (#862).
// The visit function should return true to continue iteration, false to stop.
type LabelNodeIDLookupEngine interface {
	ForEachNodeIDByLabel(ctx context.Context, label string, visit func(NodeID) bool) error
}

// FirstNodeIDByLabel returns the first node ID for a label without decoding nodes
// when possible. Returns ErrNotFound if no node matches. The ID is a candidate
// (LabelNodeIDLookupEngine).
func FirstNodeIDByLabel(ctx context.Context, engine Engine, label string) (NodeID, error) {
	if engine == nil {
		return "", ErrInvalidData
	}

	if lookup, ok := engine.(LabelNodeIDLookupEngine); ok {
		var found NodeID
		if err := lookup.ForEachNodeIDByLabel(ctx, label, func(id NodeID) bool {
			found = id
			return false
		}); err != nil {
			return "", err
		}
		if found == "" {
			return "", ErrNotFound
		}
		return found, nil
	}

	node, err := engine.GetFirstNodeByLabel(ctx, label)
	if err != nil {
		return "", err
	}
	if node == nil {
		return "", ErrNotFound
	}
	return node.ID, nil
}

// NodeIDsByLabel returns up to limit node IDs that have the label.
// If limit <= 0, all matches are returned (may be expensive).
func NodeIDsByLabel(ctx context.Context, engine Engine, label string, limit int) ([]NodeID, error) {
	if engine == nil {
		return nil, ErrInvalidData
	}

	if lookup, ok := engine.(LabelNodeIDLookupEngine); ok {
		ids := make([]NodeID, 0, 64)
		err := lookup.ForEachNodeIDByLabel(ctx, label, func(id NodeID) bool {
			ids = append(ids, id)
			if limit > 0 && len(ids) >= limit {
				return false
			}
			return true
		})
		return ids, err
	}

	nodes, err := engine.GetNodesByLabel(ctx, label)
	if err != nil {
		return nil, err
	}
	ids := make([]NodeID, 0, len(nodes))
	for _, node := range nodes {
		if node == nil {
			continue
		}
		ids = append(ids, node.ID)
		if limit > 0 && len(ids) >= limit {
			break
		}
	}
	return ids, nil
}

// NodeIDs returns the ID of every stored node. They are candidates
// (LabelNodeIDLookupEngine), so a record that cannot be decoded is among them.
func NodeIDs(ctx context.Context, engine Engine) ([]NodeID, error) {
	if engine == nil {
		return nil, ErrInvalidData
	}
	ids := make([]NodeID, 0, 64)
	err := engine.StreamNodesWithOptions(ctx, StreamNodesOptions{IDsOnly: true}, func(node *Node) error {
		ids = append(ids, node.ID)
		return nil
	})
	return ids, err
}

// FirstNodeResult selects the first already filtered node from a label lookup.
// An empty successful selection has the same result as a missing node.
func FirstNodeResult(nodes []*Node, err error) (*Node, error) {
	if err != nil {
		return nil, err
	}
	if len(nodes) == 0 {
		return nil, ErrNotFound
	}
	return nodes[0], nil
}
