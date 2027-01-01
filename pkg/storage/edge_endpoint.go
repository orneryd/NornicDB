package storage

import (
	"context"
	"errors"
	"strings"
)

// physicalEndpointEdge converts the tagged endpoint slot to the physical
// relationship ID in the SAME database. A colon in the local ID remains data.
func physicalEndpointEdge(id NodeID) (EdgeID, bool) {
	db, local, ok := ParseDatabasePrefix(string(id))
	if !ok || !strings.HasPrefix(local, edgeEndpointTag) {
		return "", false
	}
	return EdgeID(db + ":" + local[len(edgeEndpointTag):]), true
}

// edgeEndpointSlot recognizes both local IDs returned by a namespaced view
// and physical IDs used by the durable engine. A relationship endpoint has no
// node labels, even though it is a valid adjacency endpoint.
func edgeEndpointSlot(id NodeID) bool {
	if _, ok := ParseEdgeEndpointID(id); ok {
		return true
	}
	_, ok := physicalEndpointEdge(id)
	return ok
}

func endpointKey(id NodeID) []byte {
	if edge, ok := physicalEndpointEdge(id); ok {
		return edgeKey(edge)
	}
	return nodeKey(id)
}

// endpointEdgePresent checks the final write set before the stored image.
// This includes relationship endpoints staged in this transaction.
func (tx *BadgerTransaction) endpointEdgePresent(ctx context.Context, id EdgeID) (bool, error) {
	if _, deleted := tx.deletedEdges[id]; deleted {
		return false, nil
	}
	if tx.pendingEdges[id] != nil {
		return true, nil
	}
	return tx.engine.readStoredPresence(ctx, bufferedEdgeEntity, string(id))
}

// endpointEntity maps an adjacency slot to the identity owning its body.
// Order stripes and commit lock keys must agree with a delete of that body.
func endpointEntity(id NodeID) (bufferedEntityKind, string) {
	if edge, ok := physicalEndpointEdge(id); ok {
		return bufferedEdgeEntity, string(edge)
	}
	return bufferedNodeEntity, string(id)
}

// ErrRelationshipReferenced indicates a delete would leave dangling links.
// Delete referencing relationships first, in the same transaction.
var ErrRelationshipReferenced = errors.New("cannot delete a relationship referenced by another relationship")

// The dictionary sees typed slots before publishing the corresponding
// adjacency. Track a conservative per-database hint so normal databases keep
// count-store acceleration. A rollback can only cause an unnecessary scan.
func (d *idDictionary) noteEdgeEndpoint(id NodeID) {
	if strings.IndexByte(string(id), 0) < 0 {
		return
	}
	db, local, ok := ParseDatabasePrefix(string(id))
	if ok && strings.HasPrefix(local, edgeEndpointTag) {
		d.relationshipEndpoints.LoadOrStore(db, true)
		d.relationshipEndpoints.LoadOrStore("", true)
	}
}

func (d *idDictionary) hasRelationshipEndpoints(namespace string) bool {
	_, ok := d.relationshipEndpoints.Load(namespace)
	return ok
}

// MayHaveRelationshipEndpoints reports whether namespace has ever admitted
// a relationship endpoint, including staged writes. A false result permits
// skipping link discovery, never commit validation.
func (tx *BadgerTransaction) MayHaveRelationshipEndpoints(namespace string) bool {
	return tx.engine.idDict.hasRelationshipEndpoints(namespace)
}

func physicalEndpointSlot(id EdgeID) NodeID {
	db, local, _ := ParseDatabasePrefix(string(id))
	return NodeID(db + ":" + edgeEndpointTag + local)
}

// checkRelationshipDeletion runs under the same identity lock used by a
// competing write to either endpoint. Stored adjacency includes suppressed
// relationships and acknowledged write-behind overlays.
func (b *BadgerEngine) checkRelationshipDeletion(ctx context.Context, id EdgeID, validate func(NodeID, EdgeID) error) error {
	slot := physicalEndpointSlot(id)
	if b.writeBehind == nil {
		if _, ok := b.idDict.lookupNodeNumID(slot); !ok {
			return nil
		}
	}
	links, err := b.ReadStoredAdjacentEdges(ctx, AdjacentEdgeRead{Node: slot, Direction: AdjacentBoth})
	if err != nil {
		return err
	}
	for _, link := range links {
		if err := validate(slot, link.ID); err != nil {
			return err
		}
	}
	return nil
}

// A reference already present at BEGIN is a constraint, whereas a new or
// redirected reference invalidates the delete snapshot, just like a new
// connection to a node. Read the BEGIN image only on the rejection path.
// It includes acknowledged writes that had not reached disk at BEGIN.
func (tx *BadgerTransaction) validateSurvivingReferenceLocked(ctx context.Context, slot NodeID, id EdgeID) error {
	if _, deleted := tx.deletedEdges[id]; deleted || tx.pendingEdges[id] != nil {
		return nil
	}
	_, before, err := tx.mutationSourceEntityAtBeginLocked(ctx, mutationSourceKey{kind: bufferedEdgeEntity, id: string(id)})
	if errors.Is(err, ErrNotFound) {
		return errEndpointChanged
	}
	if err != nil {
		return err
	}
	if before == nil || before.StartNode != slot && before.EndNode != slot {
		return errEndpointChanged
	}
	return ErrRelationshipReferenced
}

// Check under entity authority for every commit route, including a direct
// transaction without write-behind. A node cascade can delete a referenced
// edge without an explicit DeleteEdge operation.
func (tx *BadgerTransaction) checkRelationshipDeletionsLocked(ctx context.Context) error {
	if tx.revalidatesEndpoints() && tx.engine.idDict.hasRelationshipEndpoints(tx.namespace) {
		validate := func(slot NodeID, id EdgeID) error { return tx.validateSurvivingReferenceLocked(ctx, slot, id) }
		for i := range tx.operations {
			op := &tx.operations[i]
			if err := ctx.Err(); err != nil {
				return err
			}
			if op.Type == OpDeleteEdge {
				if err := tx.engine.checkRelationshipDeletion(ctx, op.EdgeID, validate); err != nil {
					return err
				}
			}
			for _, id := range op.DeletedEdgeIDs {
				if err := tx.engine.checkRelationshipDeletion(ctx, id, validate); err != nil {
					return err
				}
			}
		}
	}

	return nil
}
