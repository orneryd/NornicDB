package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// nodeIdentity keeps existing local projection IDs, qualifying only entities
// from another database. The same owner keys nodes, properties and endpoints.
func (p *GraphProjection) nodeIdentity(database string, id storage.NodeID) string {
	return (storage.EntityIdentity{Database: database, LocalID: string(id)}).InDatabase(p.Database)
}

func (p *GraphProjection) nodeReference(value interface{}) (string, bool) {
	identity, ok := graphEntityReference(value)
	if !ok {
		return "", false
	}
	// Text IDs already use the projection's public domain. Native values carry
	// their source explicitly and must pass through the same owner as producers.
	if _, native := value.(*storage.Node); !native {
		if _, present := p.nodeIndex[identity.LocalID]; present {
			return identity.LocalID, true
		}
		if identity, _, ok = graphElementIdentity(identity.LocalID, "4"); !ok {
			return "", false
		}
	}
	return identity.InDatabase(p.Database), true
}

// nodeHasLabel reports whether the graph holds a node with the projected label,
// '*' for any.
func (p *GraphProjection) nodeHasLabel(id, label string) bool {
	return label == "*" || containsString(p.NodeLabels[id], label)
}

// storedNodeReadable reports whether the statement can read a stored node of the
// id, with the rights of its login.
func (e *StorageExecutor) storedNodeReadable(ctx context.Context, id string) bool {
	node, err := e.getQueryNode(ctx, e.getStorage(ctx), storage.NodeID(id))
	return err == nil && node != nil
}
