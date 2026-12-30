package storage

import (
	"context"
	"github.com/orneryd/hbdb"
)

// cascadeIndexProjection owns only compact commit-local predecessors. A fully
// validated primary can also supply adjacency, but an unindexed header must
// never become an index before-image. Missing primary records retain the
// canonical MVCC fallback and are not validated absence witnesses.
type cascadeIndexProjection struct {
	images map[EdgeID]cascadeIndexPredecessor
}

type cascadeIndexPredecessor struct {
	edge                 *Edge
	fullPrimaryValidated bool
	indexVisible         bool
}

func (p *cascadeIndexProjection) indexImage(id EdgeID) *Edge {
	if p == nil {
		return nil
	}
	entry := p.images[id]
	if !entry.indexVisible {
		return nil
	}
	return entry.edge
}

func (p *cascadeIndexProjection) validatedPrimary(id EdgeID) *Edge {
	if p == nil {
		return nil
	}
	entry := p.images[id]
	if !entry.fullPrimaryValidated {
		return nil
	}
	return entry.edge
}

// prepareCascadeIndexProjection selects only the predecessor values owned by
// retained or building equality indexes. Open deletes keep IDs/facts instead of
// decoded relationship bodies. History uses its existing full-body reader.
//
// Registration is read-held through publication, so a new index either registers
// before this projection and receives the deletion, or reads the published store
// afterwards. Concurrent commits and existing index lookups are not excluded.
// Lock order is registration -> set.mu. The set lock is released before reading
// the stored/acknowledged predecessor; registration never takes schema locks.
func (tx *BadgerTransaction) prepareCascadeIndexProjection(ctx context.Context, operations []Operation, validatePrimary bool) (*cascadeIndexProjection, func(), error) {
	hasCascade := false
	for _, op := range operations {
		if len(op.DeletedEdgeIDs) != 0 {
			hasCascade = true
			break
		}
	}
	if !hasCascade {
		return nil, func() {}, nil
	}
	set := &tx.engine.relationshipUniqueIndexes
	if err := set.registration.RLockContext(ctx); err != nil {
		return nil, func() {}, err
	}
	release := set.registration.RUnlock
	indexed := make(map[string]map[string]struct{})
	selected := make(map[string]struct{})
	add := func(key relationshipUniqueIndexKey, properties []string) {
		if key.namespace != tx.namespace {
			return
		}
		names := indexed[key.relType]
		if names == nil {
			names = make(map[string]struct{}, len(properties))
			indexed[key.relType] = names
		}
		for _, property := range properties {
			names[property] = struct{}{}
			selected[property] = struct{}{}
		}
	}
	if err := set.mu.RLockContext(ctx); err != nil {
		release()
		return nil, func() {}, err
	}
	for key, index := range set.entries {
		add(key, index.properties)
	}
	for key, build := range set.builds {
		add(key, build.properties)
	}
	set.mu.RUnlock()
	if len(indexed) == 0 {
		return nil, release, nil
	}
	// checkNodeAdjacencyConflict has checked every physical neighbor head
	// against the pinned cut before projection. A post-snapshot neighbor
	// refuses the cascade even when it was subsequently locked as current.
	// Acknowledged buffered predecessors keep their existing overlay authority.
	// Each item is decoded before the next lookup; keep physical-read scratch
	// for this projection only, not for the open transaction lifetime.
	var point badger.PointReader
	before := storedEntityView{read: embeddingRecordReader{txn: tx.badgerTx, point: &point, note: tx.noteWriterReadLocked}, acknowledged: tx.engine.writeBehind}
	images := make(map[EdgeID]cascadeIndexPredecessor)
	for _, op := range operations {
		for position, id := range op.DeletedEdgeIDs {
			if err := ctx.Err(); err != nil {
				release()
				return nil, func() {}, err
			}
			if _, exists := images[id]; exists {
				continue
			}
			if validatePrimary {
				// No acknowledged or staged overlay participates in this mode.
				// Validate every property now, then detach only index-owned
				// values. Keeping the full map with deleted entries would retain
				// its buckets through publication.
				edge, err := before.edge(ctx, tx.engine, id)
				if err != nil {
					release()
					return nil, func() {}, err
				}
				if edge == nil {
					images[id] = cascadeIndexPredecessor{}
					continue
				}
				properties := indexed[edge.Type]
				var compact *Edge
				if len(properties) != 0 {
					compact = copySelectedEmbeddingEdge(edge, properties, nil)
				} else {
					header := *edge
					header.Properties = nil
					compact = &header
				}
				images[id] = cascadeIndexPredecessor{edge: compact, fullPrimaryValidated: true, indexVisible: len(properties) != 0}
				continue
			}
			properties := selected
			typeKnown := position < len(op.DeletedEdgeFacts) && op.DeletedEdgeFacts[position].EdgeID == id
			if typeKnown {
				properties = indexed[op.DeletedEdgeFacts[position].Type]
				if properties == nil {
					properties = map[string]struct{}{} // header only, not all properties
				}
			}
			edge, err := before.edge(ctx, tx.engine, id, compactEdgeProjection{AnyEndpoints: true, Include: properties})
			if err != nil {
				release()
				return nil, func() {}, err
			}
			if edge == nil {
				images[id] = cascadeIndexPredecessor{} // absence is still a completed predecessor read
				continue
			}
			properties = indexed[edge.Type]
			if len(properties) == 0 {
				images[id] = cascadeIndexPredecessor{} // an unindexed predecessor also needs no reread
				continue
			}
			// A prior own-write may have changed the cascade fact's type. The
			// stored predecessor header decides which index owns its old values.
			if typeKnown && edge.Type != op.DeletedEdgeFacts[position].Type {
				edge, err = before.edge(ctx, tx.engine, id, compactEdgeProjection{AnyEndpoints: true, Include: properties})
				if err != nil {
					release()
					return nil, func() {}, err
				}
			}
			// Known types already selected exactly these properties, including
			// a changed predecessor type read again above. Only the union used
			// without an aligned fact can include another type's keys.
			if !typeKnown {
				for name := range edge.Properties {
					if _, keep := properties[name]; !keep {
						delete(edge.Properties, name)
					}
				}
			}
			images[id] = cascadeIndexPredecessor{edge: edge, indexVisible: true}
		}
	}
	return &cascadeIndexProjection{images: images}, release, nil
}
