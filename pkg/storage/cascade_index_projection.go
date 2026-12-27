package storage

import "context"

// prepareCascadeIndexProjection selects only the predecessor values owned by
// retained or building equality indexes. Open deletes keep IDs/facts instead of
// decoded relationship bodies. History uses its existing full-body reader.
//
// Registration is read-held through publication, so a new index either registers
// before this projection and receives the deletion, or reads the published store
// afterwards. Concurrent commits and existing index lookups are not excluded.
// Lock order is registration -> set.mu. The set lock is released before reading
// the stored/acknowledged predecessor; registration never takes schema locks.
func (tx *BadgerTransaction) prepareCascadeIndexProjection(ctx context.Context, operations []Operation) (map[EdgeID]*Edge, func(), error) {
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
	before := storedEntityView{read: embeddingRecordReader{txn: tx.badgerTx}, acknowledged: tx.engine.writeBehind}
	images := make(map[EdgeID]*Edge)
	seen := make(map[EdgeID]struct{})
	for _, op := range operations {
		for _, id := range op.DeletedEdgeIDs {
			if err := ctx.Err(); err != nil {
				release()
				return nil, func() {}, err
			}
			if _, exists := seen[id]; exists {
				continue
			}
			seen[id] = struct{}{}
			edge, err := before.edge(ctx, tx.engine, id)
			if err != nil {
				release()
				return nil, func() {}, err
			}
			if edge == nil {
				continue
			}
			properties := indexed[edge.Type]
			if len(properties) == 0 {
				continue
			}
			image := &Edge{ID: id, Type: edge.Type, Properties: copySelectedEmbeddingProperties(edge.Properties, properties, nil)}
			images[id] = image
		}
	}
	return images, release, nil
}
