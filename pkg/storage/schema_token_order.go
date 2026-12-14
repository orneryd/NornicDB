package storage

import (
	"context"
	"sort"
	"sync"
)

type schemaTokenOrder struct {
	labels                []string
	relationships         []string
	labelPositions        map[string]int
	relationshipPositions map[string]int
}

// schemaTokenSnapshot contains only names already accepted by the schema
// owner. Names are appended after persistence; replacement publishes a new
// snapshot so existing readers never observe partially replaced state.
type schemaTokenSnapshot struct {
	labels        sync.Map
	relationships sync.Map
}

// publishTokenSnapshotLocked runs while sm.mu is held by the schema owner.
// On replacement it constructs a new snapshot; otherwise it appends only the
// newly persisted names, avoiding a complete copy for each distinct token.
func (sm *SchemaManager) publishTokenSnapshotLocked(labels, relationships []string) {
	snapshot := sm.tokenSnapshot.Load()
	if snapshot == nil {
		snapshot = &schemaTokenSnapshot{}
		labels, relationships = sm.tokenOrder.labels, sm.tokenOrder.relationships
	}
	for _, name := range labels {
		snapshot.labels.Store(name, struct{}{})
	}
	for _, name := range relationships {
		snapshot.relationships.Store(name, struct{}{})
	}
	sm.tokenSnapshot.Store(snapshot)
}

func (snapshot *schemaTokenSnapshot) knows(labels, relationships []string) bool {
	for _, name := range labels {
		if _, ok := snapshot.labels.Load(name); !ok {
			return false
		}
	}
	for _, name := range relationships {
		if _, ok := snapshot.relationships.Load(name); !ok {
			return false
		}
	}
	return true
}

func newSchemaTokenOrder(labels, relationships []string) schemaTokenOrder {
	order := schemaTokenOrder{
		labelPositions:        make(map[string]int),
		relationshipPositions: make(map[string]int),
	}
	order.labels = appendTokenNames(order.labels, order.labelPositions, labels)
	order.relationships = appendTokenNames(order.relationships, order.relationshipPositions, relationships)
	return order
}

func appendTokenNames(names []string, positions map[string]int, added []string) []string {
	for _, name := range added {
		if _, exists := positions[name]; !exists {
			positions[name] = len(names)
			names = append(names, name)
		}
	}
	return names
}

// RegisterTokens allocates durable label and relationship-type positions.
// Allocations are retained when their last entity is deleted.
// Example: schema.RegisterTokens(ctx, []string{"Person"}, []string{"KNOWS"}).
func (sm *SchemaManager) RegisterTokens(ctx context.Context, labels, relationships []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(labels) == 0 && len(relationships) == 0 {
		return nil
	}
	// Known names do not depend on an unrelated token's pending persistence.
	// The second load detects schema replacement while checking the snapshot;
	// additions leave previously published names valid even before they commit.
	if snapshot := sm.tokenSnapshot.Load(); snapshot != nil &&
		snapshot.knows(labels, relationships) &&
		sm.tokenSnapshot.Load() == snapshot {
		return ctx.Err()
	}

	// A first-use name is a schema write even when its entity commit has
	// not started. Keep known names on the lock-free path above.
	if err := sm.tokenAdmission.RLockContext(ctx); err != nil {
		return err
	}
	defer sm.tokenAdmission.RUnlock()
	lease, admitErr := sm.beginSchemaMutation(ctx)
	if admitErr != nil {
		return admitErr
	}
	defer lease.release()
	if sm.tokenOrder.labelPositions == nil {
		sm.tokenOrder = newSchemaTokenOrder(nil, nil)
	}
	labelCount, relationshipCount := len(sm.tokenOrder.labels), len(sm.tokenOrder.relationships)
	sm.tokenOrder.labels = appendTokenNames(sm.tokenOrder.labels, sm.tokenOrder.labelPositions, labels)
	sm.tokenOrder.relationships = appendTokenNames(sm.tokenOrder.relationships, sm.tokenOrder.relationshipPositions, relationships)
	if err := ctx.Err(); err != nil {
		sm.tokenOrder = newSchemaTokenOrder(sm.tokenOrder.labels[:labelCount], sm.tokenOrder.relationships[:relationshipCount])
		return err
	}
	if labelCount == len(sm.tokenOrder.labels) && relationshipCount == len(sm.tokenOrder.relationships) {
		return nil
	}
	if sm.persist != nil {
		// The definition is still preparation. On cancellation restore the
		// staged token order before releasing the lock; no snapshot was published.
		def, err := sm.exportDefinitionLocked(ctx)
		if err == nil {
			err = ctx.Err()
		}
		if err == nil {
			// Once the persister accepts the write, publication must finish
			// independently of the initiating request's later cancellation.
			err = sm.persist(def)
		}
		if err != nil {
			sm.tokenOrder = newSchemaTokenOrder(sm.tokenOrder.labels[:labelCount], sm.tokenOrder.relationships[:relationshipCount])
			return err
		}
	}
	sm.publishTokenSnapshotLocked(sm.tokenOrder.labels[labelCount:], sm.tokenOrder.relationships[relationshipCount:])
	sm.tokenGeneration.Add(1)
	return nil
}

// RegisterEdgeTokens validates a batch and registers its relationship types in
// first-seen order. A batch of one type needs just one token lookup.
func (sm *SchemaManager) RegisterEdgeTokens(ctx context.Context, edges []*Edge) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(edges) == 0 {
		return nil
	}
	if edges[0] == nil {
		return ErrInvalidData
	}
	first := edges[0].Type
	for i := 1; i < len(edges); i++ {
		edge := edges[i]
		if edge == nil {
			return ErrInvalidData
		}
		if edge.Type == first {
			continue
		}
		names := make([]string, len(edges))
		for j := 0; j < i; j++ {
			names[j] = first
		}
		for j, next := range edges[i:] {
			if next == nil {
				return ErrInvalidData
			}
			names[i+j] = next.Type
		}
		return sm.RegisterTokens(ctx, nil, names)
	}
	return sm.RegisterTokens(ctx, nil, []string{first})
}

// OrderTokens returns a copy of in-use names ordered by durable token position.
// Unknown legacy names follow known names in lexical order. Set relationships
// for relationship types, or leave it false for labels.
// Example: schema.OrderTokens([]string{"Person", "Company"}, false).
func (sm *SchemaManager) OrderTokens(names []string, relationships bool) []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	positions := sm.tokenOrder.labelPositions
	if relationships {
		positions = sm.tokenOrder.relationshipPositions
	}
	ordered := append([]string(nil), names...)
	sort.SliceStable(ordered, func(left, right int) bool {
		leftPosition, leftKnown := positions[ordered[left]]
		rightPosition, rightKnown := positions[ordered[right]]
		if leftKnown != rightKnown {
			return leftKnown
		}
		if leftKnown {
			return leftPosition < rightPosition
		}
		return ordered[left] < ordered[right]
	})
	return ordered
}

// KnowsGraphTokens reports whether the committed token catalog contains all
// supplied node labels and relationship types.
func (sm *SchemaManager) KnowsGraphTokens(labels, relationshipTypes []string) bool {
	if len(labels) == 0 && len(relationshipTypes) == 0 {
		return true
	}
	snapshot := sm.tokenSnapshot.Load()
	return snapshot != nil && snapshot.knows(labels, relationshipTypes) && sm.tokenSnapshot.Load() == snapshot
}
