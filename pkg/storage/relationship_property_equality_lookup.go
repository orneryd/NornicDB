package storage

import (
	"context"
	"errors"
	"strings"
)

// RelationshipPropertyEqualityLookup answers a fixed-hop pattern whose
// relationship carries equality properties a declared relationship uniqueness
// or relationship key constraint indexes, such as
//
//	MATCH (a)-[r:PD_RELATION {id: $id}]->(b)
//
// from the relationship equality index the constraint's own validation
// maintains (badger_relationship_unique_index.go), instead of enumerating every
// relationship of the type. Candidates come from the index postings and each is
// read back and re-checked, so a value changed or a relationship deleted since
// its posting is never reported. Write-behind and memory decay do not disable
// the index: acknowledged buffered commits maintain retained entries, and
// candidate read-back applies the same visibility the caller's read uses.
// handled is false when the index cannot answer this lookup (no retained or
// buildable index — including a declaration beyond the retention bound —
// unkeyable values, no namespace); the caller then keeps its complete scan.
// Callers still evaluate the whole pattern on what a lookup returns.
type RelationshipPropertyEqualityLookup interface {
	LookupEdgesByPropertyEquality(ctx context.Context, relationshipType string, properties []string, values []interface{}) (edges []*Edge, handled bool, err error)
}

// relationshipPropertyEqualityIndexEngine is the engine-level counterpart of
// RelationshipPropertyEqualityLookup. The namespace is explicit because one
// engine retains every namespace's equality indexes.
type relationshipPropertyEqualityIndexEngine interface {
	LookupEdgesByPropertyEqualityInNamespace(ctx context.Context, namespace, relationshipType string, properties []string, values []interface{}) (edges []*Edge, handled bool, err error)
	BuildRelationshipPropertyEqualityIndex(ctx context.Context, namespace, relationshipType string, properties []string) error
}

// relationshipPropertyEqualityLookupUnder resolves the engine that owns the
// relationship equality index through the transparent durability and tracing
// decorators between a request and it. A namespace boundary, a transaction and a
// tiered composite store each keep their own visibility semantics, so each
// reports no lookup here rather than another layer's answer.
func relationshipPropertyEqualityLookupUnder(engine Engine) (relationshipPropertyEqualityIndexEngine, bool) {
	for engine != nil {
		if provider, ok := engine.(relationshipPropertyEqualityIndexEngine); ok {
			return provider, true
		}
		switch engine.(type) {
		case *NamespacedEngine, *CompositeEngine:
			return nil, false
		}
		unwrapper, ok := engine.(EngineUnwrapper)
		if !ok {
			return nil, false
		}
		inner := unwrapper.GetInnerEngine()
		if inner == nil || inner == engine {
			return nil, false
		}
		engine = inner
	}
	return nil, false
}

// relationshipPropertyEqualityIndexOwnerFor resolves declaration-time derived
// index preparation, rather than a query read. Transparent request wrappers may
// precede the database namespace; only that first namespace is crossed. A
// composite or nested namespace keeps its own owner. Pending transaction images
// are not published here: accepted writes maintain the derived index normally.
func relationshipPropertyEqualityIndexOwnerFor(engine Engine) (relationshipPropertyEqualityIndexEngine, bool) {
	for engine != nil {
		if namespaced, ok := engine.(*NamespacedEngine); ok {
			return relationshipPropertyEqualityLookupUnder(namespaced.inner)
		}
		if _, composite := engine.(*CompositeEngine); composite {
			return nil, false
		}
		if provider, ok := engine.(relationshipPropertyEqualityIndexEngine); ok {
			return provider, true
		}
		unwrapper, ok := engine.(EngineUnwrapper)
		if !ok {
			return nil, false
		}
		inner := unwrapper.GetInnerEngine()
		if inner == engine {
			return nil, false
		}
		engine = inner
	}
	return nil, false
}

// relationshipEdgeCarriesValues reports whether edge is a relationship of the
// looked-up type whose indexed properties still equal the looked-up values. It
// is the read-back check of one index posting, and the filter a transaction's
// own pending images must satisfy.
func relationshipEdgeCarriesValues(edge *Edge, relationshipType string, properties []string, values []interface{}) bool {
	if edge == nil || edge.Type != relationshipType || len(properties) != len(values) {
		return false
	}
	for i, property := range properties {
		if !compareValues(edge.Properties[property], values[i]) {
			return false
		}
	}
	return true
}

// LookupEdgesByPropertyEqualityInNamespace answers one exact-value relationship
// lookup from the retained index of namespace, building that index from the
// stored relationships of the type when it is not retained yet. Only matching
// relationship bodies are read.
func (b *BadgerEngine) LookupEdgesByPropertyEqualityInNamespace(ctx context.Context, namespace, relationshipType string, properties []string, values []interface{}) ([]*Edge, bool, error) {
	return b.lookupEdgesByPropertyEquality(ctx, namespace, relationshipType, properties, values, "", "")
}

func (b *BadgerEngine) lookupEdgesByPropertyEquality(ctx context.Context, namespace, relationshipType string, properties []string, values []interface{}, startID, endID NodeID) ([]*Edge, bool, error) {
	ids, handled, err := b.lookupEdgeIDsByPropertyEquality(ctx, namespace, relationshipType, properties, values, startID, endID)
	if err != nil || !handled {
		return nil, handled, err
	}
	edges := make([]*Edge, 0, len(ids))
	prefix := namespace + ":"
	for _, candidate := range ids {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		id := EdgeID(candidate)
		if !strings.HasPrefix(string(id), prefix) {
			continue
		}
		edge, err := b.GetEdge(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, false, err
		}
		// The posting is a candidate, not evidence: the stored image decides.
		if relationshipEdgeCarriesValues(edge, relationshipType, properties, values) {
			edges = append(edges, edge)
		}
	}
	return edges, true, nil
}

// lookupEdgeIDsByPropertyEquality captures current postings without hydrating
// current bodies. A pinned transaction can add its historical changed IDs and
// hydrate the union through its own snapshot instead.
func (b *BadgerEngine) lookupEdgeIDsByPropertyEquality(ctx context.Context, namespace, relationshipType string, properties []string, values []interface{}, startID, endID NodeID) ([]NodeID, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if namespace == "" || relationshipType == "" || len(properties) == 0 || len(properties) != len(values) {
		return nil, false, nil
	}
	looked := make(map[string]interface{}, len(properties))
	for i, property := range properties {
		looked[property] = values[i]
	}
	keys, supported, err := relationshipConstraintValueKeys(ctx, properties, looked, false)
	if err != nil {
		return nil, false, err
	}
	if !supported {
		return nil, false, nil
	}
	key := relationshipUniqueIndexKey{namespace, relationshipType, relationshipPropertyKey(properties)}
	if startID != "" {
		// A bound pair already has an adjacency index. Do not build an
		// entire type for one MERGE or hydrate a popular value across
		// unrelated pairs. Check cardinality before copying any postings.
		const maxPairCandidates = 8
		retained, err := b.relationshipUniqueRetainedIndex(ctx, key)
		if err != nil {
			return nil, false, err
		}
		if retained == nil {
			return nil, false, nil
		}
		count, ok, err := compositeIndexStoredCount(ctx, retained.index, keys)
		if err != nil || !ok || count > maxPairCandidates {
			return nil, false, err
		}
		if count > 1 {
			// A shared property is a poor seed when the pair itself has only
			// a handful of links. Inspect at most count+1 compact keys.
			larger, err := b.pairExceedsPostings(startID, endID, relationshipType, count)
			if err != nil || !larger {
				return nil, false, err
			}
		}
	}
	var ids []NodeID
	available, err := b.withRelationshipUniqueIndex(ctx, key, properties, false, func(idx *relationshipUniqueIndex) error {
		var err error
		ids, err = idx.index.LookupFull(ctx, keys...)
		return err
	})
	if err != nil || !available {
		return nil, false, err
	}
	return ids, true, nil
}

// BuildRelationshipPropertyEqualityIndex builds and retains the index one
// (namespace, relationship type, property set) answers with, from the stored
// relationships of the type. The statement that declares the relationship
// constraint calls it, so a match after the declaration is an exact-value
// lookup rather than the type's first read paying for the build. A definition
// beyond the retention bound is not admitted and returns without error; its
// readers and writers keep the complete-scan fallback.
func (b *BadgerEngine) BuildRelationshipPropertyEqualityIndex(ctx context.Context, namespace, relationshipType string, properties []string) error {
	return b.buildRelationshipPropertyEqualityIndex(ctx, namespace, relationshipType, properties, false)
}

func (b *BadgerEngine) buildRelationshipPropertyEqualityIndex(ctx context.Context, namespace, relationshipType string, properties []string, held bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if namespace == "" || relationshipType == "" || len(properties) == 0 {
		return nil
	}
	key := relationshipUniqueIndexKey{namespace, relationshipType, relationshipPropertyKey(properties)}
	_, err := b.withRelationshipUniqueIndex(ctx, key, properties, held, func(*relationshipUniqueIndex) error { return nil })
	return err
}

// PrepareRelationshipPropertyEqualityIndexForEngine builds the relationship
// equality index a new relationship constraint answers reads from, the way a
// node constraint's owned property index is filled from the stored nodes
// (#875). An engine that keeps no such index (a transaction, a tiered composite
// store, a namespace-less store) keeps its complete scan, so this is a no-op
// there rather than an error. A definition beyond the retention bound is not
// admitted and likewise keeps its complete-scan fallback.
func PrepareRelationshipPropertyEqualityIndexForEngine(ctx context.Context, engine Engine, constraint Constraint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if engine == nil || constraint.EffectiveEntityType() != ConstraintEntityRelationship {
		return nil
	}
	if constraint.Type != ConstraintUnique && constraint.Type != ConstraintRelationshipKey {
		return nil
	}
	return PrepareDeclaredRelationshipPropertyEqualityIndexForEngine(ctx, engine, constraint.Label, constraint.Properties)
}

// PrepareDeclaredRelationshipPropertyEqualityIndexForEngine prepares the shared
// derived equality index for a relationship RANGE declaration. Constraint and
// standalone declarations use the same population and committed-write owner.
// Views without that owner retain the complete scan, as constraint indexes do.
func PrepareDeclaredRelationshipPropertyEqualityIndexForEngine(ctx context.Context, engine Engine, relationshipType string, properties []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if engine == nil || relationshipType == "" || len(properties) == 0 {
		return nil
	}
	provider, ok := relationshipPropertyEqualityIndexOwnerFor(engine)
	if !ok {
		return nil
	}
	return provider.BuildRelationshipPropertyEqualityIndex(ctx, namespaceForEngine(engine), relationshipType, properties)
}
