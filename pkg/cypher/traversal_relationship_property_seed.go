package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// relationshipPropertySeeds narrows one fixed hop to a declared index's
// candidates. Even a non-unique result still goes through normal traversal,
// endpoint visibility, inline property checks and residual WHERE filters.
func (e *StorageExecutor) relationshipPropertySeeds(ctx context.Context, match *TraversalMatch, whereClause string) ([]*storage.Edge, bool, error) {
	relationship := match.Relationship
	if match.IsChained || relationship.VariableLength || relationship.MinHops != 1 || relationship.MaxHops != 1 {
		return nil, false, nil
	}
	if len(relationship.Types) != 1 {
		return nil, false, nil
	}
	if len(relationship.Properties) == 0 && (relationship.Variable == "" || whereClause == "") {
		return nil, false, nil
	}
	// Inline equality keeps its established path. For a WHERE equality, only
	// mandatory top-level conjuncts on this relationship may supply a seed.
	// The original WHERE still validates the pinned edge and other predicates.
	valuesByProperty := relationship.Properties
	if len(valuesByProperty) == 0 && relationship.Variable != "" {
		// Pattern properties can be an allocated empty map. Derived WHERE
		// values must never turn into inline pattern predicates.
		valuesByProperty = e.relationshipWhereEqualityValues(ctx, relationship.Variable, whereClause)
	}
	// A set-safe UNWIND rewrite turns r.id = row into r.id IN $items.
	// Keep that optimization, but use postings instead of scanning the type.
	var list []interface{}
	if len(valuesByProperty) == 0 {
		property, items, ok := e.parseSimpleIndexedInParam(ctx, relationship.Variable, whereClause, getParamsFromContext(ctx))
		if !ok || len(items) == 0 {
			return nil, false, nil
		}
		list = items
		valuesByProperty = map[string]interface{}{property: items[0]}
	}
	store := e.getStorage(ctx)
	lookup, properties, values, err := declaredRelationshipEquality(ctx, store, relationship.Types[0], valuesByProperty)
	if err != nil || lookup == nil {
		return nil, false, err
	}
	if err := validateEdgeCandidatePopulation(ctx, store, nil, relationship.Types, func(edge *storage.Edge) bool {
		if len(list) < 2 {
			return e.edgeMatchesProps(edge, valuesByProperty)
		}
		actual, present := e.queryEntityProperties(edge)[properties[0]]
		if present {
			for _, expected := range list {
				if e.compareEqual(actual, expected) {
					return true
				}
			}
		}
		return false
	}); err != nil {
		return nil, false, err
	}
	if len(list) < 2 {
		return lookup.LookupEdgesByPropertyEquality(ctx, relationship.Types[0], properties, values)
	}
	// Numeric aliases (e.g. 1 and 1.0) may identify the same edge. If a
	// single lookup declines, discard the partial union and scan once.
	seen := make(map[storage.EntityIdentity]struct{})
	var candidates []*storage.Edge
	for _, value := range list {
		values[0] = value
		edges, handled, err := lookup.LookupEdgesByPropertyEquality(ctx, relationship.Types[0], properties, values)
		if err != nil || !handled {
			return nil, false, err
		}
		for _, edge := range edges {
			identity := edge.Identity()
			if _, ok := seen[identity]; ok {
				continue
			}
			seen[identity] = struct{}{}
			candidates = append(candidates, edge)
		}
	}
	return candidates, true, nil
}

// Keep lookup on the caller's actual storage view. A transaction may decline
// if its cut is older than the postings. A restricted view may omit the
// capability altogether. Either case retains the complete original read.
func declaredRelationshipEquality(ctx context.Context, store storage.Engine, relationshipType string, valuesByProperty map[string]interface{}) (storage.RelationshipPropertyEqualityLookup, []string, []interface{}, error) {
	if len(valuesByProperty) == 0 {
		return nil, nil, nil, nil
	}
	// The index holds every stored relationship of the type, not one point in
	// time; a temporal viewport keeps the traversal's own relationship reads.
	if viewport, active := TemporalViewportFromContext(ctx); active && viewport.Enabled() {
		return nil, nil, nil, nil
	}
	lookup, indexed := store.(storage.RelationshipPropertyEqualityLookup)
	if !indexed {
		return nil, nil, nil, nil
	}
	schema := store.GetSchema()
	if schema == nil {
		return nil, nil, nil, nil
	}
	properties, indexed, err := schema.RelationshipEqualityIndexProperties(ctx, relationshipType, valuesByProperty)
	if err != nil {
		return nil, nil, nil, err
	}
	if !indexed {
		return nil, nil, nil, nil
	}
	values := make([]interface{}, len(properties))
	for i, property := range properties {
		values[i] = valuesByProperty[property]
	}
	return lookup, properties, values, nil
}

// relationshipWhereEqualityValues extracts only stable, mandatory top-level
// relationship-property equalities. The caller may use these values to narrow
// a candidate source; the original WHERE remains the final predicate owner.
func (e *StorageExecutor) relationshipWhereEqualityValues(ctx context.Context, variable, whereClause string) map[string]interface{} {
	if variable == "" || whereClause == "" {
		return nil
	}
	var values map[string]interface{}
	for _, term := range relationshipEqualityTerms(ctx, variable, whereClause) {
		property, value, eligible := e.parseSimpleIndexedEquality(ctx, variable, term)
		if !eligible {
			continue
		}
		if values == nil {
			values = make(map[string]interface{})
		}
		values[property] = value
	}
	return values
}

// relationshipEqualityTerms are the conjuncts of a WHERE that compare a property of
// variable with a value that is the same for every relationship.
func relationshipEqualityTerms(ctx context.Context, variable, whereClause string) []string {
	return nameAnalysisFor(ctx, clauseAnalysisRelationshipEqualities, whereClause, variable, func(ctx context.Context) []string {
		return readRelationshipEqualityTerms(ctx, variable, whereClause)
	})
}

func readRelationshipEqualityTerms(ctx context.Context, variable, whereClause string) (terms []string) {
	for _, term := range splitTopLevelAndConjuncts(ctx, whereClause) {
		// Reject non-equalities before checking stability and walking the
		// complete expression.
		left, right, equal := singleEqualityOperands(unwrapOuterParens(term))
		if !equal {
			continue
		}
		leftBase, _, leftProperty := splitPostfixPropertyAccess(left)
		rightBase, _, rightProperty := splitPostfixPropertyAccess(right)
		if !(leftProperty && leftBase == variable || rightProperty && rightBase == variable) || !chainConjunctIsStable(ctx, term) {
			continue
		}
		terms = append(terms, term)
	}
	return terms
}
