package cypher

import "context"

// An index in the order of ORDER BY ends its read early only if the rows it meets pass
// the other conditions. When another index lists the few nodes that can pass, reading
// those and sorting them is less work. The two are compared by the counts the store
// keeps; no index is listed for it.

// orderedReadCompared is how many entries of the order are read, or of a relationship
// pattern how many start nodes are walked, before the comparison is made. A page that they
// fill does not pay for it.
const orderedReadCompared = 32

// orderedReadPays reports whether reading the nodes of pattern in an index's order until
// want of them have passed whereClause is expected to read fewer than the narrowest
// point seek of the same nodes lists. The nodes such a seek lists are taken to be spread
// evenly over the order.
func (e *StorageExecutor) orderedReadPays(ctx context.Context, pattern nodePatternInfo, whereClause string, want int) (bool, error) {
	narrowest, known, err := e.narrowestPointSeek(ctx, pattern, whereClause)
	if err != nil || !known {
		return err == nil, err
	}
	population, known, err := traversalSeedPopulation(ctx, e.getStorage(ctx), pattern, 0, false, nil)
	if err != nil || !known {
		return err == nil, err
	}
	return float64(narrowest)*float64(narrowest) > float64(want)*population.work, nil
}

// orderedTraversalPays reports whether a relationship pattern is to be walked from one
// end in the order of hint.orderExpr. The conditions on the other end are met only after
// the walk, so a selective one makes most of it useless.
func (e *StorageExecutor) orderedTraversalPays(ctx context.Context, pattern, whereClause string, hint pipelineMatchPhysicalHint) (bool, error) {
	match := e.parseTraversalPattern(ctx, pattern)
	terms := parseOrderByClause(ctx, hint.orderExpr)
	if match == nil || len(terms) == 0 {
		return true, nil
	}
	variable, property, direct := splitPostfixPropertyAccess(terms[0].column)
	if !direct {
		return true, nil
	}
	ordered, other, direction := match.StartNode, match.EndNode, match.Relationship.Direction
	if variable != ordered.variable {
		ordered, other, direction = other, ordered, reverseDirection(direction)
	}
	if variable != ordered.variable {
		return true, nil
	}
	if hint.skip > 0 {
		// The skipped rows lengthen the walk. Where a range on another property is there
		// to start from, or a seek of the ordered end reads less, it is not taken.
		if pays, err := e.orderedReadPays(ctx, ordered, whereClause, topKSeedLimit(hint.orderRows.rows)); err != nil || !pays {
			return false, err
		}
		if seek, err := e.rangeSeekProperty(ctx, ordered, whereClause); err != nil || seek != "" && seek != property {
			return false, err
		}
		if !match.IsChained {
			if seek, err := e.rangeSeekProperty(ctx, other, whereClause); err != nil || seek != "" {
				return false, err
			}
		}
	}
	if match.IsChained {
		return true, nil // the other end of a chain does not seed its walk
	}
	narrowest, known, err := e.narrowestPointSeek(ctx, other, whereClause)
	if err != nil || !known {
		return err == nil, err
	}
	store := e.getStorage(ctx)
	population, known, err := traversalSeedPopulation(ctx, store, other, 0, false, hint.statistics)
	if err != nil || !known {
		return err == nil, err
	}
	fromOther := population
	fromOther.work = float64(narrowest)
	fromOther, known, err = traversalSeedAdjacencyWork(ctx, store, fromOther, reverseDirection(direction), match.Relationship.Types, hint.statistics)
	if err != nil || !known {
		return err == nil, err
	}
	inOrder, known, err := traversalSeedPopulation(ctx, store, ordered, 0, false, hint.statistics)
	if err != nil || !known {
		return err == nil, err
	}
	if narrowest == 0 {
		return false, nil
	}
	starts := float64(hint.orderRows.rows) * population.work / float64(narrowest)
	if starts > float64(topKSeedLimit(hint.orderRows.rows)) {
		return false, nil // the walk in order would give up and leave all of it to the other way
	}
	if variable == match.StartNode.variable {
		// The other way reads the start nodes that a range lists before it turns to the
		// other end. How many they are is not known: at most all.
		if seek, err := e.rangeSeekProperty(ctx, ordered, whereClause); err != nil {
			return false, err
		} else if seek != "" {
			fromOther.work += inOrder.work
		}
	}
	inOrder.work = min(inOrder.work, starts)
	inOrder, known, err = traversalSeedAdjacencyWork(ctx, store, inOrder, direction, match.Relationship.Types, hint.statistics)
	if err != nil || !known {
		return err == nil, err
	}
	return inOrder.work <= fromOther.work, nil
}

// rangeSeekProperty is the indexed property of pattern that a range or an IS NOT NULL of
// the WHERE seeks when no point seek does, or "". How many nodes such a seek lists is known
// only after listing them, so it cannot be compared with the ordered read.
func (e *StorageExecutor) rangeSeekProperty(ctx context.Context, pattern nodePatternInfo, whereClause string) (string, error) {
	indexes, ok := propertyIndexesOf(e.storage, false)
	if !ok || len(pattern.labels) == 0 || !indexes.Available(ctx, false) {
		return "", nil
	}
	schema := indexes.Schema()
	plan := nodeSeekPlanFor(ctx, whereClause, pattern.variable)
	property, _, bounded := indexedRangeBounds(plan.ranges(ctx), getParamsFromContext(ctx))
	if !bounded {
		if property = plan.notNull(ctx, e); property == "" {
			return "", nil
		}
	}
	labels, err := e.indexCandidateLabels(ctx, schema, pattern.labels, property)
	if err != nil || len(labels) == 0 {
		return "", err
	}
	return property, nil
}

// narrowestPointSeek is the number of nodes that the most selective id, equality, IN or
// OR seek of pattern lists. known is false when there is none, or none that the store
// can count.
func (e *StorageExecutor) narrowestPointSeek(ctx context.Context, pattern nodePatternInfo, whereClause string) (count int64, known bool, err error) {
	params := getParamsFromContext(ctx)
	prepared := nodeSeekPlanFor(ctx, whereClause, pattern.variable)
	if ids, used := e.resolveIDEqualityCompoundCandidates(ctx, pattern, prepared, params); used {
		return int64(ids.len()), true, nil
	}
	forms := prepared.ids(ctx)
	for _, term := range append([]*idSeekTerm{forms.in}, forms.inConjuncts...) {
		if ids, used, err := e.resolveIDInCandidates(ctx, pattern, term, params); err != nil || used {
			return int64(ids.len()), used, err
		}
	}
	var seeks nodeIndexSeekSet
	if err := e.addPointSeeks(ctx, pattern, prepared, params, &seeks); err != nil {
		return 0, false, err
	}
	count = unknownIndexSeekEstimate
	for i := 0; i < seeks.n; i++ {
		estimate, err := seeks.at(i).estimate(ctx, count)
		if err != nil {
			return 0, false, err
		}
		count = min(count, estimate)
	}
	return count, count != unknownIndexSeekEstimate, nil
}

// addPointSeeks adds every point seek that can list the nodes of pattern: the equality,
// IN and OR predicates of the WHERE and the pattern's inline properties.
func (e *StorageExecutor) addPointSeeks(ctx context.Context, nodePattern nodePatternInfo, prepared *nodeSeekPlan, params map[string]interface{}, seeks *nodeIndexSeekSet) error {
	if seek, planned, err := e.planPropertyIndexInOrParam(ctx, nodePattern, prepared, params); err != nil {
		return err
	} else if planned {
		seeks.add(seek)
	}
	for _, sides := range prepared.points(ctx).equalityOr {
		seek, planned, err := e.planPropertyIndexOrEquality(ctx, nodePattern, sides)
		if err != nil {
			return err
		}
		if planned {
			seeks.add(seek)
		}
	}
	if err := e.addPropertyIndexInCompoundSeeks(ctx, nodePattern, prepared, params, seeks); err != nil {
		return err
	}
	if err := e.addPropertyIndexEqualityCompoundSeeks(ctx, nodePattern, prepared, seeks); err != nil {
		return err
	}
	if seek, planned, err := e.planPatternPropertySeek(ctx, nodePattern, e.getStorage(ctx), prepared); err != nil {
		return err
	} else if planned {
		seeks.add(seek)
	}
	return nil
}
