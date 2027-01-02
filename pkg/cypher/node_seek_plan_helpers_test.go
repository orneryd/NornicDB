package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// The seek planners take what a statement's plan read from its WHERE
// (nodeSeekPlan). These helpers read a WHERE for one call.

func (e *StorageExecutor) idEqualityOfText(ctx context.Context, pattern nodePatternInfo, where string, params map[string]interface{}) (nodeIDResults, bool, error) {
	ids, used := e.resolveIDEqualityCandidates(ctx, pattern, readIDEquality(ctx, where), params)
	return ids, used, nil
}

func (e *StorageExecutor) idEqualitiesOfText(ctx context.Context, pattern nodePatternInfo, where string, params map[string]interface{}) (nodeIDResults, bool, error) {
	ids, used := e.resolveIDEqualityCompoundCandidates(ctx, pattern, nodeSeekPlanFor(ctx, where, pattern.variable), params)
	return ids, used, nil
}

func (e *StorageExecutor) idInOfText(ctx context.Context, pattern nodePatternInfo, where string, params map[string]interface{}) (nodeIDResults, bool, error) {
	return e.resolveIDInCandidates(ctx, pattern, readIDIn(ctx, where), params)
}

func (e *StorageExecutor) equalitySeekOfText(ctx context.Context, pattern nodePatternInfo, where string, anyOf []string) (nodeIndexSeek, bool, error) {
	return e.planPropertyIndexEquality(ctx, pattern, readIndexedEquality(ctx, pattern.variable, where), anyOf)
}

func (e *StorageExecutor) inSeekOfText(ctx context.Context, pattern nodePatternInfo, where string, params map[string]interface{}, anyOf []string) (nodeIndexSeek, bool, error) {
	return e.planPropertyIndexIn(ctx, pattern, readIndexedIn(ctx, pattern.variable, where), params, anyOf)
}

func (e *StorageExecutor) inOrSeekOfText(ctx context.Context, pattern nodePatternInfo, where string, params map[string]interface{}) (nodeIndexSeek, bool, error) {
	return e.planPropertyIndexInOrParam(ctx, pattern, nodeSeekPlanFor(ctx, where, pattern.variable), params)
}

func (e *StorageExecutor) orEqualitySeekOfText(ctx context.Context, pattern nodePatternInfo, where string) (nodeIndexSeek, bool, error) {
	var sides [2]*equalitySeekTerm
	if left, right, ok := orSides(strings.TrimSpace(where)); ok {
		sides = [2]*equalitySeekTerm{readIndexedEquality(ctx, pattern.variable, left), readIndexedEquality(ctx, pattern.variable, right)}
	}
	return e.planPropertyIndexOrEquality(ctx, pattern, sides)
}

func (e *StorageExecutor) inSeeksOfText(ctx context.Context, pattern nodePatternInfo, where string, params map[string]interface{}, seeks *nodeIndexSeekSet) error {
	return e.addPropertyIndexInCompoundSeeks(ctx, pattern, nodeSeekPlanFor(ctx, where, pattern.variable), params, seeks)
}

func (e *StorageExecutor) equalitySeeksOfText(ctx context.Context, pattern nodePatternInfo, where string, seeks *nodeIndexSeekSet) error {
	return e.addPropertyIndexEqualityCompoundSeeks(ctx, pattern, nodeSeekPlanFor(ctx, where, pattern.variable), seeks)
}

func (e *StorageExecutor) inLiteralOfText(ctx context.Context, variable, where string) (property string, values []interface{}, ok bool) {
	term := readIndexedIn(ctx, variable, where)
	if term == nil || term.parameter != "" {
		return "", nil, false
	}
	values, ok = e.inSeekValues(ctx, term, nil)
	return term.property, values, ok
}

func impliedBoundsOf(ctx context.Context, variable, property, where string, params map[string]interface{}) storage.PropertyIndexBounds {
	read := readImpliedRange(ctx, variable, property, where)
	return read.propertyBounds(params)
}
