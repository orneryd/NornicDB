package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func (e *StorageExecutor) tryIndexedNodeCount(ctx context.Context, pattern nodePatternInfo, where, column, countedProperty string) pipelineDispatchOutcome {
	store := e.getStorage(ctx)
	reader, ok := store.(storage.IndexedNodeCountReader)
	if !ok || len(pattern.labels) != 1 || e.fineGrainedGraph != nil || e.queryPropertyDecayEnabled() {
		return pipelineDispatchOutcome{}
	}
	hiddenPrefix, eligible := countStoreVisibilityPrefix(ctx, store)
	if !eligible {
		return pipelineDispatchOutcome{}
	}

	var property string
	var literal [1]any
	values := literal[:]
	switch {
	case where == "" && len(pattern.properties) == 1:
		for key, value := range pattern.properties {
			property, literal[0] = key, value
		}
	case where != "" && len(pattern.properties) == 0:
		seek := nodeSeekPlanFor(ctx, where, pattern.variable)
		if equality := seek.wholeEquality(ctx); equality != nil && equality.property != "" {
			var valid bool
			property, literal[0], valid = e.equalitySeekValue(ctx, equality)
			if !valid {
				return pipelineDispatchOutcome{}
			}
		} else if in := seek.wholeIn(ctx); in != nil {
			params := getParamsFromContext(ctx)
			if in.parameter != "" {
				if _, valid := toInterfaceSlice(params[in.parameter]); !valid {
					return pipelineDispatchOutcome{}
				}
			}
			var valid bool
			values, valid = e.inSeekValues(ctx, in, params)
			if !valid {
				return pipelineDispatchOutcome{}
			}
			property = in.property
		}
	}
	if property == "" || computedNodeProperty(property) || countedProperty != "" && countedProperty != property {
		return pipelineDispatchOutcome{}
	}

	request := storage.IndexedNodeCountRequest{
		Label: pattern.labels[0], Property: property, Values: values, HiddenLabelPrefix: hiddenPrefix,
	}
	count, answered, err := reader.ReadIndexedNodeCount(ctx, request)
	if err != nil {
		return newPipelineDispatchOutcome(nil, true, err)
	}
	if !answered {
		return pipelineDispatchOutcome{}
	}
	queryprofile.Access(ctx, "NodeCountFromPropertyIndex", request.Label+"("+property+")").Add(1, 1)
	return newCountReductionOutcome(count, column, countReductionObservedScan)
}
