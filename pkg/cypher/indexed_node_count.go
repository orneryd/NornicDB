package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func (e *StorageExecutor) tryIndexedNodeCount(ctx context.Context, pattern nodePatternInfo, where, column, countedProperty string) pipelineDispatchOutcome {
	if len(pattern.labels) != 1 {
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
	if property == "" {
		return pipelineDispatchOutcome{}
	}
	if computedNodeProperty(property) || countedProperty != "" && countedProperty != property {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "count requires a property value")
		return pipelineDispatchOutcome{}
	}
	store := e.getStorage(ctx)
	hiddenPrefix, eligible := e.indexedNodeCountVisibility(ctx, store)
	if !eligible {
		return pipelineDispatchOutcome{}
	}
	reader, ok := store.(storage.IndexedNodeCountReader)
	if !ok {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "storage view cannot certify postings")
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

// indexedNodeCountVisibility checks the Cypher policies that an index cannot
// resolve from posting lengths. Storage separately checks the published cut.
func (e *StorageExecutor) indexedNodeCountVisibility(ctx context.Context, store storage.Engine) (string, bool) {
	viewport, temporal := TemporalViewportFromContext(ctx)
	switch {
	case e.fineGrainedGraph != nil:
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "fine-grained access control")
	case e.queryPropertyDecayEnabled():
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "property decay")
	case temporal && viewport.Enabled():
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "temporal viewport")
	default:
		prefix, eligible := countStoreVisibilityPrefix(ctx, store)
		if eligible {
			return prefix, true
		}
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "storage visibility filter")
	}
	return "", false
}
