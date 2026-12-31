package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func (e *StorageExecutor) tryIndexedNodeCount(ctx context.Context, pattern nodePatternInfo, where, countedProperty string) (int64, bool, error) {
	if len(pattern.labels) != 1 {
		return 0, false, nil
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
				return 0, false, nil
			}
		} else if in := seek.wholeIn(ctx); in != nil {
			params := getParamsFromContext(ctx)
			if in.parameter != "" {
				if _, valid := toInterfaceSlice(params[in.parameter]); !valid {
					return 0, false, nil
				}
			}
			var valid bool
			values, valid = e.inSeekValues(ctx, in, params)
			if !valid {
				return 0, false, nil
			}
			property = in.property
		}
	}
	if property == "" {
		return 0, false, nil
	}
	if computedNodeProperty(property) || countedProperty != "" && countedProperty != property {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "count requires a property value")
		return 0, false, nil
	}
	store := e.getStorage(ctx)
	hiddenPrefix, eligible := e.indexedNodeCountVisibility(ctx, store)
	if !eligible {
		return 0, false, nil
	}
	reader, ok := store.(storage.IndexedNodeCountReader)
	if !ok {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "storage view cannot certify postings")
		return 0, false, nil
	}

	request := storage.IndexedNodeCountRequest{
		Label: pattern.labels[0], Property: property, Values: values, HiddenLabelPrefix: hiddenPrefix,
	}
	count, answered, err := reader.ReadIndexedNodeCount(ctx, request)
	if err != nil {
		return 0, false, err
	}
	if !answered {
		return 0, false, nil
	}
	queryprofile.Access(ctx, "NodeCountFromPropertyIndex", request.Label+"("+property+")").Add(1, 1)
	return count, true, nil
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
