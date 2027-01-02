package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/internal/ctxsort"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func (e *StorageExecutor) tryIndexedNodeGroupCounts(ctx context.Context, pattern nodePatternInfo, where string, clause pipelineClause, items []returnItem) pipelineDispatchOutcome {
	if len(pattern.labels) != 1 || len(pattern.properties) != 0 || where != "" ||
		len(items) != 2 {
		return pipelineDispatchOutcome{}
	}
	projection := returnProjectionPlanFor(ctx, clause.text, clause)
	if !projection.valid || projection.star || projection.distinct || projection.modifiers != "" {
		return pipelineDispatchOutcome{}
	}
	propertyIndex := 0
	if countsRows(items[0], pattern.variable) {
		propertyIndex = 1
	}
	if !countsRows(items[1-propertyIndex], pattern.variable) {
		return pipelineDispatchOutcome{}
	}
	property, ok := parseVariableProperty(items[propertyIndex].expr, pattern.variable)
	if !ok || computedNodeProperty(property) {
		return pipelineDispatchOutcome{}
	}

	store := e.getStorage(ctx)
	hiddenPrefix, visible := e.indexedNodeCountVisibility(ctx, store)
	if !visible {
		return pipelineDispatchOutcome{}
	}
	reader, ok := store.(storage.IndexedNodeGroupCountReader)
	if !ok {
		queryprofile.Access(ctx, queryprofile.KindIndexedNodeCountDeclined, "storage view cannot certify postings")
		return pipelineDispatchOutcome{}
	}
	request := storage.IndexedNodeCountRequest{
		Label: pattern.labels[0], Property: property, HiddenLabelPrefix: hiddenPrefix,
	}
	groups, answered, err := reader.ReadIndexedNodeGroupCounts(ctx, request)
	if err != nil {
		return newPipelineDispatchOutcome(nil, true, err)
	}
	if !answered {
		return pipelineDispatchOutcome{}
	}
	if err := ctxsort.Sort(ctx, groups, func(left, right storage.IndexedNodeCountGroup) int {
		return compareValuesForSort(left.Value, right.Value)
	}, false); err != nil {
		return newPipelineDispatchOutcome(nil, true, err)
	}
	result := &ExecuteResult{Columns: []string{items[0].column(), items[1].column()}, Rows: make([][]interface{}, 0, len(groups))}
	for _, group := range groups {
		row := make([]interface{}, 2)
		row[propertyIndex], row[1-propertyIndex] = group.Value, group.Count
		result.Rows = append(result.Rows, row)
	}
	queryprofile.Access(ctx, "NodeGroupsFromPropertyIndex", request.Label+"("+property+")").Add(int64(len(groups)), int64(len(groups)+1))
	return pipelineDispatchOutcome{state: pipelineDispatchHandledObserved, result: result}
}
