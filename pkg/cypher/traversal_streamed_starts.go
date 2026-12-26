package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// maxStreamedStarts is the most start nodes whose paths are walked at once.
const maxStreamedStarts = 1024

// traverseGraphWithStreamingStartNodes returns the first limit paths of match that
// satisfy whereClause. It reads the start nodes only as far as it needs them: as many
// as rows are missing, then twice as many each time, so that a WHERE few paths satisfy
// is still walked in parallel. Only a path that has passed the whole WHERE counts. A WHERE
// on the start node alone refuses it before its paths are walked (startNodeCondition).
func (e *StorageExecutor) traverseGraphWithStreamingStartNodes(
	ctx context.Context,
	match *TraversalMatch,
	whereClause string,
	limit int,
	viewport TemporalViewport,
	checker temporalCurrentNodeChecker,
) ([]PathResult, bool, error) {
	store := e.getStorage(ctx)
	labels := nodeScanLabels(ctx, store, match.StartNode.labels)
	var stream func(func(*storage.Node) error) error
	if e.queryNodeReader(ctx, store) != nil {
		stream = func(visit func(*storage.Node) error) error {
			return streamQueryNodes(ctx, store, labels, visit)
		}
	} else if len(labels) > 0 {
		reader, ok := store.(storage.ProjectedLabelNodeReader)
		if !ok {
			return nil, false, nil
		}
		stream = func(visit func(*storage.Node) error) error {
			return reader.StreamNodesByLabelProjected(ctx, labels[0], nil, visit)
		}
	} else {
		reader, ok := storage.ResolveStreamingEngine(store)
		if !ok {
			return nil, false, nil
		}
		stream = func(visit func(*storage.Node) error) error {
			return reader.StreamNodes(ctx, visit)
		}
	}

	var paths []PathResult
	var starts []*storage.Node
	size, parallel := min(limit, maxStreamedStarts), GetParallelConfig()
	walk := func() error {
		one := *match
		one.TraversalLimit = 0
		if whereClause == "" {
			one.TraversalLimit = limit - len(paths)
		}
		var found []PathResult
		if whereClause != "" && parallel.Enabled && len(starts) >= parallel.MinBatchSize {
			found = e.traverseGraphParallel(ctx, &one, starts, parallel, viewport, checker)
		} else {
			found = e.traverseGraphSequential(ctx, &one, starts, viewport, checker)
		}
		paths = append(paths, e.filterPathsByWhere(ctx, found, match, whereClause, nil, limit-len(paths))...)
		starts, size = nil, min(2*size, maxStreamedStarts)
		if err := getExpressionFailure(ctx); err != nil {
			return err
		}
		if len(paths) >= limit {
			return storage.ErrIterationStopped
		}
		return nil
	}
	condition := startNodeConditionOf(ctx, match.StartNode, whereClause)
	err := stream(func(node *storage.Node) error {
		if node == nil || !e.pipelineNodeMatchesPattern(ctx, node, match.StartNode) {
			return nil
		}
		visible, err := nodeVisibleInTemporalViewport(node, viewport, checker)
		if err != nil {
			return err
		}
		if !visible {
			return nil
		}
		if condition != nil {
			if refused, err := condition.refuses(e, node); err != nil || refused {
				return err
			}
		}
		if starts = append(starts, node); len(starts) < size {
			return nil
		}
		return walk()
	})
	if err == nil && len(starts) > 0 {
		err = walk()
	}
	if err != nil && err != storage.ErrIterationStopped {
		return nil, true, err
	}
	return paths, true, nil
}
