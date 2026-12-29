package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

type traversalEdgeBatchRow struct {
	edge       *storage.Edge
	start, end storage.NodeID
}

func readTraversalBatchEndpoints(ctx context.Context, store storage.Engine, batch []traversalEdgeBatchRow, properties []string, estimatedPopulation int) (map[storage.NodeID]*storage.Node, error) {
	ids := make([]storage.NodeID, 0, len(batch)*2)
	images := make(map[storage.NodeID]*storage.Node, len(batch)*2)
	for _, row := range batch {
		for _, id := range [...]storage.NodeID{row.start, row.end} {
			if _, known := images[id]; !known {
				images[id] = nil
				ids = append(ids, id)
			}
		}
	}
	if err := readTraversalNodeImages(ctx, store, storage.NodeSelection{IDs: ids, Properties: properties, EstimatedPopulation: estimatedPopulation}, images); err != nil {
		return nil, err
	}
	return images, nil
}

func readTraversalNodeImages(ctx context.Context, store storage.Engine, selection storage.NodeSelection, images map[storage.NodeID]*storage.Node) error {
	reads := int64(0)
	err := storage.ReadNodeSelectionThrough(ctx, store, selection, func(position int, node *storage.Node) error {
		reads++
		if !shouldHideSystemNodes(store) || !isSystemNode(node) {
			images[selection.IDs[position]] = node
		}
		return nil
	})
	if err != nil {
		return err
	}
	queryprofile.Access(ctx, queryprofile.KindNodeBatchByIDSeek, "").Add(reads, 1)
	return nil
}
