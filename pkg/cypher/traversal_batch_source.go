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

func readTraversalBatchEndpoints(ctx context.Context, store storage.Engine, batch []traversalEdgeBatchRow, properties []string, estimatedPopulation int, memo *traversalEndpointMemo) (map[storage.NodeID]*storage.Node, error) {
	ids := make([]storage.NodeID, 0, len(batch)*2)
	reuse, usedMemo := memo.refresh(), false
	images := make(map[storage.NodeID]*storage.Node, len(batch)*2)
	for _, row := range batch {
		for _, id := range [...]storage.NodeID{row.start, row.end} {
			if _, known := images[id]; !known {
				var image *storage.Node
				if reuse {
					image = memo.nodes[id]
				}
				images[id] = image
				if image == nil {
					ids = append(ids, id)
				} else {
					usedMemo = true
				}
			}
		}
	}
	selection := storage.NodeSelection{IDs: ids, Properties: properties, EstimatedPopulation: estimatedPopulation}
	if err := fillTraversalNodeWindow(ctx, store, selection, images, memo, reuse, usedMemo); err != nil {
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

// A window that mixes memoized endpoints with fresh reads must reselect all
// endpoints if a publish changed the memo's revision during collection.
func fillTraversalNodeWindow(ctx context.Context, store storage.Engine, selection storage.NodeSelection, images map[storage.NodeID]*storage.Node, memo *traversalEndpointMemo, reuse, usedMemo bool) error {
	if len(selection.IDs) != 0 {
		if err := readTraversalNodeImages(ctx, store, selection, images); err != nil {
			return err
		}
	}
	if reuse && memo.refresh() {
		for _, id := range selection.IDs {
			if node := images[id]; node != nil {
				memo.keep(id, node)
			}
		}
	} else if usedMemo {
		selection.IDs = selection.IDs[:0]
		for id := range images {
			selection.IDs = append(selection.IDs, id)
			images[id] = nil
		}
		return readTraversalNodeImages(ctx, store, selection, images)
	}
	return nil
}
