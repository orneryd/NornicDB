package cypher

import (
	"context"
	"errors"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// prepareNewPropertyTargets allows an explicit writer to discover committed
// creations that its snapshot cannot name. A live candidate is never returned
// directly. Its entity lock admits it to the existing write-owned overlay and
// the ordinary MATCH/MERGE lookup rechecks the predicate under that lock.
func (e *StorageExecutor) prepareNewPropertyTargets(ctx context.Context, store storage.Engine, labels []string, props map[string]any) error {
	w, ok := store.(*transactionStorageWrapper)
	if !ok || w.owner == nil || w.tx == nil || w.underlying == nil || len(labels) == 0 || len(props) == 0 {
		return nil
	}
	current, err := w.tx.CurrentNodeIndexMatchesSnapshot(ctx)
	if current || err != nil {
		return err
	}
	if w.tx.HasPendingNodeMutations() || w.tx.HasPendingEdgeMutations() {
		return nil
	}
	ids, indexed, err := e.mergeNodeIndexedCandidateIDs(ctx, w.underlying, labels, props)
	if err != nil {
		return err
	}
	var targets []storage.NodeID
	match := func(node *storage.Node) error {
		if mergeNodeMatches(node, labels, props) {
			targets = append(targets, node.ID)
		}
		return ctx.Err()
	}
	if indexed {
		for _, id := range ids {
			node, err := e.getQueryNode(ctx, w.underlying, id)
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := match(node); err != nil {
				return err
			}
		}
	} else if changed, complete, err := w.tx.CurrentNodeChangesSinceSnapshot(ctx, labels[0]); err != nil {
		return err
	} else if complete {
		// The retained writer scope is a complete superset of every live
		// creation this pinned transaction could have missed. Point-read
		// those nodes instead of rescanning the whole label for each row.
		for _, id := range changed {
			node, err := e.getQueryNode(ctx, w.underlying, w.unprefixNodeID(id))
			if errors.Is(err, storage.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if err := match(node); err != nil {
				return err
			}
		}
	} else if reader, ok := w.underlying.(storage.ProjectedLabelNodeReader); ok {
		label := nodeScanLabels(ctx, w.underlying, labels)[0]
		if err := reader.StreamNodesByLabelProjected(ctx, label, mergePropertyNamesSorted(props), match); err != nil {
			return err
		}
	} else {
		return nil
	}
	// Do not wait on locks inside an index/label iterator. Use the same
	// deterministic order even when different indexes supply the IDs.
	slices.Sort(targets)
	for _, id := range targets {
		if _, err := w.GetNodeProjected(ctx, id, nil); !errors.Is(err, storage.ErrNotFound) {
			if err != nil {
				return err
			}
			continue
		}
		if _, err := w.LockNodeForWrite(ctx, id); err != nil {
			return err
		}
	}
	return nil
}
