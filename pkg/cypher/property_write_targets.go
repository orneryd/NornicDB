package cypher

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// matchNodeHasDirectWrite proves that a MATCH binding is mutated later in the
// same statement. The broader MERGE write-intent summary deliberately treats
// opaque calls as writes for lock safety; that uncertainty is insufficient to
// expose a peer-created row to a read-only MATCH. Direct WITH projections may
// rename the binding without changing its entity identity.
func matchNodeHasDirectWrite(ctx context.Context, variable string, tail []pipelineClause) bool {
	if variable == "" || len(tail) == 0 {
		return false
	}
	names := map[string]struct{}{variable: {}}
	for _, clause := range tail {
		switch clause.kind {
		case pipelineClauseWith:
			carried := make(map[string]struct{})
			for _, item := range projectionItemsFromSyntax(clause.syntax) {
				if item.star {
					for name := range names {
						carried[name] = struct{}{}
					}
					continue
				}
				source := simpleSemanticIdentifier(strings.TrimSpace(item.expression))
				if _, found := names[source]; !found {
					continue
				}
				name := item.alias
				if name == "" {
					name = source
				}
				carried[name] = struct{}{}
			}
			if len(carried) == 0 {
				return false
			}
			names = carried
		case pipelineClauseSet:
			writes := &mergeNodeWrites{}
			writes.addSetItems(splitSetAssignments(pipelineClauseBody(clause.text, "SET")), false, nil, nil)
			if writes.all {
				return false
			}
			for name := range names {
				if writes.writes(name) {
					return true
				}
			}
		case pipelineClauseDelete:
			body := pipelineClauseBody(pipelineClauseBody(clause.text, "DETACH"), "DELETE")
			for _, item := range splitTopLevelComma(body) {
				if _, found := names[simpleSemanticIdentifier(strings.TrimSpace(item))]; found {
					return true
				}
			}
		case pipelineClauseRemove:
			items, err := parseRemoveItems(expressionPart(pipelineClauseBody(clause.text, "REMOVE")))
			if err != nil {
				return false
			}
			for _, item := range items {
				if _, found := names[item.variable]; found {
					return true
				}
			}
		case pipelineClauseFilter:
			// A filter can discard rows but cannot rename this binding.
		default:
			return false
		}
	}
	return false
}

// prepareNewPropertyTargets allows an explicit writer to discover committed
// creations that its snapshot cannot name. A live candidate is never returned
// directly. Its entity lock admits it to the existing write-owned overlay and
// the ordinary MATCH/MERGE lookup rechecks the predicate under that lock.
func (e *StorageExecutor) prepareNewPropertyTargets(ctx context.Context, store storage.Engine, labels []string, props map[string]any) error {
	w, ok := nativeTransactionView(store)
	if !ok || w.owner == nil || w.tx == nil || w.underlying == nil || len(labels) == 0 || len(props) == 0 {
		return nil
	}
	locker, ok := store.(storage.EntityWriteLocker)
	if !ok {
		return nil
	}
	current, err := w.tx.CurrentNodeIndexMatchesSnapshot(ctx)
	if current || err != nil {
		return err
	}
	latest := w.underlying
	if e.fineGrainedGraph != nil {
		// A node that the user may not see is no target.
		latest = e.fineGrainedGraph.Graph(latest, e.executionDatabaseName(ctx))
	}
	// An earlier write in this transaction does not make the pinned snapshot
	// current. Later keyed writes still need to discover peer-created targets;
	// only the targets they lock enter the write-owned overlay.
	ids, indexed, err := e.mergeNodeIndexedCandidateIDs(ctx, latest, labels, props, false)
	if err != nil {
		return err
	}
	var sought nodeIDResults
	if !indexed {
		// MERGE reads an ordinary index only for its first label and the whole
		// pattern. A MATCH also seeks with the first properties of a composite
		// index and with an index of another label; its targets do too.
		seek, planned, err := e.planPatternPropertySeek(ctx, nodePatternInfo{labels: labels, properties: props}, latest, nil)
		if err != nil {
			return err
		}
		if planned {
			if sought, indexed, err = e.resolvePatternPropertySeek(ctx, &seek); err != nil {
				return err
			}
			ids = sought.ids()
		}
	}
	// Admission compares only the keyed properties and labels. The shared
	// projection kernel avoids hydrating unrelated arbitrary properties or
	// embeddings merely to decide whether this identity needs a write lock.
	properties := mergePropertyNamesSorted(props)
	readCandidate := func(id storage.NodeID) (*storage.Node, error) {
		node, err := storage.GetNodeProjectedThrough(ctx, latest, id, properties)
		queryprofile.EntityReadResult(queryprofile.Access(ctx, profileKindNodeByIdSeek, ""), node, err)
		return node, err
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
			node, err := readCandidate(id)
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
	} else if changed, complete, err := w.tx.CurrentNodeWriteCandidatesSinceSnapshot(ctx, labels[0]); err != nil {
		return err
	} else if complete {
		// The complete writer candidate scope is a superset of every live
		// creation this pinned transaction could have missed. Point-read
		// those nodes instead of rescanning the whole label for each row.
		for _, id := range changed {
			node, err := readCandidate(w.unprefixNodeID(id))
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
	} else if reader, ok := latest.(storage.ProjectedLabelNodeReader); ok {
		label := nodeScanLabels(ctx, latest, labels)[0]
		if err := reader.StreamNodesByLabelProjected(ctx, label, mergePropertyNamesSorted(props), match); err != nil {
			return err
		}
	} else {
		return nil
	}
	// Do not wait on locks inside an index/label iterator. Use the same
	// deterministic order even when different indexes supply the IDs.
	slices.Sort(targets)
	// Whether the snapshot has them decides only which are locked.
	ctx = storage.WithMutationReadScope(ctx, mutationReadOfTheCatalog)
	for _, id := range targets {
		if _, err := w.GetNodeProjected(ctx, id, []string{}); !errors.Is(err, storage.ErrNotFound) {
			if err != nil {
				return err
			}
			continue
		}
		if _, err := locker.LockNodeForWrite(ctx, id); err != nil {
			return err
		}
	}
	return nil
}
