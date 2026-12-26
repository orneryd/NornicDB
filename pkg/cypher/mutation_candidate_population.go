package cypher

import (
	"context"
	"errors"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// validateNodeCandidatePopulation uses the same node admission for indexed
// and streamed MATCH candidates, including those reduced into a scalar. The
// storage owner checks the write's pinned cut without changing the rows read.
func (e *StorageExecutor) validateNodeCandidatePopulation(ctx context.Context, pattern nodePatternInfo, where string) error {
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	if recorded == nil || !recorded.owner.MutationPopulationNeedsCheck() {
		return nil
	}
	store := e.getStorage(ctx)
	wrapper, transactional := nativeTransactionView(store)
	if !transactional || wrapper.tx == nil {
		return nil
	}
	required := e.scanRequiredProperties(ctx, pattern.properties, pattern.variable, where)
	protected := store != wrapper
	var properties []string
	if !protected {
		properties = make([]string, 0, len(required))
		for key := range required {
			properties = append(properties, key)
		}
	}
	hideSystem := shouldHideSystemNodes(store)
	return wrapper.tx.ValidateMutationNodePopulation(ctx, pattern.labels, properties, func(node *storage.Node) bool {
		if !mergeNodeHasLabels(node, pattern.labels) || (hideSystem && isSystemNode(node)) {
			return false
		}
		if protected {
			node = auth.ProjectMutationPopulationNode(store, wrapper.toUserNode(node))
		}
		return node != nil && e.nodeMatchesProps(node, required)
	})
}

// validateEdgeCandidatePopulation compares input membership for an adjacency
// or type scan without handing newer relationships to a pinned result.
func validateEdgeCandidatePopulation(ctx context.Context, store storage.Engine, adjacent *storage.AdjacentEdgeRead, types []string, matches func(*storage.Edge) bool) error {
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	if recorded == nil || !recorded.owner.MutationPopulationNeedsCheck() {
		return nil
	}
	wrapper, transactional := nativeTransactionView(store)
	if !transactional || wrapper.tx == nil {
		return nil
	}
	if adjacent != nil {
		request := *adjacent
		request.Node = wrapper.prefixNodeID(request.Node)
		if request.Other != "" {
			request.Other = wrapper.prefixNodeID(request.Other)
		}
		adjacent = &request
	}
	protected := store != wrapper
	hideSystem := shouldHideSystemNodes(store)
	var endpointProperties []string
	if !protected {
		endpointProperties = []string{}
	}
	visibleEndpoint := func(node *storage.Node) bool {
		return node != nil && (!hideSystem || !isSystemNode(node))
	}
	endpointAdmitted := func(node *storage.Node) bool {
		return visibleEndpoint(node) && (!protected || auth.ProjectMutationPopulationNode(store, wrapper.toUserNode(node)) != nil)
	}
	return wrapper.tx.ValidateMutationEdgePopulation(ctx, adjacent, types, endpointProperties, endpointAdmitted, func(edge *storage.Edge, readNode func(storage.NodeID) (*storage.Node, error)) (bool, error) {
		userEdge := wrapper.toUserEdge(edge)
		readEndpoint := func(id storage.NodeID) (*storage.Node, error) {
			node, err := readNode(wrapper.prefixNodeID(id))
			if err != nil {
				return nil, err
			}
			if !visibleEndpoint(node) {
				return nil, storage.ErrNotFound
			}
			return wrapper.toUserNode(node), nil
		}
		if protected {
			projected, err := auth.ProjectMutationPopulationEdge(ctx, store, userEdge, readEndpoint)
			return err == nil && projected != nil && (matches == nil || matches(projected)), err
		}
		if matches != nil && !matches(userEdge) {
			return false, nil
		}
		for _, endpoint := range [...]storage.NodeID{userEdge.StartNode, userEdge.EndNode} {
			if _, err := readEndpoint(endpoint); err != nil {
				if errors.Is(err, storage.ErrNotFound) {
					return false, nil
				}
				return false, err
			}
		}
		return true, nil
	})
}

// readMutationAdjacentEdges certifies pinned candidates before the normal
// adjacency owner delivers them. The latest-adjacency routes already see
// peer inserts and do not need a second read.
func readMutationAdjacentEdges(ctx context.Context, store storage.Engine, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	if err := validateEdgeCandidatePopulation(ctx, store, &request, nil, nil); err != nil {
		return nil, err
	}
	return store.ReadAdjacentEdges(ctx, request)
}
