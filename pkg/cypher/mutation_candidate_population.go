package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// validateNodeCandidatePopulation uses the same node admission for indexed
// and streamed MATCH candidates, including those reduced into a scalar. The
// storage owner checks the write's pinned cut without changing the rows read.
func (e *StorageExecutor) validateNodeCandidatePopulation(ctx context.Context, pattern nodePatternInfo, where string) (failure error) {
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	if recorded == nil || !recorded.owner.MutationPopulationNeedsCheck() {
		return nil
	}
	if domain := mutationDerivedDomainFromContext(ctx); domain != nil {
		defer func() { failure = domain.capture(ctx, failure) }()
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
	var equality []storage.MutationNodePopulationEquality
	var equalityMemory mutationDomainMemory
	// Reuse the already-resolved admission value; do not evaluate key syntax
	// again. Protected images retain the canonical general policy path.
	if !protected && len(pattern.labels) == 1 && len(required) == 1 {
		for property, value := range required {
			if text, ok := value.(string); ok {
				equalityMemory.memory.scope = memoryScopeFromContext(ctx)
				defer equalityMemory.close()
				equality = []storage.MutationNodePopulationEquality{{Property: property, Value: text, Reserve: equalityMemory.grow, Release: equalityMemory.give}}
			}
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
	}, equality...)
}

// validateEdgeCandidatePopulation compares input membership for an adjacency
// or type scan without handing newer relationships to a pinned result.
func validateEdgeCandidatePopulation(ctx context.Context, store storage.Engine, adjacent *storage.AdjacentEdgeRead, types []string, matches func(*storage.Edge) bool) (failure error) {
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	if recorded == nil || !recorded.owner.MutationPopulationNeedsCheck() {
		return nil
	}
	if domain := mutationDerivedDomainFromContext(ctx); domain != nil {
		defer func() { failure = domain.capture(ctx, failure) }()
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
	return wrapper.tx.ValidateMutationEdgePopulationAt(ctx, adjacent, types, endpointProperties, endpointAdmitted, func(edge *storage.Edge, read storage.MutationEndpointReader) (bool, error) {
		userEdge := wrapper.toUserEdge(edge)
		readEndpoint := func(id storage.NodeID) (*storage.Node, error) {
			node, err := read.Node(wrapper.prefixNodeID(id))
			if err != nil {
				return nil, err
			}
			if !visibleEndpoint(node) {
				return nil, storage.ErrNotFound
			}
			return wrapper.toUserNode(node), nil
		}
		readRelationship := func(id storage.EdgeID) (*storage.Edge, error) {
			rel, err := read.Edge(wrapper.prefixEdgeID(id))
			return wrapper.toUserEdge(rel), err
		}
		if protected {
			projected, err := auth.ProjectMutationPopulationEdgeAt(ctx, store, userEdge, storage.MutationEndpointReader{Node: readEndpoint, Edge: readRelationship})
			return err == nil && projected != nil && (matches == nil || matches(projected)), err
		}
		if matches != nil && !matches(userEdge) {
			return false, nil
		}
		for _, endpoint := range [...]storage.NodeID{userEdge.StartNode, userEdge.EndNode} {
			var err error
			if id, rel := storage.ParseEdgeEndpointID(endpoint); rel {
				_, err = readRelationship(id)
			} else {
				_, err = readEndpoint(endpoint)
			}
			if err != nil {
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
