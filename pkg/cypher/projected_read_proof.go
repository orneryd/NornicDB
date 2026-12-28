package cypher

import (
	"context"
	"slices"
	"sort"
	"strings"
	"sync"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
)

type nodePropertyProofKey struct {
	variable, expression string
	generation           uint64
}
type nodePropertyProof struct {
	properties []string
	header     nodeHeaderDemand
}

// nodeHeaderDemand is what a consumer reads of a node beside the property
// values the analysis lists: the names of its properties, its labels, or which
// node it is. A consumer that sets none of them, and only evaluates the node,
// reads no more than that it is one. A clause that hands the node on, groups by
// it or returns it is not seen here.
type nodeHeaderDemand struct {
	keys, labels, identity bool
}

// add joins what another consumer reads of the same node.
func (demand *nodeHeaderDemand) add(other nodeHeaderDemand) {
	demand.keys = demand.keys || other.keys
	demand.labels = demand.labels || other.labels
	demand.identity = demand.identity || other.identity
}

// Retain the pure text analysis, not a projection-specific node image or row
// values. The existing bounded, sharded query-analysis owner supplies admission.
// Allocate it only when property analysis first uses it.
var nodePropertyProofs = sync.OnceValue(func() *boundedCache[nodePropertyProofKey, nodePropertyProof] {
	return newBoundedCache[nodePropertyProofKey, nodePropertyProof](4096, func(key nodePropertyProofKey) int {
		return boundedCacheStringShardIndex(key.expression)
	})
})

func pipelineNodePredicateProperties(ctx context.Context, variable, expression string, inline map[string]interface{}) []string {
	return nodePropertyDemand(ctx, variable, expression, inline, nil)
}

func nodePropertyDemand(ctx context.Context, variable, expression string, inline map[string]interface{}, header *nodeHeaderDemand) []string {
	key := nodePropertyProofKey{variable: variable, expression: expression, generation: cypherfn.InputImageGeneration()}
	proofs := nodePropertyProofs()
	proof, found := proofs.get(key)
	if !found {
		// The one canonical parser still decides whole-node use and decoded
		// identities. Inline keys are supplied afresh by each invocation.
		proof.properties = parsePipelineNodePredicateProperties(ctx, variable, expression, nil, &proof.header)
		if ctx.Err() != nil {
			return nil // it may have ended early, and other statements read what is kept
		}
		for i, property := range proof.properties {
			proof.properties[i] = strings.Clone(property)
		}
		proofs.put(nodePropertyProofKey{variable: strings.Clone(variable), expression: strings.Clone(expression), generation: key.generation}, proof)
	}
	properties := proof.properties
	if proof.header.keys && header == nil {
		return nil
	}
	if header != nil {
		header.add(proof.header)
	}
	if properties == nil {
		return nil // Whole-node use is an unsafe projection, including on a hit.
	}
	// The caller may sort, append or pass this slice through a storage adapter.
	// Neither that slice nor per-row inline keys may mutate the retained proof.
	out := make([]string, 0, len(properties)+len(inline))
	out = append(out, properties...)
	for property := range inline {
		out = append(out, property)
	}
	sort.Strings(out)
	return slices.Compact(out)
}
