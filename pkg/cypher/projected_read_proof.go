package cypher

import (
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
	keys       bool
}

// Retain the pure text analysis, not a projection-specific node image or row
// values. The existing bounded, sharded query-analysis owner supplies admission.
// Allocate it only when property analysis first uses it.
var nodePropertyProofs = sync.OnceValue(func() *boundedCache[nodePropertyProofKey, nodePropertyProof] {
	return newBoundedCache[nodePropertyProofKey, nodePropertyProof](4096, func(key nodePropertyProofKey) int {
		return boundedCacheStringShardIndex(key.expression)
	})
})

func pipelineNodePredicateProperties(variable, expression string, inline map[string]interface{}) []string {
	return nodePropertyDemand(variable, expression, inline, nil)
}

func nodePropertyDemand(variable, expression string, inline map[string]interface{}, keys *bool) []string {
	key := nodePropertyProofKey{variable: variable, expression: expression, generation: cypherfn.InputImageGeneration()}
	proofs := nodePropertyProofs()
	proof, found := proofs.get(key)
	if !found {
		// The one canonical parser still decides whole-node use and decoded
		// identities. Inline keys are supplied afresh by each invocation.
		proof.properties = parsePipelineNodePredicateProperties(variable, expression, nil, &proof.keys)
		for i, property := range proof.properties {
			proof.properties[i] = strings.Clone(property)
		}
		proofs.put(nodePropertyProofKey{variable: strings.Clone(variable), expression: strings.Clone(expression), generation: key.generation}, proof)
	}
	properties := proof.properties
	if proof.keys {
		if keys == nil {
			return nil
		}
		*keys = true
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
