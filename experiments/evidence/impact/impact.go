// Package impact computes a read-time decision for dependent recommendations.
// It does not mutate a stored decision or undo external actions.
package impact

import (
	"fmt"
	"slices"
	"strings"
)

// Evaluate maps each recommendation to the sorted set of blocking source
// claims. Empty blockers mean the recommendation may proceed. For example,
// Evaluate(map[string]bool{"alarm":false}, map[string][]string{"page":{"alarm"}})
// blocks page on alarm. Each recommendation requires every prerequisite.
// The caller supplies a complete authorized snapshot at one point in time.
func Evaluate(claims map[string]bool, requires map[string][]string) (map[string][]string, error) {
	pending := map[string]int{}
	dependents := map[string][]string{}
	causes := map[string]map[string]struct{}{}
	queue := make([]string, 0, len(claims))
	for id, ok := range claims {
		if strings.TrimSpace(id) == "" {
			return nil, fmt.Errorf("empty claim identifier")
		}
		if !ok {
			causes[id] = map[string]struct{}{id: {}}
		}
		queue = append(queue, id)
	}
	for id, deps := range requires {
		if _, exists := claims[id]; exists || strings.TrimSpace(id) == "" || len(deps) == 0 {
			return nil, fmt.Errorf("invalid recommendation %q", id)
		}
		for _, dep := range deps {
			if _, leaf := claims[dep]; !leaf {
				if _, exists := requires[dep]; !exists {
					return nil, fmt.Errorf("missing prerequisite %q", dep)
				}
			}
			dependents[dep] = append(dependents[dep], id)
			pending[id]++
		}
	}
	// A dependent becomes final only after every prerequisite has been read.
	// Shared paths through a diamond contribute each original blocker once.
	result := make(map[string][]string, len(requires))
	for i := 0; i < len(queue); i++ {
		parent := queue[i]
		for _, child := range dependents[parent] {
			for reason := range causes[parent] {
				if causes[child] == nil {
					causes[child] = map[string]struct{}{}
				}
				causes[child][reason] = struct{}{}
			}
			pending[child]--
			if pending[child] == 0 {
				queue = append(queue, child)
				var blockers []string
				for id := range causes[child] {
					blockers = append(blockers, id)
				}
				slices.Sort(blockers)
				result[child] = blockers
			}
		}
	}
	if len(result) != len(requires) {
		return nil, fmt.Errorf("cyclic dependencies prevent evaluation")
	}
	return result, nil
}
