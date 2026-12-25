// Package support experiments with declared provenance for one claim at a time.
// It has no effect on the database's built-in access or promotion policies.
package support

import (
	"fmt"
	"slices"
	"strings"
)

// Report is an active statement. Origin identifies a declared original source.
// Copies share an Origin. Empty Origin means that the source is unresolved.
type Report struct {
	ID, Origin string
	Disputes   bool
}

// Decision records evidence for one claim, including the reasons to defer.
// Example: Summarize([]Report{{ID:"r1", Origin:"sensor1"}}, 2).
type Decision struct {
	Eligible                          bool
	Review                            bool
	Supporting, Disputing, Unresolved []string
}

// Summarize requires at least minimum distinct supporting origins and no dispute.
// It accepts exact retries. Inconsistent versions of one report are an input
// error. Callers must supply a single time slice scoped to one authorized claim.
func Summarize(reports []Report, minimum int) (Decision, error) {
	if minimum < 1 {
		return Decision{}, fmt.Errorf("minimum support must be positive")
	}
	var result Decision
	seen := make(map[string]Report)
	for _, r := range reports {
		if strings.TrimSpace(r.ID) == "" || strings.TrimSpace(r.Origin) != r.Origin {
			return Decision{}, fmt.Errorf("invalid report or origin identifier")
		}
		if earlier, ok := seen[r.ID]; ok && earlier != r {
			return Decision{}, fmt.Errorf("conflicting versions for report %q", r.ID)
		}
		seen[r.ID] = r
	}
	// Unknown objections still block a decision. Never count a missing ID as
	// its own source. Keep opposing reports from the same origin inspectable.
	blocked := false
	for _, r := range seen {
		blocked = blocked || r.Disputes
		switch {
		case r.Origin == "":
			result.Unresolved = append(result.Unresolved, r.ID)
		case r.Disputes:
			result.Disputing = append(result.Disputing, r.Origin)
		default:
			result.Supporting = append(result.Supporting, r.Origin)
		}
	}
	slices.Sort(result.Unresolved)
	slices.Sort(result.Supporting)
	result.Supporting = slices.Compact(result.Supporting)
	slices.Sort(result.Disputing)
	result.Disputing = slices.Compact(result.Disputing)
	result.Eligible = !blocked && len(result.Supporting) >= minimum
	result.Review = blocked || (!result.Eligible && len(result.Unresolved) > 0)
	return result, nil
}
