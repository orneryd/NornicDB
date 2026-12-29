package cypher

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// The injected boundary is the optional publication callback, not a query
// failure hook. A second canonical cache call publishes the winner while the
// first candidate is retained but not yet published.
func TestMutationReadProgramDuplicatePreservesFailure(t *testing.T) {
	for _, outcome := range []string{"cancelled", "sticky_failure"} {
		t.Run(outcome, func(t *testing.T) {
			tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 1 << 20})
			owner := &mutationReadUseOwner{}
			owner.programMemory.memory.scope = &tracker.root
			defer owner.close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			want := error(context.Canceled)
			if outcome == "sticky_failure" {
				want = errors.New("retained publication failure")
			}
			ordinaryOwned := &profileProgramOwnership[*rowValueProgram]{prepare: owner.prepareProgram, retain: owner.retainProgram, reserve: owner.programMemory.grow, release: owner.programMemory.give, valid: owner.validProgram, failed: owner.failedProgram}
			first := *ordinaryOwned
			var winner *rowValueProgram
			first.retain = func(inner context.Context, text string, candidate *rowValueProgram) (*rowValueProgram, int64, error) {
				retained, bytes, err := owner.retainProgram(inner, text, candidate)
				if err != nil {
					return nil, 0, err
				}
				winner = owner.programs.programOwned(inner, text, compileMutationReadUseValue, ordinaryOwned)
				if outcome == "cancelled" {
					cancel()
				} else {
					owner.failedProgram(want)
				}
				return retained, bytes, nil
			}
			result := owner.programs.programOwned(ctx, "n.score", compileMutationReadUseValue, &first)
			require.NotNil(t, winner)
			require.Len(t, owner.programs.programs, 1)
			failed, ok := result.root.(*mutationReadUseFailedNode)
			require.True(t, ok, "a winner cannot hide failure after this candidate was retained")
			require.ErrorIs(t, failed.err, want)
			require.ErrorIs(t, owner.failure, want)
			owner.close()
			require.Zero(t, tracker.used.Load())
			require.Zero(t, tracker.statementResident.Load())
		})
	}
}
