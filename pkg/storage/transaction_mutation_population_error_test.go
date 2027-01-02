package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMutationPopulationConflictOrigin(t *testing.T) {
	incomplete := validatePopulationDelta(t.Context(), []NodeID(nil), false, func(NodeID) bool { return false }, func(NodeID, bool) (bool, error) { t.Fatal("incomplete delta must not read"); return false, nil })
	require.True(t, IsMutationPopulationConflict(incomplete))
	require.ErrorIs(t, incomplete, ErrConflict)
	require.Equal(t, fmt.Sprintf("%s: cannot certify write input after advancing a locked key", ErrConflict), incomplete.Error())
	changed := rejectChangedPopulation(NodeID("n"), func(_ NodeID, latest bool) (bool, error) { return latest, nil })
	require.True(t, IsMutationPopulationConflict(changed))
	require.ErrorIs(t, changed, ErrConflict)
	require.Equal(t, fmt.Sprintf("%s: write input changed while the transaction kept its snapshot", ErrConflict), changed.Error())
	for _, failure := range []error{ErrConflict, fmt.Errorf("reader: %w", ErrConflict), context.Canceled, errors.New("I/O failure")} {
		actual := rejectChangedPopulation(NodeID("n"), func(NodeID, bool) (bool, error) { return false, failure })
		require.Same(t, failure, actual)
		require.False(t, IsMutationPopulationConflict(actual), "callback/read failures cannot be selected candidate verdicts")
	}
	require.False(t, IsMutationPopulationConflict(fmt.Errorf("other failure: %w", changed)))
	require.False(t, IsMutationPopulationConflict(errors.Join(changed, context.Canceled)))
	require.False(t, IsMutationPopulationConflict(nil))
}
