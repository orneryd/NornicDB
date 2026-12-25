package audit

import (
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/stretchr/testify/require"
)

func TestFirstFailureKeepsOne(t *testing.T) {
	var outcomes lifecycle.Outcomes
	var failure FirstFailure
	first := errors.New("first")
	for _, err := range []error{nil, first, errors.New("second"), nil} {
		failure.Record(outcomes.Record, "audit log", err)
	}
	require.EqualError(t, outcomes.Err(), "audit log: first")
	require.ErrorIs(t, outcomes.Err(), first)
}
