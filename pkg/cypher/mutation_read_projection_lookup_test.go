package cypher

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMutationReadUseDirectProjectionLookup(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "actual_use", true: "failure_stops_projection"}[fail], func(t *testing.T) {
			executor := NewStorageExecutor(newTestMemoryEngine(t))
			clauses, ok := canExecuteAsPipeline(t.Context(), "WITH $input AS total WITH total AS carried RETURN carried")
			require.True(t, ok)
			ctx, err := executor.bindPipelineProgram(t.Context(), clauses, nil)
			require.NoError(t, err)
			program := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
			cause := errors.New("direct projection observer refused")
			var uses []mutationReadUse
			owner := &mutationReadUseOwner{program: program, receive: func(_ context.Context, use mutationReadUse, value any) error {
				require.Equal(t, int64(7), value)
				uses = append(uses, use)
				if fail {
					return cause
				}
				return nil
			}}
			defer owner.close()
			ctx = context.WithValue(ctx, expressionFailureKey{}, &expressionFailure{})
			ctx, err = owner.invocation(ctx, clauses[1])
			require.NoError(t, err)
			row := pipelineRow{"total": int64(7)}
			rows, handled := executor.pipelineApplyWith(ctx, []pipelineRow{row}, clauses[1], nil, true)
			require.Len(t, uses, 1, "the direct row lookup must emit its actual compiled use once")
			matched := false
			for _, site := range program.uses {
				if site.name == "total" && site.start == uses[0].start && site.end == uses[0].end {
					require.Equal(t, site.binding, uses[0].binding)
					matched = true
				}
			}
			require.True(t, matched)
			require.Equal(t, pipelineRow{"total": int64(7)}, row, "observing a direct projection must not annotate caller input")
			if fail {
				require.False(t, handled)
				require.ErrorIs(t, getExpressionFailure(ctx), cause)
				require.Empty(t, rows)
			} else {
				require.True(t, handled)
				require.Equal(t, []pipelineRow{{"carried": int64(7)}}, rows)
				require.NoError(t, getExpressionFailure(ctx))
			}
		})
	}
}
