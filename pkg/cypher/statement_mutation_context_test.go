package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStatementMutationSourcesPreserveInheritanceAndInnerOverrides(t *testing.T) {
	executor, _ := newTestExecutor(t)
	empty := executor.newStatementExecutionContext(t.Context(), time.Now(), nil)
	require.Nil(t, empty.Value(pipelineMutationSourcesKey{}))
	parent := withPipelineMutationSources(t.Context())
	inherited := parent.Value(pipelineMutationSourcesKey{})
	statement := executor.newStatementExecutionContext(parent, time.Now(), nil)
	require.Same(t, inherited, statement.Value(pipelineMutationSourcesKey{}))
	inner := &pipelineRecordedSources{}
	child := context.WithValue(statement, pipelineMutationSourcesKey{}, inner)
	require.Same(t, inner, child.Value(pipelineMutationSourcesKey{}))
	require.Same(t, inherited, statement.Value(pipelineMutationSourcesKey{}))
	childStatement := executor.newStatementExecutionContext(child, time.Now(), nil)
	require.Same(t, inner, childStatement.Value(pipelineMutationSourcesKey{}))
}
