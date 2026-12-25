package search

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestBuildOutcomeIsTheLastBuilds: a build still finishing its hand-over when a
// later build has begun and ended does not replace that build's outcome.
func TestBuildOutcomeIsTheLastBuilds(t *testing.T) {
	engine := newInstallHookEngine(t)
	engine.commit(t, triageNode("nornic:baseline"))
	svc := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
	require.NoError(t, svc.BuildIndexes(context.Background()))
	earlier := svc.buildWrites.generation.Load()
	require.NoError(t, svc.BuildIndexes(context.Background()))

	svc.publishBuildOutcome(earlier, errors.New("the earlier build failed"))
	require.True(t, svc.IsReady())
	require.NoError(t, svc.buildFailureError())
	require.Equal(t, "ready", svc.GetBuildProgress().Phase)
}
