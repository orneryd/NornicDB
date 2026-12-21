package search

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestGuidedToolArgument(t *testing.T) {
	t.Setenv(config.EnvGuidedTraversalEnabled, "true")
	guide, err := GuidedToolArgument(map[string]any{"depth": 2}, 10)
	require.NoError(t, err)
	require.Nil(t, guide, "related context alone must not select paths")
	_, err = GuidedToolArgument(map[string]any{"guided": true}, 10)
	require.ErrorContains(t, err, "object")
	schema := GuidedTraversalSchema()
	require.Equal(t, []string{"type"}, schema["required"])
	properties := schema["properties"].(map[string]any)
	require.NotContains(t, properties, "depth")
	require.NotContains(t, properties, "limit")
	used := map[string]bool{}
	for _, example := range []map[string]any{
		{"type": "NEXT", "startId": "a", "maxDepth": 2, "direction": "both", "pool": 32, "width": 4},
		{"type": "NEXT", "startId": "a", "firstType": "START", "asOf": "2026-06-01", "joint": true, "fields": true},
	} {
		guide, err = GuidedToolArgument(map[string]any{"guided": example}, 10)
		require.NoError(t, err)
		require.NotNil(t, guide)
		for key := range example {
			require.Contains(t, properties, key)
			used[key] = true
		}
	}
	require.Len(t, used, len(properties))
	require.NoError(t, ValidateGuidedContinuation("", SearchContinuationRanked))
	require.NoError(t, ValidateGuidedContinuation("", ""))
	require.Error(t, ValidateGuidedContinuation("qid", SearchContinuationRanked))
	require.Error(t, ValidateGuidedContinuation("", SearchContinuationID))
	require.Error(t, ValidateGuidedContinuation("", SearchContinuationRankedThenID))
}
