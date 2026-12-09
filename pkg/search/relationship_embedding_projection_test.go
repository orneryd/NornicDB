package search

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipEmbeddingUsesOwnedProjection(t *testing.T) {
	for _, tc := range []struct {
		name             string
		include, exclude []string
		want             map[string]any
	}{
		{"include", []string{"reason", "private"}, []string{"private"}, map[string]any{"reason": "reason"}},
		{"exclude", nil, []string{"private"}, map[string]any{"reason": "reason", "tags": []string{"first"}}},
		{"full", nil, nil, map[string]any{"reason": "reason", "tags": []string{"first"}, "private": "hidden"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := relationshipTestEngine(t)
			var seen []map[string]any
			svc := NewService(engine, 3, nil)
			t.Cleanup(func() { _ = svc.Close() })
			svc.EnableRelationshipSearch(func(_ context.Context, e *storage.Edge) (RelationshipEmbedding, error) {
				seen = append(seen, e.Properties)
				return RelationshipEmbedding{Vectors: [][]float32{{1, 0, 0}}}, nil
			})
			policy := storage.EmbeddingTextPolicy{Include: tc.include, Exclude: tc.exclude}
			svc.ConfigureRelationshipEmbedding("revision policy", policy)
			e, err := engine.GetEdge(t.Context(), "r1")
			require.NoError(t, err)
			e.Properties = map[string]any{"reason": "reason", "tags": []string{"first"}, "private": "hidden"}
			require.NoError(t, engine.UpdateEdge(t.Context(), storage.EdgeUpdateRequest{After: e}))
			svc.IndexRelationship(e)
			e.Properties["tags"].([]string)[0] = "caller mutated"
			rs := svc.relationshipSearch()
			changed, failed := svc.embedPendingRelationships(t.Context(), rs)
			require.True(t, changed)
			require.False(t, failed)
			require.Equal(t, []map[string]any{tc.want}, seen)
			// Recovery without a queued body uses the same projection and source.
			rs.mu.Lock()
			rs.pending["r1"] = nil
			rs.entries["r1"].Vectors = nil
			rs.mu.Unlock()
			changed, failed = svc.embedPendingRelationships(t.Context(), rs)
			require.True(t, changed)
			require.False(t, failed)
			require.Equal(t, []map[string]any{tc.want, tc.want}, seen)
			e.Properties["tags"].([]string)[0] = "first"
			e.Properties["private"] = "changed"
			svc.IndexRelationship(e)
			rs.mu.RLock()
			queued := len(rs.pending)
			rs.mu.RUnlock()
			require.Equal(t, tc.name == "full", queued != 0)
		})
	}
}
