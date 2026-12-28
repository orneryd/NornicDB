package search

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/providerbatch"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A pause that comes while a batch is embedded stops it after the relationship in work.
// What was embedded is saved and found at once, a restart does not embed it again, and
// the others are embedded after the pause.
func TestRelationshipEmbeddingPauseKeepsWhatIsEmbedded(t *testing.T) {
	engine := relationshipTestEngine(t)
	for i := range 10 {
		require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("more-%d", i)), StartNode: "a", EndNode: "b", Type: "CITES", Properties: map[string]any{"reason": "river"}}))
	}
	path := filepath.Join(t.TempDir(), "bm25")
	var paused atomic.Bool
	embed := &countingEmbed{}
	pausing := func(ctx context.Context, edge *storage.Edge) (RelationshipEmbedding, error) {
		if embed.calls.Load() == 2 {
			paused.Store(true)
		}
		return embed.embed(ctx, edge)
	}
	start := func(embed RelationshipEmbedFunc) *Service {
		return startRelationshipService(t, engine, embed, func(s *Service) {
			s.SetPersistenceEnabled(true)
			s.SetFulltextIndexPath(path)
			s.EnableRelationshipSearch(embed)
			s.SetRelationshipEmbeddingAdmission(func() bool { return !paused.Load() })
		})
	}
	svc := start(pausing)
	waitRelationshipVectors(t, svc, 3, relationshipSnapshotPublished)
	svc.WakeRelationshipEmbedding()
	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, 3, embed.calls.Load(), "no relationship is taken while paused")
	response, err := svc.SearchRelationships(t.Context(), "", wordVector("river"), nil)
	require.NoError(t, err)
	require.NotEmpty(t, response.Results)
	require.NoError(t, svc.Close())

	svc = start(embed.embed)
	waitRelationshipVectors(t, svc, 3)
	require.EqualValues(t, 3, embed.calls.Load(), "a restart keeps the vectors and the pause")
	paused.Store(false)
	svc.WakeRelationshipEmbedding()
	waitRelationshipVectors(t, svc, 12)
	require.EqualValues(t, 12, embed.calls.Load(), "nothing is embedded twice")
}

// A program can report a relationship that is not quite the stored one. That copy is not sent.
// The stored one is, at the next attempt, so it does not wait for ever.
func TestReportedRelationshipThatIsNotTheStoredOne(t *testing.T) {
	previous := relationshipEmbedRetryDelay
	relationshipEmbedRetryDelay = 10 * time.Millisecond
	t.Cleanup(func() { relationshipEmbedRetryDelay = previous })
	engine := relationshipTestEngine(t)
	embed := &countingEmbed{}
	svc := startRelationshipService(t, engine, func(ctx context.Context, edge *storage.Edge) (RelationshipEmbedding, error) {
		if err := providerbatch.Question(ctx)(); err != nil {
			return RelationshipEmbedding{}, err
		}
		return embed.embed(ctx, edge)
	}, nil)
	waitRelationshipVectors(t, svc, 2)

	stored, err := engine.GetEdge(t.Context(), "r1")
	require.NoError(t, err)
	stored.Properties["reason"], stored.UpdatedAt = "another river", time.Now()
	require.NoError(t, engine.UpdateEdge(t.Context(), storage.EdgeUpdateRequest{After: stored}))
	reported := *stored
	reported.UpdatedAt = stored.UpdatedAt.Add(time.Hour)
	svc.IndexRelationship(&reported)
	waitRelationshipVectors(t, svc, 2, func(*Service) bool { return embed.calls.Load() == 3 })
	response, err := svc.SearchRelationships(t.Context(), "another", nil, nil)
	require.NoError(t, err)
	require.Len(t, response.Results, 1)
}
