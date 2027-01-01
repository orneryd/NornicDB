package multidb_test

import (
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The pages by ID and by rank and then ID list every node that a read may see. One that is
// hidden by hand and one that has faded are not in the list: a page that met one there would
// be declared invalid.
func TestPagesLeaveHiddenNodesOut(t *testing.T) {
	ctx := t.Context()
	raw, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })
	raw.SetDecayEnabled(true)
	manager, err := multidb.NewDatabaseManager(ctx, serverStore(t, raw), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	name := manager.DefaultDatabaseName()
	served, err := manager.GetStorage(name)
	require.NoError(t, err)
	inside := storage.NewNamespacedEngine(raw, name)
	schema := inside.GetSchema()
	require.NoError(t, schema.CreateDecayProfileBundle(knowledgepolicy.DecayProfileBundle{Name: "fades", Scope: knowledgepolicy.ScopeNode, Function: knowledgepolicy.DecayFunctionExponential,
		HalfLifeSeconds: 3600, VisibilityThreshold: 0.5, ScoreFrom: knowledgepolicy.ScoreFromVersion, Enabled: true, DecayEnabled: true}))
	require.NoError(t, schema.CreateDecayProfileBinding(knowledgepolicy.DecayProfileBinding{Name: "fading", TargetLabels: []string{"Fading"}, ProfileRef: "fades"}))
	for _, id := range []storage.NodeID{"a hidden", "b faded", "c", "d"} {
		node := &storage.Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"content": "tortoise " + string(id)}}
		if id == "b faded" {
			stale := time.Now().Add(-100 * time.Hour)
			node.Labels, node.CreatedAt, node.UpdatedAt = []string{"Doc", "Fading"}, stale, stale
		}
		_, err := served.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, inside.SetManualSuppression(ctx, storage.StoredEntityNodeKind, "a hidden", true))
	for wrapped, engine := range map[string]storage.Engine{"server": served, "no wrapper": inside} {
		service := search.NewService(engine, 2, nil)
		require.NoError(t, service.BuildIndexes(ctx))
		for _, mode := range []search.SearchContinuationMode{search.SearchContinuationID, search.SearchContinuationRankedThenID} {
			t.Run(wrapped+"/"+string(mode), func(t *testing.T) {
				page, err := service.SearchTextContinuation(ctx, "tortoise", search.DefaultSearchOptions(), search.SearchContinuationRequest{Owner: "reader", Database: name, N: 10, Mode: mode}, nil, nil, service.Search, search.ChunkedSearchErrorPolicy{})
				require.NoError(t, err)
				var found []string
				for _, hit := range page.Results {
					found = append(found, string(hit.NodeID))
				}
				require.ElementsMatch(t, []string{"c", "d"}, found)
				require.Equal(t, 2, *page.EligibleCount)
			})
		}
		require.NoError(t, service.Close())
	}
}
