package search

import (
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestSearchCheckpointLastSaveCertifiesOnlyCompleteIndexedState(t *testing.T) {
	for _, test := range []struct {
		name     string
		text     bool
		deliver  bool
		textOnly bool
	}{
		{name: "non-indexed node"},
		{name: "delivered indexed node", text: true, deliver: true},
		{name: "undelivered indexed node", text: true},
		{name: "text only without saved hit metadata", text: true, deliver: true, textOnly: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			graph := filepath.Join(dir, "graph")
			open := func() *countingStoreEngine {
				base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(graph))
				require.NoError(t, err)
				return &countingStoreEngine{BadgerEngine: base}
			}
			newService := func(engine storage.Engine) *Service {
				svc := compatStoreService(engine, dir)
				svc.SetFulltextProperties([]string{"text"})
				if test.textOnly {
					svc.SetIndexFlags(true, false)
				}
				t.Cleanup(func() { require.NoError(t, svc.Close()) })
				return svc
			}

			engine := open()
			_, err := engine.CreateNode(t.Context(), storage.CopyNode(compatStoreNodes[0]))
			require.NoError(t, err)
			svc := newService(engine)
			require.NoError(t, svc.BuildIndexes(t.Context()))
			node := &storage.Node{ID: "nornic:added", Labels: []string{"Doc"}}
			if test.text {
				node.Properties = map[string]any{"text": "pineapple"}
			}
			_, err = engine.CreateNode(t.Context(), node)
			require.NoError(t, err)
			if test.deliver {
				require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
			}
			svc.BeginShutdownSaving()
			require.NoError(t, svc.Close())
			require.NoError(t, engine.Close())

			engine = open()
			svc = newService(engine)
			require.NoError(t, svc.BuildIndexes(t.Context()))
			wantIterations := int32(0)
			if test.textOnly || test.text && !test.deliver {
				wantIterations = 1
			}
			require.Equal(t, wantIterations, engine.iterations.Load())
			resp, err := svc.Search(t.Context(), "pineapple", nil, &SearchOptions{Limit: 1, Types: []string{"Doc"}})
			require.NoError(t, err)
			if test.text {
				require.Len(t, resp.Results, 1)
				require.Equal(t, string(node.ID), resp.Results[0].ID)
			} else {
				require.Empty(t, resp.Results)
			}
		})
	}
}
