package search

import (
	"context"
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type readNodeCounter struct {
	*storage.NamespacedEngine
	nodes int
}

func (c *readNodeCounter) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	c.nodes += len(ids)
	return c.NamespacedEngine.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

// The types filter does not look up the labels of every node that contains the
// word (N152-1068): once a search has met the nodes, it no longer needs the map
// from a node's ID to its labels. A search that does ask the map for each of
// them finds nothing there in this test, and has to read all their nodes.
func TestTypesFilterLooksUpNoLabelsForEachPosting(t *testing.T) {
	engine := &readNodeCounter{NamespacedEngine: storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "docs")}
	service := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	const asked, others = 5, 200
	for index := 0; index < asked+others; index++ {
		label := "Asked"
		if index >= asked {
			label = "Other"
		}
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%03d", index)), Labels: []string{label}, Properties: map[string]any{"text": "common"}})
		require.NoError(t, err)
	}
	require.NoError(t, service.BuildIndexes(t.Context()))
	search := func(query string) int {
		opts := DefaultSearchOptions()
		opts.Limit, opts.MinRRFScore, opts.SkipMatches, opts.Types = 1000, 0, true, []string{"Asked"}
		engine.nodes = 0
		response, err := service.Search(t.Context(), query, nil, opts)
		require.NoError(t, err)
		require.Len(t, response.Results, asked)
		return engine.nodes
	}
	require.Equal(t, asked, search("common"))
	service.nodeLabels = nil
	require.Equal(t, asked, search("common unknown"), "only the hits are read, for their results")
}
