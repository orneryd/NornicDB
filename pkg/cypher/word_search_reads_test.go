package cypher

import (
	"context"
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// wholeNodeReadCounter counts the nodes a search reads whole.
type wholeNodeReadCounter struct {
	*storage.NamespacedEngine
	nodes int
}

func (c *wholeNodeReadCounter) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	c.nodes += len(ids)
	return c.NamespacedEngine.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

func (c *wholeNodeReadCounter) GetNodeWithoutEmbeddings(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	c.nodes++
	return c.NamespacedEngine.GetNodeWithoutEmbeddings(ctx, id)
}

func (c *wholeNodeReadCounter) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	c.nodes++
	return c.NamespacedEngine.GetNode(ctx, id)
}

// The number of hits, their scores and a few of their properties are found
// without reading the hits' nodes whole (N152-1068). A returned node is whole.
func TestWordSearchReadsHitsWholeOnlyForWholeNodes(t *testing.T) {
	store := &wholeNodeReadCounter{NamespacedEngine: storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")}
	const hits = 30
	for index := 0; index < 2*hits; index++ {
		label := "Passage"
		if index >= hits {
			label = "Other"
		}
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%02d", index)), Labels: []string{label}, Properties: map[string]any{"id": int64(index), "text": "common words"}})
		require.NoError(t, err)
	}
	service := search.NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec := NewStorageExecutor(store)
	exec.SetSearchService(service)

	for index, tc := range []struct {
		tail        string
		rows, reads int
	}{
		{"YIELD node RETURN count(node)", 1, 0},
		{"YIELD node RETURN count(*)", 1, 0},
		{"YIELD score RETURN score", hits, 0},
		{"YIELD node, score RETURN node.id AS id, node.part IS NULL AS moment, score", hits, 0},
		{"YIELD node RETURN node", hits, hits},
	} {
		t.Run(tc.tail, func(t *testing.T) {
			store.nodes = 0
			// A question asked before is answered from the search cache.
			question := fmt.Sprintf("common unindexed%d", index)
			result, err := exec.Execute(t.Context(), "CALL db.retrieve({query: $question, types: ['Passage'], limit: 1000, minRRFScore: 0, matches: false}) "+tc.tail, map[string]any{"question": question})
			require.NoError(t, err)
			require.Len(t, result.Rows, tc.rows)
			if tc.rows == 1 {
				require.Equal(t, int64(hits), result.Rows[0][0])
			}
			require.Equal(t, tc.reads, store.nodes)
		})
	}
}

// A search inside an explicit transaction finds, counts and shows the hits as the
// store has them now, also those another client created, deleted or relabelled
// after the transaction began. The number is that of the nodes it would return.
func TestWordSearchInAnEarlierTransaction(t *testing.T) {
	store := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
	create := func(id storage.NodeID, title string) {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Passage"}, Properties: map[string]any{"title": title, "text": "common words"}})
		require.NoError(t, err)
	}
	for _, id := range []storage.NodeID{"stays", "deleted", "again", "relabelled"} {
		create(id, "before")
	}
	service := search.NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec := NewStorageExecutor(store)
	exec.SetSearchService(service)
	word := 0
	hits := func() (int64, []string) {
		word++ // another unknown word each time, so the search cache answers nothing
		call := fmt.Sprintf("CALL db.retrieve({query: 'common unindexed%d', types: ['Passage'], limit: 1000, minRRFScore: 0, matches: false}) ", word)
		counted, err := exec.Execute(t.Context(), call+"YIELD node RETURN count(node)", nil)
		require.NoError(t, err)
		listed, err := exec.Execute(t.Context(), call+"YIELD node RETURN id(node) + ' ' + node.title AS hit ORDER BY hit", nil)
		require.NoError(t, err)
		whole, err := exec.Execute(t.Context(), call+"YIELD node RETURN node ORDER BY id(node)", nil)
		require.NoError(t, err)
		var names, nodes []string
		for index := range listed.Rows {
			names = append(names, listed.Rows[index][0].(string))
			node := whole.Rows[index][0].(*storage.Node)
			nodes = append(nodes, fmt.Sprintf("%s %v", node.ID, node.Properties["title"]))
		}
		require.Equal(t, nodes, names)
		return counted.Rows[0][0].(int64), names
	}
	count, _ := hits()
	require.Equal(t, int64(4), count)
	_, err := exec.Execute(WithTransactionControl(t.Context()), "BEGIN", nil)
	require.NoError(t, err)
	_, err = exec.Execute(t.Context(), "MATCH (n:Passage) RETURN count(n)", nil)
	require.NoError(t, err)

	create("created", "after")
	require.NoError(t, store.DeleteNode(t.Context(), "deleted"))
	require.NoError(t, store.DeleteNode(t.Context(), "again"))
	create("again", "after")
	node, err := store.GetNode(t.Context(), "relabelled")
	require.NoError(t, err)
	node.Labels, node.Properties["title"] = []string{"Other"}, "after"
	require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
	for _, indexed := range []bool{false, true} {
		if indexed {
			for _, id := range []storage.NodeID{"created", "deleted", "again", "relabelled"} {
				require.NoError(t, service.RefreshNode(t.Context(), id))
			}
		}
		for range 2 {
			count, names := hits()
			require.Equal(t, int64(len(names)), count)
			if indexed {
				require.Equal(t, []string{"again after", "created after", "stays before"}, names)
			} else {
				require.Equal(t, []string{"again after", "relabelled after", "stays before"}, names, "the index decides the label until it has heard of the change")
			}
		}
	}
	_, err = exec.Execute(WithTransactionControl(t.Context()), "ROLLBACK", nil)
	require.NoError(t, err)
}
