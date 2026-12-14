package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func checkRelationshipMutation(t *testing.T, query, detail string, edges int64) {
	t.Helper()
	t.Run(query, func(t *testing.T) {
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "mutation-policy")
		executor := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
		_, execErr := executor.Execute(t.Context(), query, nil)
		count, err := store.EdgeCount(t.Context())
		require.NoError(t, err)
		require.Equal(t, edges, count, "query error: %v", execErr)
		if detail == "" {
			require.NoError(t, execErr)
			return
		}
		count, err = store.NodeCount(t.Context())
		require.NoError(t, err)
		require.Zero(t, count, "rejected mutation must not create endpoints; query error: %v", execErr)
		requireSemanticDetail(t, execErr, detail)
		if detail == "RequiresDirectedRelationship" {
			require.ErrorContains(t, execErr, "Only directed relationships are supported in CREATE")
		}
	})
}

// N152-302: a bare undirected hop must be rejected before any writes.
func TestL8_H4_007_UndirectedCreate(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		for _, query := range []string{
			"CREATE ()--()",
			"CREATE (a)--(b) RETURN a, b",
			"CREATE () - - ()",
			"CREATE p = (a) - /* no type */ - (b) RETURN p",
			"CREATE (:Before), (:A)--(:B)",
			"CREATE ()-[:LINK]->()--()",
			"CREATE ()--()-[:LINK]->()",
		} {
			checkRelationshipMutation(t, query, "RequiresDirectedRelationship", 0)
		}
	})
}

func TestL8_H4_007_Control(t *testing.T) {
	require.False(t, patternHasRelationship("(n:$(toString(3--2)))"))
	forEachCypherParserSetting(t, func(t *testing.T) {
		checkRelationshipMutation(t, "CREATE ()-[:LINK]-()", "RequiresDirectedRelationship", 0)
		checkRelationshipMutation(t, "CREATE ()-[:LINK]->()", "", 1)
		checkRelationshipMutation(t, "CREATE ()-->()", "NoSingleRelationshipType", 0)
		checkRelationshipMutation(t, "CREATE ()<--()", "NoSingleRelationshipType", 0)
		checkRelationshipMutation(t, "CREATE (:`a--b` {text: '()--()'})", "", 0)
	})
}

// The common shape owner must preserve CREATE's direction requirement while
// retaining MERGE's supported undirected relationship construction publicly.
func TestRelationshipMutationPublicPurposePolicy(t *testing.T) {
	checkRelationshipMutation(t, "MERGE ()-[:LINK]-()", "", 1)
	checkRelationshipMutation(t, "CREATE ()<-[:LINK]->()", "RequiresDirectedRelationship", 0)
	checkRelationshipMutation(t, "CREATE ()-[:FIRST|SECOND]->()", "NoSingleRelationshipType", 0)
	checkRelationshipMutation(t, "MERGE ()-[:FIRST|SECOND]-()", "NoSingleRelationshipType", 0)
}
