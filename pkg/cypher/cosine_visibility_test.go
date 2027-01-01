package cypher

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// asOrdinary is the answer of a cosine search, which has to be the one of the same statement
// ordered by s + 0, for which no index is asked.
func asOrdinary(t *testing.T, ctx context.Context, exec *StorageExecutor, statement string) []string {
	t.Helper()
	result, err := exec.Execute(ctx, statement, nil)
	require.NoError(t, err, statement)
	ordinary, err := exec.Execute(ctx, strings.Replace(statement, "ORDER BY s DESC", "ORDER BY s + 0 DESC", 1), nil)
	require.NoError(t, err, statement)
	require.False(t, exec.LastHotPathTrace().CosineVectorIndexFastPath)
	require.Equal(t, demandRows(ordinary), demandRows(result), statement)
	return demandRows(result)
}

// withEdgeVectors gives the relationships of a demand fixture an index, and vectors by the
// number of their last node.
func withEdgeVectors(t *testing.T) *demandFixture {
	t.Helper()
	fixture := newDemandFixture(t)
	for _, statement := range []string{
		"CREATE VECTOR INDEX edges FOR ()-[e:NEXT]-() ON (e.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
		"MATCH (a)-[e:NEXT]->(b) SET e.vec = [1.0, toFloat(substring(e.id, 1))]",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	return fixture
}

// A property that decay hides has no score, though the index has its vector.
func TestCosineSearchGivesNoScoreOfADecayedVector(t *testing.T) {
	exec, base := queryMemoryPolicyFixture(t)
	created := time.Now().Add(-time.Minute)
	for index := range 15 {
		_, err := base.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("policy:demo%d", index)), Labels: []string{"Fact", "Demo"}, CreatedAt: created, UpdatedAt: created,
			Properties: map[string]any{"display": fmt.Sprintf("demo%d", index), "secret": []float32{1, 3 + float32(index)/2}}})
		require.NoError(t, err)
	}
	service := search.NewService(exec.storage, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec.SetSearchService(service)
	_, err := exec.Execute(t.Context(), "CREATE VECTOR INDEX secrets FOR (n:Demo) ON (n.secret) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}", nil)
	require.NoError(t, err)
	for _, condition := range []string{" WHERE s IS NOT NULL", " WHERE s > 0.1", ""} {
		rows := asOrdinary(t, t.Context(), exec, "MATCH (n:Demo) WITH n, vector.similarity.cosine(n.secret, [1.0, 3.0]) AS s"+condition+" RETURN n.display AS d, n.secret AS p, s ORDER BY s DESC, d LIMIT 2")
		if condition != "" {
			require.Empty(t, rows)
		}
	}
}

// Decay hides the vector of one node that is not among the hits. It has no score, and null
// comes first, though as many vectors are stored as nodes. So it is for a relationship.
func TestCosineSearchWithoutAConditionSeesADecayedVector(t *testing.T) {
	exec, base := queryMemoryPolicyFixture(t)
	created := time.Now().Add(-time.Minute)
	for index := range 15 {
		// The policies are for Fact and for REL.
		labels, kind := []string{"Demo"}, "OTHER"
		if index == 14 {
			labels, kind = []string{"Fact", "Demo"}, "REL"
		}
		id := storage.NodeID(fmt.Sprintf("policy:demo%02d", index))
		properties := map[string]any{"display": fmt.Sprintf("demo%02d", index), "secret": []float32{1, 3 + float32(index)}}
		_, err := base.CreateNode(t.Context(), &storage.Node{ID: id, Labels: labels, CreatedAt: created, UpdatedAt: created, Properties: properties})
		require.NoError(t, err)
		require.NoError(t, base.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("policy:edge%02d", index)), Type: kind, StartNode: "policy:a", EndNode: id, CreatedAt: created, UpdatedAt: created, Properties: maps.Clone(properties)}))
		// All of these are hidden, and the least alike have the first names.
		properties = map[string]any{"display": fmt.Sprintf("hidden%02d", 14-index), "secret": []float32{1, 3 + float32(index)}}
		require.NoError(t, base.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("policy:hidden%02d", index)), Type: "REL", StartNode: "policy:a", EndNode: id, CreatedAt: created, UpdatedAt: created, Properties: properties}))
	}
	service := search.NewService(exec.storage, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec.SetSearchService(service)
	for _, pattern := range []string{"(n:Demo) ON (n.secret)", "()-[n:REL]-() ON (n.secret)"} {
		_, err := exec.Execute(t.Context(), "CREATE VECTOR INDEX secrets"+fmt.Sprint(len(pattern))+" FOR "+pattern+" OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}", nil)
		require.NoError(t, err)
	}
	const score = "vector.similarity.cosine(n.secret, [1.0, 3.0]) AS s"
	for _, match := range []string{"MATCH (n:Demo)", "MATCH (a)-[n:REL]->(b)"} {
		for _, clauses := range []string{
			" WITH n, " + score + " RETURN n.display AS d, s ORDER BY s DESC, d LIMIT 2",
			" RETURN n.display AS d, " + score + " ORDER BY s DESC, d LIMIT 2",
			" WHERE n.secret IS NOT NULL RETURN n.display AS d, " + score + " ORDER BY s DESC, d LIMIT 2",
			" WITH n, " + score + " WHERE s > 0.5 RETURN n.display AS d, s ORDER BY s DESC, d LIMIT 2",
		} {
			asOrdinary(t, t.Context(), exec, match+clauses)
		}
	}
	rows := asOrdinary(t, t.Context(), exec, "MATCH (n:Demo) WITH n, "+score+" RETURN n.display AS d, s ORDER BY s DESC LIMIT 1")
	require.Equal(t, []string{`[]interface {}["demo14", null]`}, rows)
}

// A view of another time has its own nodes: the index knows only those of now.
func TestCosineSearchReadsAnotherTimeWithoutTheIndex(t *testing.T) {
	fixture := withEdgeVectors(t)
	probe := &temporalViewportProbeEngine{Engine: fixture.store, visibleIDs: map[string]bool{"n10": true, "n11": true}}
	exec := NewStorageExecutor(probe)
	exec.SetSearchService(fixture.exec.search())
	ctx := WithTemporalViewport(t.Context(), AsOfTemporalViewport(time.Now()))
	rows := asOrdinary(t, ctx, exec, "MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s WHERE s IS NOT NULL RETURN n.title AS t, s ORDER BY s DESC LIMIT 1")
	require.Contains(t, rows[0], "title 10")
	asOrdinary(t, ctx, exec, "MATCH (a)-[e:NEXT]->(b) WITH e, a, b, vector.similarity.cosine(e.vec, [1.0, 3.0]) AS s WHERE s IS NOT NULL RETURN a.title AS a, b.title AS b, s ORDER BY s DESC LIMIT 1")
}

// A relationship that a clause hands on is found by a MATCH as any other: with the type, and
// with the ends that the time of the statement has.
func TestMatchOverABoundRelationship(t *testing.T) {
	fixture := withEdgeVectors(t)
	probe := &temporalViewportProbeEngine{Engine: fixture.store, visibleIDs: map[string]bool{"n10": true, "n11": true}}
	viewing := NewStorageExecutor(probe)
	viewing.SetSearchService(fixture.exec.search())
	const found = "CALL db.index.vector.queryRelationships('edges', 30, [1.0, 3.0]) YIELD relationship AS e "
	for _, tc := range []struct {
		exec      *StorageExecutor
		ctx       context.Context
		statement string
		want      []string
	}{
		{fixture.exec, t.Context(), found + "MATCH (a)-[e:NEXT]->(b) RETURN count(*) AS c", []string{`[]interface {}[int64 "23"]`}},
		{fixture.exec, t.Context(), found + "MATCH (a)-[e:OTHER]->(b) RETURN a.title AS a", []string{}},
		{fixture.exec, t.Context(), "MATCH (x)-[e:NEXT]->(y) WITH e MATCH (a)-[e:OTHER|ANOTHER]->(b) RETURN a.title AS a", []string{}},
		{fixture.exec, t.Context(), "MATCH (x)-[e:NEXT]->(y {id: 'id05'}) WITH e MATCH (a)<-[e]-(b) RETURN a.id AS a, b.id AS b", []string{`[]interface {}["id05", "id04"]`}},
		{fixture.exec, t.Context(), "MATCH (x)-[e:NEXT]->(y {id: 'id05'}) WITH e MATCH (a)-[e]-(b) RETURN a.id AS a, b.id AS b ORDER BY a", []string{`[]interface {}["id04", "id05"]`, `[]interface {}["id05", "id04"]`}},
		{viewing, WithTemporalViewport(t.Context(), AsOfTemporalViewport(time.Now())), found + "MATCH (a)-[e]->(b) RETURN a.id AS a, b.id AS b", []string{`[]interface {}["id10", "id11"]`}},
	} {
		result, err := tc.exec.Execute(tc.ctx, tc.statement, nil)
		require.NoError(t, err, tc.statement)
		require.Equal(t, tc.want, demandRows(result), tc.statement)
	}
}

// The vector asked for may be a value inside a parameter, on either side.
func TestCosineSearchTakesAVectorInsideAParameter(t *testing.T) {
	fixture := newDemandFixture(t)
	parameters := map[string]any{"q": map[string]any{"vector": []any{1.0, 3.0}, "deep": map[string]any{"least": 0.5}, "embedding": "a text"}}
	for _, call := range []string{"n.embedding, $q.vector", "$q.vector, n.embedding"} {
		for _, condition := range []string{"", " WHERE s > $q.deep.least"} {
			result, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) WITH n, vector.similarity.cosine("+call+") AS s"+condition+" RETURN n.title AS t ORDER BY s DESC LIMIT 1", parameters)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"title 04"}}, result.Rows)
			require.True(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath, call+condition)
		}
	}
	for _, path := range []string{"$q.missing", "$q.vector.x"} {
		_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, "+path+") AS s RETURN n.title AS t ORDER BY s DESC LIMIT 1", parameters)
		if path == "$q.missing" {
			require.NoError(t, err)
		}
		require.False(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath, path)
	}
}

// The ends of a relationship are those that the MATCH finds: not an internal node, and with
// the labels, properties and conditions of the clause.
func TestCosineSearchJudgesTheEndsAsTheMatchDoes(t *testing.T) {
	fixture := withEdgeVectors(t)
	for _, id := range []storage.NodeID{"n03", "n04"} {
		node, err := fixture.store.GetNode(t.Context(), id)
		require.NoError(t, err)
		node.Labels = append(node.Labels, "_internal")
		require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
		require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), id))
	}
	for _, form := range [][2]string{
		{"(a)-[e:NEXT]->(b)", "title 02"},
		{"(b)<-[e:NEXT]-(a)", "title 02"},
		{"(a:Note)-[e:NEXT]->(b:Article)", "title 02"},
		{"(a)-[e:NEXT]->(b {group: '1'})", "title 09"},
		{"(a)-[e:NEXT]->(b) WHERE a.title > 'title 08'", "title 10"},
		{"(a)-[e:NEXT {title: 'edge 07'}]->(b)", "title 07"},
		{"(a)-[e:NEXT]->(b) WHERE id(b) = id(b) AND b.part = 1", "title 06"},
	} {
		match, last := form[0], form[1]
		for _, condition := range []string{"", " WHERE s IS NOT NULL", " WHERE s > 0.1"} {
			rows := asOrdinary(t, t.Context(), fixture.exec, "MATCH "+match+" WITH e, a, b, vector.similarity.cosine(e.vec, [1.0, 3.0]) AS s"+condition+" RETURN b.title AS b, a.title AS a, s ORDER BY s DESC LIMIT 1")
			require.Contains(t, rows[0], last, match)
		}
	}
	_, err := fixture.exec.Execute(t.Context(), "MATCH (a)-[e:NEXT]->(b) WITH e, a, b, vector.similarity.cosine(e.vec, [1.0, 3.0]) AS s WHERE s > 0.1 RETURN b.title AS b, s ORDER BY s DESC LIMIT 1", nil)
	require.NoError(t, err)
	require.True(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath)
}

// A vector that is kept beside the properties is no value of a property: the function gives
// null for it in every statement, with an index and without, whatever a name stands for.
func TestCosineSearchGivesNoScoreBesideTheProperties(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, node := range []*storage.Node{
		{ID: "chunks", Labels: []string{"Article", "Managed"}, Properties: map[string]any{"title": "chunks", "id": "x"}, ChunkEmbeddings: [][]float32{{1, 3}}},
		{ID: "named", Labels: []string{"Article", "Managed"}, Properties: map[string]any{"title": "named", "id": "y"}, NamedEmbeddings: map[string][]float32{"embedding": {1, 3}}},
	} {
		_, err := fixture.store.CreateNode(t.Context(), node)
		require.NoError(t, err)
		require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), node.ID))
	}
	const score = "vector.similarity.cosine(n.embedding, [1.0, 3.0])"
	for _, drop := range []bool{false, true} {
		if drop {
			_, err := fixture.exec.Execute(t.Context(), "DROP INDEX vectors", nil)
			require.NoError(t, err)
		}
		for statement, want := range map[string]string{
			"MATCH (n:Article) WITH n, $N AS s WHERE s > 0.5 RETURN n.title AS t, s ORDER BY s DESC LIMIT 1":                                                                "title 04",
			"MATCH (n:Article) WITH n, $N AS s WHERE s IS NOT NULL RETURN n.title AS t, s, properties(n) AS p ORDER BY s DESC LIMIT 1":                                      "title 04",
			"MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, [1.0,3]) AS s WHERE s > 0.5 RETURN n.title AS t, s ORDER BY s DESC LIMIT 1":                    "title 04",
			"MATCH (n:Article) RETURN n.title AS t, $N AS s ORDER BY s DESC, t LIMIT 1":                                                                                     "chunks",
			"MATCH (n:Article) WITH n, $N AS s WHERE s IS NOT NULL WITH n, s ORDER BY s DESC LIMIT 1 MATCH (m:Managed) UNWIND [m] AS n RETURN $N AS other, s ORDER BY n.id": "<nil>",
			"MATCH (n:Article) WITH n, $N AS s WHERE s IS NOT NULL WITH n, s ORDER BY s DESC LIMIT 1 MATCH (m:Managed) WITH m AS n, s RETURN $N AS other, s":                "<nil>",
			"MATCH (n:Managed) WHERE $N > 0.5 RETURN count(n) AS c":                                                                                                         "0",
		} {
			result, err := fixture.exec.Execute(t.Context(), strings.ReplaceAll(statement, "$N", score), nil)
			require.NoError(t, err, statement)
			require.Equal(t, want, fmt.Sprint(result.Rows[0][0]), "%v %s", drop, statement)
		}
	}
}
