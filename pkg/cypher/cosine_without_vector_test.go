package cypher

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A search over nodes of which some have no vector gives the rows, and of those without a
// score the order, that the same statement gives when it is ordered by s + 0, for which no
// index is asked: for none, few, many and all of them, and as few or as many as the LIMIT.
func TestCosineSearchBesideNodesWithoutAVector(t *testing.T) {
	const score = "vector.similarity.cosine(n.embedding, [1.0, 3.0])"
	forms := []string{
		"MATCH (n:Article) WITH n, $N AS s RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article) RETURN n.id AS i, $N AS s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article) WITH n, $N AS s RETURN n.id AS i, s ORDER BY s DESC SKIP 2 LIMIT %d",
		"MATCH (n:Article) WITH n, $N AS s RETURN n.id AS i, s ORDER BY s DESC, i DESC LIMIT %d",
		"MATCH (n:Article) WITH n, $N AS s WHERE n.part = 1 RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article) WHERE n.part = 1 WITH n, $N AS s RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article {group: '0'}) WITH n, $N AS s RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article) WITH n, $N AS s WHERE s IS NULL OR s > 0.9 RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article) WITH n, $N AS s WHERE s IS NOT NULL RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article) WITH n, $N AS s RETURN DISTINCT n, s ORDER BY s DESC LIMIT %d",
		"MATCH (n:Article) WITH n, $N AS s ORDER BY s DESC LIMIT %d MATCH (n)-[:NEXT]->(m) RETURN m.id AS i, s",
		"MATCH (n:Article) WITH n, $N AS s ORDER BY s DESC LIMIT %d RETURN count(s) AS c, count(*) AS d",
	}
	random := rand.New(rand.NewSource(1533))
	for _, missing := range []int{0, 1, 3, 10, 20, 21, 40} { // of 40
		fixture := newDemandFixtureOf(t, 80)
		for index, place := range random.Perm(40) {
			if index < missing {
				_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) WHERE n.id = $id REMOVE n.embedding", map[string]any{"id": fmt.Sprintf("id%02d", 2*place)})
				require.NoError(t, err)
			}
		}
		byIndex := 0
		for _, form := range forms {
			for _, limit := range []int{1, 3, 9, 30, 100} {
				statement := fmt.Sprintf(strings.ReplaceAll(form, "$N", score), limit)
				result, err := fixture.exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				if fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath {
					byIndex++
				}
				ordinary, err := fixture.exec.Execute(t.Context(), strings.Replace(statement, "ORDER BY s DESC", "ORDER BY s + 0 DESC", 1), nil)
				require.NoError(t, err, statement)
				require.False(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath)
				assert.Equal(t, demandRows(ordinary), demandRows(result), "%d without: %s", missing, statement)
			}
		}
		t.Logf("%d of 40 without a vector: %d of %d statements by the index", missing, byIndex, 5*len(forms))
		if missing <= 20 {
			require.Greater(t, byIndex, 4*len(forms), missing)
		}
	}
}

// A node that the index calls one without a vector is compared with the store: one whose
// value is no vector, or one of another width, is refused as without an index, and one that
// has got its vector since is found by it. So is one that a statement beside it has made.
func TestCosineSearchJudgesANodeWithoutAVectorByTheStore(t *testing.T) {
	const statement = "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s ORDER BY s DESC, i LIMIT 2"
	fixture := newDemandFixture(t)
	run := func(statement string) ([][]any, error) {
		result, err := fixture.exec.Execute(t.Context(), statement, nil)
		if err != nil {
			return nil, err
		}
		return result.Rows, nil
	}
	first := func(byIndex bool, want string) {
		t.Helper()
		rows, err := run(statement)
		require.NoError(t, err)
		require.Equal(t, want, rows[0][0])
		require.Equal(t, byIndex, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath)
	}
	for _, value := range []string{"'a text'", "[1.0, 2.0, 3.0]", "['a', 'b']"} {
		_, err := run("MATCH (n:Article {id: 'id10'}) SET n.embedding = " + value)
		require.NoError(t, err)
		_, want := run(strings.Replace(statement, "ORDER BY s DESC", "ORDER BY s + 0 DESC", 1))
		require.Error(t, want, value)
		_, err = run(statement)
		require.EqualError(t, err, want.Error(), value)
	}
	_, err := run("MATCH (n:Article {id: 'id10'}) REMOVE n.embedding")
	require.NoError(t, err)
	first(true, "id10")
	// The store has the vector, the index not yet.
	node, err := fixture.store.GetNode(t.Context(), "n10")
	require.NoError(t, err)
	node.Properties["embedding"] = []float32{1, 9}
	require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
	first(false, "id04")
	require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), "n10"))
	first(true, "id04")
	// The store has a node less, or one more, than the index knows of.
	require.NoError(t, fixture.store.DeleteNode(t.Context(), "n04"))
	first(false, "id02")
	require.NoError(t, fixture.exec.search().RemoveNode("n04"))
	first(true, "id02")
	_, err = fixture.store.CreateNode(t.Context(), &storage.Node{ID: "behind", Labels: []string{"Article"}, Properties: map[string]any{"id": "a"}})
	require.NoError(t, err)
	first(true, "a")
}

// Nodes that NornicDB has embedded itself have no value in the property: the index finds
// them, and they come among those without a score, once each.
func TestCosineSearchBesideNodesWithAVectorOfTheirOwn(t *testing.T) {
	fixture := newDemandFixture(t)
	for index := range 3 {
		id := storage.NodeID(fmt.Sprint("beside", index))
		_, err := fixture.store.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Article"}, Properties: map[string]any{"id": string(id)}, ChunkEmbeddings: [][]float32{{1, 3}}})
		require.NoError(t, err)
		require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), id))
	}
	for _, form := range []string{
		"RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"RETURN n.id AS i, s ORDER BY s DESC, i DESC LIMIT %d",
		"WHERE s IS NOT NULL RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"WHERE s > 0.5 RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
		"WHERE n.id <> 'beside1' RETURN n.id AS i, s ORDER BY s DESC LIMIT %d",
	} {
		for _, limit := range []int{1, 2, 3, 5, 30} {
			statement := "MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s " + fmt.Sprintf(form, limit)
			result, err := fixture.exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			require.True(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath, statement)
			ordinary, err := fixture.exec.Execute(t.Context(), strings.Replace(statement, "ORDER BY s DESC", "ORDER BY s + 0 DESC", 1), nil)
			require.NoError(t, err)
			require.Equal(t, demandRows(ordinary), demandRows(result), statement)
		}
	}
}

// The numbers can add up though they are not right: here the store has one node with a vector
// less than the index knows of, and one without more, which is older than the one that they
// count, and more than one portion of IDs ahead of it. Neither of the two may be lost.
func TestCosineSearchLosesNoNodeWhenTheNumbersAgreeByChance(t *testing.T) {
	fixture := newDemandFixtureOf(t, 2400) // half of them have the label
	_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article {id: 'id2398'}) REMOVE n.embedding", nil)
	require.NoError(t, err)
	// Past the index.
	require.NoError(t, fixture.store.DeleteNode(t.Context(), "n04"))
	older, err := fixture.store.GetNode(t.Context(), "n01")
	require.NoError(t, err)
	older.Labels = append(older.Labels, "Article")
	delete(older.Properties, "embedding")
	require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: older}))

	result, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s ORDER BY s DESC, i LIMIT 3", nil)
	require.NoError(t, err)
	require.Equal(t, []any{"id01", nil}, result.Rows[0])
	require.Equal(t, []any{"id2398", nil}, result.Rows[1])
	require.Equal(t, "id02", result.Rows[2][0])
	require.False(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath)
}

// A node of the server's own has no vector either, and the MATCH refuses it: when the LIMIT
// has asked for just that one, the next without a vector comes first, and not the best hit.
func TestCosineSearchGoesOnBehindANodeOfTheServersOwn(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, node := range []*storage.Node{
		{ID: "own", Labels: []string{"Article", "_internal"}, Properties: map[string]any{"id": "own"}},
		{ID: "late", Labels: []string{"Article"}, Properties: map[string]any{"id": "late"}},
		{ID: "later", Labels: []string{"Article"}, Properties: map[string]any{"id": "later"}},
		// The index finds this one, but it is the last without a score.
		{ID: "beside", Labels: []string{"Article"}, Properties: map[string]any{"id": "beside"}, ChunkEmbeddings: [][]float32{{1, 3}}},
	} {
		_, err := fixture.store.CreateNode(t.Context(), node)
		require.NoError(t, err)
		require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), node.ID))
	}
	for limit, want := range map[int][]string{1: {"late"}, 2: {"late", "later"}, 3: {"late", "later", "beside"}, 4: {"late", "later", "beside", "id04"}} {
		result, err := fixture.exec.Execute(t.Context(), fmt.Sprintf("MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s ORDER BY s DESC LIMIT %d", limit), nil)
		require.NoError(t, err)
		found := []string{}
		for _, row := range result.Rows {
			found = append(found, row[0].(string))
		}
		require.Equal(t, want, found)
	}
}

// A node gets its vector after the service has named it as one without, and before the index
// is asked, which then finds it: both name it, and it is one row.
func TestCosineSearchNamesANodeOnceThatGetsItsVectorMeanwhile(t *testing.T) {
	fixture := newDemandFixtureOf(t, 2400) // more of the label than one portion of IDs
	run := func(statement string) {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	store := &searchSteps{demandReadSpy: fixture.store, step: stepList}
	reader := NewStorageExecutor(store)
	reader.SetSearchService(fixture.exec.search())
	for _, tail := range []string{"ORDER BY s DESC, i LIMIT 3", "ORDER BY s DESC LIMIT 3"} {
		run("MATCH (n:Article {id: 'id00'}) REMOVE n.embedding")
		store.then = func() { run("MATCH (n:Article {id: 'id00'}) SET n.embedding = [1.0, 3.0]") }
		result, err := reader.Execute(t.Context(), "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s "+tail, nil)
		require.NoError(t, err)
		require.Nil(t, store.then, "the label was not walked")
		require.True(t, reader.LastHotPathTrace().CosineVectorIndexFastPath)
		require.Len(t, result.Rows, 3)
		require.Equal(t, "id00", result.Rows[0][0])
		require.InDelta(t, 1, result.Rows[0][1], 1e-9)
		require.Equal(t, "id04", result.Rows[1][0])
		require.NotEqual(t, "id04", result.Rows[2][0])
		require.NotEqual(t, "id00", result.Rows[2][0])
	}
}

// The steps of a search, behind which searchSteps can change something.
const (
	stepCount  = iota // the numbers of the store and of the service are known
	stepList          // the store has listed the IDs of the label
	stepIndex         // the index has answered
	stepHits          // the hits are read
	stepOthers        // the nodes without a vector are read, too
	searchStepCount
)

// searchSteps does then once, behind one step of a search over its label.
type searchSteps struct {
	*demandReadSpy
	step, selections int
	then             func()
}

func (store *searchSteps) passed(step int) {
	if then := store.then; then != nil && step == store.step {
		store.then = nil
		then()
	}
}

func (store *searchSteps) ReadCountStore(ctx context.Context, request storage.CountStoreReadRequest) (storage.CountStoreRead, error) {
	read, err := store.demandReadSpy.ReadCountStore(ctx, request)
	if request.Kind == storage.CountStoreNodesByLabel {
		store.passed(stepCount)
	}
	return read, err
}

func (store *searchSteps) ForEachNodeIDByLabel(ctx context.Context, label string, visit func(storage.NodeID) bool) error {
	err := store.demandReadSpy.ForEachNodeIDByLabel(ctx, label, visit)
	store.passed(stepList)
	return err
}

func (store *searchSteps) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	store.selections++
	if store.selections == 1 {
		store.passed(stepIndex)
	}
	err := store.demandReadSpy.ReadNodeSelection(ctx, selection, visit)
	if store.selections <= 2 {
		store.passed(stepIndex + store.selections)
	}
	return err
}

// One change of one node by another client, between any two of these steps of a search: the
// answer is the one before it or the one after it. The only other one is known: when the node
// loses its vector after the service was asked who has none, and before the index is, neither
// names it, and just this node is missing. A change of many nodes can show in some rows and
// not in others. That all lose their vector is tried, as then the hits are worth nothing.
func TestCosineSearchAnswersFromBeforeOrAfterAChangeBesideIt(t *testing.T) {
	lose := func(node *storage.Node) { delete(node.Properties, "embedding") }
	label := func(labels ...string) func(*storage.Node) {
		return func(node *storage.Node) { node.Labels = labels }
	}
	vector := func(x, y float32) func(*storage.Node) {
		return func(node *storage.Node) { node.Properties["embedding"] = []float32{x, y} }
	}
	changes := []struct {
		name   string
		of     string              // the ID of the node, or the first of those without, or all
		change func(*storage.Node) // nil deletes it
		loses  bool
	}{
		{"gets a vector", "without", vector(1, 3), false},
		{"gets a worse vector", "n04", vector(-1, -3), false},
		{"gets a better vector", "n22", vector(1, 3), false},
		{"loses it", "n04", lose, true},
		{"all lose it", "all", lose, false},
		{"is deleted", "n04", nil, false},
		{"without a vector is deleted", "without", nil, false},
		{"gains the label", "n03", label("Article"), false},
		{"without a vector gains the label", "n05", label("Article"), false},
		{"loses the label", "n04", label("Note"), false},
		{"without a vector loses the label", "without", label("Note"), false},
	}
	// All of the small one is listed before the service is asked of it. In the large one the
	// nodes that change are in the first portion, of which it is asked at once.
	for _, count := range []int{24, 2100} {
		fixture := newDemandFixtureOf(t, count)
		service := fixture.exec.search()
		set := func(id storage.NodeID, change func(*storage.Node)) {
			node, err := fixture.store.GetNode(t.Context(), id)
			require.NoError(t, err)
			change(node)
			require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			require.NoError(t, service.RefreshNode(t.Context(), id))
		}
		var articles []storage.NodeID
		for index := 0; index < count; index += 2 {
			articles = append(articles, storage.NodeID(fmt.Sprintf("n%02d", index)))
		}
		set("n05", lose)
		plain := NewStorageExecutor(fixture.store)
		fired, byIndex, known := [searchStepCount]int{}, 0, 0
		// None, one, and more without a vector than the LIMIT needs.
		for gaps, without := range [][]storage.NodeID{nil, {"n00"}, {"n06", "n08", "n10", "n12"}} {
			for _, id := range without {
				set(id, lose)
			}
			for _, order := range []string{"s DESC, i", "s DESC"} {
				statement := "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s ORDER BY " + order + " LIMIT 3"
				answer := func(exec *StorageExecutor) []string {
					t.Helper()
					result, err := exec.Execute(t.Context(), statement, nil)
					require.NoError(t, err)
					return demandRows(result)
				}
				for _, change := range changes {
					if change.of == "without" && gaps == 0 || change.of == "all" && count > 24 && order == "s DESC" {
						continue // there is no such node, or it takes long
					}
					for step := range searchStepCount {
						ids := []storage.NodeID{storage.NodeID(change.of)}
						switch change.of {
						case "without":
							ids = without[:1]
						case "all":
							ids = articles
						}
						var old []*storage.Node
						for _, id := range ids {
							node, err := fixture.store.GetNode(t.Context(), id)
							require.NoError(t, err)
							if change.of == "without" {
								require.Nil(t, node.Properties["embedding"], change.name)
							}
							old = append(old, node)
						}
						before := answer(plain)
						store := &searchSteps{demandReadSpy: fixture.store, step: step}
						done := false
						store.then = func() {
							done = true
							for _, id := range ids {
								if change.change != nil {
									set(id, change.change)
									continue
								}
								require.NoError(t, fixture.store.DeleteNode(t.Context(), id))
								require.NoError(t, service.RemoveNode(id))
							}
						}
						reader := NewStorageExecutor(store)
						reader.SetSearchService(service)
						got := answer(reader)
						indexed := reader.LastHotPathTrace().CosineVectorIndexFastPath
						if done {
							fired[step]++
							if indexed {
								byIndex++
							}
							after := answer(plain)
							if !assert.ObjectsAreEqual(before, got) && !assert.ObjectsAreEqual(after, got) {
								// Behind the last question to the service: the list, or the number when all have one.
								last := step == stepList && count > 24 || step == stepCount && gaps == 0
								require.True(t, change.loses && last && indexed, "%d nodes, %d of them without, a node %s, step %d, %s:\n%v\nbefore %v\nafter %v", count, len(without), change.name, step, order, got, before, after)
								lacks, err := plain.Execute(t.Context(), strings.Replace(statement, "(n:Article)", "(n:Article) WHERE n.id <> $lost", 1), map[string]any{"lost": old[0].Properties["id"]})
								require.NoError(t, err)
								require.Equal(t, demandRows(lacks), got, "just the node that lost its vector is missing")
								known++
								t.Logf("known: %d nodes, %d of them without, a node %s, step %d, %s: %v", count, len(without), change.name, step, order, got)
							}
							for index, node := range old {
								if change.change != nil {
									set(ids[index], func(now *storage.Node) { now.Labels, now.Properties = node.Labels, node.Properties })
									continue
								}
								_, err := fixture.store.CreateNode(t.Context(), node)
								require.NoError(t, err)
								require.NoError(t, service.RefreshNode(t.Context(), node.ID))
							}
						}
					}
				}
			}
			for _, id := range without {
				number, err := strconv.Atoi(string(id[1:]))
				require.NoError(t, err)
				set(id, vector(1, float32(number)))
			}
		}
		t.Logf("%d nodes: changes behind each step %v, %d answers by the index, %d of them the known ones", count, fired, byIndex, known)
		for step, times := range fired {
			require.Positive(t, times, step)
		}
		require.Positive(t, byIndex)
	}
}

// What fails in a row is reported as without an index: in a hit, in a node without a vector,
// and in one that only has a vector of its own, in every clause up to the LIMIT, also when
// the nodes without a vector would fill the answer alone. Only where the statement leaves out
// what has no score, a node that the index does not name is not read, and nothing fails in it.
func TestCosineSearchReportsWhatFailsInARow(t *testing.T) {
	const score = "vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s"
	errors, byIndex := 0, 0
	for _, failing := range []string{"none", "n04", "n10", "beside"} { // the best hit, without a vector, one of its own
		fixture := newDemandFixture(t)
		for _, id := range []storage.NodeID{"n10", "n12", "n04", "beside"} {
			node := &storage.Node{ID: id, Labels: []string{"Article"}, Properties: map[string]any{"id": "beside", "title": "beside"}, ChunkEmbeddings: [][]float32{{1, 3}}}
			if id != "beside" {
				var err error
				node, err = fixture.store.GetNode(t.Context(), id)
				require.NoError(t, err)
			}
			if id == "n10" || id == "n12" {
				delete(node.Properties, "embedding")
			}
			if string(id) == failing {
				node.Properties["title"] = int64(42)
			}
			if id == "beside" {
				_, err := fixture.store.CreateNode(t.Context(), node)
				require.NoError(t, err)
			} else {
				require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			}
			require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), id))
		}
		plain := NewStorageExecutor(fixture.store)
		for _, form := range []string{
			"MATCH (n:Article) WITH n, size(n.title) AS k, " + score + " RETURN n.id AS i, k, s",
			"MATCH (n:Article) WITH n, size(n.title) AS k, " + score + " WHERE s IS NOT NULL RETURN n.id AS i, k, s",
			"MATCH (n:Article) WITH n, " + score + " RETURN n.id AS i, size(n.title) AS k, s",
			"MATCH (n:Article) WITH n.title AS k, " + score + " RETURN size(k) AS k, s",
			"MATCH (n:Article) RETURN n.id AS i, size(n.title) AS k, " + score,
			"MATCH (n:Article) WITH n, " + score + " WHERE size(n.title) > 0 RETURN n.id AS i, s",
			"MATCH (n:Article) WHERE size(n.title) > 0 RETURN n.id AS i, " + score,
			"MATCH (n:Article) RETURN n.id AS i, n.title AS k, " + score,
		} {
			for _, tail := range []string{" ORDER BY s DESC LIMIT 1", " ORDER BY s DESC LIMIT 3", " ORDER BY s DESC SKIP 1 LIMIT 1", " ORDER BY s DESC LIMIT 5"} {
				statement := form + tail
				want, failure := plain.Execute(t.Context(), statement, nil)
				if failing == "n10" && strings.Contains(form, "IS NOT NULL") {
					require.Error(t, failure)
					want, failure = plain.Execute(t.Context(), strings.Replace(statement, "size(n.title)", "size(toString(n.title))", 1), nil)
				}
				for _, stream := range []bool{false, true} {
					var got *ExecuteResult
					var err error
					if stream {
						got, err = streamedOutcome(t, fixture.exec, statement, nil)
					} else {
						got, err = fixture.exec.Execute(t.Context(), statement, nil)
					}
					if fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath {
						byIndex++
					}
					if failure != nil {
						errors++
						require.EqualError(t, err, failure.Error(), "%s fails, stream %v: %s", failing, stream, statement)
						continue
					}
					require.NoError(t, err, statement)
					require.Equal(t, demandRows(want), demandRows(got), "%s fails, stream %v: %s", failing, stream, statement)
				}
			}
		}
	}
	t.Logf("%d errors, %d answers by the index", errors, byIndex)
	require.Positive(t, errors)
	require.Positive(t, byIndex)
}

// Few nodes are read, and the label is not.
func TestCosineSearchReadsOnlyTheNodesWithoutAVector(t *testing.T) {
	fixture := newDemandFixtureOf(t, 400)
	_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) WHERE n.id IN ['id40', 'id80', 'id90'] REMOVE n.embedding", nil)
	require.NoError(t, err)
	for limit, most := range map[int]int64{1: 30, 10: 40} {
		result, err := fixture.exec.Execute(t.Context(), fmt.Sprintf("PROFILE MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s RETURN n.id AS i, s ORDER BY s DESC LIMIT %d", limit), nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, limit)
		var walk func(operator *PlanOperator)
		walk = func(operator *PlanOperator) {
			if operator != nil {
				require.NotContains(t, operator.OperatorType, "Scan")
				require.LessOrEqual(t, operator.ActualRows, most, operator.OperatorType)
				for _, child := range operator.Children {
					walk(child)
				}
			}
		}
		walk(executionPlanFromResult(t, result).Root)
	}
	// Those without a vector fill this one alone, so no hit is read.
	fixture.store.asked, fixture.store.points = 0, 0
	result, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s ORDER BY s DESC LIMIT 2", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"id40", nil}, {"id80", nil}}, result.Rows)
	require.True(t, fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath)
	require.Equal(t, 2, fixture.store.asked+fixture.store.points)
}

// A question of another width than the index fails as without an index, also when the nodes
// without a vector would fill the answer alone and no hit is asked for.
func TestCosineSearchRefusesAQuestionOfAnotherWidthBesideNodesWithoutAVector(t *testing.T) {
	fixture := newDemandFixture(t)
	_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) WHERE n.id IN ['id10', 'id12'] REMOVE n.embedding", nil)
	require.NoError(t, err)
	for _, limit := range []int{1, 2, 5} {
		statement := fmt.Sprintf("MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 2.0, 3.0]) AS s ORDER BY s DESC LIMIT %d", limit)
		_, want := fixture.exec.Execute(t.Context(), strings.Replace(statement, "ORDER BY s DESC", "ORDER BY s + 0 DESC", 1), nil)
		require.Error(t, want)
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.EqualError(t, err, want.Error(), limit)
	}
}

// While another client makes nodes without a vector and takes them away, the one that has
// none all the time is in every answer: no new one takes its place.
func TestCosineSearchBesideAWriterLosesNoNodeWithoutAVector(t *testing.T) {
	fixture := newDemandFixtureOf(t, 80)
	_, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article {id: 'id78'}) REMOVE n.embedding", nil)
	require.NoError(t, err)
	writer, stop, done := NewStorageExecutor(fixture.store), make(chan struct{}), make(chan error, 1)
	writer.SetSearchService(fixture.exec.search())
	go func() {
		for round := 0; ; round++ {
			for _, statement := range []string{"CREATE (:Article {id: 'z'})", "MATCH (n:Article {id: 'z'}) DETACH DELETE n"} {
				if _, err := writer.Execute(t.Context(), statement, nil); err != nil {
					done <- err
					return
				}
			}
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
		}
	}()
	byIndex := 0
	for range 300 {
		result, err := fixture.exec.Execute(t.Context(), "MATCH (n:Article) RETURN n.id AS i, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS s ORDER BY s DESC, i LIMIT 3", nil)
		if !assert.NoError(t, err) || !assert.Equal(t, []any{"id78", nil}, result.Rows[0]) {
			break
		}
		if fixture.exec.LastHotPathTrace().CosineVectorIndexFastPath {
			byIndex++
		}
	}
	close(stop)
	require.NoError(t, <-done)
	t.Logf("%d of 300 by the index", byIndex)
	require.Positive(t, byIndex)
}
