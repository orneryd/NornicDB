package cypher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The images that a statement holds of a node share one map of properties, which SET
// changes. Nothing that has left the statement, or belongs to another one, sees that.
func TestSharedMapOfPropertiesStaysWithinTheStatement(t *testing.T) {
	const read = "MATCH (n:N) RETURN n, properties(n), [n], {a: n}, n.x"
	// shown is what a result shows, taken now.
	shown := func(result *ExecuteResult) string {
		text := ""
		var show func(value any)
		show = func(value any) {
			switch of := value.(type) {
			case *storage.Node:
				text += fmt.Sprint(of.Labels, of.Properties)
			case *storage.Edge:
				text += fmt.Sprint(of.Type, of.Properties)
			case []any:
				for _, item := range of {
					show(item)
				}
			case map[string]any:
				if held, is := of["a"]; is {
					show(held)
				} else {
					text += fmt.Sprint(of)
				}
			default:
				if path, is := pipelineRowPathValue(value); is {
					for _, node := range path.Nodes {
						show(node)
					}
				} else {
					text += fmt.Sprint(value)
				}
			}
			text += ";"
		}
		for _, row := range result.Rows {
			show(row)
		}
		return text
	}
	writes := []string{
		"UNWIND [1, 2] AS i MATCH (n:N) WITH i, n, [n] AS ls SET n.x = i SET n.y = i, n:Extra RETURN n, properties(n), ls, {a: n}, n.x",
		"UNWIND [1, 2] AS i MATCH p = (n:N)-[:R]->() SET n = {x: i} SET n += {y: i} RETURN n, p, [n], {a: n}, n.x",
		"UNWIND [1, 2] AS i MATCH (n:N) CALL db.create.setNodeVectorProperty(n, 'x', [i]) SET n.y = i REMOVE n.y RETURN n, properties(n), [n], {a: n}, n.x",
		"UNWIND [1, 2] AS i MERGE (n:N {id: 'n'}) ON MATCH SET n.x = i RETURN n, properties(n), [n], {a: n}, n.x",
		"MATCH (n:N) CALL (n) { SET n.x = 1 RETURN n AS inner } SET n.y = 2 RETURN n, properties(inner), [inner], {a: n}, n.x",
	}
	for _, write := range writes {
		t.Run(write, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			run := func(exec *StorageExecutor, statement string) *ExecuteResult {
				result, err := exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				return result
			}
			run(setup, "CREATE CONSTRAINT FOR (n:N) REQUIRE n.id IS UNIQUE")
			run(setup, "CREATE (:N {id: 'n', x: 0, y: 0})-[:R]->(:M)")
			run(setup, "MERGE (n:N {id: 'n'}) RETURN n") // The lookup caches know it.
			writer, peer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer"), NewStorageExecutor(store)
			stay := map[string]*ExecuteResult{"another client, before": run(peer, read), "the same client, before": run(writer, read)}
			before := shown(stay["another client, before"])
			require.Equal(t, before, shown(stay["the same client, before"]))
			first := run(writer, write)
			firstShown := shown(first)
			// Neither the store nor another executor sees it before the commit.
			require.Equal(t, before, shown(run(peer, read)))
			require.Equal(t, before, shown(run(setup, read)))
			// A later statement of the transaction does, and changes nothing that was returned.
			own := run(writer, read)
			ownShown := shown(own)
			run(writer, "MATCH (n:N) SET n.x = 77, n.y = 77, n:Later")
			run(writer, "MERGE (n:N {id: 'n'}) ON MATCH SET n.x = 78")
			require.Equal(t, firstShown, shown(first), "the result of the statement")
			require.Equal(t, ownShown, shown(own), "the result of a later statement")
			for name, result := range stay {
				require.Equal(t, before, shown(result), name)
			}
			_, err := writer.Execute(t.Context(), "ROLLBACK", nil)
			require.NoError(t, err)
			for _, exec := range []*StorageExecutor{writer, peer, setup, NewStorageExecutor(store)} {
				require.Equal(t, before, shown(run(exec, read)), "after the rollback")
				require.Equal(t, before, shown(run(exec, "MERGE (n:N {id: 'n'}) RETURN n, properties(n), [n], {a: n}, n.x")), "after the rollback, MERGE")
			}
		})
	}
}

// A statement that fails leaves nothing of what it has set, wherever it fails.
func TestFailedStatementLeavesNothingInASharedMap(t *testing.T) {
	const read = "MATCH (n:N) RETURN n.x, n.y, labels(n)"
	for _, write := range []string{
		"MATCH (n:N) MATCH (k:N) SET n.x = 7, k.y = 1 / 0",
		"UNWIND [1, 0] AS i MATCH (n:N) WITH i, n, [n] AS ls SET n.x = 7 / i, n:Extra RETURN ls",
		"UNWIND [1, 0] AS i MATCH (n:N) CALL db.create.setNodeVectorProperty(n, 'x', [7]) SET n.y = 1 / i",
		"MATCH (n:N) SET n.x = 7 REMOVE n.y WITH n CALL (n) { SET n.x = 1 / 0 } RETURN n",
		"MATCH (n:N) SET n = {x: 7} SET n.y = {no: 'map'}",
	} {
		for _, transaction := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, transaction %t", write, transaction), func(t *testing.T) {
				store, setup := newMergeRaceStore(t)
				_, err := setup.Execute(t.Context(), "CREATE (:N {x: 0, y: 0})", nil)
				require.NoError(t, err)
				exec := setup
				if transaction {
					exec = beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				}
				held, err := exec.Execute(t.Context(), "MATCH (n:N) RETURN n, properties(n)", nil)
				require.NoError(t, err)
				_, err = exec.Execute(t.Context(), write, nil)
				require.Error(t, err)
				if transaction {
					_, _ = exec.Execute(t.Context(), "ROLLBACK", nil)
				}
				for _, reader := range []*StorageExecutor{exec, setup, NewStorageExecutor(store)} {
					got, err := reader.Execute(t.Context(), read, nil)
					require.NoError(t, err)
					require.Equal(t, "[[0 0 [N]]]", fmt.Sprint(got.Rows))
				}
				require.Equal(t, "map[x:0 y:0]", fmt.Sprint(held.Rows[0][0].(*storage.Node).Properties))
				require.Equal(t, "map[x:0 y:0]", fmt.Sprint(held.Rows[0][1]))
			})
		}
	}
}

// When a SET fails half-way, every image that shares the map is what it was.
func TestFailedSetRestoresTheSharedMap(t *testing.T) {
	shared := map[string]interface{}{"x": 7}
	written, other := &storage.Node{ID: "n", Properties: shared}, &storage.Node{ID: "n", Properties: shared}
	restoreSetEntities([]setEntityState{{node: written, properties: map[string]interface{}{"x": 0, "y": 0}}})
	require.Equal(t, map[string]interface{}{"x": 0, "y": 0}, other.Properties)
	link, same := &storage.Edge{ID: "r", Properties: shared}, &storage.Edge{ID: "r", Properties: shared}
	restoreSetEntities([]setEntityState{{relationship: link, properties: map[string]interface{}{"x": 1}}})
	require.Equal(t, map[string]interface{}{"x": 1}, same.Properties)
}

// Statements of several clients hold one node at the same time, in rows, lists and
// results. The race detector watches the maps; nobody sees half a write.
func TestStatementsThatHoldOneNodeAtOnceShareNoMap(t *testing.T) {
	store, setup := newMergeRaceStore(t)
	for _, statement := range []string{"CREATE CONSTRAINT FOR (n:N) REQUIRE n.id IS UNIQUE", "CREATE (:N {id: 'n', x: 0, y: 0, c: 0})-[:R]->(:M)"} {
		_, err := setup.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	statements := []string{
		"UNWIND [1, 2, 3] AS i MATCH (n:N) WITH i, n, [n] AS ls SET n.x = n.x + 1, n.y = n.y + 1 RETURN n, properties(n), ls",
		"UNWIND [1, 2, 3] AS i MATCH p = (n:N)-[:R]->() SET n += {x: n.x + 1, y: n.y + 1} RETURN n, p",
		"UNWIND [1, 2] AS i MATCH (n:N) CALL db.create.setNodeVectorProperty(n, 'v', [i]) SET n.c = n.c + 1 RETURN n, n.v",
		"MERGE (n:N {id: 'n'}) ON MATCH SET n.c = n.c + 1 RETURN n, properties(n)",
		"MATCH (n:N) RETURN n, properties(n), collect(n)",
		"MATCH p = (n:N)-[:R]->() RETURN p, n, keys(n)",
	}
	var wait sync.WaitGroup
	failures := make(chan error, 256)
	client := func(statement string, exec *StorageExecutor) {
		wait.Go(func() {
			for range 15 {
				result, err := exec.Execute(context.Background(), statement, nil)
				if err != nil {
					if !errors.Is(err, storage.ErrConflict) {
						failures <- fmt.Errorf("%s: %w", statement, err)
					}
					continue
				}
				for _, row := range result.Rows {
					node, is := row[0].(*storage.Node)
					if !is {
						node = row[1].(*storage.Node)
					}
					if fmt.Sprint(node.Properties["x"]) != fmt.Sprint(node.Properties["y"]) {
						failures <- fmt.Errorf("%s shows half a write: %v", statement, node.Properties)
					}
				}
			}
		})
	}
	for _, statement := range statements {
		client(statement, NewStorageExecutor(store))
		client(statement, setup) // One executor serves several clients.
	}
	wait.Wait()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
}

// properties(n) is evaluated by the rows of the pipeline and by the registered function.
// Both take it from one place: in a statement that writes it is a value of its own, and
// a list in it stays what it was, whatever SET puts in its place.
func TestBothEvaluatorsOfPropertiesHandOutAValueOfItsOwn(t *testing.T) {
	_, exec := newMergeRaceStore(t)
	node := &storage.Node{ID: "n", Labels: []string{"N"}}
	link := &storage.Edge{ID: "r", Type: "R"}
	evaluators := map[string]func(ctx context.Context, name string) (any, error){
		"rows": func(ctx context.Context, name string) (any, error) {
			value, resolved, err := exec.evaluateRowValue(ctx, "properties("+name+")", map[string]any{"n": node, "r": link})
			require.True(t, resolved)
			return value, err
		},
		"registered function": func(ctx context.Context, name string) (any, error) {
			value, found, err := cypherfn.EvaluateFunction(ctx, "properties", []string{name}, cypherfn.Context{
				Nodes: map[string]*storage.Node{"n": node}, Rels: map[string]*storage.Edge{"r": link},
				Eval: func(text string) (any, error) { return nil, errors.New("evaluates " + text) },
			})
			require.True(t, found)
			return value, err
		},
	}
	for _, writes := range []bool{false, true} {
		for _, name := range []string{"n", "r"} {
			ctx := t.Context()
			if writes {
				ctx = withPipelineMutationSources(ctx)
			}
			handed := make(map[string]any)
			node.Properties = map[string]any{"x": int64(0), "ls": []any{int64(1), int64(2)}}
			link.Properties = map[string]any{"x": int64(0), "ls": []any{int64(1), int64(2)}}
			for evaluator, evaluate := range evaluators {
				value, err := evaluate(ctx, name)
				require.NoError(t, err)
				handed[evaluator] = value
			}
			nodes, links := map[string]*storage.Node{"n": node}, map[string]*storage.Edge{"r": link}
			for _, set := range []string{".x = 7", ".ls = [9]", ".ls = " + name + ".ls + 3", " += {ls: [4]}", " = {x: 8}"} {
				var err error
				if name == "n" {
					_, err = exec.applySetToNodeWithContext(ctx, node, name, readSetItems(name+set), nodes, links)
				} else {
					_, err = exec.applySetToRelationshipWithContext(ctx, link, name, readSetItems(name+set), nodes, links)
				}
				require.NoError(t, err, set)
				require.Equal(t, handed["rows"], handed["registered function"], "%s%s, writes %t", name, set, writes)
				if writes {
					require.Equal(t, map[string]any{"x": int64(0), "ls": []any{int64(1), int64(2)}}, handed["rows"], name+set)
				}
			}
		}
	}
}

// The other forms that show properties build a value anew. None sees a later SET, also
// not in a list.
func TestListInAValueMadeBeforeAWriteStays(t *testing.T) {
	for _, form := range []string{"properties(n)", "n{.*}", "n{.x, .ls}", "{x: n.x, ls: n.ls}", "properties([n][0])", "properties(head([n]))"} {
		for _, set := range []string{"n.ls = [9]", "n.ls = n.ls + 3", "n += {ls: [4], x: 7}", "n = {x: 8}"} {
			t.Run(form+", "+set, func(t *testing.T) {
				_, exec := newMergeRaceStore(t)
				_, err := exec.Execute(t.Context(), "CREATE (:N {x: 0, ls: [1, 2]})", nil)
				require.NoError(t, err)
				got, err := exec.Execute(t.Context(), "MATCH (n:N) WITH n, keys(n) AS names, "+form+" AS old SET "+set+" RETURN old.x, old.ls, size(names)", nil)
				require.NoError(t, err)
				require.Equal(t, "[[0 [1 2] 2]]", fmt.Sprint(got.Rows))
			})
		}
	}
}
