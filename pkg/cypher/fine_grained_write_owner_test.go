package cypher

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// rightsContext is ctx for a user with every right on the graph, less what hidden
// denies, through the view for fine-grained rights.
func rightsContext(t *testing.T, ctx context.Context, hidden ...auth.FineGrainedEntitlement) context.Context {
	t.Helper()
	definitions := hidden
	for index, action := range auth.GraphFineGrainedActions() {
		scope := auth.FineGrainedScope{Kind: action.ResourceKind}
		if action.ResourceKind == auth.FineGrainedDatabase {
			scope.DatabaseID = "db"
		}
		definitions = append(definitions, auth.FineGrainedEntitlement{ID: fmt.Sprint("right-", index), Action: action.ID, Scope: scope})
	}
	var ids []string
	for _, definition := range definitions {
		ids = append(ids, definition.ID)
	}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{Definitions: definitions, Assignments: map[string][]string{"user": ids}})
	require.NoError(t, err)
	return auth.WithFineGrainedRequest(ctx, &auth.FineGrainedRequest{Access: policy.ForRoles([]string{"user"}), DatabaseID: func(string) string { return "db" }})
}

// newRightsStore knows the labels and property names of the tests: a right of its own
// lets a user make new ones, and none of them has it.
func newRightsStore(t *testing.T) (storage.Engine, *StorageExecutor) {
	t.Helper()
	store, setup := newMergeRaceStore(t)
	for _, statement := range []string{"CREATE (:Known:N:M:C:T {id: 'known', x: 0, y: 0, k: 0, v: 0, c: 0, turn: 0, seen: 0, copy: 0, secret: 0})", "MATCH (n:Known) DELETE n"} {
		_, err := setup.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	return store, setup
}

// A user with fine-grained rights writes under the same rules as any other: what a
// statement has read counts at the commit, a second writer waits, and a statement keeps
// all its own writes (N152-1039, N152-1111).
func TestFineGrainedUserWritesUnderTheSameRules(t *testing.T) {
	const state = "OPTIONAL MATCH (c:C) WITH collect(c.copy) AS copies OPTIONAL MATCH (n:N) RETURN copies, n.x, n.y, n.turn, n.seen"
	for _, form := range []struct {
		name, write, change string
		refused             bool
		left                string
	}{
		{"old value copied", "MATCH (n:N {id: 'n'}) CREATE (:C {copy: n.x})", "MATCH (n:N) SET n.x = 1", true, "[[[] 1 <nil> <nil> <nil>]]"},
		{"old condition", "MATCH (n:N {x: 0}) CREATE (:C {copy: 0})", "MATCH (n:N) SET n.x = 1", false, "[[[] 1 <nil> <nil> <nil>]]"},
		{"count", "MATCH (n:N) WITH count(n) AS c CREATE (:C {copy: c})", "MATCH (n:N) DETACH DELETE n", true, "[[[] <nil> <nil> <nil> <nil>]]"},
		{"counter", "MATCH (n:N {id: 'n'}) SET n.x = n.x + 1", "MATCH (n:N) SET n.x = 1", false, "[[[] 2 <nil> <nil> <nil>]]"},
		{"something else changed", "MATCH (n:N {id: 'n'}) SET n.y = 1", "MATCH (n:N) SET n.seen = 1", false, "[[[] 0 1 <nil> 1]]"},
		{"something else changed, copied", "MATCH (n:N {id: 'n'}) CREATE (:C {copy: n.x})", "MATCH (n:N) SET n.seen = 1", false, "[[[0] 0 <nil> <nil> 1]]"},
		{"two names", "MATCH (a:N {id: 'n'}) MATCH (b:N {id: 'n'}) SET a.turn = 1, b.y = 1", "", false, "[[[] 0 1 1 <nil>]]"},
		{"two names, one of them the properties", "MATCH (a:N {id: 'n'}) MATCH (b:N {id: 'n'}) SET a += {turn: 1}, b.y = 1, a.seen = b.y", "", false, "[[[] 0 1 1 1]]"},
		{"list in two rows", "UNWIND [1, 2] AS i MATCH (n:N {id: 'n'}) WITH collect(n) AS ns UNWIND ns AS one SET one.x = one.x + 1", "", false, "[[[] 2 <nil> <nil> <nil>]]"},
	} {
		for _, late := range []bool{false, true} {
			if late && !form.refused {
				continue // The other client would have to wait.
			}
			t.Run(fmt.Sprintf("%s, after the statement %t", form.name, late), func(t *testing.T) {
				var results []string
				for _, scoped := range []bool{false, true} {
					ctx := t.Context()
					if scoped {
						ctx = rightsContext(t, ctx)
					}
					store, setup := newRightsStore(t)
					run := func(exec *StorageExecutor, ctx context.Context, statement string) [][]any {
						result, err := exec.Execute(ctx, statement, nil)
						require.NoError(t, err, statement)
						return result.Rows
					}
					run(setup, t.Context(), "CREATE (:N {id: 'n', x: 0}), (:M {id: 'm'})")
					writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
					run(writer, ctx, "MATCH (m:M) RETURN m.id")
					if form.change != "" && !late {
						run(setup, t.Context(), form.change)
					}
					_, err := writer.Execute(ctx, form.write, nil)
					if late {
						require.NoError(t, err)
						run(setup, t.Context(), form.change)
					}
					if err == nil {
						_, err = writer.Execute(ctx, "COMMIT", nil)
					}
					if err != nil {
						require.ErrorIs(t, err, storage.ErrConflict)
					}
					results = append(results, fmt.Sprint(errors.Is(err, storage.ErrConflict), run(setup, t.Context(), state)))
				}
				require.Equal(t, results[0], results[1], "without and with the view")
				if form.refused {
					require.Equal(t, "true"+form.left, results[1][:4]+results[1][5:])
				} else if form.name != "old condition" {
					require.Equal(t, "false"+form.left, results[1][:5]+results[1][6:])
				}
			})
		}
	}
}

// Two names of one relationship are stored once, as those of a node are.
func TestFineGrainedUserSetsOneRelationshipUnderTwoNames(t *testing.T) {
	ctx := rightsContext(t, t.Context())
	store, setup := newRightsStore(t)
	_, err := setup.Execute(t.Context(), "CREATE (:N {id: 'n'})-[:R {x: 0, y: 0}]->(:M {id: 'm'})", nil)
	require.NoError(t, err)
	_, err = NewStorageExecutor(store).Execute(ctx, "MATCH (:N)-[a:R]->() MATCH (:N)-[b:R]->() SET a.x = 1, b.y = 2", nil)
	require.NoError(t, err)
	got, err := setup.Execute(t.Context(), "MATCH ()-[r:R]->() RETURN r.x, r.y", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1), int64(2)}}, got.Rows)
}

// A transaction finds by a key what it has written itself, and nothing that another
// client has committed since BEGIN, with the view as without it.
func TestFineGrainedUserFindsOwnWritesByTheirKey(t *testing.T) {
	for _, form := range []struct {
		name, change, write, read string
		found                     int64
	}{
		{"own new node", "", "CREATE (:T {k: 5, v: 0})", "MATCH (n:T {k: 5, v: 0}) RETURN count(n)", 1},
		{"own new node, written again", "", "CREATE (:T {k: 5, v: 0})", "MATCH (n:T {k: 5, v: 0}) SET n.v = 1 RETURN count(n)", 1},
		{"own new key", "", "MATCH (n:T {k: 1}) SET n.k = 7", "MATCH (n:T {k: 7, v: 0}) RETURN count(n)", 1},
		{"own old key", "", "MATCH (n:T {k: 1}) SET n.k = 7", "MATCH (n:T {k: 1, v: 0}) RETURN count(n)", 0},
		{"own new node in a range", "", "CREATE (:T {k: 5, v: 0})", "MATCH (n:T) WHERE n.k > 4 RETURN count(n)", 1},
		{"later node of another client", "CREATE (:T {k: 6, v: 0})", "", "MATCH (n:T {k: 6, v: 0}) RETURN count(n)", 0},
		{"later key of another client", "MATCH (n:T {k: 1}) SET n.k = 8", "", "MATCH (n:T {k: 1, v: 0}) RETURN count(n)", 1},
		{"hidden node", "", "", "MATCH (n:T {k: 3}) RETURN count(n)", 0},
	} {
		for _, index := range []string{"CREATE CONSTRAINT FOR (n:T) REQUIRE n.k IS UNIQUE", "CREATE INDEX FOR (n:T) ON (n.k)", "CREATE INDEX FOR (n:T) ON (n.k, n.v)"} {
			for _, scoped := range []bool{false, true} {
				if form.name == "hidden node" && !scoped {
					continue
				}
				t.Run(fmt.Sprintf("%s, %s, view %t", form.name, index[7:], scoped), func(t *testing.T) {
					ctx := t.Context()
					if scoped && form.name != "hidden node" {
						ctx = rightsContext(t, ctx)
					} else if scoped {
						// Who may not see all nodes of a label may not write its unique keys.
						ctx = rightsContext(t, ctx, auth.FineGrainedEntitlement{ID: "hidden", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Hidden"}}})
					}
					store, setup := newRightsStore(t)
					for _, statement := range []string{index, "CREATE (:T {k: 1, v: 0}), (:T {k: 2, v: 0}), (:T:Hidden {k: 3, v: 0}), (:M {id: 'm'})"} {
						_, err := setup.Execute(t.Context(), statement, nil)
						require.NoError(t, err)
					}
					writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
					_, err := writer.Execute(ctx, "MATCH (m:M) RETURN m.id", nil)
					require.NoError(t, err)
					if form.change != "" {
						_, err = setup.Execute(t.Context(), form.change, nil)
						require.NoError(t, err)
					}
					if form.write != "" {
						_, err = writer.Execute(ctx, form.write, nil)
						require.NoError(t, err)
					}
					got, err := writer.Execute(ctx, form.read, nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{form.found}}, got.Rows)
				})
			}
		}
	}
}

// Batches of a user with fine-grained rights are transactions of their own, and what
// was committed before one fails stays. What the user may not do is refused in them, too.
func TestFineGrainedUserCommitsBatches(t *testing.T) {
	noNodes := auth.FineGrainedEntitlement{ID: "no-nodes", Action: "graph.node.create", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"T"}}}
	hidden := auth.FineGrainedEntitlement{ID: "hidden", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Hidden"}}}
	const create = "UNWIND range(1, 50) AS i CALL { WITH i CREATE (:T {k: CASE WHEN i = 45 THEN 0 ELSE i END}) } IN TRANSACTIONS OF 10 ROWS"
	const periodic = "CALL apoc.periodic.iterate('UNWIND range(1, 50) AS i RETURN i', 'CREATE (:T {k: CASE WHEN i = 45 THEN 0 ELSE i END})', {batchSize: 10}) YIELD failedBatches RETURN failedBatches"
	for _, tc := range []struct {
		name, statement string
		rights          []auth.FineGrainedEntitlement
		scoped, fails   bool
		stored          int64
	}{
		{"batches, no view", create, nil, false, true, 41},
		{"batches", create, nil, true, true, 41},
		{"batches, may not create", create, []auth.FineGrainedEntitlement{noNodes}, true, true, 1},
		{"batches beside a hidden node", "UNWIND range(1, 20) AS i CALL { WITH i MATCH (h:Hidden) CREATE (:T {k: i}) } IN TRANSACTIONS OF 10 ROWS", []auth.FineGrainedEntitlement{hidden}, true, false, 1},
		{"apoc.periodic.iterate, no view", periodic, nil, false, false, 41},
		{"apoc.periodic.iterate", periodic, nil, true, false, 41},
		{"apoc.periodic.iterate, may not create", periodic, []auth.FineGrainedEntitlement{noNodes}, true, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.scoped {
				ctx = rightsContext(t, ctx, tc.rights...)
			}
			store, setup := newRightsStore(t)
			for _, statement := range []string{"CREATE CONSTRAINT FOR (n:T) REQUIRE n.k IS UNIQUE", "CREATE (:T {k: 0}), (:Hidden)"} {
				_, err := setup.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
			}
			_, err := NewStorageExecutor(store).Execute(ctx, tc.statement, nil)
			if tc.fails {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			got, err := setup.Execute(t.Context(), "MATCH (n:T) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{tc.stored}}, got.Rows)
		})
	}
}

// The second of two writers waits for the first, whichever of them has the view, and
// both changes stay.
func TestFineGrainedUserAndAnotherWriterWaitForEachOther(t *testing.T) {
	for _, first := range []bool{false, true} {
		t.Run(fmt.Sprintf("the view writes first %t", first), func(t *testing.T) {
			contexts := []context.Context{t.Context(), rightsContext(t, t.Context())}
			if first {
				contexts[0], contexts[1] = contexts[1], contexts[0]
			}
			store, setup := newRightsStore(t)
			_, err := setup.Execute(t.Context(), "CREATE (:N {id: 'n', x: 0})", nil)
			require.NoError(t, err)
			holder := beginTransactionForStaleWriteTest(t, contexts[0], store, "holder")
			_, err = holder.Execute(contexts[0], "MATCH (n:N) SET n.x = n.x + 1", nil)
			require.NoError(t, err)
			waits, ended := make(chan struct{}, 64), make(chan error, 1)
			defer storage.SetUniqueKeyLockWaitHookForTesting(func() { waits <- struct{}{} })()
			go func() {
				_, err := NewStorageExecutor(store).Execute(contexts[1], "MATCH (n:N) SET n.x = n.x + 10", nil)
				ended <- err
			}()
			select {
			case <-waits:
			case err := <-ended:
				t.Fatalf("the second writer did not wait: %v", err)
			}
			_, err = holder.Execute(contexts[0], "COMMIT", nil)
			require.NoError(t, err)
			require.NoError(t, <-ended)
			got, err := setup.Execute(t.Context(), "MATCH (n:N) RETURN n.x", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(11)}}, got.Rows)
		})
	}
}

// Eight clients, every other one through the view, MERGE the same 20 new keys at once.
// None is refused, and each key has one node.
func TestFineGrainedUsersMergeOneKeyOnce(t *testing.T) {
	store, setup := newRightsStore(t)
	_, err := setup.Execute(t.Context(), "CREATE CONSTRAINT FOR (n:T) REQUIRE n.k IS UNIQUE", nil)
	require.NoError(t, err)
	scoped := rightsContext(t, t.Context())
	for key := range 20 {
		var wait sync.WaitGroup
		failures := make([]error, 8)
		for client := range failures {
			wait.Go(func() {
				ctx := t.Context()
				if client%2 == 0 {
					ctx = scoped
				}
				_, failures[client] = NewStorageExecutor(store).Execute(ctx, "MERGE (n:T {k: $k}) RETURN n.k", map[string]any{"k": int64(key)})
			})
		}
		wait.Wait()
		for client, err := range failures {
			require.NoError(t, err, "key %d, client %d", key, client)
		}
	}
	got, err := setup.Execute(t.Context(), "MATCH (n:T) RETURN count(n), count(DISTINCT n.k)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(20), int64(20)}}, got.Rows)
}

// A node that the user may not see is no part of what a write rests on, and no answer
// tells that it is there: neither a change of it, nor a lock or a key that it holds.
func TestFineGrainedUserLearnsNothingOfAHiddenNode(t *testing.T) {
	hidden := auth.FineGrainedEntitlement{ID: "hidden", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Hidden"}}}
	secret := auth.FineGrainedEntitlement{ID: "secret", Action: "graph.node.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"secret"}}}
	for _, tc := range []struct {
		name, write, change string
		accepted            bool
	}{
		{"count beside it", "MATCH (n:T) WITH count(n) AS c CREATE (:C {copy: c})", "MATCH (n:Hidden) SET n.v = 'changed'", true},
		{"count in a subquery beside it", "MATCH (m:M) SET m.c = COUNT { MATCH (n:T) WHERE n.v = 1 }", "MATCH (n:Hidden) DETACH DELETE n", true},
		{"its key is changed", "MERGE (n:T {k: 2}) SET n.v = 1", "MATCH (n:Hidden) SET n.v = 'changed'", false},
		{"it is deleted", "MATCH (n:T) SET n.v = 2", "MATCH (n:Hidden) DETACH DELETE n", true},
		{"a node becomes hidden", "MATCH (n:T {k: 1}) SET n.v = 2", "MATCH (n:T {k: 1}) SET n:Hidden, n.v = 'gone'", false},
		{"a secret property is changed", "MATCH (n:T {k: 1}) SET n.v = 2", "MATCH (n:T {k: 1}) SET n.secret = 'other'", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := rightsContext(t, t.Context(), hidden, secret)
			store, setup := newRightsStore(t)
			for _, statement := range []string{
				"CREATE CONSTRAINT FOR (n:T) REQUIRE n.k IS UNIQUE",
				"CREATE (:T {k: 1, v: 1, secret: 'word'}), (:T:Hidden {k: 2, v: 'treasure'}), (:M {id: 'm'})",
			} {
				_, err := setup.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
			}
			ids, err := setup.Execute(t.Context(), "MATCH (n:T) RETURN elementId(n)", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			_, err = writer.Execute(ctx, "MATCH (m:M) RETURN m.id", nil)
			require.NoError(t, err)
			_, err = setup.Execute(t.Context(), tc.change, nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, tc.write, nil)
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			if tc.accepted {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				for _, word := range []string{"treasure", "changed", "gone", "Hidden", "word"} {
					require.NotContains(t, err.Error(), word)
				}
				for _, row := range ids.Rows {
					id := row[0].(string)
					require.NotContains(t, err.Error(), id[len(id)-36:], "the text names a node that the user may not see")
				}
			}
			kept, err := setup.Execute(t.Context(), "MATCH (n:T {k: 1}) RETURN n.secret IS NULL", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{false}}, kept.Rows, "a write keeps what the user cannot see")
		})
	}
}

// The commit compares what the user was given. A change of a property that the user may
// not read refuses nothing, whichever way the statement read the entity, and so does not
// show; one of a property that the user can read does.
func TestFineGrainedUserIsComparedByWhatWasGiven(t *testing.T) {
	deny := func(id, action string, kind auth.FineGrainedResourceKind) auth.FineGrainedEntitlement {
		return auth.FineGrainedEntitlement{ID: id, Action: action, Deny: true, Scope: auth.FineGrainedScope{Kind: kind, Properties: []string{"secret"}}}
	}
	secrets := []auth.FineGrainedEntitlement{deny("node-secret", "graph.node.property.read", auth.FineGrainedNode), deny("edge-secret", "graph.relationship.property.read", auth.FineGrainedRelationship)}
	entities := []struct {
		name, read string
		writes     []string
	}{
		{"node", "MATCH (e:N) ", []string{
			"CREATE (:C {copy: e.x})", "CREATE (:C {copy: properties(e).x})", "CREATE (:C {copy: size(keys(e))})", "CREATE (:C {copy: e{.*}.x})",
			"WITH collect(e) AS es CREATE (:C {copy: properties(es[0]).x})", "MATCH (m:M) SET m += properties(e)", "CREATE (:C {copy: size(labels(e)), v: properties(e).x})",
			"CREATE (:C {copy: coalesce(e.secret, 0)})", "CREATE (:C {copy: size([key IN keys(e) WHERE e[key] IS NOT NULL])})"}},
		{"relationship", "MATCH (:N)-[e:R]->() ", []string{
			"CREATE (:C {copy: e.x})", "CREATE (:C {copy: properties(e).x})", "CREATE (:C {copy: size(keys(e))})", "MATCH (m:M) SET m += properties(e)"}},
	}
	for _, entity := range entities {
		for _, write := range entity.writes {
			whole := !strings.Contains(write, "e.x}") && !strings.Contains(write, "e.secret")
			for _, change := range []struct {
				name, set string
				refused   bool
			}{
				{"hidden value", "SET e.secret = 7", false},
				{"hidden value removed", "REMOVE e.secret", false},
				{"visible value", "SET e.x = 7", !strings.Contains(write, "e.secret")},
				{"visible value added", "SET e.y = 7", whole},
				{"both", "SET e.secret = 7, e.x = 7", !strings.Contains(write, "e.secret")},
			} {
				for _, moment := range []string{"before the statement", "after it", "between two statements"} {
					t.Run(fmt.Sprintf("%s, %s, %s, %s", entity.name, write, change.name, moment), func(t *testing.T) {
						ctx := rightsContext(t, t.Context(), secrets...)
						store, setup := newRightsStore(t)
						run := func(exec *StorageExecutor, ctx context.Context, statement string) {
							_, err := exec.Execute(ctx, statement, nil)
							require.NoError(t, err, statement)
						}
						run(setup, t.Context(), "CREATE (:N {id: 'n', x: 0, secret: 0})-[:R {x: 0, secret: 0}]->(:M {id: 'm'})")
						writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
						run(writer, ctx, "MATCH (m:M) RETURN m.id")
						if moment == "between two statements" {
							run(writer, ctx, entity.read+write)
						}
						if moment != "after it" {
							run(setup, t.Context(), entity.read+change.set)
						}
						run(writer, ctx, entity.read+write)
						if moment == "after it" {
							run(setup, t.Context(), entity.read+change.set)
						}
						_, err := writer.Execute(ctx, "COMMIT", nil)
						if change.refused {
							require.ErrorIs(t, err, storage.ErrConflict)
						} else {
							require.NoError(t, err)
						}
					})
				}
			}
		}
	}
}

// What the user was given is decided when it is read. In write-behind mode a transaction
// reads what others have committed since: a property that the rights show only there
// counts, although they hide it at BEGIN and at the commit. One that they hid when it was
// read does not, whatever they show later.
func TestRightsCountAsTheyWereWhenItWasRead(t *testing.T) {
	deny := func(id, property string, when *auth.FineGrainedPredicate) auth.FineGrainedEntitlement {
		return auth.FineGrainedEntitlement{ID: id, Action: "graph.node.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{property}, Predicate: when}}
	}
	for _, tc := range []struct {
		name, read, there, back string
		copied                  any
		refused                 bool
	}{
		{"shown when it was read", "n.x", "SET n.x = 7, n.secret = 1", "SET n.x = 0, n.secret = 0", int64(7), true},
		{"shown, the node as a whole", "properties(n).x", "SET n.x = 7, n.secret = 1", "SET n.x = 0, n.secret = 0", int64(7), true},
		{"shown when it was read, hidden again with the same value", "n.x", "SET n.secret = 1", "SET n.secret = 0", int64(0), false},
		{"hidden when it was read, shown later with another value", "n.x", "SET n.secret = 0", "SET n.x = 7, n.secret = 1", nil, false},
		{"hidden in every state", "n.x", "SET n.x = 7", "SET n.x = 0", nil, false},
		{"hidden in every state, the node as a whole", "size(keys(n))", "SET n.x = 7", "SET n.x = 0", int64(0), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, setup := openHiddenRelationshipStorage(t, true)
			run := func(exec *StorageExecutor, ctx context.Context, statement string) [][]any {
				result, err := exec.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
				return result.Rows
			}
			run(setup, t.Context(), "CREATE (:N {x: 0, secret: 0}), (:Other {v: 0}), (:C {copy: 0})")
			run(setup, t.Context(), "MATCH (c:C) DELETE c")
			require.NoError(t, base.FlushWriteBehind(t.Context()))
			ctx := rightsContext(t, t.Context(), deny("secret", "secret", nil), deny("x", "x", &auth.FineGrainedPredicate{Property: "secret", Operator: "=", Value: int64(0)}))
			writer := beginTransactionForStaleWriteTest(t, ctx, storage.NewNamespacedEngine(base, "nornic"), "writer")
			run(writer, ctx, "MATCH (o:Other) RETURN o.v")
			run(setup, t.Context(), "MATCH (n:N) "+tc.there)
			require.Equal(t, [][]any{{tc.copied}}, run(writer, ctx, "MATCH (n:N) WITH n, "+tc.read+" AS value CREATE (:C {copy: value}) RETURN value"))
			run(setup, t.Context(), "MATCH (n:N) "+tc.back)
			_, err := writer.Execute(ctx, "COMMIT", nil)
			if tc.refused {
				require.ErrorIs(t, err, storage.ErrConflict)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// That a node has no property is something that the user was given, or not: also when
// the rights turn in the moment in which another client adds the property.
func TestRightsToAPropertyThatWasNotThereCountAsWhenItWasRead(t *testing.T) {
	hidden := auth.FineGrainedEntitlement{ID: "x", Action: "graph.node.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"x"}, Predicate: &auth.FineGrainedPredicate{Property: "secret", Operator: "=", Value: int64(0)}}}
	for _, tc := range []struct {
		name         string
		before, then int
		refused      bool
	}{
		{"given, hidden when it appears", 1, 0, true},
		{"given, given when it appears", 1, 1, true},
		{"hidden, given when it appears", 0, 1, false},
		{"hidden, hidden when it appears", 0, 0, false},
	} {
		for _, late := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, after the statement %t", tc.name, late), func(t *testing.T) {
				ctx := rightsContext(t, t.Context(), hidden)
				store, setup := newRightsStore(t)
				run := func(exec *StorageExecutor, ctx context.Context, statement string) [][]any {
					result, err := exec.Execute(ctx, statement, nil)
					require.NoError(t, err, statement)
					return result.Rows
				}
				run(setup, t.Context(), fmt.Sprintf("CREATE (:N {secret: %d}), (:M {id: 'm'})", tc.before))
				writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
				run(writer, ctx, "MATCH (m:M) RETURN m.id")
				change := fmt.Sprintf("MATCH (n:N) SET n.x = 7, n.secret = %d", tc.then)
				if !late {
					run(setup, t.Context(), change)
				}
				require.Equal(t, [][]any{{int64(-1)}}, run(writer, ctx, "MATCH (n:N) WITH n, coalesce(n.x, -1) AS value CREATE (:C {copy: value}) RETURN value"))
				if late {
					run(setup, t.Context(), change)
				}
				_, err := writer.Execute(ctx, "COMMIT", nil)
				if tc.refused {
					require.ErrorIs(t, err, storage.ErrConflict)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}
