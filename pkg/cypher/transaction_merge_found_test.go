package cypher

import (
	"strconv"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// mergeThatFinds is a MERGE that creates nothing, because taken is still there.
type mergeThatFinds struct {
	name, write string
	// after marks what depends on it in another way too, a write to it or a value
	// read of it: that can refuse the COMMIT on its own.
	after bool
}

var mergesThatFindANode = []mergeThatFinds{
	{"named", "MERGE (p:OvT {id:'t'})", false},
	{"without a name", "MERGE (:OvT {id:'t'})", false},
	{"two labels", "MERGE (p:OvT:Tagged {id:'t'})", false},
	{"ON CREATE SET", "MERGE (p:OvT {id:'t'}) ON CREATE SET p.copy = 1", false},
	{"RETURN", "MERGE (p:OvT {id:'t'}) RETURN p.id", false},
	{"path", "MERGE way = (p:OvT {id:'t'}) RETURN length(way)", false},
	{"FOREACH", "FOREACH (id IN ['t', 'new'] | MERGE (p:OvT {id:id}))", false},
	{"CALL", "CALL { MERGE (p:OvT {id:'t'}) RETURN p.id AS id } RETURN id", false},
	{"CALL without rows", "MATCH (k:OvK {id:'n'}) CALL (k) { MERGE (p:OvT {id:'t'}) ON CREATE SET p.copy = 1 } RETURN k.id", false},
	{"UNWIND", "UNWIND ['new', 't', 'u'] AS id MERGE (p:OvT {id:id})", false},
	{"UNWIND of rows", "UNWIND [{id:'t'}, {id:'new'}] AS row MERGE (p:OvT {id:row.id}) ON CREATE SET p.copy = 1 RETURN count(p) AS c", false},
	{"key read of the node", "MATCH (k:OvT {id:'t'}) WITH k.id AS id MERGE (p:OvT {id:id})", true},
	{"found by another key", "MERGE (p:OvT {copy:-1, id:'t'})", false},
	{"ON MATCH SET", "MERGE (p:OvT {id:'t'}) ON MATCH SET p.turn = 1", true},
	{"SET", "MERGE (p:OvT {id:'t'}) SET p.turn = 1", true},
	{"UNWIND, SET", "UNWIND [{id:'t', v:1}] AS row MERGE (p:OvT {id:row.id}) SET p.turn = row.v", true},
	{"relationship to it", "MATCH (k:OvK {id:'n'}) MERGE (p:OvT {id:'t'}) MERGE (k)-[:NEW]->(p)", true},
	{"node beside it", "MERGE (p:OvT {id:'t'}) CREATE (:OvC {copy:0})", true},
}

var mergesThatFindARelationship = []mergeThatFinds{
	{"named", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (m)-[r:HAS]->(k)", false},
	{"without a name", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (m)-[:HAS]->(k)", false},
	{"with a key", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (m)-[:HAS {x:0}]->(k)", false},
	{"from its end", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (k)<-[r:HAS {x:0}]-(m)", false},
	{"without a direction", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (k)-[:HAS {x:0}]-(m)", false},
	{"ON CREATE SET", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (m)-[r:HAS {x:0}]->(k) ON CREATE SET r.turn = 1", false},
	{"RETURN", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (m)-[r:HAS {x:0}]->(k) RETURN r.x", false},
	{"path", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE way = (m)-[:HAS {x:0}]->(k) RETURN length(way)", false},
	{"FOREACH", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) FOREACH (x IN [0] | MERGE (m)-[:HAS {x:x}]->(k))", false},
	{"CALL", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) CALL (m, k) { MERGE (m)-[r:HAS {x:0}]->(k) RETURN r.x AS x } RETURN x", false},
	{"UNWIND", "UNWIND [{id:'n', x:0}] AS row MATCH (m:OvM {id:row.id}) MATCH (k:OvK {id:row.id}) MERGE (m)-[r:HAS {x:row.x}]->(k)", false},
	{"new end", "MATCH (m:OvM {id:'n'}) MERGE (m)-[:HAS {x:0}]->(:OvK {id:'n'})", false},
	{"both ends new", "MERGE (:OvM {id:'n'})-[r:HAS {x:0}]->(k:OvK {id:'n'})", false},
	{"end like its start", "MERGE (m:OvM {id:'n'})-[:HAS {x:0}]->(:OvK {id:m.id})", false},
	{"two relationships", "MATCH (n:OvN {id:'n'}) MERGE (n)<-[:OF]-(:OvM {id:'n'})-[:HAS {x:0}]->(:OvK {id:'n'})", false},
	{"ON MATCH SET", "MATCH (m:OvM {id:'n'}), (k:OvK {id:'n'}) MERGE (m)-[r:HAS {x:0}]->(k) ON MATCH SET r.turn = 1", true},
	{"path, ON MATCH SET", "MERGE (:OvM {id:'n'})-[r:HAS {x:0}]->(k:OvK {id:'n'}) ON MATCH SET k.turn = 1", true},
	{"UNWIND, SET", "UNWIND [{id:'n', x:0}] AS row MATCH (m:OvM {id:row.id}) MATCH (k:OvK {id:row.id}) MERGE (m)-[r:HAS {x:row.x}]->(k) SET r.turn = row.x", true},
}

// A MERGE creates nothing because of what it finds. When another client has taken
// that away before, by deleting it or by changing what the pattern names, the
// statement does what it does alone or it is refused. When that happens after the
// MERGE, nothing is wrong: the result is that of the transaction first and the
// other client then. Any other change of what it found refuses nothing.
func TestMergeRestsOnWhatItFoundBeingThere(t *testing.T) {
	const constraint = "CREATE CONSTRAINT FOR (t:OvT) REQUIRE t.id IS UNIQUE"
	for _, group := range []struct {
		name, seed   string
		forms        []mergeThatFinds
		taken, other []string
	}{
		{"node", "", mergesThatFindANode,
			[]string{"MATCH (p:OvT {id:'t'}) DETACH DELETE p", "MATCH (p:OvT {id:'t'}) SET p.id = 'gone'", "MATCH (p:OvT {id:'t'}) REMOVE p:OvT"},
			[]string{"MATCH (p:OvT {id:'t'}) SET p.seen = 1, p:More", "MATCH (p:OvT {id:'t'}) CREATE (p)-[:SEEN]->(:OvC)"}},
		{"node with a constraint", constraint, mergesThatFindANode,
			[]string{"MATCH (p:OvT {id:'t'}) DETACH DELETE p", "MATCH (p:OvT {id:'t'}) SET p.id = 'gone'", "MATCH (p:OvT {id:'t'}) REMOVE p:OvT"},
			[]string{"MATCH (p:OvT {id:'t'}) SET p.seen = 1, p:More"}},
		{"relationship", "", mergesThatFindARelationship,
			[]string{"MATCH (:OvM {id:'n'})-[r:HAS]->() DELETE r"},
			[]string{"MATCH (m:OvM {id:'n'})-[r:HAS]->(k) SET r.seen = 1, m.seen = 1, k.seen = 1"}},
	} {
		for mode, name := range []string{"default", "write-behind"} {
			t.Run(group.name+", "+name, func(t *testing.T) {
				stores, alone := newOldValueStores(t, mode == 1), newOldValueStores(t, false)
				for _, form := range group.forms {
					for _, change := range group.taken {
						t.Run(form.name+", before, "+change, func(t *testing.T) {
							runBesideAPeer(t, stores, form.write, oldValueMoment{seed: group.seed, before: change}).requireAsAlone(t, alone, form.write)
						})
						t.Run(form.name+", after, "+change, func(t *testing.T) {
							outcome := runBesideAPeer(t, stores, form.write, oldValueMoment{seed: group.seed, after: change})
							if form.after && outcome.err != nil {
								require.ErrorIs(t, outcome.err, storage.ErrConflict)
								return
							}
							require.NoError(t, outcome.err)
							order := append([]string{form.write}, outcome.applied...)
							if group.seed != "" {
								order[0], order[1] = group.seed, form.write
							}
							_, first := alone.next(t)
							for _, statement := range order {
								_, err := first.Execute(t.Context(), statement, nil)
								require.NoError(t, err)
							}
							state, err := first.Execute(t.Context(), oldValueState, nil)
							require.NoError(t, err)
							require.Equal(t, state.Rows, outcome.after)
						})
					}
					for index, change := range group.other {
						t.Run(form.name+", other change "+strconv.Itoa(index), func(t *testing.T) {
							for _, moment := range []oldValueMoment{{seed: group.seed, before: change}, {seed: group.seed, after: change}} {
								require.NoError(t, runBesideAPeer(t, stores, form.write, moment).err)
							}
						})
					}
				}
			})
		}
	}
}

// What the transaction made itself, what another client made since BEGIN and what
// was taken away and given back are all there: a MERGE that finds them stands.
func TestMergeThatFindsWhatIsThereIsAccepted(t *testing.T) {
	const pair = "MATCH (m:OvM {id:'n'}), (t:OvT {id:'t'}) "
	for _, tc := range []struct{ name, own, peer, merge, count string }{
		{"own node", "CREATE (:OvT {id:'own'})", "MATCH (k:OvK) SET k.seen = 1", "MERGE (p:OvT {id:'own'})", "MATCH (p:OvT {id:'own'}) RETURN count(p)"},
		{"own node with its key by SET", "MATCH (p:OvT {id:'u'}) SET p.id = 'own'", "MATCH (k:OvK) SET k.seen = 1", "MERGE (p:OvT {id:'own'})", "MATCH (p:OvT {id:'own'}) RETURN count(p)"},
		{"own relationship", pair + "CREATE (m)-[:MINE]->(t)", "MATCH (k:OvK) SET k.seen = 1", pair + "MERGE (m)-[:MINE]->(t)", "MATCH ()-[r:MINE]->() RETURN count(r)"},
		{"own path", pair + "CREATE (m)-[:MINE]->(:OvC {copy:1})", "MATCH (k:OvK) SET k.seen = 1", "MERGE (:OvM {id:'n'})-[:MINE]->(:OvC {copy:1})", "MATCH ()-[r:MINE]->() RETURN count(r)"},
		{"another client's node", "RETURN 1 AS one", "CREATE (:OvT {id:'new'})", "MERGE (p:OvT {id:'new'}) RETURN p.id", "MATCH (p:OvT {id:'new'}) RETURN count(p)"},
		{"key given back", "MATCH (k:OvK) RETURN k.id", "MATCH (p:OvT {id:'t'}) SET p.id = 'away' WITH p SET p.id = 't'", "MERGE (p:OvT {id:'t'})", "MATCH (p:OvT {id:'t'}) RETURN count(p)"},
		{"relationship made again", "MATCH (k:OvK) RETURN k.id", "MATCH (m:OvM)-[r:LINK]->(t) DELETE r WITH m, t MERGE (m)-[:LINK]->(t)", pair + "MERGE (m)-[:LINK]->(t)", "MATCH ()-[r:LINK]->() RETURN count(r)"},
	} {
		for mode, name := range []string{"default", "write-behind"} {
			t.Run(tc.name+", "+name, func(t *testing.T) {
				store, setup := newOldValueStores(t, mode == 1).next(t)
				for _, statement := range []string{"CREATE CONSTRAINT FOR (t:OvT) REQUIRE t.id IS UNIQUE", pair + "MERGE (m)-[:LINK]->(t)"} {
					_, err := setup.Execute(t.Context(), statement, nil)
					require.NoError(t, err)
				}
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				for _, step := range []struct {
					by        *StorageExecutor
					statement string
				}{{writer, tc.own}, {setup, tc.peer}, {writer, tc.merge}, {writer, "COMMIT"}} {
					_, err := step.by.Execute(t.Context(), step.statement, nil)
					require.NoError(t, err, step.statement)
				}
				result, err := setup.Execute(t.Context(), tc.count, nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{int64(1)}}, result.Rows)
			})
		}
	}
}

// One MERGE over many keys, some of them there and some new, beside a client that
// changes the nodes, takes one away or makes one of the new ones: there is one node
// for every key afterwards, or the statement is refused, and a change of what the
// pattern does not name refuses it never.
func TestMergeOfManyKeysMakesEachOfThemOnce(t *testing.T) {
	const merge = "UNWIND range(1, 200) AS id MERGE (p:Key {id:id}) ON CREATE SET p.made = 1"
	for _, tc := range []struct {
		name, change           string
		accepted, onConstraint bool
	}{
		{"changed", "MATCH (p:Key) SET p.seen = 1, p:More", true, false},
		{"one deleted", "MATCH (p:Key {id:7}) DETACH DELETE p", false, false},
		{"one with another key", "MATCH (p:Key {id:7}) SET p.id = -7", false, false},
		{"one without its label", "MATCH (p:Key {id:7}) REMOVE p:Key", false, false},
		{"one more created", "CREATE (:Key {id:150})", false, true},
		{"one with a new key", "MATCH (p:Key {id:0}) SET p.id = 150", false, true},
	} {
		for _, constraint := range []bool{false, true} {
			if tc.onConstraint && !constraint {
				continue // Without it a node made after BEGIN is not seen, and made again.
			}
			for mode, name := range []string{"default", "write-behind"} {
				t.Run(tc.name+", "+name+", constraint "+strconv.FormatBool(constraint), func(t *testing.T) {
					store, setup := newOldValueStores(t, mode == 1).next(t)
					run := func(by *StorageExecutor, statement string) error {
						_, err := by.Execute(t.Context(), statement, nil)
						return err
					}
					if constraint {
						require.NoError(t, run(setup, "CREATE CONSTRAINT FOR (p:Key) REQUIRE p.id IS UNIQUE"))
					}
					require.NoError(t, run(setup, "UNWIND range(0, 100) AS id CREATE (:Key {id:id})"))
					writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
					require.NoError(t, run(writer, "MATCH (k:OvK) RETURN k.id"))
					require.NoError(t, run(setup, tc.change))
					err := run(writer, merge)
					if err == nil {
						err = run(writer, "COMMIT")
					}
					if tc.accepted {
						require.NoError(t, err)
					}
					if err != nil {
						require.ErrorIs(t, err, storage.ErrConflict)
						_ = run(writer, "ROLLBACK")
						require.NoError(t, run(setup, merge))
					}
					result, err := setup.Execute(t.Context(), "MATCH (p:Key) WHERE p.id > 0 RETURN count(p), count(DISTINCT p.id)", nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{int64(200), int64(200)}}, result.Rows)
				})
			}
		}
	}
}
