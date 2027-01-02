package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// What a transaction reads in a newer state than that of its snapshot, because it is
// reached from a node that it has locked or because the store writes behind, counts as
// it was read. A change since then refuses the write, one from before does not.
func TestNewerReadIsComparedWithWhatWasRead(t *testing.T) {
	type change func(properties map[string]any)
	set := func(name string, value any) change {
		return func(properties map[string]any) { properties[name] = value }
	}
	for _, tc := range []struct {
		name string
		// young: the entity is made after the transaction has begun.
		young         bool
		before, after change
		deleted       bool
		conflict      bool
	}{
		{name: "changed before", before: set("x", int64(1))},
		{name: "changed before, another property after", before: set("x", int64(1)), after: set("other", int64(1))},
		{name: "changed before and after", before: set("x", int64(1)), after: set("x", int64(2)), conflict: true},
		{name: "changed before and back after", before: set("x", int64(1)), after: set("x", int64(0)), conflict: true},
		{name: "taken away before", before: func(properties map[string]any) { delete(properties, "x") }},
		{name: "another property before, named after", before: set("other", int64(1)), after: set("x", int64(1)), conflict: true},
		{name: "changed before, deleted after", before: set("x", int64(1)), deleted: true, conflict: true},
		{name: "made before", young: true},
		{name: "made before, another property after", young: true, after: set("other", int64(1))},
		{name: "made before, changed after", young: true, after: set("x", int64(1)), conflict: true},
		{name: "made before, deleted after", young: true, deleted: true, conflict: true},
	} {
		for _, relationship := range []bool{false, true} {
			for _, writeBehind := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, relationship %t, write-behind %t", tc.name, relationship, writeBehind), func(t *testing.T) {
					ctx := context.Background()
					engine := newTestEngine(t)
					if writeBehind {
						engine = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
					}
					write := func(apply func(*BadgerTransaction) error) {
						peer := beginAdjacencyTransaction(t, engine, false)
						require.NoError(t, apply(peer))
						require.NoError(t, peer.Commit())
					}
					properties := map[string]any{"x": int64(0), "other": int64(0)}
					create := func(tx *BadgerTransaction) error {
						if _, err := tx.CreateNode(ctx, &Node{ID: "test:source", Properties: properties}); err != nil {
							return err
						}
						return tx.CreateEdge(ctx, &Edge{ID: "test:source", StartNode: "test:hub", EndNode: "test:source", Type: "R", Properties: properties})
					}
					update := func(by change) {
						properties = map[string]any{"x": properties["x"], "other": properties["other"]}
						by(properties)
						write(func(peer *BadgerTransaction) error {
							if relationship {
								return peer.UpdateEdge(ctx, EdgeUpdateRequest{After: &Edge{ID: "test:source", StartNode: "test:hub", EndNode: "test:source", Type: "R", Properties: properties}})
							}
							return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:source", Properties: properties}, Policy: ClientNodeEdits})
						})
					}
					write(func(seed *BadgerTransaction) error {
						_, err := seed.CreateNode(ctx, &Node{ID: "test:hub"})
						if err != nil || tc.young {
							return err
						}
						return create(seed)
					})
					tx := beginAdjacencyTransaction(t, engine, false)
					// The transaction has read, so its snapshot stays.
					_, err := tx.GetNode(ctx, "test:hub")
					require.NoError(t, err)
					if tc.young {
						write(create)
					} else {
						update(tc.before)
					}
					end := tx.BeginMutationReads(nil)
					nothing := WithMutationReadScope(ctx, &MutationReadScope{After: true})
					_, err = tx.LockNodeForWrite(ctx, "test:hub")
					require.NoError(t, err)
					named := WithMutationReadScope(ctx, &MutationReadScope{Names: &MutationReadNames{Properties: []string{"x"}}})
					scopes := [2]context.Context{nothing, named}
					if relationship {
						scopes = [2]context.Context{named, nothing}
					}
					edges, err := tx.ReadEdges(scopes[0], AdjacentEdgeRead{Direction: AdjacentOutgoing, Node: "test:hub"})
					require.NoError(t, err)
					require.Len(t, edges, 1)
					node, err := tx.GetNode(scopes[1], "test:source")
					require.NoError(t, err)
					read := node.Properties["x"]
					if relationship {
						read = edges[0].Properties["x"]
					}
					require.Equal(t, properties["x"], read, "the transaction reads the newer state")
					_, err = tx.CreateNode(ctx, &Node{ID: "test:target"})
					require.NoError(t, err)
					require.NoError(t, end(ctx))
					if tc.after != nil {
						update(tc.after)
					}
					if tc.deleted {
						write(func(peer *BadgerTransaction) error {
							if relationship {
								return peer.DeleteEdge(ctx, "test:source")
							}
							return peer.DeleteGraphNode(ctx, "test:source", CascadeEdges)
						})
					}
					if tc.conflict {
						require.ErrorIs(t, tx.Commit(), ErrConflict)
						return
					}
					require.NoError(t, tx.Commit())
				})
			}
		}
	}
}

// newerReadTest is a transaction that has begun when n has xs [0], x 0 and y 0, and what
// another client commits then.
func newerReadTest(t *testing.T) (tx *BadgerTransaction, set func(properties map[string]any)) {
	ctx := context.Background()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	image := func(properties map[string]any) *Node { return &Node{ID: "test:n", Properties: properties} }
	bufferedCreate(t, engine, image(map[string]any{"xs": []any{int64(0)}, "x": int64(0), "y": int64(0)}))
	tx = beginAdjacencyTransaction(t, engine, false)
	return tx, func(properties map[string]any) {
		bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
			return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: image(properties), Policy: ClientNodeEdits})
		})
	}
}

// What a caller does with the values that it was handed does not change what they are
// compared with, whatever they are made of.
func TestNewerReadKeepsItsOwnValues(t *testing.T) {
	ctx := context.Background()
	for name, value := range map[string]func(number int64) any{
		"numbers":       func(number int64) any { return []any{number} },
		"mixed":         func(number int64) any { return []any{number, "text"} },
		"list in a map": func(number int64) any { return map[string]any{"in": []any{number, "text"}} },
	} {
		for _, names := range []*MutationReadNames{{Properties: []string{"xs"}}, nil} {
			t.Run(fmt.Sprintf("%s, whole node %t", name, names == nil), func(t *testing.T) {
				tx, set := newerReadTest(t)
				set(map[string]any{"xs": value(1)})
				end := tx.BeginMutationReads(nil)
				node, err := tx.GetNode(WithMutationReadScope(ctx, &MutationReadScope{Names: names}), "test:n")
				require.NoError(t, err)
				_, err = tx.CreateNode(ctx, &Node{ID: "test:target"})
				require.NoError(t, err)
				require.NoError(t, end(ctx))
				set(map[string]any{"xs": value(2)})
				// The caller makes of its copy what the other client has stored.
				held := node.Properties["xs"]
				if entries, ok := held.(map[string]any); ok {
					held = entries["in"]
				}
				switch list := held.(type) {
				case []int64:
					list[0] = 2
				case []any:
					list[0] = int64(2)
				default:
					require.Failf(t, "no list", "%T", held)
				}
				now, err := tx.engine.GetNode(ctx, "test:n")
				require.NoError(t, err)
				require.Equal(t, now.Properties["xs"], node.Properties["xs"])
				require.ErrorIs(t, tx.Commit(), ErrConflict)
			})
		}
	}
}

// A statement rests on the value that it was handed itself. That an earlier one of the
// transaction was handed another one counts when a write rests on that, too.
func TestNewerReadOfALaterStatement(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		first    string
		conflict bool
	}{{"y", false}, {"x", true}} {
		t.Run(tc.first, func(t *testing.T) {
			tx, set := newerReadTest(t)
			for index, name := range []string{tc.first, "x"} {
				set(map[string]any{"xs": []any{int64(0)}, "x": int64(index + 1), "y": int64(7)})
				end := tx.BeginMutationReads(nil)
				_, err := tx.GetNode(WithMutationReadScope(ctx, &MutationReadScope{Names: &MutationReadNames{Properties: []string{name}}}), "test:n")
				require.NoError(t, err)
				_, err = tx.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("test:target%d", index))})
				require.NoError(t, err)
				require.NoError(t, end(ctx))
			}
			if tc.conflict {
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				return
			}
			require.NoError(t, tx.Commit())
		})
	}
}

// A node that no statement that writes was handed has no room for the hand-out: every
// node of the cache would pay for it.
func TestNodeHasNoFieldForItsHandOut(t *testing.T) {
	node := &Node{ID: "test:n", runtime: &nodeRuntime{metadata: NodeRuntimeMetadata{Database: "test"}}}
	shared := node.runtime
	read := &nodeHandOut{MutationRead: MutationRead{key: mutationSourceKey{kind: bufferedNodeEntity, id: "test:n"}}}
	node.DeclareWhole()
	node.setHandOut(read)
	require.Same(t, &read.MutationRead, MutationReadOf(copyNode(node), nil), "copies share it")
	require.True(t, node.IsWhole(), "being handed out does not touch what the image has")
	require.Equal(t, "test", node.RuntimeMetadata().Database)
	require.Nil(t, shared.handed, "another image keeps its record")
	node.setHandOut(nil)
	require.Nil(t, node.handOut())
	require.True(t, node.IsWhole())
	require.Equal(t, "test", node.RuntimeMetadata().Database)
}
