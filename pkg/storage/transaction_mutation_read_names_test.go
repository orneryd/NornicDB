package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	testfixture "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// The commit compares the named properties and labels of a source that a peer
// changed, and nothing else of it.
func TestMutationReadNamesDecideWhichPeerChangeConflicts(t *testing.T) {
	list := func(values ...any) []any { return values }
	source := func(change func(*Node)) *Node {
		node := &Node{ID: "test:source", Labels: []string{"Doc", "Free"}, Properties: map[string]any{
			"x": int64(0), "seen": int64(0), "text": "a", "ratio": 0.5, "open": true, "list": list("a", int64(1)),
		}}
		if change != nil {
			change(node)
		}
		return node
	}
	seen := func(node *Node) { node.Properties["seen"] = int64(1) }
	for _, tc := range []struct {
		name     string
		reads    *MutationReadNames
		change   func(*Node)
		conflict bool
	}{
		{"named property", &MutationReadNames{Properties: []string{"x"}}, func(node *Node) { node.Properties["x"] = int64(1) }, true},
		{"named property removed", &MutationReadNames{Properties: []string{"x"}}, func(node *Node) { delete(node.Properties, "x") }, true},
		{"named property that did not exist", &MutationReadNames{Properties: []string{"new"}}, func(node *Node) { node.Properties["new"] = int64(1) }, true},
		{"named list", &MutationReadNames{Properties: []string{"list"}}, func(node *Node) { node.Properties["list"] = list("a", int64(2)) }, true},
		{"another property", &MutationReadNames{Properties: []string{"list", "missing", "open", "ratio", "text", "x"}}, seen, false},
		{"only its presence", &MutationReadNames{}, seen, false},
		{"whole node", nil, seen, true},
		{"named label", &MutationReadNames{Labels: []string{"Free"}}, func(node *Node) { node.Labels = []string{"Doc"} }, true},
		{"another label", &MutationReadNames{Labels: []string{"Free"}}, func(node *Node) { node.Labels = []string{"Free", "New"} }, false},
		{"every label", &MutationReadNames{AllLabels: true}, func(node *Node) { node.Labels = []string{"Doc", "New"} }, true},
		{"every label, property changed", &MutationReadNames{AllLabels: true}, seen, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newTestEngine(t)
			ctx := t.Context()
			_, err := engine.CreateNode(ctx, source(nil))
			require.NoError(t, err)
			tx := beginAdjacencyTransaction(t, engine, false)
			require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", tc.reads))
			_, err = tx.CreateNode(ctx, &Node{ID: "test:target"})
			require.NoError(t, err)
			peer := beginAdjacencyTransaction(t, engine, false)
			require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: source(tc.change), Policy: ClientNodeEdits}))
			require.NoError(t, peer.Commit())
			if tc.conflict {
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				return
			}
			require.NoError(t, tx.Commit())
		})
	}
}

// What a statement found counts at the moment of the call: only what a peer took
// away of it before that refuses the commit, also of a transaction that wrote
// nothing.
func TestFoundSourceIsComparedWhenItIsRecorded(t *testing.T) {
	for _, tc := range []struct {
		name           string
		change         func(ctx context.Context, peer *BadgerTransaction, node *Node, edge *Edge) error
		noNode, noEdge bool
	}{
		{name: "nothing", change: func(context.Context, *BadgerTransaction, *Node, *Edge) error { return nil }},
		{name: "deleted", noNode: true, noEdge: true, change: func(ctx context.Context, peer *BadgerTransaction, _ *Node, _ *Edge) error {
			return peer.DeleteGraphNode(ctx, "test:source", CascadeEdges)
		}},
		{name: "named property", noNode: true, noEdge: true, change: func(ctx context.Context, peer *BadgerTransaction, node *Node, edge *Edge) error {
			node.Properties["x"], edge.Properties["x"] = int64(1), int64(1)
			if err := peer.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}); err != nil {
				return err
			}
			return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
		}},
		{name: "named label", noNode: true, change: func(ctx context.Context, peer *BadgerTransaction, node *Node, _ *Edge) error {
			node.Labels = []string{"New"}
			return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
		}},
		{name: "another property", change: func(ctx context.Context, peer *BadgerTransaction, node *Node, edge *Edge) error {
			node.Properties["seen"], edge.Properties["seen"] = int64(1), int64(1)
			if err := peer.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}); err != nil {
				return err
			}
			return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
		}},
	} {
		for _, late := range []bool{false, true} {
			for _, edge := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, late %t, relationship %t", tc.name, late, edge), func(t *testing.T) {
					engine := newTestEngine(t)
					ctx := t.Context()
					node := &Node{ID: "test:source", Labels: []string{"Doc"}, Properties: map[string]any{"x": int64(0), "seen": int64(0)}}
					relationship := &Edge{ID: "test:r", StartNode: "test:source", EndNode: "test:end", Type: "R", Properties: map[string]any{"x": int64(0), "seen": int64(0)}}
					seed := beginAdjacencyTransaction(t, engine, false)
					for _, created := range []*Node{node, {ID: "test:end"}} {
						_, err := seed.CreateNode(ctx, created)
						require.NoError(t, err)
					}
					require.NoError(t, seed.CreateEdge(ctx, relationship))
					require.NoError(t, seed.Commit())
					tx := beginAdjacencyTransaction(t, engine, false)
					found := func() {
						names := &MutationReadNames{Properties: []string{"x"}, Labels: []string{"Doc"}}
						settle := func([]*MutationReadScope, bool) MutationReadSplit { return MutationReadSplit{Decided: names} }
						end, reads := tx.BeginMutationReads(nil), WithMutationReadScope(ctx, &MutationReadScope{Names: names})
						if edge {
							_, err := tx.GetEdge(reads, "test:r")
							require.NoError(t, err)
							require.NoError(t, tx.SettleMutationRead(ctx, "", "test:r", settle))
						} else {
							_, err := tx.GetNode(reads, "test:source")
							require.NoError(t, err)
							require.NoError(t, tx.SettleMutationRead(ctx, "test:source", "", settle))
						}
						require.NoError(t, end(ctx))
					}
					if late {
						found()
						require.Empty(t, tx.mutationSources.entries)
					}
					peer := beginAdjacencyTransaction(t, engine, false)
					require.NoError(t, tc.change(ctx, peer, CopyNode(node), CopyEdge(relationship)))
					require.NoError(t, peer.Commit())
					if !late {
						found()
					}
					if gone := edge && tc.noEdge || !edge && tc.noNode; gone && !late {
						require.ErrorIs(t, tx.Commit(), ErrConflict)
						return
					}
					require.Empty(t, tx.mutationSources.entries)
					require.NoError(t, tx.Commit())
				})
			}
		}
	}
}

func TestMutationReadNamesOfARelationship(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reads    *MutationReadNames
		conflict bool
	}{
		{"named property", &MutationReadNames{Properties: []string{"seen"}}, true},
		{"another property", &MutationReadNames{Properties: []string{"x"}}, false},
		{"whole relationship", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newTestEngine(t)
			ctx := t.Context()
			seed := beginAdjacencyTransaction(t, engine, false)
			for _, id := range []NodeID{"test:a", "test:b"} {
				_, err := seed.CreateNode(ctx, &Node{ID: id})
				require.NoError(t, err)
			}
			require.NoError(t, seed.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R", Properties: map[string]any{"x": int64(0), "seen": int64(0)}}))
			require.NoError(t, seed.Commit())
			tx := beginAdjacencyTransaction(t, engine, false)
			require.NoError(t, tx.RecordMutationReadEdge(ctx, "test:r", tc.reads))
			_, err := tx.CreateNode(ctx, &Node{ID: "test:target"})
			require.NoError(t, err)
			peer := beginAdjacencyTransaction(t, engine, false)
			edge, err := peer.GetEdge(ctx, "test:r")
			require.NoError(t, err)
			edge.Properties["seen"] = int64(1)
			require.NoError(t, peer.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}))
			require.NoError(t, peer.Commit())
			if tc.conflict {
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				return
			}
			require.NoError(t, tx.Commit())
		})
	}
}

// A relationship under the ID of a deleted one is another one, unless its type,
// its ends and what the mutation read are the same.
func TestMutationReadOfARelationshipCreatedAgain(t *testing.T) {
	for _, tc := range []struct {
		name     string
		again    Edge
		conflict bool
	}{
		{"same", Edge{StartNode: "test:a", EndNode: "test:b", Type: "R"}, false},
		{"another type", Edge{StartNode: "test:a", EndNode: "test:b", Type: "S"}, true},
		{"another end", Edge{StartNode: "test:a", EndNode: "test:c", Type: "R"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newTestEngine(t)
			ctx := t.Context()
			seed := beginAdjacencyTransaction(t, engine, false)
			for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
				_, err := seed.CreateNode(ctx, &Node{ID: id})
				require.NoError(t, err)
			}
			require.NoError(t, seed.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R"}))
			require.NoError(t, seed.Commit())
			tx := beginAdjacencyTransaction(t, engine, false)
			require.NoError(t, tx.RecordMutationReadEdge(ctx, "test:r", &MutationReadNames{}))
			_, err := tx.CreateNode(ctx, &Node{ID: "test:target"})
			require.NoError(t, err)
			remove := beginAdjacencyTransaction(t, engine, false)
			require.NoError(t, remove.DeleteEdge(ctx, "test:r"))
			require.NoError(t, remove.Commit())
			create := beginAdjacencyTransaction(t, engine, false)
			again := tc.again
			again.ID = "test:r"
			require.NoError(t, create.CreateEdge(ctx, &again))
			require.NoError(t, create.Commit())
			if tc.conflict {
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				return
			}
			require.NoError(t, tx.Commit())
		})
	}
}

// A source the transaction has locked cannot change any more, so the record
// decides: what a peer changed before the lock conflicts, nothing else is kept.
func TestMutationReadOfALockedSourceIsDecidedAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name, change   string
		kept, conflict bool
	}{
		{name: "nothing changed"},
		{name: "another property", change: "seen"},
		{name: "named property", change: "x", kept: true, conflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newTestEngine(t)
			ctx := t.Context()
			image := func() *Node {
				return &Node{ID: "test:source", Properties: map[string]any{"x": int64(0), "seen": int64(0)}}
			}
			_, err := engine.CreateNode(ctx, image())
			require.NoError(t, err)
			tx := beginAdjacencyTransaction(t, engine, false)
			if tc.change != "" {
				after := image()
				after.Properties[tc.change] = int64(1)
				peer := beginAdjacencyTransaction(t, engine, false)
				require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: after, Policy: ClientNodeEdits}))
				require.NoError(t, peer.Commit())
			}
			_, err = tx.LockNodeForWrite(ctx, "test:source")
			require.NoError(t, err)
			require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", &MutationReadNames{Properties: []string{"x"}}))
			require.Equal(t, tc.kept, len(tx.mutationSources.entries) != 0)
			_, err = tx.CreateNode(ctx, &Node{ID: "test:target"})
			require.NoError(t, err)
			if tc.conflict {
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				return
			}
			require.NoError(t, tx.Commit())
		})
	}
}

// An entity a peer created after BEGIN can be reached from a locked node. Its
// presence is no old value while it is there; a value read of it could be.
func TestMutationReadOfAnEntityYoungerThanTheTransaction(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reads    *MutationReadNames
		deleted  bool
		conflict bool
	}{
		{name: "presence", reads: &MutationReadNames{}},
		{name: "presence, deleted again", reads: &MutationReadNames{}, deleted: true, conflict: true},
		{name: "a property", reads: &MutationReadNames{Properties: []string{"x"}}, conflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newTestEngine(t)
			ctx := t.Context()
			tx := beginAdjacencyTransaction(t, engine, false)
			_, err := engine.CreateNode(ctx, &Node{ID: "test:source"})
			require.NoError(t, err)
			require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", tc.reads))
			if tc.deleted {
				peer := beginAdjacencyTransaction(t, engine, false)
				require.NoError(t, peer.DeleteGraphNode(ctx, "test:source", CascadeEdges))
				require.NoError(t, peer.Commit())
			}
			_, err = tx.CreateNode(ctx, &Node{ID: "test:target"})
			require.NoError(t, err)
			if tc.conflict {
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				return
			}
			require.NoError(t, tx.Commit())
		})
	}
}

// A write-behind store compares the same names, whether the state at BEGIN and
// the peer's change are still buffered or already flushed. Its transactions
// read as last committed: a named value that had moved already when the mutation
// read it is the one that it rests on, and is no old one.
func TestMutationReadNamesUnderWriteBehind(t *testing.T) {
	image := func(edge bool, x, seen int64) (*Node, *Edge) {
		properties := map[string]any{"x": x, "seen": seen}
		if edge {
			return nil, &Edge{ID: "test:source", StartNode: "test:a", EndNode: "test:b", Type: "R", Properties: properties}
		}
		return &Node{ID: "test:source", Properties: properties}, nil
	}
	for _, tc := range []struct {
		name                string
		x, seen             int64
		deleted, beforeRead bool
		conflict            bool
	}{
		{name: "another property", seen: 1},
		{name: "another property before the read", seen: 1, beforeRead: true},
		{name: "named property", x: 1, conflict: true},
		{name: "named property before the read", x: 1, beforeRead: true},
		{name: "deleted", deleted: true, conflict: true},
	} {
		for _, edge := range []bool{false, true} {
			for _, flushed := range [][2]bool{{false, false}, {false, true}, {true, false}, {true, true}} {
				t.Run(fmt.Sprintf("%s, relationship %t, BEGIN flushed %t, change flushed %t", tc.name, edge, flushed[0], flushed[1]), func(t *testing.T) {
					// Without a drain worker only a caller that cannot be
					// canceled flushes itself.
					ctx := context.Background()
					engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
					bufferedCreate(t, engine, &Node{ID: "test:a"})
					bufferedCreate(t, engine, &Node{ID: "test:b"})
					bufferedWrite(t, engine, func(seed *BadgerTransaction) error {
						node, relationship := image(edge, 0, 0)
						if edge {
							return seed.CreateEdge(ctx, relationship)
						}
						_, err := seed.CreateNode(ctx, node)
						return err
					})
					if flushed[0] {
						require.NoError(t, engine.FlushWriteBehind(ctx))
					}
					tx := beginAdjacencyTransaction(t, engine, false)
					record := func() {
						end := tx.BeginMutationReads(nil)
						reads := WithMutationReadScope(ctx, &MutationReadScope{Names: &MutationReadNames{Properties: []string{"x"}}})
						var err error
						if edge {
							_, err = tx.GetEdge(reads, "test:source")
						} else {
							_, err = tx.GetNode(reads, "test:source")
						}
						require.NoError(t, err)
						_, err = tx.CreateNode(ctx, &Node{ID: "test:written"})
						require.NoError(t, err)
						require.NoError(t, end(ctx))
					}
					if !tc.beforeRead {
						record()
					}
					bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
						node, relationship := image(edge, tc.x, tc.seen)
						switch {
						case edge && tc.deleted:
							return peer.DeleteEdge(ctx, "test:source")
						case edge:
							return peer.UpdateEdge(ctx, EdgeUpdateRequest{After: relationship})
						case tc.deleted:
							return peer.DeleteGraphNode(ctx, "test:source", CascadeEdges)
						}
						return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
					})
					if flushed[1] {
						require.NoError(t, engine.FlushWriteBehind(ctx))
					}
					if tc.beforeRead {
						record()
					}
					_, err := tx.CreateNode(ctx, &Node{ID: "test:target"})
					require.NoError(t, err)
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

// A later statement of the transaction reads the entity again. A value that had
// moved when it did so conflicts, although an earlier statement recorded the
// entity already and the value is back to what it was at BEGIN by the commit.
func TestMutationReadNamesOfALaterStatementUnderWriteBehind(t *testing.T) {
	for _, tc := range []struct {
		name     string
		later    []string
		change   string
		conflict bool
	}{
		{"second property moved", []string{"y"}, "y", true},
		{"same property moved", []string{"x"}, "x", true},
		{"another property moved", []string{"y"}, "seen", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
			image := func(value int64) *Node {
				properties := map[string]any{"x": int64(0), "y": int64(0), "seen": int64(0)}
				properties[tc.change] = value
				return &Node{ID: "test:source", Properties: properties}
			}
			bufferedCreate(t, engine, image(0))
			tx := beginAdjacencyTransaction(t, engine, false)
			statements := 0
			statement := func(names []string) {
				end := tx.BeginMutationReads(nil)
				_, err := tx.GetNode(WithMutationReadScope(ctx, &MutationReadScope{Names: &MutationReadNames{Properties: names}}), "test:source")
				require.NoError(t, err)
				statements++
				_, err = tx.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("test:target%d", statements))})
				require.NoError(t, err)
				require.NoError(t, end(ctx))
			}
			statement([]string{"x"})
			change := func(value int64) {
				bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
					return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: image(value), Policy: ClientNodeEdits})
				})
			}
			change(1)
			statement(tc.later)
			change(0)
			_, err := tx.CreateNode(ctx, &Node{ID: "test:target"})
			require.NoError(t, err)
			if tc.conflict {
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				return
			}
			require.NoError(t, tx.Commit())
		})
	}
}

// Two statements that read different parts of one node leave one dependency on
// both, and a read of the whole node takes in every other.
func TestMutationReadNamesOfTwoStatementsAreJoined(t *testing.T) {
	engine := newTestEngine(t)
	ctx := t.Context()
	_, err := engine.CreateNode(ctx, &Node{ID: "test:source"})
	require.NoError(t, err)
	tx := beginAdjacencyTransaction(t, engine, false)
	for _, reads := range []*MutationReadNames{
		{Properties: []string{"b", "c"}, Labels: []string{"L"}},
		{Properties: []string{"a", "b"}, AllLabels: true},
	} {
		require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", reads))
	}
	key := mutationSourceKey{kind: bufferedNodeEntity, id: "test:source"}
	require.Equal(t, &MutationReadNames{Properties: []string{"a", "b", "c"}, Labels: []string{"L"}, AllLabels: true}, tx.mutationSources.entries[key].reads)
	require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", nil))
	require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", &MutationReadNames{Properties: []string{"a"}}))
	require.Nil(t, tx.mutationSources.entries[key].reads)
	require.NoError(t, tx.Rollback())
}

// A peer that is publishing its change to a source holds the source's
// authority. The commit that depends on the source waits, and compares the
// value the peer has then published: nothing can change between that check and
// the commit's own publication.
func TestMutationReadComparisonWaitsForAPublishingPeer(t *testing.T) {
	for _, property := range []string{"x", "seen"} {
		t.Run(property, func(t *testing.T) {
			engine := newTestEngine(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			before := map[string]any{"x": int64(0), "seen": int64(0)}
			_, err := engine.CreateNode(ctx, &Node{ID: "test:source", Properties: before})
			require.NoError(t, err)
			dependent, peer := beginAdjacencyTransaction(t, engine, false), beginAdjacencyTransaction(t, engine, false)
			require.NoError(t, dependent.RecordMutationReadNode(ctx, "test:source", &MutationReadNames{Properties: []string{"x"}}))
			_, err = dependent.CreateNode(ctx, &Node{ID: "test:target"})
			require.NoError(t, err)
			after := map[string]any{"x": int64(0), "seen": int64(0)}
			after[property] = int64(1)
			require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:source", Properties: after}, Policy: ClientNodeEdits}))

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			held := WithPublicationDecision(ctx, func(scope context.Context, _ PublicationIdentity, action func() error) error {
				close(entered)
				select {
				case <-release:
				case <-scope.Done():
					return scope.Err()
				}
				return action()
			})
			published := make(chan error, 1)
			go func() { published <- peer.PublishCommit(held, CommitPublication{}) }()
			select {
			case <-entered:
			case err := <-published:
				t.Fatalf("the peer returned before its publication: %v", err)
			}

			waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 8)
			committed := make(chan error, 1)
			go func() { committed <- dependent.Commit() }()
			select {
			case <-waits:
			case err := <-committed:
				t.Fatalf("the dependent commit did not wait for the publishing peer: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			unblock()
			require.NoError(t, <-published)
			if property == "x" {
				require.ErrorIs(t, <-committed, ErrConflict)
				_, err = engine.GetNode(ctx, "test:target")
				require.ErrorIs(t, err, ErrNotFound)
				return
			}
			require.NoError(t, <-committed)
		})
	}
}
