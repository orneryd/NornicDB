package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// deliveringReads are the transaction's reads that hand out nodes or
// relationships. Each reads test:source, a node or the relationship from
// test:hub to it, and returns the x it was given.
var deliveringReads = map[string]func(ctx context.Context, tx *BadgerTransaction) (any, error){
	"GetNode": nodeRead(func(ctx context.Context, tx *BadgerTransaction) (*Node, error) { return tx.GetNode(ctx, "test:source") }),
	"GetStoredNode": nodeRead(func(ctx context.Context, tx *BadgerTransaction) (*Node, error) {
		return tx.GetStoredNode(ctx, "test:source")
	}),
	"GetQueryNode": nodeRead(func(ctx context.Context, tx *BadgerTransaction) (*Node, error) {
		return tx.GetQueryNode(ctx, "test:source")
	}),
	"GetQueryNodeForMetadataRows": nodeRead(func(ctx context.Context, tx *BadgerTransaction) (*Node, error) {
		return tx.GetQueryNodeForMetadataRows(ctx, "test:source")
	}),
	"GetNodeProjected": nodeRead(func(ctx context.Context, tx *BadgerTransaction) (*Node, error) {
		return tx.GetNodeProjected(ctx, "test:source", []string{"x"})
	}),
	"GetFirstNodeByLabel": nodeRead(func(ctx context.Context, tx *BadgerTransaction) (*Node, error) {
		return tx.GetFirstNodeByLabel(ctx, "Source")
	}),
	"LookupNodesByEquality": nodesRead(func(ctx context.Context, tx *BadgerTransaction) (nodes []*Node, err error) {
		if tx.engine.writeBehind != nil {
			return tx.GetNodesByLabel(ctx, "Source") // It answers nothing there.
		}
		nodes, _, err = tx.LookupNodesByEquality(ctx, "Source", map[string]any{"y": int64(0)})
		return nodes, err
	}),
	"GetNodesByLabel": nodesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Node, error) {
		return tx.GetNodesByLabel(ctx, "Source")
	}),
	"GetStoredNodesByLabel": nodesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Node, error) {
		return tx.GetStoredNodesByLabel(ctx, "Source")
	}),
	"AllNodes": nodesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Node, error) { return tx.AllNodes(ctx) }),
	"StreamNodesByLabelProjected": nodesRead(func(ctx context.Context, tx *BadgerTransaction) (nodes []*Node, err error) {
		return nodes, tx.StreamNodesByLabelProjected(ctx, "Source", []string{"x"}, func(node *Node) error { nodes = append(nodes, node); return nil })
	}),
	"StreamStoredNodesByLabelProjected": nodesRead(func(ctx context.Context, tx *BadgerTransaction) (nodes []*Node, err error) {
		return nodes, tx.StreamStoredNodesByLabelProjected(ctx, "Source", nil, func(node *Node) error { nodes = append(nodes, node); return nil })
	}),
	"StreamNodesWithOptions": nodesRead(func(ctx context.Context, tx *BadgerTransaction) (nodes []*Node, err error) {
		return nodes, tx.StreamNodesWithOptions(ctx, StreamNodesOptions{Prefix: "test:"}, func(node *Node) error { nodes = append(nodes, copyNode(node)); return nil })
	}),
	"GetEdge": edgeRead(func(ctx context.Context, tx *BadgerTransaction) (*Edge, error) { return tx.GetEdge(ctx, "test:source") }),
	"GetStoredEdge": edgeRead(func(ctx context.Context, tx *BadgerTransaction) (*Edge, error) {
		return tx.GetStoredEdge(ctx, "test:source")
	}),
	"GetEdgeBetween": edgeRead(func(ctx context.Context, tx *BadgerTransaction) (*Edge, error) {
		return tx.GetEdgeBetween(ctx, "test:hub", "test:source", "R")
	}),
	"IncidentEdges": edgesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Edge, error) {
		return tx.IncidentEdges(ctx, "test:source")
	}),
	"ReadEdges": edgesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Edge, error) {
		return tx.ReadEdges(ctx, AdjacentEdgeRead{Direction: AdjacentIncoming, Node: "test:source"})
	}),
	"ReadStoredAdjacentEdges": edgesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Edge, error) {
		return tx.ReadStoredAdjacentEdges(ctx, AdjacentEdgeRead{Direction: AdjacentIncoming, Node: "test:source"})
	}),
	"AllEdges": edgesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Edge, error) { return tx.AllEdges(ctx) }),
	"GetEdgesByType": edgesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Edge, error) {
		return tx.GetEdgesByType(ctx, "R")
	}),
	"StreamEdgesByType": edgesRead(func(ctx context.Context, tx *BadgerTransaction) (edges []*Edge, err error) {
		return edges, tx.StreamEdgesByType(ctx, "R", func(edge *Edge) error { edges = append(edges, edge); return nil })
	}),
	"StreamStoredEdgesByType": edgesRead(func(ctx context.Context, tx *BadgerTransaction) (edges []*Edge, err error) {
		return edges, tx.StreamStoredEdgesByType(ctx, "R", func(edge *Edge) error { edges = append(edges, edge); return nil })
	}),
	"MatchEdgesBetween": edgesRead(func(ctx context.Context, tx *BadgerTransaction) ([]*Edge, error) {
		return tx.MatchEdgesBetween(ctx, "test:hub", "test:source", "R", nil, func(*Edge) bool { return true }, CurrentEdgeMatch)
	}),
}

// notDelivering have an entity in their signature and hand out none that a peer
// could have changed.
var notDelivering = map[string]string{
	"StoredNodeImage":                  "the image of a body the transaction staged",
	"StoredEdgeImage":                  "the image of a body the transaction staged",
	"LockNodeForWrite":                 "read under the node's own lock",
	"LockEdgeForWrite":                 "read under the relationship's own lock",
	"LookupEdgesByPropertyEquality":    "merges its rows as GetEdgesByType does",
	"ValidateMutationEdgePopulation":   "passes comparison images only to a membership predicate and returns the write's admission error",
	"ValidateMutationEdgePopulationAt": "the same membership check with transaction-bound endpoint readers, returning only an admission error",
	"ValidateMutationNodePopulation":   "passes comparison images only to a membership predicate and returns the write's admission error",
}

func nodeRead(read func(context.Context, *BadgerTransaction) (*Node, error)) func(context.Context, *BadgerTransaction) (any, error) {
	return func(ctx context.Context, tx *BadgerTransaction) (any, error) {
		node, err := read(ctx, tx)
		if err != nil {
			return nil, err
		}
		if node.IsWriteOwnedReadOrigin() {
			return nil, errors.New("a node nobody here has locked")
		}
		return node.Properties["x"], nil
	}
}

func nodesRead(read func(context.Context, *BadgerTransaction) ([]*Node, error)) func(context.Context, *BadgerTransaction) (any, error) {
	return nodeRead(func(ctx context.Context, tx *BadgerTransaction) (*Node, error) {
		nodes, err := read(ctx, tx)
		if index := slices.IndexFunc(nodes, func(node *Node) bool { return node.ID == "test:source" }); err == nil && index >= 0 {
			return nodes[index], nil
		}
		return nil, cmpError(err)
	})
}

func edgeRead(read func(context.Context, *BadgerTransaction) (*Edge, error)) func(context.Context, *BadgerTransaction) (any, error) {
	return func(ctx context.Context, tx *BadgerTransaction) (any, error) {
		edge, err := read(ctx, tx)
		if err != nil || edge == nil {
			return nil, cmpError(err)
		}
		if edge.IsWriteOwnedReadOrigin() {
			return nil, errors.New("a relationship nobody here has locked")
		}
		return edge.Properties["x"], nil
	}
}

func edgesRead(read func(context.Context, *BadgerTransaction) ([]*Edge, error)) func(context.Context, *BadgerTransaction) (any, error) {
	return edgeRead(func(ctx context.Context, tx *BadgerTransaction) (*Edge, error) {
		edges, err := read(ctx, tx)
		if len(edges) == 1 {
			return edges[0], err
		}
		return nil, cmpError(err)
	})
}

func cmpError(err error) error {
	if err == nil {
		return ErrNotFound
	}
	return err
}

// Every read of a transaction that can hand out a node or a relationship is in
// one of the two lists above.
func TestReadsThatDeliverEntitiesAreListed(t *testing.T) {
	entities := []reflect.Type{reflect.TypeFor[*Node](), reflect.TypeFor[*Edge](), reflect.TypeFor[[]*Node](), reflect.TypeFor[[]*Edge](),
		reflect.TypeFor[map[NodeID]*Node](), reflect.TypeFor[map[EdgeID]*Edge]()}
	transaction := reflect.TypeFor[*BadgerTransaction]()
	for index := 0; index < transaction.NumMethod(); index++ {
		method := transaction.Method(index)
		delivers := false
		for out := 0; out < method.Type.NumOut(); out++ {
			delivers = delivers || slices.Contains(entities, method.Type.Out(out))
		}
		for in := 1; in < method.Type.NumIn(); in++ {
			if argument := method.Type.In(in); argument.Kind() == reflect.Func {
				for visited := range argument.NumIn() {
					delivers = delivers || slices.Contains(entities, argument.In(visited))
				}
			}
		}
		_, read := deliveringReads[method.Name]
		_, exempt := notDelivering[method.Name]
		require.Equal(t, delivers, read || exempt, method.Name)
	}
}

// A read hands out a value that is back to what it was at BEGIN when the
// mutation records it, or at the commit. The commit is refused whichever read
// it was, when the mutation names that value, and accepted when it names
// another one (N152-1039 / N152-1076).
func TestValueHandedOutAndTakenBackConflictsForEveryRead(t *testing.T) {
	for _, writeBehind := range []bool{false, true} {
		for name, read := range deliveringReads {
			for _, named := range []string{"x", "y"} {
				t.Run(map[bool]string{false: "reached from a locked node, ", true: "write-behind, "}[writeBehind]+name+", "+named, func(t *testing.T) {
					ctx := context.Background()
					engine := newTestEngine(t)
					if writeBehind {
						engine = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
					}
					image := func(x int64) map[string]any { return map[string]any{"x": x, "y": int64(0)} }
					write := func(change func(*BadgerTransaction) error) {
						peer := beginAdjacencyTransaction(t, engine, false)
						require.NoError(t, change(peer))
						require.NoError(t, peer.Commit())
					}
					write(func(seed *BadgerTransaction) error {
						for _, node := range []*Node{{ID: "test:hub"}, {ID: "test:source", Labels: []string{"Source"}, Properties: image(0)}} {
							if _, err := seed.CreateNode(ctx, node); err != nil {
								return err
							}
						}
						return seed.CreateEdge(ctx, &Edge{ID: "test:source", StartNode: "test:hub", EndNode: "test:source", Type: "R", Properties: image(0)})
					})
					set := func(x int64) {
						// The peer writes what it read under its own lock, as a
						// statement does.
						write(func(peer *BadgerTransaction) error {
							if _, err := peer.LockNodeForWrite(ctx, "test:source"); err != nil {
								return err
							}
							if _, err := peer.LockEdgeForWrite(ctx, "test:source"); err != nil {
								return err
							}
							node, err := peer.GetNode(ctx, "test:source")
							if err != nil {
								return err
							}
							edge, err := peer.GetEdge(ctx, "test:source")
							if err != nil {
								return err
							}
							require.True(t, node.IsWriteOwnedReadOrigin() && edge.IsWriteOwnedReadOrigin())
							node.Properties["x"], edge.Properties["x"] = x, x
							if err := peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}); err != nil {
								return err
							}
							return peer.UpdateEdge(ctx, EdgeUpdateRequest{After: edge})
						})
					}
					tx := beginAdjacencyTransaction(t, engine, false)
					end := tx.BeginMutationReads(nil)
					reads := WithMutationReadScope(ctx, &MutationReadScope{Names: &MutationReadNames{Properties: []string{named}}})
					set(1)
					if !writeBehind {
						// The transaction locks the hub and reads its relationships:
						// what it reaches there it reads as last committed.
						_, err := tx.LockNodeForWrite(ctx, "test:hub")
						require.NoError(t, err)
						_, err = tx.ReadEdges(WithMutationReadScope(ctx, &MutationReadScope{After: true}), AdjacentEdgeRead{Direction: AdjacentOutgoing, Node: "test:hub", Headers: true})
						require.NoError(t, err)
					}
					x, err := read(reads, tx)
					require.NoError(t, err)
					set(0)
					_, err = tx.CreateNode(ctx, &Node{ID: "test:target"})
					require.NoError(t, err)
					require.NoError(t, end(ctx))
					// These two read in the transaction's own conflict set: any
					// change of what they returned conflicts.
					any := !writeBehind && (name == "IncidentEdges" || name == "ReadStoredAdjacentEdges")
					if x == int64(1) && named == "x" || any {
						require.ErrorIs(t, tx.Commit(), ErrConflict)
					} else {
						require.NoError(t, tx.Commit())
					}
					require.Zero(t, tx.mutationSources, "a closed transaction keeps nothing")
					if writeBehind || strings.Contains(name, "Node") && name != "LookupNodesByEquality" {
						require.Equal(t, int64(1), x, "a write-behind store reads as last committed, and so does every read of a node that is reached from a locked one")
					}
				})
			}
		}
	}
}

// Outside a statement that writes, a read notes nothing.
func TestReadsOfAStatementThatOnlyReadsNoteNothing(t *testing.T) {
	ctx := context.Background()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	bufferedCreate(t, engine, &Node{ID: "test:source", Properties: map[string]any{"x": int64(0)}})
	tx := beginAdjacencyTransaction(t, engine, false)
	bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
		return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:source", Properties: map[string]any{"x": int64(1)}}, Policy: ClientNodeEdits})
	})
	for _, writes := range []bool{false, true, false} {
		tx.mutationSources.delivered = nil
		end := func(context.Context) error { return nil }
		if writes {
			end = tx.BeginMutationReads(nil)
			require.NoError(t, tx.BeginMutationReads(nil)(ctx), "one within another changes nothing")
		}
		_, err := tx.GetNode(ctx, "test:source")
		require.NoError(t, err)
		require.Equal(t, writes, len(tx.mutationSources.delivered) != 0)
		require.Equal(t, writes, len(tx.mutationSources.handed) != 0)
		require.False(t, tx.observed, "a write-behind store reads as last committed, and a MERGE can still move the snapshot")
		require.NoError(t, end(ctx))
	}
}

// The note counts for the transaction's memory: the statement is charged as it
// grows, the transaction keeps it, and gives it back when it ends.
func TestNoteOfWhatWasHandedOutCountsForTheTransactionsMemory(t *testing.T) {
	ctx := t.Context()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	const nodes = 32
	id := func(index int) NodeID { return NodeID(fmt.Sprintf("test:n%d", index)) }
	for index := range nodes {
		bufferedCreate(t, engine, &Node{ID: id(index), Properties: map[string]any{"x": int64(0), "y": int64(0)}})
	}
	tx := beginAdjacencyTransaction(t, engine, false)
	var charged int64
	statement := func(change map[string]any) int64 {
		before := charged
		end := tx.BeginMutationReads(func(bytes int64) { charged += bytes })
		defer func() { require.NoError(t, end(ctx)) }()
		for index := range nodes {
			if change != nil {
				bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
					return peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: id(index), Properties: change}, Policy: ClientNodeEdits})
				})
			}
			_, err := tx.GetNode(ctx, id(index))
			require.NoError(t, err)
		}
		// Without a write it would leave nothing.
		tx.mu.Lock()
		tx.mutationSources.written--
		tx.mu.Unlock()
		return charged - before
	}
	read := statement(nil)
	require.Greater(t, read, int64(nodes*64), "every node it was handed")
	require.Equal(t, read, tx.StagedMemoryBytes())
	first := statement(map[string]any{"x": int64(1), "y": int64(0)})
	require.Greater(t, first, read+int64(nodes*64), "and what these nodes hold now")
	require.Equal(t, read+first, tx.StagedMemoryBytes(), "a newer state is a source of its own beside that of BEGIN")
	require.Equal(t, read, statement(nil), "this is noted already")
	require.Greater(t, statement(map[string]any{"x": int64(1), "y": int64(1)}), read, "another property of the same nodes")
	require.Greater(t, tx.StagedMemoryBytes(), read+first)
	require.NoError(t, tx.Rollback())
	require.Zero(t, tx.StagedMemoryBytes())
}

// It counts with every scope that a node was read in, every view that it passed and
// every candidate, in the charge as in the total. What is let go of and read again is
// charged once.
func TestNoteOfWhatWasHandedOutCountsEveryScope(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	seed := beginAdjacencyTransaction(t, engine, false)
	_, err := seed.CreateNode(ctx, &Node{ID: "test:n", Properties: map[string]any{"x": int64(1)}})
	require.NoError(t, err)
	require.NoError(t, seed.Commit())
	const scopes = 128
	for _, viewed := range []bool{false, true} {
		t.Run(fmt.Sprintf("view %t", viewed), func(t *testing.T) {
			tx := beginAdjacencyTransaction(t, engine, false)
			var charged int64
			end := tx.BeginMutationReads(func(bytes int64) {
				require.Positive(t, bytes)
				charged += bytes
			})
			if viewed {
				tx.NarrowMutationReads()
			}
			read := func(scope *MutationReadScope) {
				node, err := tx.GetNode(WithMutationReadScope(ctx, scope), "test:n")
				require.NoError(t, err)
				tx.NarrowMutationRead(node, nil, nil, allOfIt(0))
			}
			for index := range scopes {
				read(&MutationReadScope{Name: fmt.Sprint(index), Names: &MutationReadNames{Properties: []string{"x"}}})
			}
			require.GreaterOrEqual(t, charged, int64(scopes)*int64(unsafe.Sizeof(handedOut{})))
			require.Equal(t, charged, tx.StagedMemoryBytes())
			// A search looks at it again and again.
			search := &MutationReadScope{Candidates: true}
			for range scopes {
				read(search)
			}
			require.Equal(t, charged, tx.StagedMemoryBytes())
			tx.DropMutationCandidates(search)
			once := charged
			for range 10 {
				for range scopes {
					read(search)
				}
				require.Equal(t, charged, tx.StagedMemoryBytes())
				tx.DropMutationCandidates(search)
			}
			require.Equal(t, once, charged, "looked at again after it was let go of")
			require.Less(t, tx.StagedMemoryBytes(), charged)
			require.NoError(t, end(ctx))
			require.NoError(t, tx.Rollback())
			require.Zero(t, tx.StagedMemoryBytes())
		})
	}
}

type allOfIt int

func (allOfIt) ReadsProperty(*Node, *Edge, string) bool { return true }

// Many lookups in the prefix a transaction found buffered at BEGIN answer as
// each search of it does.
func TestBufferedStateAtBeginIsTheSameForManyLookups(t *testing.T) {
	ctx := context.Background()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	bufferedCreate(t, engine, &Node{ID: "test:a", Properties: map[string]any{"x": int64(0)}})
	bufferedCreate(t, engine, &Node{ID: "test:b"})
	bufferedCreate(t, engine, &Node{ID: "test:gone"})
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		return tx.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R"})
	})
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		return tx.CreateEdge(ctx, &Edge{ID: "test:lost", StartNode: "test:a", EndNode: "test:gone", Type: "R"})
	})
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error { return tx.DeleteGraphNode(ctx, "test:gone", CascadeEdges) })
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		return tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:a", Properties: map[string]any{"x": int64(1)}}, Policy: ClientNodeEdits})
	})
	tx := beginAdjacencyTransaction(t, engine, false)
	keys := []mutationSourceKey{{kind: bufferedNodeEntity, id: "test:a"}, {kind: bufferedNodeEntity, id: "test:b"}, {kind: bufferedNodeEntity, id: "test:gone"},
		{kind: bufferedNodeEntity, id: "test:none"}, {kind: bufferedEdgeEntity, id: "test:r"}, {kind: bufferedEdgeEntity, id: "test:lost"}, {kind: bufferedEdgeEntity, id: "test:a"}}
	for other := range beginPrefixSearches {
		keys = append(keys, mutationSourceKey{kind: bufferedNodeEntity, id: fmt.Sprintf("test:none%d", other)})
	}
	searched := make([]bufferedEntityState, len(keys))
	for index, key := range keys {
		searched[index] = tx.beginPresence.active.entityState(key.kind, key.id, tx.beginPresence.commits)
	}
	require.True(t, searched[2].deleted && searched[5].deleted && searched[0].found && searched[4].found && !searched[3].found && !searched[6].found)
	for _, resolved := range []bool{false, true} {
		require.Equal(t, resolved, tx.beginPresence.resolved)
		for index, key := range keys {
			if !resolved && index == beginPrefixSearches {
				stopped, cancel := context.WithCancel(ctx)
				cancel()
				_, err := tx.beginPresence.readBufferedBeginState(stopped, key.kind, key.id)
				require.ErrorIs(t, err, context.Canceled)
				require.False(t, tx.beginPresence.resolved)
				require.Len(t, tx.beginPresence.states, beginPrefixSearches)
			}
			state, err := tx.beginPresence.readBufferedBeginState(ctx, key.kind, key.id)
			require.NoError(t, err)
			require.Equal(t, searched[index], state, key)
		}
	}
	require.NoError(t, tx.Rollback())
}
