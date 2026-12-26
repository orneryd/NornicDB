package storage

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// selectionNodes creates count nodes of database named n0..., in chunks, each
// with a short property, a long one and one every third node lacks.
func selectionNodes(t *testing.T, engine Engine, count int) {
	t.Helper()
	for start := 0; start < count; start += 1000 {
		nodes := make([]*Node, 0, 1000)
		for index := start; index < min(count, start+1000); index++ {
			properties := map[string]any{"short": int64(index), "long": fmt.Sprintf("text of %d", index)}
			if index%3 != 0 {
				properties["some"] = true
			}
			nodes = append(nodes, &Node{ID: NodeID(fmt.Sprintf("n%d", index)), Labels: []string{"Doc"}, Properties: properties})
		}
		require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	}
}

// readSelection collects what a selection read visits, by position.
func readSelection(t *testing.T, reader NodeSelectionReader, selection NodeSelection) map[int]*Node {
	t.Helper()
	visited := make(map[int]*Node)
	require.NoError(t, reader.ReadNodeSelection(t.Context(), selection, func(position int, node *Node) error {
		_, again := visited[position]
		require.False(t, again, "position %d visited twice", position)
		visited[position] = node
		return nil
	}))
	return visited
}

// A selection answers for the nodes the embedding-free batch read answers for,
// with the same identity, labels, timestamps and values, whether it is read
// node by node or in one pass over the records.
func TestNodeSelectionAnswersAsTheBatchRead(t *testing.T) {
	badger := createTestBadgerEngine(t)
	engine, neighbour := NewNamespacedEngine(badger, "docs"), NewNamespacedEngine(badger, "docsother")
	const stored = 12000
	selectionNodes(t, engine, stored)
	selectionNodes(t, neighbour, 200)
	require.NoError(t, engine.DeleteNode(t.Context(), "n7"))

	for name, step := range map[string]int{"few": 1500, "scattered": 10, "most": 2} {
		t.Run(name, func(t *testing.T) {
			ids := []NodeID{"absent", "n7", "", "n8", "n8", "zzz"}
			for index := 0; index < stored; index += step {
				ids = append(ids, NodeID(fmt.Sprintf("n%d", (index*7919)%stored)))
			}
			whole, err := engine.BatchGetNodesWithoutEmbeddings(t.Context(), ids)
			require.NoError(t, err)
			present := readSelection(t, engine, NodeSelection{IDs: ids, Presence: true})
			part := readSelection(t, engine, NodeSelection{IDs: ids, Properties: []string{"short", "some", "unknown"}})
			all := readSelection(t, engine, NodeSelection{IDs: ids})
			for position, id := range ids {
				want := whole[id]
				_, visited := present[position]
				require.Equal(t, want != nil, visited, "presence of %q", id)
				require.Nil(t, present[position])
				if want == nil {
					require.NotContains(t, part, position)
					require.NotContains(t, all, position)
					continue
				}
				got := part[position]
				require.Equal(t, id, got.ID)
				require.Equal(t, want.Labels, got.Labels)
				require.True(t, want.CreatedAt.Equal(got.CreatedAt))
				require.Equal(t, want.RuntimeMetadata().Database, got.RuntimeMetadata().Database)
				expected := map[string]any{"short": want.Properties["short"]}
				if value, ok := want.Properties["some"]; ok {
					expected["some"] = value
				}
				require.Equal(t, expected, got.Properties, "only the named properties of %q", id)
				require.Equal(t, want.Properties, all[position].Properties)
			}
		})
	}
	require.Empty(t, readSelection(t, engine, NodeSelection{}))
	none := readSelection(t, engine, NodeSelection{IDs: []NodeID{"n1"}, Properties: []string{}})
	require.Empty(t, none[0].Properties)
	require.Equal(t, []string{"Doc"}, none[0].Labels)
}

// Asking for presence reads no node body, and naming properties does not decode
// the values of the others: both answer where the unread part cannot be decoded.
func TestNodeSelectionReadsOnlyWhatIsAsked(t *testing.T) {
	engine := createTestBadgerEngine(t)
	const stored = 3000
	database := NewNamespacedEngine(engine, "docs")
	selectionNodes(t, database, stored)
	require.NoError(t, engine.withUpdate(t.Context(), updateRequest{}, func(txn *badger.Txn) error {
		return txn.Set(nodeKey("docs:n5"), []byte("no node body"))
	}))
	for name, count := range map[string]int{"lookups": 10, "one pass": stored} {
		t.Run(name, func(t *testing.T) {
			ids := make([]NodeID, count)
			for index := range ids {
				ids[index] = NodeID(fmt.Sprintf("n%d", index))
			}
			require.Len(t, readSelection(t, database, NodeSelection{IDs: ids, Presence: true}), count)
			err := database.ReadNodeSelection(t.Context(), NodeSelection{IDs: ids, Properties: []string{"short"}}, func(int, *Node) error { return nil })
			require.Error(t, err, "a body that is read and cannot be decoded is an error")
		})
	}
}

// Acknowledged writes still in the buffer answer before the stored records.
func TestNodeSelectionSeesBufferedWrites(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	database := NewNamespacedEngine(engine, "docs")
	ctx := t.Context()
	for _, id := range []NodeID{"kept", "changed", "deleted"} {
		_, err := database.CreateNode(ctx, &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"short": "stored", "long": "x"}})
		require.NoError(t, err)
	}
	require.NoError(t, engine.FlushWriteBehind(context.Background()))
	node, err := database.GetNode(ctx, "changed")
	require.NoError(t, err)
	node.Properties["short"] = "buffered"
	require.NoError(t, database.UpdateNode(ctx, NodeUpdateRequest{After: node}))
	require.NoError(t, database.DeleteNode(ctx, "deleted"))
	_, err = database.CreateNode(ctx, &Node{ID: "created", Labels: []string{"Doc"}, Properties: map[string]any{"short": "new"}})
	require.NoError(t, err)

	ids := []NodeID{"deleted", "created", "changed", "kept"}
	require.Equal(t, map[int]*Node{1: nil, 2: nil, 3: nil}, readSelection(t, database, NodeSelection{IDs: ids, Presence: true}))
	values := map[int]any{}
	for position, node := range readSelection(t, database, NodeSelection{IDs: ids, Properties: []string{"short"}}) {
		values[position] = node.Properties["short"]
		require.Len(t, node.Properties, 1)
	}
	require.Equal(t, map[int]any{1: "new", 2: "buffered", 3: "stored"}, values)

	snapshot, err := OpenEntityReadSnapshot(ctx, database, false)
	require.NoError(t, err)
	defer snapshot.Close()
	require.NoError(t, database.DeleteNode(ctx, "kept"))
	require.Len(t, readSelection(t, snapshot.(NodeSelectionReader), NodeSelection{IDs: ids, Presence: true}), 3, "the snapshot keeps its point in time")
	require.Len(t, readSelection(t, database, NodeSelection{IDs: ids, Presence: true}), 2)
}

// A node the visibility layer hides is not visited, also when only its
// presence is asked.
func TestNodeSelectionHidesSuppressedNodes(t *testing.T) {
	engine := createTestBadgerEngine(t)
	database := NewNamespacedEngine(engine, "docs")
	const stored = 1500
	selectionNodes(t, database, stored)
	ids := make([]NodeID, stored)
	for index := range ids {
		ids[index] = NodeID(fmt.Sprintf("n%d", index))
	}
	require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, "docs:n3", true))
	for name, selection := range map[string]NodeSelection{
		"presence":   {IDs: ids, Presence: true},
		"properties": {IDs: ids, Properties: []string{"short"}},
		"lookups":    {IDs: ids[:10], Presence: true},
	} {
		t.Run(name, func(t *testing.T) {
			visited := readSelection(t, database, selection)
			require.Len(t, visited, len(selection.IDs)-1)
			require.NotContains(t, visited, 3)
		})
	}
	require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, "docs:n3", false))
	require.Len(t, readSelection(t, database, NodeSelection{IDs: ids, Presence: true}), stored)
}

type engineWithoutSelection struct{ Engine }

// A cancelled read stops and says so, whatever answers it: what an earlier read
// left behind, buffered writes, a policy, a snapshot or the records.
func TestNodeSelectionStopsAndRefuses(t *testing.T) {
	const stored = 3000
	ids := make([]NodeID, stored)
	for index := range ids {
		ids[index] = NodeID(fmt.Sprintf("n%d", index))
	}
	type source struct {
		reader    NodeSelectionReader
		selection NodeSelection
	}
	direct := func(t *testing.T) (*BadgerEngine, *NamespacedEngine) {
		engine := createTestBadgerEngine(t)
		database := NewNamespacedEngine(engine, "docs")
		selectionNodes(t, database, stored)
		return engine, database
	}
	for name, open := range map[string]func(t *testing.T) source{
		"presence": func(t *testing.T) source {
			_, database := direct(t)
			return source{database, NodeSelection{Presence: true}}
		},
		"presence, not seen before": func(t *testing.T) source {
			_, database := direct(t)
			return source{database, numberedSelection(stored, numberedPresence(t, database))}
		},
		"presence, seen before": func(t *testing.T) source {
			_, database := direct(t)
			selection := numberedSelection(stored, numberedPresence(t, database))
			require.Len(t, readSelection(t, database, selection), stored)
			return source{database, selection}
		},
		"properties": func(t *testing.T) source {
			_, database := direct(t)
			return source{database, NodeSelection{Properties: []string{"short"}}}
		},
		"properties, kept from before": func(t *testing.T) source {
			engine, database := direct(t)
			require.Len(t, readSelection(t, database, NodeSelection{IDs: ids, Properties: []string{"short"}}), stored)
			overwriteNodeRecords(t, engine, ids)
			return source{database, NodeSelection{Properties: []string{"short"}}}
		},
		"visibility policy": func(t *testing.T) source {
			engine, database := direct(t)
			_, err := database.CreateNode(t.Context(), &Node{ID: "other"})
			require.NoError(t, err)
			require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, "docs:other", true))
			require.Len(t, readSelection(t, database, NodeSelection{IDs: ids, Presence: true}), stored)
			return source{database, NodeSelection{Presence: true}}
		},
		"buffered writes": func(t *testing.T) source {
			database := NewNamespacedEngine(newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true}), "docs")
			selectionNodes(t, database, stored)
			return source{database, NodeSelection{Presence: true}}
		},
		"snapshot": func(t *testing.T) source {
			database := NewNamespacedEngine(newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true}), "docs")
			selectionNodes(t, database, stored)
			snapshot, err := OpenEntityReadSnapshot(t.Context(), database, false)
			require.NoError(t, err)
			t.Cleanup(snapshot.Close)
			return source{snapshot.(NodeSelectionReader), NodeSelection{Properties: []string{"short"}}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			from := open(t)
			for _, count := range []int{stored, 10} {
				selection := from.selection
				selection.IDs = ids[:count]
				if selection.Numbers != nil {
					selection.Numbers = selection.Numbers[:count]
				}
				canceled, cancel := context.WithCancel(t.Context())
				visits := 0
				err := from.reader.ReadNodeSelection(canceled, selection, func(int, *Node) error {
					visits++
					cancel()
					return nil
				})
				require.ErrorIs(t, err, context.Canceled, "%d nodes", count)
				require.LessOrEqual(t, visits, 2*bulkReadCancellationInterval, "%d nodes", count)
				visits = 0
				require.ErrorIs(t, from.reader.ReadNodeSelection(canceled, selection, func(int, *Node) error { visits++; return nil }), context.Canceled)
				require.Zero(t, visits, "cancelled before it began")
				require.ErrorIs(t, from.reader.ReadNodeSelection(t.Context(), selection, func(int, *Node) error { return ErrInvalidID }), ErrInvalidID)
				require.Len(t, readSelection(t, from.reader, selection), count, "the next read is complete")
			}
			require.ErrorIs(t, from.reader.ReadNodeSelection(t.Context(), NodeSelection{IDs: ids}, nil), ErrInvalidData)
		})
	}

	unsupported := NewNamespacedEngine(engineWithoutSelection{createTestBadgerEngine(t)}, "docs")
	require.ErrorIs(t, unsupported.ReadNodeSelection(t.Context(), NodeSelection{IDs: ids}, func(int, *Node) error {
		t.Fatal("visited by an engine that cannot select")
		return nil
	}), ErrNotImplemented)
}

// overwriteNodeRecords makes the stored records of nodes undecodable without
// reporting a change, so only what is kept of them can answer.
func overwriteNodeRecords(t *testing.T, engine *BadgerEngine, ids []NodeID) {
	t.Helper()
	require.NoError(t, engine.withUpdate(t.Context(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		for _, id := range ids {
			if err := txn.Set(nodeKey("docs:"+id), []byte("no node body")); err != nil {
				return err
			}
		}
		return nil
	}))
}

// The same few properties of the same nodes are read from the stored records
// once. A write makes exactly the nodes it touches read again.
func TestNodeSelectionKeepsWhatItRead(t *testing.T) {
	const stored = 100
	open := func(t *testing.T) (*BadgerEngine, *NamespacedEngine, NodeSelection) {
		engine := createTestBadgerEngine(t)
		database := NewNamespacedEngine(engine, "docs")
		selectionNodes(t, database, stored)
		selection := NodeSelection{Properties: []string{"short", "some"}}
		for index := range stored {
			selection.IDs = append(selection.IDs, NodeID(fmt.Sprintf("n%d", index)))
		}
		return engine, database, selection
	}
	properties := func(nodes map[int]*Node) map[int]map[string]any {
		values := make(map[int]map[string]any, len(nodes))
		for position, node := range nodes {
			values[position] = node.Properties
		}
		return values
	}
	t.Run("properties", func(t *testing.T) {
		engine, database, selection := open(t)
		first := readSelection(t, database, selection)
		require.Len(t, first, stored)
		first[9].Properties["short"] = "the caller's own"
		overwriteNodeRecords(t, engine, selection.IDs[50:])

		node, err := database.GetNode(t.Context(), "n1")
		require.NoError(t, err)
		node.Properties["short"] = "written"
		require.NoError(t, database.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
		require.NoError(t, database.DeleteNode(t.Context(), "n2"))

		again := readSelection(t, database, selection)
		require.NotContains(t, again, 2)
		require.Equal(t, int64(9), again[9].Properties["short"])
		require.Equal(t, "written", again[1].Properties["short"])
		require.Equal(t, []string{"Doc"}, again[60].Labels)
		require.Equal(t, NodeID("n60"), again[60].ID)
		require.True(t, first[60].CreatedAt.Equal(again[60].CreatedAt))
		want, got := properties(first), properties(again)
		for _, position := range []int{1, 2, 9} {
			delete(want, position)
			delete(got, position)
		}
		require.Equal(t, want, got)

		selection.Properties = []string{"short", "long"}
		require.Error(t, database.ReadNodeSelection(t.Context(), selection, func(int, *Node) error { return nil }), "a property not read yet is read from the record")
	})
	t.Run("visibility policy", func(t *testing.T) {
		engine, database, selection := open(t)
		require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, "docs:n3", true))
		require.Len(t, readSelection(t, database, selection), stored-1)
		overwriteNodeRecords(t, engine, selection.IDs)
		again := readSelection(t, database, selection)
		require.Len(t, again, stored-1)
		require.NotContains(t, again, 3)
		require.Equal(t, map[string]any{"short": int64(4), "some": true}, again[4].Properties)
		require.Len(t, readSelection(t, database, NodeSelection{IDs: selection.IDs, Presence: true}), stored-1)
	})
	t.Run("more than the cache holds", func(t *testing.T) {
		engine, database, selection := open(t)
		engine.invalidateCachesAfterRestore()
		engine.nodeCacheMaxEntries = stored - 1
		require.Len(t, readSelection(t, database, selection), stored)
		require.Empty(t, engine.nodeBodyCache)
	})
}

// Beside writers, every read answers from one view: it sees both nodes of a
// transaction as it wrote them, and a node as the last acknowledged write left
// it, also where the values were kept from an earlier read.
func TestNodeSelectionBesideWriters(t *testing.T) {
	badger := createTestBadgerEngine(t)
	engine := NewNamespacedEngine(badger, "docs")
	const stored, writers, rounds = 60, 4, 60
	selectionNodes(t, engine, stored)
	selection := NodeSelection{Properties: []string{"short"}}
	for index := range stored {
		selection.IDs = append(selection.IDs, NodeID(fmt.Sprintf("n%d", index)))
	}
	pairs := func() (map[int]any, error) {
		values := make(map[int]any, stored)
		err := engine.ReadNodeSelection(t.Context(), selection, func(position int, node *Node) error {
			values[position] = node.Properties["short"]
			return nil
		})
		for pair := range writers {
			if err == nil && values[2*pair] != values[2*pair+1] {
				err = fmt.Errorf("pair %d was read as %v and %v", pair, values[2*pair], values[2*pair+1])
			}
		}
		return values, err
	}
	write := func(pair int, value int64) error {
		tx, err := badger.BeginTransaction(t.Context(), OrdinaryBegin)
		if err != nil {
			return err
		}
		for _, number := range []int{2 * pair, 2*pair + 1} {
			node, err := tx.GetNode(t.Context(), NodeID(fmt.Sprintf("docs:n%d", number)))
			if err != nil {
				return err
			}
			node.Properties["short"] = value
			if err := tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node}); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	for pair := range writers {
		require.NoError(t, write(pair, -1))
	}
	done := make(chan struct{})
	var writing, reading sync.WaitGroup
	for range 2 {
		reading.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
					if _, err := pairs(); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
	}
	for pair := range writers {
		writing.Go(func() {
			for round := range int64(rounds) {
				if err := write(pair, round); err != nil {
					t.Error(err)
					return
				}
				if values, err := pairs(); err != nil || values[2*pair] != round {
					t.Errorf("pair %d: read %v after writing %d (%v)", pair, values[2*pair], round, err)
				}
			}
		})
	}
	writing.Wait()
	close(done)
	reading.Wait()
	overwriteNodeRecords(t, badger, selection.IDs[2*writers:])
	values, err := pairs()
	require.NoError(t, err, "the nodes no one wrote are still kept")
	require.Len(t, values, stored)
}

// One pass over the records pays as long as the records between the selected
// ones are short. The rest of the selection is looked up when they are not, and
// the answer is the same.
func TestNodeSelectionEndsAnExpensivePass(t *testing.T) {
	for name, size := range map[string]int{"short records": 10, "long records": 20 << 10} {
		t.Run(name, func(t *testing.T) {
			engine := createTestBadgerEngine(t)
			database := NewNamespacedEngine(engine, "docs")
			const stored = 2400
			selection := NodeSelection{Properties: []string{"short"}}
			for start := 0; start < stored; start += 200 {
				var nodes []*Node
				for index := start; index < start+200; index++ {
					id := NodeID(fmt.Sprintf("n%04d", index))
					nodes = append(nodes, &Node{ID: id, Properties: map[string]any{"short": int64(index), "long": strings.Repeat("x", size)}})
					if index%2 == 0 {
						selection.IDs = append(selection.IDs, id)
					}
				}
				require.NoError(t, engine.BulkCreateNodes(t.Context(), qualifiedNodes("docs:", nodes)))
			}
			read := newNodeSelectionRead(engine, NodeSelection{IDs: qualifiedNodeIDs("docs:", selection.IDs), Properties: selection.Properties}, func(int, *Node) error { return nil })
			require.NoError(t, engine.withReadView(t.Context(), func(*WriteBehindBuffer) {}, func(txn *badger.Txn) error {
				records, scope := read.recordOrder()
				onePass, err := read.readsInOnePass(t.Context(), len(records), scope)
				require.NoError(t, err)
				require.True(t, onePass)
				left, _, err := read.worker(txn, scope, read.answer).readRecords(t.Context(), records)
				require.NoError(t, err)
				require.Equal(t, size > nodeSelectionStepBytes, len(left) > 0, "%d records left to look up", len(left))
				return nil
			}))
			nodes := readSelection(t, database, selection)
			require.Len(t, nodes, stored/2)
			for position, node := range nodes {
				require.Equal(t, int64(2*position), node.Properties["short"])
			}
		})
	}
}

func qualifiedNodes(scope NodeID, nodes []*Node) []*Node {
	for _, node := range nodes {
		node.ID = scope + node.ID
	}
	return nodes
}

// A composite answers each ID from the constituent that holds it, as its batch read
// does, whether that constituent can select or not.
func TestCompositeNodeSelection(t *testing.T) {
	for name, wrap := range map[string]func(Engine) Engine{
		"selecting":     func(engine Engine) Engine { return engine },
		"not selecting": func(engine Engine) Engine { return engineWithoutSelection{engine} },
	} {
		t.Run(name, func(t *testing.T) {
			left, right := NewNamespacedEngine(createTestBadgerEngine(t), "left"), NewNamespacedEngine(createTestBadgerEngine(t), "right")
			selectionNodes(t, left, 30)
			selectionNodes(t, right, 60)
			composite := NewCompositeEngine(map[string]Engine{"a": wrap(left), "b": right}, map[string]string{"a": "left", "b": "right"}, map[string]string{"a": "read", "b": "read"})
			ids := []NodeID{"n45", "absent", "4:left:n3", "n45", "4:left:n7", "4:right:n7", "4:right:n59", "4:left:n59", "4:nowhere:n1", "", "n59"}
			whole, err := composite.BatchGetNodes(t.Context(), ids)
			require.NoError(t, err)
			require.Len(t, whole, 6)
			present := readSelection(t, composite, NodeSelection{IDs: ids, Presence: true})
			part := readSelection(t, composite, NodeSelection{IDs: ids, Properties: []string{"short"}})
			all := readSelection(t, composite, NodeSelection{IDs: ids})
			for position, id := range ids {
				want := whole[id]
				_, found := present[position]
				require.Equal(t, want != nil, found, "%q", id)
				if want == nil {
					require.NotContains(t, part, position)
					require.NotContains(t, all, position)
					continue
				}
				for _, got := range []*Node{part[position], all[position]} {
					require.Equal(t, want.ID, got.ID)
					require.Equal(t, want.Labels, got.Labels)
					require.Equal(t, want.RuntimeMetadata().Database, got.RuntimeMetadata().Database)
				}
				require.Equal(t, map[string]any{"short": want.Properties["short"]}, part[position].Properties)
				require.Equal(t, want.Properties, all[position].Properties)
			}
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, composite.ReadNodeSelection(canceled, NodeSelection{IDs: ids}, func(int, *Node) error { return nil }), context.Canceled)
			require.ErrorIs(t, composite.ReadNodeSelection(t.Context(), NodeSelection{IDs: ids}, func(int, *Node) error { return ErrInvalidID }), ErrInvalidID)
			require.ErrorIs(t, composite.ReadNodeSelection(t.Context(), NodeSelection{IDs: ids}, nil), ErrInvalidData)
		})
	}
}
