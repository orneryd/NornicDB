package storage

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// keptStateFixture holds one Doc with a unique uid that an update keeps.
func keptStateFixture(t *testing.T, buffered bool) *BadgerEngine {
	t.Helper()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true, synchronous: !buffered})
	require.NoError(t, engine.GetSchemaForNamespace("test").AddUniqueConstraint("doc_uid", "Doc", "uid"))
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u1", "v": int64(0)}})
	require.NoError(t, err)
	return engine
}

func keptStateBegin(t *testing.T, engine *BadgerEngine) *BadgerTransaction {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	return tx
}

// An update that read its node keeps one image of the stored version, not the
// statement's decode beside staging's own.
func TestUpdateKeepsOneImageOfTheStoredVersion(t *testing.T) {
	for _, read := range []string{"whole", "query", "unidentified"} {
		t.Run(read, func(t *testing.T) {
			engine := keptStateFixture(t, false)
			tx := keptStateBegin(t, engine)
			var before *Node
			var err error
			if read == "query" {
				before, err = tx.GetQueryNode(t.Context(), "test:held")
			} else {
				before, err = tx.GetNode(t.Context(), "test:held")
			}
			require.NoError(t, err)
			if read == "unidentified" {
				before = &Node{ID: before.ID, Labels: before.Labels, Properties: before.Properties}
			}
			after := CopyNode(before)
			after.Properties["v"] = int64(1)
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{Before: before, After: after}))
			if read == "unidentified" {
				require.NotNil(t, tx.operations[0].nodeObservedBefore, "an observation of unknown origin stays the evidence of the conflict check")
			} else {
				require.Nil(t, tx.operations[0].nodeObservedBefore)
			}
			require.NoError(t, tx.Commit())
			stored, err := engine.GetNode(t.Context(), "test:held")
			require.NoError(t, err)
			require.Equal(t, map[string]any{"uid": "u1", "v": int64(1)}, stored.Properties)
		})
	}
}

// An observation older than the version staging reads still conflicts.
func TestUpdateOfAnOlderObservationStillConflicts(t *testing.T) {
	engine := keptStateFixture(t, false)
	tx := keptStateBegin(t, engine)
	before, err := tx.GetNode(t.Context(), "test:held")
	require.NoError(t, err)
	peer := keptStateBegin(t, engine)
	require.NoError(t, peer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u2"}}}))
	require.NoError(t, peer.Commit())
	after := CopyNode(before)
	after.Properties["v"] = int64(1)
	err = tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{Before: before, After: after})
	if err == nil {
		err = tx.Commit()
	}
	require.ErrorIs(t, err, ErrConflict)
}

// Only a unique value that an update takes or frees is locked and orders its
// publication.
func TestKeptUniqueValueNeedsNoLockAndNoPublicationKey(t *testing.T) {
	doc := func(uid any, labels ...string) *Node {
		return &Node{ID: "test:held", Labels: labels, Properties: map[string]any{"uid": uid, "v": int64(1)}}
	}
	for _, scenario := range []struct {
		name   string
		update []*Node
		values int
	}{
		{"kept", []*Node{doc("u1", "Doc")}, 0},
		{"changed", []*Node{doc("u2", "Doc")}, 1},
		{"changed and back", []*Node{doc("u2", "Doc"), doc("u1", "Doc")}, 0},
		{"label lost and back", []*Node{doc("u1"), doc("u1", "Doc")}, 0},
		{"label lost", []*Node{doc("u1")}, 0},
		{"deleted and created again", []*Node{nil, doc("u1", "Doc")}, 0},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			engine := keptStateFixture(t, false)
			tx := keptStateBegin(t, engine)
			deleted := false
			for _, after := range scenario.update {
				if after == nil {
					require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:held", CascadeEdges))
					deleted = true
					continue
				}
				if deleted {
					_, err := tx.CreateNode(t.Context(), after)
					require.NoError(t, err)
					continue
				}
				require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: after}))
			}
			prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: scenario.name})
			require.NoError(t, err)
			defer prepared.Abort()
			schema := engine.GetSchemaForNamespace("test")
			schema.uniqueConstraintCommitLocksMu.Lock()
			values := 0
			for key := range schema.uniqueConstraintCommitLocks {
				if key.entityKind == 0 {
					values++
				}
			}
			schema.uniqueConstraintCommitLocksMu.Unlock()
			require.Equal(t, scenario.values, values)

			view, err := capturePublicationConstraintView(t.Context(), schema)
			require.NoError(t, err)
			keys, err := appendOperationPublicationKeys(t.Context(), nil, &view, tx.operations)
			require.NoError(t, err)
			ordered := map[any]bool{}
			for _, key := range keys {
				if unique, ok := key.(publicationUniqueKey); ok {
					ordered[unique.value.value] = true
				}
			}
			switch scenario.name {
			case "kept":
				require.Empty(t, ordered)
			case "changed", "changed and back":
				require.Len(t, ordered, 2, "the value freed and the value taken order the publication")
			default:
				require.Len(t, ordered, 1)
			}
		})
	}
}

// The commit of an update waits, prepared, while peers ask for the value its
// node keeps. A CREATE that never touches the node must find the committed
// holder, and a peer that would take the value from the node must wait.
func TestPeersOfAPreparedUpdateFindTheKeptUniqueValue(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("buffered=%v", buffered), func(t *testing.T) {
			engine := keptStateFixture(t, buffered)
			tx := keptStateBegin(t, engine)
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u1", "v": int64(1)}}}))
			prepared, err := tx.PrepareEntityCommit(context.Background(), EntityCommitRequest{LogicalID: "kept"})
			require.NoError(t, err)
			defer prepared.Abort()

			create := func(id NodeID, uid string) error {
				peer := keptStateBegin(t, engine)
				if _, err := peer.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"uid": uid}}); err != nil {
					return err
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				return peer.CommitContext(ctx)
			}
			var violation *ConstraintViolationError
			require.ErrorAs(t, create("test:other", "u1"), &violation, "the committed holder is found while its update commits")

			taker := keptStateBegin(t, engine)
			require.NoError(t, taker.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u2"}}}))
			taken := make(chan error, 1)
			go func() { taken <- taker.CommitContext(context.Background()) }()
			select {
			case err := <-taken:
				require.ErrorIs(t, err, ErrConflict, "nobody takes the value from the node before its update ends")
				taken <- err
			case <-time.After(150 * time.Millisecond):
			}
			require.NoError(t, prepared.Commit(nil))
			require.ErrorIs(t, <-taken, ErrConflict)

			require.ErrorAs(t, create("test:other", "u1"), &violation)
			free := keptStateBegin(t, engine)
			require.NoError(t, free.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u3"}}}))
			require.NoError(t, free.Commit())
			require.NoError(t, create("test:other", "u1"), "a freed value can be taken")
			require.ErrorAs(t, create("test:third", "u3"), &violation)
		})
	}
}

func keptLists() map[string]any {
	return map[string]any{"uid": "u1", "v": int64(0), "text": strings.Repeat("word ", 400), "starts": []int64{1, 2, 3}, "names": []string{"a", "b"},
		"weights": []float64{0.5, 1.5}, "flags": []bool{true, false}, "empty": []string{}, "nested": map[string]any{"starts": []int64{7}}}
}

func requireSameList(t *testing.T, a, b any, message string) {
	t.Helper()
	require.Equal(t, a, b)
	require.Equal(t, reflect.ValueOf(a).Pointer(), reflect.ValueOf(b).Pointer(), message)
}

// The predecessor, the staged image, the published image and the count-only
// pair of an update hold an unchanged list once, and nobody outside can write
// through it.
func TestUpdateHoldsAnUnchangedListOnce(t *testing.T) {
	engine := keptStateFixture(t, false)
	seed := keptLists()
	seed["uid"] = "u9"
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:lists", Labels: []string{"Doc"}, Properties: seed})
	require.NoError(t, err)
	want := CopyNode(&Node{Properties: seed}).Properties
	want["v"] = int64(2)
	want["starts"] = []int64{4}
	want["empty"] = []any{} // as storage returns every empty list

	require.NoError(t, engine.OnNodeUpdated(func(node *Node) {
		node.Properties["names"].([]string)[0] = "listener"
		node.Properties["nested"].(map[string]any)["starts"].([]int64)[0] = -1
	}))
	tx := keptStateBegin(t, engine)
	for step, change := range []map[string]any{{"v": int64(1)}, {"v": int64(2), "starts": []int64{4}}} {
		before, err := tx.GetNode(t.Context(), "test:lists")
		require.NoError(t, err)
		after := CopyNode(before)
		for name, value := range change {
			after.Properties[name] = value
		}
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{Before: before, After: after}))
		for _, handedOut := range []*Node{before, after} {
			handedOut.Properties["names"].([]string)[0] = "caller"
			handedOut.Properties["weights"].([]float64)[0] = -1
			handedOut.Properties["nested"].(map[string]any)["starts"].([]int64)[0] = -1
		}
		view, err := tx.GetNode(t.Context(), "test:lists")
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, view.Properties["names"], "step %d", step)
		view.Properties["names"].([]string)[1] = "reader"
	}
	first := tx.operations[0].OldNode
	for _, operation := range tx.operations {
		for _, name := range []string{"names", "weights", "flags"} {
			requireSameList(t, first.Properties[name], operation.Node.Properties[name], name)
			requireSameList(t, first.Properties[name], operation.OldNode.Properties[name], name)
		}
	}
	require.Equal(t, []int64{1, 2, 3}, first.Properties["starts"])
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "lists"})
	require.NoError(t, err)
	defer prepared.Abort()
	last := prepared.operations[len(prepared.operations)-1].Node
	requireSameList(t, first.Properties["names"], last.Properties["names"], "the published image refers to the same list")
	prepared.Operations()[0].OldNode.Properties["names"].([]string)[0] = "diagnostic"
	prepared.Changes()[0].BeforeNode.Properties["names"].([]string)[0] = "diagnostic"
	require.NoError(t, prepared.Commit(nil))

	for range 2 {
		stored, err := engine.GetNode(t.Context(), "test:lists")
		require.NoError(t, err)
		require.Equal(t, want, stored.Properties)
		stored.Properties["names"].([]string)[0] = "reader"
	}
}

// A delete holds the one image it read: the count takes that image.
func TestDeleteHoldsOneImage(t *testing.T) {
	engine := keptStateFixture(t, false)
	var deleted atomic.Int64
	require.NoError(t, engine.InitializeStoredEntityObserver("test", func(s StoredEntitySnapshot) (StoredEntityObserver, error) {
		return s.ObserveCounts(func(_ string, nodes, _ int64) (func(), error) { return func() { deleted.Add(nodes) }, nil }), nil
	}, nil))
	for _, scenario := range []string{"stored", "updated before", "created before"} {
		t.Run(scenario, func(t *testing.T) {
			deleted.Store(0)
			id := NodeID("test:held")
			tx := keptStateBegin(t, engine)
			switch scenario {
			case "updated before":
				require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u1", "v": int64(5)}}}))
			case "created before":
				id = "test:fresh"
				_, err := tx.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u5"}})
				require.NoError(t, err)
			}
			require.NoError(t, tx.DeleteGraphNode(t.Context(), id, CascadeEdges))
			prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: scenario})
			require.NoError(t, err)
			if scenario == "created before" {
				require.Empty(t, prepared.changes)
				require.NoError(t, prepared.Commit(nil))
				require.Zero(t, deleted.Load())
				return
			}
			require.Same(t, tx.operations[0].OldNode, prepared.changes[0].BeforeNode)
			require.Equal(t, int64(0), prepared.changes[0].BeforeNode.Properties["v"], "the count compares with the stored node")
			require.Nil(t, prepared.changes[0].AfterNode)
			if scenario == "stored" {
				prepared.Abort()
				return
			}
			require.NoError(t, prepared.Commit(nil))
			require.EqualValues(t, -1, deleted.Load())
		})
	}
}

// Whoever keeps an ended transaction keeps none of its images.
func TestEndedTransactionHoldsNoImages(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for _, commit := range []bool{true, false} {
			t.Run(fmt.Sprintf("buffered=%v/commit=%v", buffered, commit), func(t *testing.T) {
				engine := keptStateFixture(t, buffered)
				tx := keptStateBegin(t, engine)
				require.NoError(t, tx.SetImplicit(true))
				require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u1", "v": int64(1)}}}))
				_, err := tx.CreateNode(t.Context(), &Node{ID: "test:new", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u2"}})
				require.NoError(t, err)
				require.NoError(t, tx.CreateEdge(t.Context(), &Edge{ID: "test:edge", StartNode: "test:held", EndNode: "test:new", Type: "NEXT"}))
				count := tx.OperationCount()
				if commit {
					require.NoError(t, tx.Commit())
				} else {
					require.NoError(t, tx.Rollback())
				}
				require.Nil(t, tx.operations)
				require.Nil(t, tx.pendingNodes)
				require.Nil(t, tx.pendingEdges)
				require.Nil(t, tx.pendingIndex)
				require.Nil(t, tx.badgerTx, "Badger's transaction keeps every encoded body it was given")
				require.Empty(t, tx.pendingWrites)
				require.Equal(t, count, tx.OperationCount(), "the number of its operations stays known")
				require.Equal(t, count, tx.PendingChanges(false).Operations)
				stored, err := engine.GetNode(t.Context(), "test:held")
				require.NoError(t, err)
				require.Equal(t, commit, stored.Properties["v"] == int64(1))
			})
		}
	}
}

// Two values of one key that validation tells apart are not one kept value: the
// update takes the new one, so a peer that wants it waits for the commit.
func TestCompositeValueUnderAnEqualKeyIsNotKept(t *testing.T) {
	for _, rule := range []ConstraintType{ConstraintNodeKey, ConstraintUnique} {
		for _, buffered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/buffered=%v", rule, buffered), func(t *testing.T) {
				engine := keptStateFixture(t, buffered)
				require.NoError(t, engine.GetSchemaForNamespace("test").AddConstraint(Constraint{Name: "pair", Type: rule, Label: "Pair", Properties: []string{"tenant", "part"}}))
				pair := func(id NodeID, value any) *Node {
					return &Node{ID: id, Labels: []string{"Pair"}, Properties: map[string]any{"tenant": "same", "part": map[string]any{"k": value}}}
				}
				for id, value := range map[NodeID]int64{"test:a": 1, "test:b": 2} {
					_, err := engine.CreateNode(t.Context(), pair(id, value))
					require.NoError(t, err)
				}
				tx := keptStateBegin(t, engine)
				require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: pair("test:a", float64(1))}))
				prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "pair"})
				require.NoError(t, err)
				defer prepared.Abort()
				peer := keptStateBegin(t, engine)
				err = peer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: pair("test:b", float64(1))})
				if err == nil {
					limited, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
					defer cancel()
					err = peer.CommitContext(limited)
				}
				require.Error(t, err, "the peer cannot take the value while the update commits")
				require.NoError(t, prepared.Commit(nil))
				require.NoError(t, engine.FlushWriteBehind(context.Background()))
				first, err := engine.GetNode(t.Context(), "test:a")
				require.NoError(t, err)
				second, err := engine.GetNode(t.Context(), "test:b")
				require.NoError(t, err)
				require.NotEqual(t, first.Properties, second.Properties, "two nodes hold one composite value")
			})
		}
	}
}

// A write whose node a label scan of the transaction already read, and a delete
// of a node the transaction updated, hold an unchanged list once.
func TestWriteAfterAScanAndDeleteAfterAnUpdateHoldAnUnchangedListOnce(t *testing.T) {
	for _, read := range []string{"scan", "repeated reads"} {
		t.Run(read, func(t *testing.T) {
			engine := keptStateFixture(t, false)
			seed := keptLists()
			seed["uid"] = "u9"
			_, err := engine.CreateNode(t.Context(), &Node{ID: "test:lists", Labels: []string{"Doc"}, Properties: seed, ChunkEmbeddings: chunkVectors(2, 8, 1), EmbedMeta: map[string]any{"chunk_count": 2}})
			require.NoError(t, err)
			tx := keptStateBegin(t, engine)
			if read == "scan" {
				require.NoError(t, tx.StreamNodesByLabelProjected(t.Context(), "Doc", nil, func(node *Node) error {
					if names, ok := node.Properties["names"].([]string); ok {
						names[0] = "visitor"
					}
					return nil
				}))
			}
			var before *Node
			for range 3 {
				before, err = tx.GetNode(t.Context(), "test:lists")
				require.NoError(t, err)
			}
			kept := tx.snapshotLabelNodeByID["test:lists"]
			if read != "scan" {
				kept = tx.snapshotPrefixNodeByID["test:lists"]
			}
			after := CopyNode(before)
			after.Properties["v"] = int64(1)
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{Before: before, After: after}))
			require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:lists", CascadeEdges))
			require.Len(t, tx.operations, 2)
			images := []*Node{tx.operations[0].OldNode, tx.operations[0].Node, tx.operations[1].OldNode}
			if kept != nil {
				images = append(images, kept)
			} else {
				require.NotEqual(t, "scan", read, "the scan keeps its nodes")
			}
			for _, image := range images[1:] {
				for _, name := range []string{"names", "weights", "flags", "starts"} {
					requireSameList(t, images[0].Properties[name], image.Properties[name], name)
				}
			}
			require.Equal(t, []string{"a", "b"}, images[0].Properties["names"])
			require.NoError(t, tx.Commit())
			_, err = engine.GetNode(t.Context(), "test:lists")
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}

// countedMix stages one change of every kind and prepares its commit.
func countedMix(t *testing.T, buffered, counts bool) (*BadgerTransaction, *PreparedEntityCommit) {
	t.Helper()
	engine := keptStateFixture(t, buffered)
	for _, name := range []string{"changed", "deleted", "changed-deleted", "end"} {
		seed := keptLists()
		seed["uid"] = name
		node := &Node{ID: NodeID("test:" + name), Labels: []string{"Doc"}, Properties: seed}
		if name == "changed" {
			node.ChunkEmbeddings, node.EmbedMeta = chunkVectors(2, 8, 1), map[string]any{"chunk_count": 2}
		}
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	edge := func(name, start string, weight int64) *Edge {
		return &Edge{ID: EdgeID("test:" + name), StartNode: NodeID("test:" + start), EndNode: "test:end", Type: "NEXT", Properties: map[string]any{"weight": weight}}
	}
	for name, start := range map[string]string{"edge-changed": "changed", "edge-deleted": "changed", "edge-with-node": "deleted"} {
		require.NoError(t, engine.CreateEdge(t.Context(), edge(name, start, 1)))
	}
	require.NoError(t, engine.InitializeStoredEntityObserver("test", func(s StoredEntitySnapshot) (StoredEntityObserver, error) {
		if counts {
			return s.ObserveCounts(func(string, int64, int64) (func(), error) { return func() {}, nil }), nil
		}
		return func(StoredEntityPublication) (func(), error) { return func() {}, nil }, nil
	}, nil))
	if buffered { // the predecessors of these are in the write-behind buffer again
		for _, name := range []string{"changed", "deleted"} {
			node, err := engine.GetNode(t.Context(), NodeID("test:"+name))
			require.NoError(t, err)
			node.Properties["v"] = int64(9)
			require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
		}
		require.NoError(t, engine.UpdateEdge(t.Context(), EdgeUpdateRequest{After: edge("edge-changed", "changed", 5)}))
	}
	tx := keptStateBegin(t, engine)
	require.NoError(t, tx.SetImplicit(true))
	change := func(id NodeID) {
		node, err := tx.GetNode(t.Context(), id)
		require.NoError(t, err)
		node.Properties["v"] = int64(2)
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node}))
	}
	for _, id := range []NodeID{"test:created", "test:created-deleted"} {
		_, err := tx.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"uid": string(id), "names": []string{"n"}}})
		require.NoError(t, err)
	}
	change("test:changed")
	change("test:changed")
	change("test:changed-deleted")
	for _, id := range []NodeID{"test:changed-deleted", "test:created-deleted", "test:deleted"} {
		require.NoError(t, tx.DeleteGraphNode(t.Context(), id, CascadeEdges))
	}
	require.NoError(t, tx.CreateEdge(t.Context(), edge("edge-created", "created", 1)))
	require.NoError(t, tx.UpdateEdge(t.Context(), EdgeUpdateRequest{After: edge("edge-changed", "changed", 2)}))
	require.NoError(t, tx.DeleteEdge(t.Context(), "test:edge-deleted"))
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "mix"})
	require.NoError(t, err)
	t.Cleanup(prepared.Abort)
	require.Equal(t, counts, prepared.countsOnly)
	return tx, prepared
}

// An accounting that only counts gets the same stored states as one that
// measures bytes, but from the images the operations hold.
func TestCountOnlyChangesNameTheImagesOfTheOperations(t *testing.T) {
	describe := func(changes []StoredEntityChange) map[string]string {
		described := map[string]string{}
		for _, change := range changes {
			for side, node := range map[string]*Node{"before ": change.BeforeNode, "after ": change.AfterNode} {
				if node != nil {
					described[side+string(node.ID)] = fmt.Sprint(node.Labels, node.Properties, node.ChunkEmbeddings, node.EmbedMeta)
				}
			}
			for side, edge := range map[string]*Edge{"before ": change.BeforeEdge, "after ": change.AfterEdge} {
				if edge != nil {
					described[side+string(edge.ID)] = fmt.Sprint(edge.Type, edge.StartNode, edge.EndNode, edge.Properties)
				}
			}
		}
		return described
	}
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("buffered=%v", buffered), func(t *testing.T) {
			_, complete := countedMix(t, buffered, false)
			tx, counted := countedMix(t, buffered, true)
			want := describe(complete.Changes())
			require.Len(t, want, 10)
			require.Equal(t, want, describe(counted.Changes()))
			nodes, edges := counted.CountDelta()
			require.EqualValues(t, -1, nodes)
			require.EqualValues(t, -1, edges)

			held := map[any]bool{}
			for _, op := range tx.operations {
				for _, node := range []*Node{op.OldNode, op.Node} {
					if node != nil {
						held[reflect.ValueOf(node.Properties).Pointer()] = true
					}
				}
				for _, edge := range []*Edge{op.OldEdge, op.Edge} {
					if edge != nil {
						held[edge] = true
					}
				}
			}
			for _, change := range counted.changes {
				for _, node := range []*Node{change.BeforeNode, change.AfterNode} {
					if node != nil {
						require.True(t, held[reflect.ValueOf(node.Properties).Pointer()], "%s has an image of its own", node.ID)
					}
				}
				for _, edge := range []*Edge{change.BeforeEdge, change.AfterEdge} {
					if edge != nil {
						// No operation holds the relationship a node takes with it.
						require.Equal(t, edge.ID != "test:edge-with-node", held[edge], "%s", edge.ID)
					}
				}
			}
			for i, op := range counted.operations {
				require.Same(t, tx.operations[i].OldEdge, op.OldEdge)
			}
		})
	}
}

// The diagnostic images of a prepared commit stay as they were prepared, while
// the write-behind buffer takes the commit over.
func TestCountOnlyChangesStayAsPreparedWhileTheBufferTakesThemOver(t *testing.T) {
	engine := keptStateFixture(t, true)
	require.NoError(t, engine.InitializeStoredEntityObserver("test", func(s StoredEntitySnapshot) (StoredEntityObserver, error) {
		return s.ObserveCounts(func(string, int64, int64) (func(), error) { return func() {}, nil }), nil
	}, nil))
	tx := keptStateBegin(t, engine)
	require.NoError(t, tx.SetImplicit(true))
	for i := range 32 {
		_, err := tx.CreateNode(t.Context(), &Node{ID: NodeID(fmt.Sprintf("test:item%d", i)), Labels: []string{"Item"}, Properties: map[string]any{"a": []int64{0, 1, 2}}})
		require.NoError(t, err)
	}
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "diagnostic"})
	require.NoError(t, err)
	defer prepared.Abort()
	require.True(t, prepared.countsOnly)
	initial := prepared.Changes()
	require.Len(t, initial, 32)
	start := make(chan struct{})
	var readers sync.WaitGroup
	for range 2 {
		readers.Go(func() {
			<-start
			for range 60 {
				_ = prepared.Changes()
			}
		})
	}
	close(start)
	require.NoError(t, prepared.Commit(nil))
	readers.Wait()
	for i, change := range prepared.Changes() {
		require.Equal(t, initial[i].AfterNode.EmbeddingRevision(), change.AfterNode.EmbeddingRevision())
	}
}
