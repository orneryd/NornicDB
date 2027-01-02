package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
	"weak"

	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestPublishedEntityChangesReadsThroughTheCapturedCut(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	other := NewNamespacedEngine(engine, "other")
	ctx := t.Context()
	changes, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	require.NotNil(t, changes)
	from := changes.Cut()
	_, err = other.CreateNode(ctx, &Node{ID: "neighbour"})
	require.NoError(t, err)
	_, err = ns.CreateNode(ctx, &Node{ID: "a", Properties: map[string]any{"value": "captured"}})
	require.NoError(t, err)
	_, err = ns.CreateNode(ctx, &Node{ID: "b"})
	require.NoError(t, err)
	require.NoError(t, ns.CreateEdge(ctx, &Edge{ID: "edge", StartNode: "a", EndNode: "b", Type: "LINK"}))
	snapshot, err := OpenPublishedEntitySnapshot(ctx, ns, false)
	require.NoError(t, err)
	defer snapshot.Close()
	cut := snapshot.PublishedCut()
	nodes, edges, complete := changes.Between(from, cut)
	require.True(t, complete)
	require.ElementsMatch(t, []NodeID{"a", "b"}, nodes)
	require.Empty(t, edges)
	node, err := ns.GetNode(ctx, "a")
	require.NoError(t, err)
	node.Properties["value"] = "after"
	require.NoError(t, ns.UpdateNode(ctx, NodeUpdateRequest{After: node}))
	captured, err := snapshot.GetQueryNode(ctx, "a")
	require.NoError(t, err)
	require.Equal(t, "captured", captured.Properties["value"])
	changes.Advance(cut)
	nodes, edges, complete = changes.Between(cut, changes.Cut())
	require.True(t, complete)
	require.Equal(t, []NodeID{"a"}, nodes)
	require.Empty(t, edges)
}

func TestPublishedEntityChangesOverflowRequiresNewBaseline(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	changes, err := NewPublishedEntityChanges(ns, true)
	require.NoError(t, err)
	require.NotNil(t, changes)
	changes.log.maxBytes = 1 << 10
	from := changes.Cut()
	later := PublishedEntityCut{oracle: from.oracle, version: from.version + 2}
	changes.log.record("docs:"+strings.Repeat("x", 1<<10), later.version)
	_, _, complete := changes.Between(from, later)
	require.False(t, complete)

	after := PublishedEntityCut{oracle: from.oracle, version: later.version + 1}
	changes.log.record("docs:edge", after.version)
	nodes, edges, complete := changes.Between(later, after)
	require.True(t, complete)
	require.Empty(t, nodes)
	require.Equal(t, []EdgeID{"edge"}, edges)
}

// When the record is full, the changes that only an idle reader needs go first, and
// never those of a reader that is reading its whole copy. What is not published yet
// stays, so a copy that begins now is covered.
func TestPublishedEntityChangesFullRecord(t *testing.T) {
	for _, held := range []bool{false, true} {
		t.Run(fmt.Sprintf("held=%v", held), func(t *testing.T) {
			ns := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
			slow, err := NewPublishedEntityChanges(ns, false)
			require.NoError(t, err)
			busy, err := NewPublishedEntityChanges(ns, false)
			require.NoError(t, err)
			require.Same(t, slow.log, busy.log)
			const room = 100
			name := func(version int) string { return fmt.Sprintf("docs:%06d", version) }
			slow.log.maxBytes = room * publishedEntityBytes(name(1))
			slow.Hold(held)
			from := slow.Cut()
			at := func(version int) PublishedEntityCut {
				return PublishedEntityCut{oracle: from.oracle, version: from.version + uint64(version)}
			}
			for i := 1; i <= room; i++ {
				slow.log.record(name(i), at(i).version)
			}
			from.oracle.advanceTo(at(room - 5).version) // the last five wait
			nodes, _, complete := slow.Between(from, at(room))
			require.True(t, complete, "what fits is held")
			require.Len(t, nodes, room)
			busy.Advance(at(room - 20))
			slow.log.record(name(room+1), at(room+1).version)
			_, _, complete = slow.Between(from, at(room+1))
			require.False(t, complete, "past the bound the slow reader starts anew")
			begun, _, covered := slow.Between(at(room-5), at(room+1))
			require.True(t, covered, "what was not published is still there")
			require.Len(t, begun, 6)
			nodes, _, complete = busy.Between(at(room-20), at(room+1))
			if held {
				require.False(t, complete, "a held reader is not given up for a busy one: the record is full for both")
				return
			}
			require.True(t, complete, "the busy reader keeps what it needs")
			require.Len(t, nodes, 21)
		})
	}
}

func TestPublishedEntityChangesLeavesOutOtherLabels(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	ctx := t.Context()
	put := func(id string, labels ...string) {
		_, err := ns.CreateNode(ctx, &Node{ID: NodeID(id), Labels: labels, Properties: map[string]any{"n": int64(0)}})
		require.NoError(t, err)
	}
	put("doc", "Doc")
	put("both", "Other", "Doc")
	put("other", "Other")
	put("bare")
	require.NoError(t, ns.CreateEdge(ctx, &Edge{ID: "says", StartNode: "doc", EndNode: "other", Type: "SAYS"}))
	require.NoError(t, ns.CreateEdge(ctx, &Edge{ID: "links", StartNode: "doc", EndNode: "other", Type: "LINKS"}))
	docs, err := NewPublishedEntityChanges(ns, false, "Doc")
	require.NoError(t, err)
	all, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	says, err := NewPublishedEntityChanges(ns, true, "SAYS")
	require.NoError(t, err)
	edit := func(id string, change func(*Node)) func() {
		return func() {
			node, err := ns.GetNode(ctx, NodeID(id))
			require.NoError(t, err)
			change(node)
			require.NoError(t, ns.UpdateNode(ctx, NodeUpdateRequest{After: node}))
		}
	}
	inTransaction := func(work func(tx *BadgerTransaction)) func() {
		return func() {
			tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			work(tx)
			require.NoError(t, tx.Commit())
		}
	}
	for _, step := range []struct {
		name      string
		do        func()
		docs, all []NodeID
		says      []EdgeID
	}{
		{"a node of the label", func() { put("new-doc", "Doc") }, []NodeID{"new-doc"}, []NodeID{"new-doc"}, nil},
		{"a node of another label", func() { put("new-other", "Other") }, nil, []NodeID{"new-other"}, nil},
		{"a property", edit("doc", func(n *Node) { n.Properties["n"] = int64(1) }), []NodeID{"doc"}, []NodeID{"doc"}, nil},
		{"a property of another label", edit("other", func(n *Node) { n.Properties["n"] = int64(1) }), nil, []NodeID{"other"}, nil},
		{"the label comes", edit("other", func(n *Node) { n.Labels = []string{"Other", "Doc"} }), []NodeID{"other"}, []NodeID{"other"}, nil},
		{"the label goes", edit("both", func(n *Node) { n.Labels = []string{"Other"} }), []NodeID{"both"}, []NodeID{"both"}, nil},
		{"all labels go", edit("other", func(n *Node) { n.Labels = nil }), []NodeID{"other"}, []NodeID{"other"}, nil},
		{"several nodes in one commit", inTransaction(func(tx *BadgerTransaction) {
			for _, node := range []*Node{{ID: "docs:t1", Labels: []string{"Other"}}, {ID: "docs:t2", Labels: []string{"Doc"}}, {ID: "docs:t3", Labels: []string{"Third"}}} {
				_, err := tx.CreateNode(ctx, node)
				require.NoError(t, err)
			}
		}), []NodeID{"t2"}, []NodeID{"t1", "t2", "t3"}, nil},
		{"deleted and made again without the label", inTransaction(func(tx *BadgerTransaction) {
			require.NoError(t, tx.DeleteGraphNode(ctx, "docs:t2", CascadeEdges))
			_, err := tx.CreateNode(ctx, &Node{ID: "docs:t2", Labels: []string{"Other"}})
			require.NoError(t, err)
		}), []NodeID{"t2"}, []NodeID{"t2"}, nil},
		{"a relationship of the type", func() {
			require.NoError(t, ns.CreateEdge(ctx, &Edge{ID: "says-2", StartNode: "doc", EndNode: "bare", Type: "SAYS"}))
		}, nil, nil, []EdgeID{"says-2"}},
		{"a relationship of another type", func() {
			require.NoError(t, ns.CreateEdge(ctx, &Edge{ID: "links-2", StartNode: "doc", EndNode: "bare", Type: "LINKS"}))
		}, nil, nil, nil},
		{"a node is deleted", func() { require.NoError(t, ns.DeleteNode(ctx, "new-doc")) }, []NodeID{"new-doc"}, []NodeID{"new-doc"}, nil},
	} {
		t.Run(step.name, func(t *testing.T) {
			from := docs.Cut()
			step.do()
			at := docs.Cut()
			require.False(t, from.SameCut(at))
			nodes, _, complete := docs.Between(from, at)
			require.True(t, complete)
			require.ElementsMatch(t, step.docs, nodes)
			nodes, _, complete = all.Between(from, at)
			require.True(t, complete)
			require.ElementsMatch(t, step.all, nodes)
			_, edges, complete := says.Between(from, at)
			require.True(t, complete)
			require.ElementsMatch(t, step.says, edges)
		})
	}
	// A commit that does not name the labels is kept, whatever they are.
	from := docs.Cut()
	at := PublishedEntityCut{oracle: from.oracle, version: from.version + 1}
	unnamed := reportGathering{wanted: true}
	unnamed.add(AffectedFact{NodeID: "docs:somebody"})
	unnamed.add(AffectedFact{NodeID: "docs:somebody", Label: "Other"})
	entities, _, named := unnamed.end()
	docs.log.take(reportedCommit{version: at.version, named: named, entities: entities})
	nodes, _, complete := docs.Between(from, at)
	require.True(t, complete)
	require.Equal(t, []NodeID{"somebody"}, nodes)
}

// The snapshot's scan is the engine's scan at an earlier moment: the same nodes with
// the same properties, by label and without one, whatever is written behind it.
func TestPublishedEntitySnapshotStreamsNodes(t *testing.T) {
	ns := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	other := NewNamespacedEngine(ns.GetInnerEngine(), "docs2")
	ctx := t.Context()
	for i := range 30 {
		labels := [][]string{{"Doc"}, {"Other"}, {"Other", "Doc"}, nil}[i%4]
		node := &Node{ID: NodeID(fmt.Sprintf("n%02d", i)), Labels: labels, Properties: map[string]any{"text": fmt.Sprint("text ", i), "list": []any{int64(i), "x"}, "big": strings.Repeat("y", 100)}}
		_, err := ns.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	_, err := other.CreateNode(ctx, &Node{ID: "n99", Labels: []string{"Doc"}, Properties: map[string]any{"text": "foreign"}})
	require.NoError(t, err)
	read := func(stream func(context.Context, StreamNodesOptions, func(*Node) error) error, opts StreamNodesOptions) map[NodeID]*Node {
		got := map[NodeID]*Node{}
		require.NoError(t, stream(ctx, opts, func(node *Node) error {
			if opts.Label == "" || slices.Contains(node.Labels, opts.Label) {
				require.NotContains(t, got, node.ID)
				got[node.ID] = node
			}
			return nil
		}))
		return got
	}
	shapes := []StreamNodesOptions{
		{QueryNodes: true, ApplyDecayFilter: true},
		{Label: "Doc", Projection: []string{"text", "list"}, Unordered: true, ApplyDecayFilter: true},
		{Projection: []string{"text"}, Unordered: true, ApplyDecayFilter: true},
	}
	var before []map[NodeID]*Node
	for _, shape := range shapes {
		before = append(before, read(ns.StreamNodesWithOptions, shape))
	}
	snapshot, err := OpenPublishedEntitySnapshot(ctx, ns, false)
	require.NoError(t, err)
	defer snapshot.Close()
	require.NoError(t, ns.DeleteNode(ctx, "n00"))
	node, err := ns.GetNode(ctx, "n04")
	require.NoError(t, err)
	node.Properties["text"], node.Labels = "later", []string{"Other"}
	require.NoError(t, ns.UpdateNode(ctx, NodeUpdateRequest{After: node}))
	_, err = ns.CreateNode(ctx, &Node{ID: "n50", Labels: []string{"Doc"}})
	require.NoError(t, err)
	for i, shape := range shapes {
		got := read(snapshot.StreamNodesWithOptions, shape)
		require.Len(t, got, []int{30, 15, 30}[i])
		for id, want := range before[i] {
			require.Contains(t, got, id)
			require.Equal(t, want.Labels, got[id].Labels)
			require.Equal(t, want.Properties, got[id].Properties)
		}
	}
	require.NotContains(t, before[1]["n00"].Properties, "big", "only the named properties are read")
}

// A record that begins while commits wait behind one that is still being written covers
// them all, although they reported before it began, and needs no wait.
func TestPublishedEntityChangesBeginsWhileCommitsAreUnderWay(t *testing.T) {
	ns := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	registry := &ns.GetInnerEngine().(*BadgerEngine).nodePresences
	ctx := t.Context()
	// The first node with a label waits for a commit of its own, which numbers the label.
	_, err := ns.CreateNode(ctx, &Node{ID: "before", Labels: []string{"Doc", "Other"}})
	require.NoError(t, err)
	// Reports are kept while the store has a record; this one is of another label.
	other, err := NewPublishedEntityChanges(ns, false, "Third")
	require.NoError(t, err)
	defer runtime.KeepAlive(other)
	release, err := HoldPublicationForTesting(ns)
	require.NoError(t, err)
	t.Cleanup(release)
	var waiting sync.WaitGroup
	for i := range 20 {
		waiting.Go(func() {
			_, err := ns.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("n%02d", i)), Labels: []string{[]string{"Doc", "Other"}[i%2]}})
			if err != nil {
				t.Error(err)
			}
		})
	}
	require.Eventually(t, func() bool {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		return len(registry.unpublished.commits) > 0
	}, 10*time.Second, time.Millisecond, "a commit has reported and waits")
	changes, err := NewPublishedEntityChanges(ns, false, "Doc")
	require.NoError(t, err)
	ended, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, changes.WaitCovered(ended), "nothing to wait for")
	snapshot, err := OpenPublishedEntitySnapshot(ctx, ns, false)
	require.NoError(t, err)
	defer snapshot.Close()
	from := snapshot.PublishedCut()
	require.Error(t, func() error { _, err := snapshot.ReadNode(ctx, "n00"); return err }(), "the snapshot has none of them")
	release()
	waiting.Wait()
	nodes, _, complete := changes.Between(from, changes.Cut())
	require.True(t, complete)
	slices.Sort(nodes)
	var want []NodeID
	for i := 0; i < 20; i += 2 {
		want = append(want, NodeID(fmt.Sprintf("n%02d", i)))
	}
	require.Equal(t, want, nodes)
	_, err = ns.CreateNode(ctx, &Node{ID: "after"})
	require.NoError(t, err)
	registry.mu.Lock()
	defer registry.mu.Unlock()
	require.Empty(t, registry.unpublished.commits, "what is published is not kept")
	require.Zero(t, registry.unpublished.bytes)
}

// A store without a record of changes keeps nothing of what is reported. Its first
// record begins after the commits that had reported by then, and misses none.
func TestPublishedEntityChangesNothingIsKeptWithoutARecord(t *testing.T) {
	ns := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	registry := &ns.GetInnerEngine().(*BadgerEngine).nodePresences
	ctx := t.Context()
	release, err := HoldPublicationForTesting(ns)
	require.NoError(t, err)
	t.Cleanup(release)
	created := make(chan error, 1)
	create := func(id NodeID) {
		_, err := ns.CreateNode(ctx, &Node{ID: id, Labels: []string{"Doc"}})
		created <- err
	}
	kept := func() (commits int, missed uint64) {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		return len(registry.unpublished.commits), registry.unpublished.missed
	}
	_, before := kept()
	go create("early")
	require.Eventually(t, func() bool { _, missed := kept(); return missed > before }, 10*time.Second, time.Millisecond)
	commits, _ := kept()
	require.Zero(t, commits)
	first, err := NewPublishedEntityChanges(ns, false, "Doc")
	require.NoError(t, err)
	ended, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, first.WaitCovered(ended), context.Canceled, "the commit that had reported is not published yet")
	release()
	require.NoError(t, <-created)
	require.NoError(t, first.WaitCovered(ctx))
	from := first.Cut()
	go create("late")
	require.NoError(t, <-created)
	nodes, _, complete := first.Between(from, first.Cut())
	require.True(t, complete)
	require.Equal(t, []NodeID{"late"}, nodes)
}

// A record that is closed frees at once what only it needed, and the last one ends the
// gathering, also of the reports that wait behind a commit.
func TestPublishedEntityChangesClose(t *testing.T) {
	ns := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	ctx := t.Context()
	create := func(id NodeID) {
		_, err := ns.CreateNode(ctx, &Node{ID: id, Labels: []string{"Doc"}})
		require.NoError(t, err)
	}
	idle, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	busy, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	from := busy.Cut()
	for i := range 100 {
		create(NodeID(fmt.Sprintf("n%d", i)))
	}
	busy.Advance(busy.Cut())
	readers, bytes := PublishedChangesHeldForTesting(ns)
	require.Equal(t, 2, readers)
	require.Positive(t, bytes, "the idle reader needs them")
	idle.Close()
	idle.Close()
	_, _, complete := idle.Between(from, busy.Cut())
	require.False(t, complete)
	readers, bytes = PublishedChangesHeldForTesting(ns)
	require.Equal(t, 1, readers)
	require.Zero(t, bytes)
	release, err := HoldPublicationForTesting(ns)
	require.NoError(t, err)
	created := make(chan struct{})
	go func() { defer close(created); create("waits") }()
	require.Eventually(t, func() bool { _, bytes := PublishedChangesHeldForTesting(ns); return bytes > 0 }, 10*time.Second, time.Millisecond)
	busy.Close()
	readers, bytes = PublishedChangesHeldForTesting(ns)
	require.Zero(t, readers)
	require.Zero(t, bytes)
	release()
	<-created
	create("after")
	_, bytes = PublishedChangesHeldForTesting(ns)
	require.Zero(t, bytes, "nobody asks for reports")
}

// Label names are held with the entities of a report, so they count, and a commit too
// large to hold is not gathered any further.
func TestPublishedEntityChangesCountLabelNames(t *testing.T) {
	name := func(i int) string { return fmt.Sprintf("%s%04d", strings.Repeat("n", 1000), i) }
	gather := reportGathering{wanted: true}
	const nodes, labels = 20, 100
	for node := range nodes {
		id := NodeID(fmt.Sprintf("docs:%d", node))
		gather.add(AffectedFact{NodeID: id, Named: true})
		for label := range labels {
			gather.add(AffectedFact{NodeID: id, Label: name(label)})
			gather.add(AffectedFact{NodeID: id, Label: name(label), Before: true})
		}
	}
	entities, bytes, named := gather.end()
	require.True(t, named)
	require.Len(t, entities, nodes)
	held := 0
	for _, entity := range entities {
		require.Len(t, entity.names, labels)
		held += publishedEntityBytes(entity.id, entity.names...)
	}
	require.Equal(t, held, bytes)
	require.Greater(t, bytes, nodes*labels*1000, "the names are counted")
	peak := 0
	for node := 0; !gather.full; node++ {
		require.LessOrEqual(t, gather.bytes, publishedEntityChangeBytes)
		id := NodeID(fmt.Sprintf("docs:more%d", node))
		for label := range labels {
			gather.add(AffectedFact{NodeID: id, Label: name(label)})
		}
		peak = max(peak, len(gather.entities))
	}
	entities, bytes, named = gather.end()
	require.False(t, named)
	require.Empty(t, entities)
	require.Zero(t, bytes)
	require.Less(t, peak, 1000)
	gather.add(AffectedFact{NodeID: "docs:after"})
	require.Empty(t, gather.entities)

	// Behind a commit that is being written, the reports take no more than the limit.
	oracle := &commitOracle{}
	reports := unpublished{oracle: oracle}
	for version := uint64(10); version < 14; version++ {
		reports.keep(oracle, reportedCommit{version: version, named: true, bytes: publishedEntityChangeBytes/3 - publishedEntityCommitBytes, entities: []reportedEntity{{id: "docs:x"}}}, true)
		require.LessOrEqual(t, reports.bytes, publishedEntityChangeBytes)
	}
	require.Len(t, reports.commits, 3)
	require.Equal(t, uint64(13), reports.missed, "a record that begins now waits for this one")
}

// Behind a commit that does not end, commits that change no node or relationship leave
// nothing behind, and a small one counts with what it takes besides its entities. A
// record that begins then still covers every commit: it takes none for a missing one.
func TestPublishedEntityChangesEmptyReportsAreNotKept(t *testing.T) {
	ns := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	registry := &ns.GetInnerEngine().(*BadgerEngine).nodePresences
	ctx := t.Context()
	// The first node with a label waits for a commit of its own, which numbers the label.
	_, err := ns.CreateNode(ctx, &Node{ID: "before", Labels: []string{"Doc"}})
	require.NoError(t, err)
	other, err := NewPublishedEntityChanges(ns, false, "Other")
	require.NoError(t, err)
	defer runtime.KeepAlive(other)
	release, err := HoldPublicationForTesting(ns)
	require.NoError(t, err)
	t.Cleanup(release)
	oracle := other.log.oracle
	first := oracle.lastAssigned() + 1
	created := make(chan error, 2)
	create := func(id NodeID) {
		_, err := ns.CreateNode(ctx, &Node{ID: id, Labels: []string{"Doc"}})
		created <- err
	}
	kept := func() (commits []reportedCommit, bytes int, missed uint64) {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		return slices.Clone(registry.unpublished.commits), registry.unpublished.bytes, registry.unpublished.missed
	}
	_, _, missed := kept()
	go create("early")
	require.Eventually(t, func() bool { commits, _, _ := kept(); return len(commits) == 1 }, 10*time.Second, time.Millisecond)
	const reports = 100000
	for range reports / 2 {
		version, err := oracle.assign()
		require.NoError(t, err)
		registry.report(oracle, version, cacheWriteScope{known: true})
		oracle.finish(version)
		version, err = oracle.assign()
		require.NoError(t, err)
		// Metadata alone: a fact that names neither a node nor a relationship.
		registry.report(oracle, version, cacheWriteScope{known: true, facts: affectedFactsForTesting{{Label: "Doc"}}})
		oracle.finish(version)
	}
	go create("late")
	require.Eventually(t, func() bool { commits, _, _ := kept(); return len(commits) > 1 }, 10*time.Second, time.Millisecond)
	commits, bytes, after := kept()
	require.Len(t, commits, 2)
	require.LessOrEqual(t, cap(registry.unpublished.commits), 8)
	require.Equal(t, missed, after, "a record that begins now need not wait for them")
	held := 0
	for _, commit := range commits {
		held += int(unsafe.Sizeof(commit))
		for _, entity := range commit.entities {
			held += int(unsafe.Sizeof(entity)) + len(entity.id)
			for _, name := range entity.names {
				held += int(unsafe.Sizeof(name)) + len(name)
			}
		}
	}
	require.GreaterOrEqual(t, bytes, held, "all that is held is counted")

	changes, err := NewPublishedEntityChanges(ns, false, "Doc")
	require.NoError(t, err)
	ended, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, changes.WaitCovered(ended), "nothing to wait for")
	from := changes.Cut()
	require.Less(t, from.version, first)
	release()
	require.NoError(t, <-created)
	require.NoError(t, <-created)
	require.Greater(t, changes.Cut().version, first+reports)
	nodes, _, complete := changes.Between(from, changes.Cut())
	require.True(t, complete)
	require.ElementsMatch(t, []NodeID{"early", "late"}, nodes)
}

// The reports kept behind a commit that does not end are not looked through for each
// new one, and the list ends at the limit also when each of them is small.
func TestPublishedEntityChangesManySmallReports(t *testing.T) {
	oracle := &commitOracle{}
	reports := unpublished{oracle: oracle}
	const count = 1000000
	begun := time.Now()
	for version := uint64(2); version < count; version++ {
		reports.keep(oracle, reportedCommit{version: version, named: true, bytes: publishedEntityBytes("x"), entities: []reportedEntity{{id: "x"}}}, true)
	}
	require.Less(t, time.Since(begun), 30*time.Second)
	require.LessOrEqual(t, reports.bytes, publishedEntityChangeBytes)
	require.LessOrEqual(t, len(reports.commits)*(int(unsafe.Sizeof(reportedCommit{}))+int(unsafe.Sizeof(reportedEntity{}))), publishedEntityChangeBytes)
	require.Less(t, len(reports.commits), count/2)
	require.Equal(t, uint64(count-1), reports.missed)
	oracle.published.Store(count)
	reports.keep(oracle, reportedCommit{version: count + 5, named: true, bytes: publishedEntityBytes("x"), entities: []reportedEntity{{id: "x"}}}, true)
	require.Len(t, reports.commits, 1)
	require.Equal(t, publishedEntityBytes("x")+publishedEntityCommitBytes, reports.bytes)
}

// Nodes that changed in a published commit wait for the reader also when a later commit
// that changes them again has reported and is not published yet, and once the reader
// has taken the first over, nothing waits until the later one is.
func TestPublishedEntityChangesPendingBehindALaterCommit(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	ctx := t.Context()
	const count = 20
	write := func(round int64) error {
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		if err != nil {
			return err
		}
		for i := range count {
			if err := tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: &Node{ID: NodeID(fmt.Sprintf("docs:n%02d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"n": round}}}); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	nodes := make([]*Node, count)
	for i := range nodes {
		nodes[i] = &Node{ID: NodeID(fmt.Sprintf("n%02d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"n": int64(0)}}
	}
	require.NoError(t, ns.BulkCreateNodes(ctx, nodes))
	changes, err := NewPublishedEntityChanges(ns, false, "Doc")
	require.NoError(t, err)
	pending := func() int {
		pending, covered := changes.Pending()
		require.True(t, covered)
		return pending
	}
	require.Zero(t, pending())
	from := changes.Cut()
	require.NoError(t, write(1))
	release, err := HoldPublicationForTesting(ns)
	require.NoError(t, err)
	t.Cleanup(release)
	later := make(chan error, 1)
	go func() { later <- write(2) }()
	registry := &engine.nodePresences
	require.Eventually(t, func() bool {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		return len(registry.unpublished.commits) == 1
	}, 10*time.Second, time.Millisecond, "the later commit has reported and waits")
	require.Equal(t, count, pending(), "the first commit can be read")
	changed, _, complete := changes.Between(from, changes.Cut())
	require.True(t, complete)
	require.Len(t, changed, count)
	changes.Advance(changes.Cut())
	require.Zero(t, pending(), "the first is taken over, the later one cannot be read")
	release()
	require.NoError(t, <-later)
	require.Equal(t, count, pending())
	changes.Advance(changes.Cut())
	require.Zero(t, pending())
}

// Finding the records by label gives each what it would take if it looked at every
// entity itself: for several databases, one within another, for both kinds, with several
// labels or none, and for commits that do not name the labels or anything.
func TestPublishedEntityChangesFindTheirRecords(t *testing.T) {
	random := rand.New(rand.NewPCG(1448, 0))
	oracle := &commitOracle{}
	scopes, names := []string{"", "a:", "a:b:", "c:"}, []string{"L0", "L1", "L2", "L3"}
	some := func() (chosen []string) {
		for _, name := range names {
			if random.IntN(3) == 0 {
				chosen = append(chosen, name)
			}
		}
		return chosen
	}
	var registry nodePresences
	var routed, alone []*publishedEntityLog
	add := func() {
		log := publishedEntityLog{oracle: oracle, scope: scopes[random.IntN(len(scopes))], relationships: random.IntN(2) == 0, names: some(), maxBytes: publishedEntityChangeBytes}
		one, other := log, log
		routed, alone = append(routed, &one), append(alone, &other)
		registry.published, registry.routes = append(registry.published, weak.Make(&one)), nil
	}
	for range 30 {
		add()
	}
	taken := 0
	for version := uint64(1); version < 300; version++ {
		if version%50 == 0 {
			gone := routed[0]
			registry.dropPublished(func(log *publishedEntityLog) bool { return log == nil || log == gone })
			routed, alone = routed[1:], alone[1:]
			add()
		}
		commit := reportedCommit{version: version, named: random.IntN(40) != 0}
		for range random.IntN(6) {
			commit.entities = append(commit.entities, reportedEntity{id: fmt.Sprintf("%sx%d", scopes[random.IntN(len(scopes))], random.IntN(50)), edge: random.IntN(2) == 0, known: random.IntN(5) != 0, names: some()})
		}
		registry.takePublished(oracle, commit)
		for i, log := range alone {
			log.take(commit)
			require.Equal(t, log.changed, routed[i].changed)
			require.Equal(t, []any{log.floor, log.newest, log.bytes}, []any{routed[i].floor, routed[i].newest, routed[i].bytes})
			taken += len(log.changed)
		}
	}
	require.Positive(t, taken)
	require.NotNil(t, registry.routes)
	runtime.KeepAlive(routed)
}

// What a report knows of an entity's labels is not stored: the log of buffered writes
// stays as it was before there was such a field, for the release that reads it next.
func TestAffectedFactNamedIsNotStored(t *testing.T) {
	type released struct {
		NodeID    NodeID
		EdgeID    EdgeID
		StartNode NodeID
		EndNode   NodeID
		Type      string
		Label     string
		Deleted   bool
		Before    bool
	}
	was := released{EdgeID: "docs:e", StartNode: "docs:a", EndNode: "docs:b", Type: "SAYS", Deleted: true, Before: true}
	is := AffectedFact{EdgeID: "docs:e", StartNode: "docs:a", EndNode: "docs:b", Type: "SAYS", Deleted: true, Before: true, Named: true}
	for name, codec := range map[string]struct {
		encode func(any) ([]byte, error)
		decode func([]byte, any) error
	}{"msgpack": {msgpack.Marshal, msgpack.Unmarshal}, "json": {json.Marshal, json.Unmarshal}} {
		t.Run(name, func(t *testing.T) {
			before, err := codec.encode([]released{was})
			require.NoError(t, err)
			now, err := codec.encode([]AffectedFact{is})
			require.NoError(t, err)
			require.Equal(t, before, now)
			var read []AffectedFact
			require.NoError(t, codec.decode(before, &read))
			is := is
			is.Named = false
			require.Equal(t, []AffectedFact{is}, read)
		})
	}
}

type affectedFactsForTesting []AffectedFact

func (facts affectedFactsForTesting) VisitAffectedFacts(visit func(AffectedFact)) {
	for _, fact := range facts {
		visit(fact)
	}
}

// Whatever two published cuts are compared, and whichever commits with lower versions
// were still being written at either, the record names every node and relationship
// that differs between them, and no snapshot holds a part of a commit.
func TestPublishedEntityChangesNameEveryDifferenceBetweenTwoCuts(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	ctx := t.Context()
	const writers, group = 6, 5
	var writing, holding sync.WaitGroup
	stop := make(chan struct{})
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}
	// There is always a commit under way: each hold begins before the last one ends.
	first, err := HoldPublicationForTesting(ns)
	require.NoError(t, err)
	holding.Go(func() {
		release := first
		for !stopped() {
			time.Sleep(2 * time.Millisecond)
			next, err := HoldPublicationForTesting(ns)
			if err != nil {
				t.Error(err)
				break
			}
			release()
			release = next
		}
		release()
	})
	for writer := range writers {
		writing.Go(func() {
			for round := 1; !stopped(); round++ {
				// A commit gives all its nodes the same round, or removes them all.
				tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
				for member := 0; err == nil && member < group; member++ {
					id := NodeID(fmt.Sprintf("docs:w%d-%d", writer, member))
					node := &Node{ID: id, Labels: []string{[]string{"Doc", "Other"}[round%2]}, Properties: map[string]any{"round": int64(round)}}
					switch round % 5 {
					case 1:
						_, err = tx.CreateNode(ctx, node)
						if err == nil && member > 0 {
							err = tx.CreateEdge(ctx, &Edge{ID: EdgeID(fmt.Sprintf("docs:w%d-%d-%d", writer, round, member)), StartNode: id, EndNode: NodeID(fmt.Sprintf("docs:w%d-0", writer)), Type: "WITH"})
						}
					case 0:
						err = tx.DeleteGraphNode(ctx, id, CascadeEdges)
					default:
						err = tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node})
					}
				}
				if err == nil {
					err = tx.Commit()
				}
				if err != nil {
					t.Errorf("writer %d, round %d: %v", writer, round, err)
					return
				}
			}
		})
	}
	defer func() { close(stop); holding.Wait(); writing.Wait() }()
	type state struct {
		cut   PublishedEntityCut
		nodes map[string]string
		edges map[string]string
	}
	take := func() state {
		snapshot, err := OpenPublishedEntitySnapshot(ctx, ns, false)
		require.NoError(t, err)
		defer snapshot.Close()
		got := state{cut: snapshot.PublishedCut(), nodes: map[string]string{}, edges: map[string]string{}}
		rounds := map[string]map[string]int{}
		require.NoError(t, snapshot.IterateNodes(func(node *Node) bool {
			got.nodes[string(node.ID)] = fmt.Sprint(node.Labels, node.Properties["round"])
			writer, _, _ := strings.Cut(string(node.ID), "-")
			if rounds[writer] == nil {
				rounds[writer] = map[string]int{}
			}
			rounds[writer][fmt.Sprint(node.Properties["round"])]++
			return true
		}))
		for writer, seen := range rounds {
			require.Len(t, seen, 1, "%s: a snapshot has a part of a commit", writer)
			for _, members := range seen {
				require.Equal(t, group, members, writer)
			}
		}
		edges, err := OpenPublishedEntitySnapshot(ctx, ns, true)
		require.NoError(t, err)
		defer edges.Close()
		if edges.PublishedCut().SameCut(got.cut) {
			require.NoError(t, edges.StreamEdges(ctx, func(edge *Edge) error { got.edges[string(edge.ID)] = edge.Type; return nil }))
		} else {
			got.edges = nil
		}
		return got
	}
	different := func(a, b map[string]string) []string {
		var ids []string
		for id, value := range a {
			if other, ok := b[id]; !ok || other != value {
				ids = append(ids, id)
			}
		}
		for id := range b {
			if _, ok := a[id]; !ok {
				ids = append(ids, id)
			}
		}
		return ids
	}
	compared := 0
	for range 40 {
		// Every round has a record of its own, begun while commits are under way.
		all, err := NewPublishedEntityChanges(ns, false)
		require.NoError(t, err)
		docs, err := NewPublishedEntityChanges(ns, false, "Doc")
		require.NoError(t, err)
		links, err := NewPublishedEntityChanges(ns, true, "WITH")
		require.NoError(t, err)
		for _, record := range []*PublishedEntityChanges{all, docs, links} {
			require.NoError(t, record.WaitCovered(ctx))
		}
		states := []state{take()}
		for range 4 {
			time.Sleep(3 * time.Millisecond)
			states = append(states, take())
		}
		for i, from := range states {
			for _, at := range states[i+1:] {
				nodes, _, complete := all.Between(from.cut, at.cut)
				require.True(t, complete)
				changed := different(from.nodes, at.nodes)
				for _, id := range changed {
					require.Contains(t, nodes, NodeID(id), "between %d and %d", from.cut.version, at.cut.version)
				}
				named, _, complete := docs.Between(from.cut, at.cut)
				require.True(t, complete)
				for _, id := range changed {
					if strings.Contains(from.nodes[id], "Doc") || strings.Contains(at.nodes[id], "Doc") {
						require.Contains(t, named, NodeID(id))
					}
				}
				if from.edges != nil && at.edges != nil {
					_, edges, complete := links.Between(from.cut, at.cut)
					require.True(t, complete)
					for _, id := range different(from.edges, at.edges) {
						require.Contains(t, edges, EdgeID(id))
					}
				}
				compared += len(changed)
			}
		}
		runtime.KeepAlive(all)
		runtime.KeepAlive(docs)
		runtime.KeepAlive(links)
	}
	require.Positive(t, compared, "the cuts differ")
}

func TestPublishedEntityChangesSharesHistoryAcrossProjections(t *testing.T) {
	engine := createTestBadgerEngine(t)
	ns := NewNamespacedEngine(engine, "docs")
	fast, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	slow, err := NewPublishedEntityChanges(ns, false)
	require.NoError(t, err)
	require.Same(t, fast.log, slow.log)
	from := fast.Cut()
	_, err = ns.CreateNode(t.Context(), &Node{ID: "first"})
	require.NoError(t, err)
	first := fast.Cut()
	fast.Advance(first)
	_, err = ns.CreateNode(t.Context(), &Node{ID: "second"})
	require.NoError(t, err)
	second := fast.Cut()
	nodes, _, complete := slow.Between(from, second)
	require.True(t, complete)
	require.ElementsMatch(t, []NodeID{"first", "second"}, nodes)
	nodes, _, complete = fast.Between(first, second)
	require.True(t, complete)
	require.Equal(t, []NodeID{"second"}, nodes)
	slow.Advance(second)
	fast.Advance(second)
	require.Empty(t, fast.log.changed)
}
