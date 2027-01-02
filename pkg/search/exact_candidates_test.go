package search

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// readsNothing is a client that may use the database and see no node of it.
func readsNothing(t *testing.T) context.Context {
	t.Helper()
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}}},
		Assignments: map[string][]string{"none": {"access"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"none"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "none"}
	return auth.WithFineGrainedRequest(t.Context(), &request)
}

// temporalEngine is an engine with a temporal constraint on each of the labels.
func temporalEngine(t *testing.T, labels ...string) *storage.NamespacedEngine {
	t.Helper()
	engine := newNamespacedEngine(t).(*storage.NamespacedEngine)
	for _, label := range labels {
		require.NoError(t, engine.GetSchema().AddConstraint(storage.Constraint{Name: "versions of " + label, Type: storage.ConstraintTemporal, Label: label, Properties: []string{"key", "valid_from", "valid_to"}}))
	}
	return engine
}

// listProbe is an engine that notes which nodes it is asked about or lists.
type listProbe struct {
	*storage.NamespacedEngine
	listed, projected, read []storage.NodeID
}

func (p *listProbe) ForEachNodeIDByLabel(ctx context.Context, label string, visit func(storage.NodeID) bool) error {
	return p.NamespacedEngine.ForEachNodeIDByLabel(ctx, label, func(id storage.NodeID) bool {
		p.listed = append(p.listed, id)
		return visit(id)
	})
}

func (p *listProbe) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	p.projected = append(p.projected, id)
	return p.NamespacedEngine.GetNodeProjected(ctx, id, properties)
}

func (p *listProbe) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	p.read = append(p.read, id)
	return p.NamespacedEngine.GetNode(ctx, id)
}

// The exact search of a limited client reads only nodes with its label, each once. Of the
// history of another label it looks at no more IDs than it has candidates, and only a
// candidate that is in that history is asked for its times.
func TestExactSearchAsksOnlyAboutItsOwnCandidates(t *testing.T) {
	engine := &listProbe{NamespacedEngine: temporalEngine(t, "Archive")}
	start := time.Now().UTC().Add(-1000 * time.Hour)
	for i := range 64 {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("archive", i)), Labels: []string{"Archive"}, Properties: map[string]any{
			"key": "k", "valid_from": start.Add(time.Duration(i) * time.Hour), "valid_to": start.Add(time.Duration(i+1) * time.Hour), "vec": []float32{1, 0, 0}}})
		require.NoError(t, err)
	}
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: "doc", Labels: []string{"Doc"}, Properties: map[string]any{"vec": []float32{1, 0, 0}}})
	require.NoError(t, err)
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	requireVecHits(t, svc, []string{"doc"}, []string{"doc"})

	search := func() []string {
		engine.listed, engine.projected, engine.read = nil, nil, nil
		hits, err := svc.VectorQueryNodes(readsDocs(t), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 100})
		require.NoError(t, err)
		return propertyVectorQueryIDs(hits)
	}
	require.Equal(t, []string{"doc"}, search())
	require.Len(t, engine.listed, 2, "one candidate, and as many of the history")
	require.Equal(t, []storage.NodeID{"doc"}, engine.projected)
	require.Equal(t, []storage.NodeID{"doc"}, engine.read)

	// More candidates than versions: only the one that is a version is asked for its times.
	for i := range 80 {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("more", i)), Labels: []string{"Doc"}, Properties: map[string]any{"n": int64(i)}})
		require.NoError(t, err)
	}
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "both", Labels: []string{"Doc", "Archive"}, Properties: map[string]any{
		"key": "other", "valid_from": start, "valid_to": start.Add(time.Hour), "vec": []float32{1, 0, 0}}})
	require.NoError(t, err)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.Equal(t, []string{"doc"}, search())
	require.Len(t, engine.listed, 82+65)
	require.Equal(t, []storage.NodeID{"both"}, engine.projected)
	require.Len(t, engine.read, 81)
	require.NotContains(t, engine.read, storage.NodeID("both"))
}

// earlierClock is an engine for which the time of a version is judged some time ago.
type earlierClock struct {
	*storage.NamespacedEngine
	ago *time.Duration
}

func (e earlierClock) IsCurrentTemporalNode(ctx context.Context, node *storage.Node, at time.Time) (bool, error) {
	return e.NamespacedEngine.IsCurrentTemporalNode(ctx, node, at.Add(-*e.ago))
}

// Which versions an exact search finds changes with a write, not with the time alone, and
// it is the same for a client with full rights and for a limited one. What a client reads
// that sees nothing does not tell of a hidden vector.
func TestTimeAloneChangesNoExactSearch(t *testing.T) {
	for _, hasVector := range []bool{true, false} {
		t.Run(fmt.Sprintf("the version that ended has a vector: %t", hasVector), func(t *testing.T) {
			now := time.Now().UTC()
			hoursAgo := func(hours int) time.Time { return now.Add(-time.Duration(hours) * time.Hour) }
			ago := 2 * time.Hour
			engine := earlierClock{temporalEngine(t, "FactVersion"), &ago}
			var stored []*storage.Node
			for _, version := range []struct {
				id       string
				from, to any
				vec      []float32
			}{
				{"closed", hoursAgo(9), hoursAgo(8), []float32{1, 0, 0}}, // before the write
				{"ended", hoursAgo(8), hoursAgo(1), []float32{1, 1, 0}},  // valid when the index was built
				{"begun", hoursAgo(1), nil, []float32{1, 2, 0}},          // valid now
			} {
				node := &storage.Node{ID: storage.NodeID(version.id), Labels: []string{"FactVersion", "Doc"}, CreatedAt: hoursAgo(3), UpdatedAt: hoursAgo(3),
					Properties: map[string]any{"key": "k", "valid_from": version.from, "valid_to": version.to}}
				if version.id != "ended" || hasVector {
					node.Properties["vec"] = version.vec
				}
				_, err := engine.CreateNode(t.Context(), node)
				require.NoError(t, err)
				stored = append(stored, node)
			}
			svc := ownVectorService(t, engine, 3)
			svc.SetFulltextProperties([]string{"text"})
			require.NoError(t, svc.BuildIndexes(t.Context()))
			var ended []string
			if hasVector {
				ended = []string{"ended"}
			}
			ago = 0
			requireVecHits(t, svc, ended, ended)
			for _, label := range []string{"FactVersion", "Doc", ""} {
				observer := &fixtureowner.QueryReadObserver{}
				_, err := svc.VectorQueryNodes(queryprofile.WithObserver(readsNothing(t), observer), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: label, Property: "vec", Limit: 5})
				require.NoError(t, err)
				_, reads, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
				require.EqualValues(t, 2, reads, "label %q", label) // not the closed one
			}

			for _, node := range stored {
				node.UpdatedAt = time.Now()
				require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
				require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
			}
			requireVecHits(t, svc, []string{"begun"}, []string{"begun"})
			require.NoError(t, svc.BuildIndexes(t.Context()))
			requireVecHits(t, svc, []string{"begun"}, []string{"begun"})
		})
	}
}

// A record that the build could not decode does not end an exact search, with a label or
// without one, which only a program that uses this package can ask for. One that cannot be
// read since ends it.
func TestExactSearchAfterABuildThatCouldNotDecodeARecord(t *testing.T) {
	graph := filepath.Join(t.TempDir(), "graph")
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(graph))
	require.NoError(t, err)
	for id, vec := range map[string][]float32{"a": {1, 0, 0}, "b": {1, 1, 0}, "c": {1, 2, 0}} {
		_, err := base.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID("nornic:" + id), Labels: []string{"Doc"}, Properties: map[string]any{"vec": vec}})
		require.NoError(t, err)
	}
	require.NoError(t, base.MarkCleanShutdown(t.Context()))
	require.NoError(t, base.Close())
	damageStoredNode(t, graph, "nornic:b")
	base, err = fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(graph))
	require.NoError(t, err)
	var later storage.NodeID
	svc := ownVectorService(t, unreadableBuild{NamespacedEngine: storage.NewNamespacedEngine(base, "nornic"), id: "b", later: &later}, 3)
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.EqualValues(t, 1, svc.GetBuildProgress().UnreadableNodes)
	for _, label := range []string{"Doc", ""} {
		later = ""
		search := func() ([]string, error) {
			hits, err := svc.VectorQueryNodes(readsDocs(t), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: label, Property: "vec", Limit: 10})
			return propertyVectorQueryIDs(hits), err
		}
		ids, err := search()
		require.NoError(t, err, "label %q", label)
		require.Equal(t, []string{"a", "c"}, ids, "label %q", label)
		later = "c"
		_, err = search()
		require.ErrorIs(t, err, errUnreadable, "label %q", label)
	}
}

// While the index is built from a file, a client with full rights gets its candidates from
// the same list as a limited one. It reads only those that count.
func TestCandidatesAreOneListForEveryClient(t *testing.T) {
	w := newNoteWorld(t, 0)
	w.store("a", []float32{1, 0, 0})
	w.store("b", []float32{1, 1, 0})
	w.store("x", []float32{1, 2, 0})
	*w.unread = "x"
	w.build()
	require.NoError(t, w.svc.RemoveNode("b"))
	for _, label := range []string{"Doc", ""} {
		for hidden, want := range map[bool]map[string]bool{false: {"a": true}, true: {"a": true, "b": false, "x": false}} {
			nodes, err := w.svc.candidates(t.Context(), label, hidden, &changedNodes{})
			require.NoError(t, err)
			require.Equal(t, want, nodes, "label %q, hidden %t", label, hidden)
		}
	}
	nodes, err := w.svc.candidates(t.Context(), "Other", true, &changedNodes{})
	require.NoError(t, err)
	require.Empty(t, nodes)
}

// versionWorld is a service over versions that the index judges some time ago.
type versionWorld struct {
	engine *failingReads
	ago    *time.Duration
	svc    *Service
	nodes  []*storage.Node
}

// failingReads is an engine that can stop reading whole nodes.
type failingReads struct {
	earlierClock
	fails bool
}

func (e *failingReads) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if e.fails {
		return nil, errUnreadable
	}
	return e.earlierClock.GetNode(ctx, id)
}

func (w versionWorld) constraint() storage.Constraint {
	return storage.Constraint{Name: "versions", Type: storage.ConstraintTemporal, Label: "FactVersion", Properties: []string{"key", "valid_from", "valid_to"}}
}

func newVersionWorld(t *testing.T, vectors, ruled bool) *versionWorld {
	t.Helper()
	ago := 2 * time.Hour
	w := &versionWorld{engine: &failingReads{earlierClock: earlierClock{temporalEngine(t), &ago}}, ago: &ago}
	if ruled {
		require.NoError(t, w.engine.GetSchema().AddConstraint(w.constraint()))
	}
	now := time.Now().UTC()
	hours := func(n int) time.Time { return now.Add(time.Duration(n) * time.Hour) }
	for i, version := range []struct {
		id       string
		from, to any
		written  time.Time
	}{
		{"closed", hours(-9), hours(-8), hours(-3)},             // its time had ended when it was written
		{"ended", hours(-8), hours(-1), hours(-3)},              // ... ended between the build and now
		{"begun", hours(-1), nil, hours(-3)},                    // ... has begun since the build
		{"valid", hours(-5), nil, hours(-3)},                    // ... goes on
		{"valid, written ahead", hours(-5), hours(1), hours(2)}, // the node says that it was written in the future
		{"ended, written ahead", hours(-5), hours(-1), hours(2)},
		{"to come", hours(4), nil, hours(-3)},
	} {
		node := &storage.Node{ID: storage.NodeID(version.id), Labels: []string{"FactVersion", "Doc"}, CreatedAt: hours(-10), UpdatedAt: version.written,
			Properties: map[string]any{"key": version.id, "valid_from": version.from, "valid_to": version.to}}
		if vectors {
			node.Properties["vec"] = []float32{1, float32(i), 0}
		}
		_, err := w.engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
		w.nodes = append(w.nodes, node)
	}
	w.build(t)
	ago = 0
	return w
}

// build makes a new service, as the server does for a rebuild.
func (w *versionWorld) build(t *testing.T) {
	t.Helper()
	w.svc = ownVectorService(t, w.engine, 3)
	w.svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, w.svc.BuildIndexes(t.Context()))
}

func (w versionWorld) hits(t *testing.T, ctx context.Context, label string) []string {
	t.Helper()
	hits, err := w.svc.VectorQueryNodes(ctx, []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: label, Property: "vec", Limit: 20})
	require.NoError(t, err)
	return append([]string{}, propertyVectorQueryIDs(hits)...)
}

// denied is what a client can tell that sees no node: how often its search reads one, and
// whether the search ends with an error when no node can be read.
func (w versionWorld) denied(t *testing.T, label string) (reads int64, failed bool) {
	t.Helper()
	observer := &fixtureowner.QueryReadObserver{}
	require.Empty(t, w.hits(t, queryprofile.WithObserver(readsNothing(t), observer), label))
	_, reads, _ = observer.Reads(queryprofile.KindNodeByIDSeek, "")
	w.engine.fails = true
	_, err := w.svc.VectorQueryNodes(readsNothing(t), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: label, Property: "vec", Limit: 20})
	w.engine.fails = false
	return reads, err != nil
}

// Whether a version counts is what the index has of it. A limited client that may see all
// versions finds those that a client with full rights finds, and one that sees none cannot
// tell whether they have vectors. Two differences are accepted: a constraint that was
// created or dropped since the build, and a version that was written ahead and has ended
// since.
func TestExactSearchOfVersionsFollowsTheIndex(t *testing.T) {
	add := func(t *testing.T, w *versionWorld) {
		require.NoError(t, w.engine.GetSchema().AddConstraint(w.constraint()))
	}
	drop := func(t *testing.T, w *versionWorld) {
		require.NoError(t, w.engine.GetSchema().DropConstraint(w.constraint().Name))
	}
	write := func(t *testing.T, w *versionWorld) {
		for _, node := range w.nodes {
			if now := time.Now(); node.UpdatedAt.Before(now) {
				node.UpdatedAt = now
			}
			require.NoError(t, w.engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			require.NoError(t, w.svc.RefreshNode(t.Context(), node.ID))
		}
	}
	refresh := func(t *testing.T, w *versionWorld) {
		for _, node := range w.nodes {
			require.NoError(t, w.svc.RefreshNode(t.Context(), node.ID))
		}
	}
	build := func(t *testing.T, w *versionWorld) { w.build(t) }
	built := []string{"ended", "valid", "valid, written ahead"} // valid two hours ago
	builtFull := append([]string{"ended, written ahead"}, built...)
	valid := []string{"begun", "valid", "valid, written ahead"}
	created := []string{"ended", "begun", "valid", "valid, written ahead", "to come"} // had not ended when they were written
	all := []string{"closed", "ended", "begun", "valid", "valid, written ahead", "ended, written ahead", "to come"}
	type step struct {
		name          string
		do            func(*testing.T, *versionWorld)
		full, limited []string
	}
	for name, row := range map[string]struct {
		ruled bool
		steps []step
	}{
		"written, then built":                        {true, []step{{"time goes on", nil, builtFull, built}, {"written", write, valid, valid}, {"built", build, valid, valid}}},
		"judged again without a new time of writing": {true, []step{{"time goes on", nil, builtFull, built}, {"judged", refresh, valid, valid}}},
		"built, then written":                        {true, []step{{"built", build, valid, valid}, {"written", write, valid, valid}}},
		"the constraint is created after the build":  {false, []step{{"created", add, all, created}, {"written", write, valid, valid}, {"built", build, valid, valid}}},
		"the constraint is dropped after the build":  {true, []step{{"dropped", drop, builtFull, all}, {"built", build, all, all}}},
		"the vectors are cleared":                    {true, []step{{"cleared", func(t *testing.T, w *versionWorld) { require.NoError(t, w.svc.ClearVectorIndex()) }, nil, nil}, {"written", write, valid, valid}, {"built", build, valid, valid}}},
	} {
		t.Run(name, func(t *testing.T) {
			with, without := newVersionWorld(t, true, row.ruled), newVersionWorld(t, false, row.ruled)
			for _, step := range row.steps {
				if step.do != nil {
					step.do(t, with)
					step.do(t, without)
				}
				for _, label := range []string{"FactVersion", "Doc", ""} {
					require.ElementsMatch(t, step.full, with.hits(t, t.Context(), label), "%s, label %q, full rights", step.name, label)
					require.ElementsMatch(t, step.limited, with.hits(t, readsDocs(t), label), "%s, label %q, limited", step.name, label)
					reads, failed := with.denied(t, label)
					otherReads, otherFailed := without.denied(t, label)
					require.Equal(t, otherReads, reads, "%s, label %q: the number of reads", step.name, label)
					require.Equal(t, otherFailed, failed, "%s, label %q: an error", step.name, label)
				}
			}
			before := with.hits(t, readsDocs(t), "Doc")
			with.svc.RemovePropertyVectorIndex("vec")
			require.Empty(t, with.hits(t, t.Context(), "Doc"))
			if len(with.engine.GetSchema().GetAllConstraints()) > 0 {
				before = []string{} // the index has no vector of a version any more
			}
			require.Equal(t, before, with.hits(t, readsDocs(t), "Doc"))
		})
	}
}

// The history under a constraint can be long. No search reads it and the index keeps no
// note of it, also when the constraint was created after the build.
func TestALongHistoryIsNeitherNotedNorRead(t *testing.T) {
	engine := temporalEngine(t)
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NoError(t, engine.GetSchema().AddConstraint(versionWorld{}.constraint()))
	start := time.Now().UTC().Add(-1000 * time.Hour)
	const versions = 50
	for i := range versions {
		properties := map[string]any{"key": "k", "valid_from": start.Add(time.Duration(i) * time.Hour), "vec": []float32{1, 0, 0}}
		if i < versions-1 {
			properties["valid_to"] = start.Add(time.Duration(i+1) * time.Hour)
		}
		id := storage.NodeID(fmt.Sprint("version", i))
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"FactVersion", "Doc"}, Properties: properties})
		require.NoError(t, err)
		require.NoError(t, svc.RefreshNode(t.Context(), id))
	}
	for range 2 {
		require.Equal(t, leftOutNodes{offeredAll: true}, svc.leftOut)
		requireVecHits(t, svc, []string{"version49"}, []string{"version49"})
		observer := &fixtureowner.QueryReadObserver{}
		_, err := svc.VectorQueryNodes(queryprofile.WithObserver(readsNothing(t), observer), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 5})
		require.NoError(t, err)
		_, reads, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
		require.EqualValues(t, 1, reads)
		require.NoError(t, svc.BuildIndexes(t.Context()))
	}
}

// Which nodes are read comes from the stored times and from leftOut. The list does not ask
// whether the index has a vector of a version: that would show in the reads.
func TestCandidatesDoNotAskForVectors(t *testing.T) {
	used := fieldsUsedBy(t, "candidates", "closedAmong", "labeledAmong", "temporalConstraints")
	require.True(t, used["leftOut"] && used["vectorsCountLocked"])
	for _, other := range []string{"holdsNodeVectorsLocked", "holdsOneOf", "nodeIndexedLocked", "shouldIndexNode", "buildStartedUnix", "nodeLabels", "nodePropVector", "nodeNamedVector", "nodeChunkVectors", "vectorIndex", "vectorFileStore"} {
		require.False(t, used[other], other)
	}
}

// oneVersion stores a version of the label Doc that was valid until an hour ago and is
// written before, and builds a service at a time at which it was valid.
func oneVersion(t *testing.T, engine storage.Engine, ago *time.Duration) *Service {
	t.Helper()
	now := time.Now().UTC()
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: "a", Labels: []string{"Doc"}, CreatedAt: now.Add(-3 * time.Hour), UpdatedAt: now.Add(-3 * time.Hour),
		Properties: map[string]any{"key": "k", "valid_from": now.Add(-4 * time.Hour), "valid_to": now.Add(-time.Hour), "vec": []float32{1, 0, 0}}})
	require.NoError(t, err)
	*ago = 2 * time.Hour
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	*ago = 0
	requireVecHits(t, svc, []string{"a"}, []string{"a"})
	return svc
}

// changingClock is a changingSnapshot that judges versions some time ago.
type changingClock struct {
	changingSnapshot
	ago *time.Duration
}

func (e changingClock) IsCurrentTemporalNode(ctx context.Context, node *storage.Node, at time.Time) (bool, error) {
	return e.changingSnapshot.IsCurrentTemporalNode(ctx, node, at.Add(-*e.ago))
}

// A build that fails takes nothing from the index, so a version that has ended before it
// is found as before.
func TestAFailedBuildChangesNoVersion(t *testing.T) {
	var ago time.Duration
	fails := false
	svc := oneVersion(t, changingClock{changingSnapshot{temporalEngine(t, "Doc"), new(storage.NodeID), &fails}, &ago}, &ago)
	fails = true
	require.Error(t, svc.BuildIndexes(t.Context()))
	require.Equal(t, 1, svc.EmbeddingCount())
	requireVecHits(t, svc, []string{"a"}, []string{"a"})
}

// While a write waits for the index, the index cannot say whether the version counts. The
// search asks then whether it is valid, for every client.
func TestAWaitingVersionCountsIfItIsValid(t *testing.T) {
	engine := temporalEngine(t, "Doc")
	now := time.Now().UTC()
	version := func(id string, until any) *storage.Node {
		return &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"key": id, "valid_from": now.Add(-9 * time.Hour), "valid_to": until, "vec": []float32{1, 0, 0}}}
	}
	for _, id := range []string{"closes", "stays"} {
		_, err := engine.CreateNode(t.Context(), version(id, nil))
		require.NoError(t, err)
	}
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	requireVecHits(t, svc, []string{"closes", "stays"}, []string{"closes", "stays"})

	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: version("closes", now.Add(-time.Hour))}))
	planned := version("ended as planned", now.Add(-time.Hour)) // the times of writing do not tell that it has ended
	planned.CreatedAt, planned.UpdatedAt = now.Add(-3*time.Hour), now.Add(-3*time.Hour)
	for _, node := range []*storage.Node{planned, version("new", nil), version("past", now.Add(-time.Hour))} {
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	waiting := []storage.NodeID{"closes", "ended as planned", "new", "past"}
	for _, id := range waiting {
		svc.ReserveNodeMutation(id)
	}
	requireVecHits(t, svc, []string{"new", "stays"}, []string{"new", "stays"})
	for _, id := range waiting {
		require.NoError(t, svc.RefreshNode(t.Context(), id))
	}
	requireVecHits(t, svc, []string{"new", "stays"}, []string{"new", "stays"})
}

// readsOnly is a client that sees the nodes with the label Doc, of their properties only
// these (all if there are none), and no embedding.
func readsOnly(t *testing.T, properties ...string) context.Context {
	t.Helper()
	docs := auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}
	cut := docs
	cut.Properties = properties
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "see", Action: "graph.node.traverse", Scope: docs},
			{ID: "properties", Action: "graph.node.property.read", Scope: cut},
		},
		Assignments: map[string][]string{"part": {"access", "see", "properties"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"part"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "part"}
	return auth.WithFineGrainedRequest(t.Context(), &request)
}

// A client that may read the vector of a version, but not its times, finds the same
// versions as one that may read all: also while a write waits for the index.
func TestHiddenTimesDoNotMakeAVersionValid(t *testing.T) {
	engine := temporalEngine(t, "Doc")
	now := time.Now().UTC()
	version := func(id string, from time.Time, until any) {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, CreatedAt: now.Add(-3 * time.Hour), UpdatedAt: now.Add(-3 * time.Hour),
			Properties: map[string]any{"key": id, "valid_from": from, "valid_to": until, "vec": []float32{1, 0, 0}}})
		require.NoError(t, err)
	}
	version("valid", now.Add(-9*time.Hour), nil)
	version("to come", now.Add(time.Hour), nil)
	version("ended", now.Add(-9*time.Hour), now.Add(-time.Hour))
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	check := func(want ...string) {
		t.Helper()
		for name, ctx := range map[string]context.Context{"full rights": t.Context(), "all properties": readsDocs(t), "the vector only": readsOnly(t, "vec")} {
			for _, label := range []string{"Doc", ""} {
				hits, err := svc.VectorQueryNodes(ctx, []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: label, Property: "vec", Limit: 10})
				require.NoError(t, err)
				require.Equal(t, want, propertyVectorQueryIDs(hits), "%s, label %q", name, label)
			}
		}
	}
	check("valid")
	version("new", now.Add(-9*time.Hour), nil)
	version("new, ended", now.Add(-9*time.Hour), now.Add(-time.Hour))
	version("new, to come", now.Add(time.Hour), nil)
	for _, id := range []storage.NodeID{"new", "new, ended", "new, to come", "to come"} {
		svc.ReserveNodeMutation(id)
	}
	check("new", "valid")
}

// Whether a vector that a client sees counts does not depend on another one of the node
// that it does not see.
func TestAHiddenVectorDoesNotDecideAboutAVisibleOne(t *testing.T) {
	for name, node := range map[string]*storage.Node{
		"no other vector":   {},
		"a named one":       {NamedEmbeddings: map[string][]float32{"secret": {0, 1, 0}}},
		"one of its chunks": {ChunkEmbeddings: [][]float32{{0, 1, 0}}},
	} {
		t.Run(name, func(t *testing.T) {
			engine := temporalEngine(t, "Doc")
			node.ID, node.Labels = "a", []string{"Doc"}
			node.Properties = map[string]any{"key": "k", "valid_from": time.Now().Add(-time.Hour), "vec": []float32{1, 0, 0}}
			_, err := engine.CreateNode(t.Context(), node)
			require.NoError(t, err)
			svc := ownVectorService(t, engine, 3)
			svc.SetFulltextProperties([]string{"text"})
			require.NoError(t, svc.BuildIndexes(t.Context()))
			find := func() []string {
				hits, err := svc.VectorQueryNodes(readsOnly(t), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 10})
				require.NoError(t, err)
				return append([]string{}, propertyVectorQueryIDs(hits)...)
			}
			require.Equal(t, []string{"a"}, find())
			svc.RemovePropertyVectorIndex("vec")
			require.Empty(t, find(), "the index has no vector of this property any more")
		})
	}
}
