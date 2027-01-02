package search

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// keptOf returns the IDs of the nodes that svc keeps labels of beside the indexes, and
// those of the nodes and relationships with a size.
func keptOf(svc *Service) (values, sizes []string) {
	svc.indexMu.RLock()
	defer svc.indexMu.RUnlock()
	sizes = append(slices.Collect(maps.Keys(svc.indexCapacityByNode)), slices.Collect(maps.Keys(svc.indexCapacityByEdge))...)
	slices.Sort(sizes)
	return slices.Sorted(maps.Keys(svc.nodeLabels)), sizes
}

// keptNode has a text and a vector as asked, and chunk places in any case.
func keptNode(id string, text string, vec []float32) *storage.Node {
	node := &storage.Node{ID: storage.NodeID("nornic:" + id), Labels: []string{"Doc"},
		Properties: map[string]any{"type": "Kind", "state": "done"}, EmbedMeta: map[string]any{"chunk_count": 1}}
	if text != "" {
		node.Properties["text"] = text
	}
	if vec != nil {
		node.NamedEmbeddings = map[string][]float32{"v": vec}
	}
	return node
}

func keptEdge(id string, property any) *storage.Edge {
	return &storage.Edge{ID: storage.EdgeID("nornic:" + id), StartNode: "nornic:both", EndNode: "nornic:none", Type: "KNOWS", Properties: map[string]any{"p": property}}
}

// The search service keeps nothing of a node without a text and without a vector, and
// nothing of a relationship without a vector, however they come to the indexes: with a
// build, with a write, when what was indexed of them goes, and with a start from saved
// files. Sizes are kept only for what the figure of the resident bytes counts.
func TestSearchKeepsNothingOfWhatItDoesNotIndex(t *testing.T) {
	ctx := t.Context()
	vec := []float32{1, 0, 0}
	for _, where := range []string{"memory", "file"} {
		t.Run(where, func(t *testing.T) {
			engine := newInstallHookEngine(t)
			dir := t.TempDir()
			open := func() *Service {
				svc := newSearchPersistenceTestService(t, engine, dir, true)
				if where == "memory" {
					svc.SetPersistenceEnabled(false)
				} else {
					svc.vectorStorageMode = "disk" // else the first vector counts as in memory: its file is made after it is measured
				}
				svc.SetFulltextProperties([]string{"text"})
				return svc
			}
			resident := func(entries, relationships int64) int64 {
				if where == "file" {
					entries = 0
				}
				return entries*3*8 + relationships*3*4
			}
			check := func(svc *Service, values, sizes []string, entries, relationships int64) {
				t.Helper()
				for _, list := range [][]string{values, sizes} {
					for i := range list {
						list[i] = "nornic:" + list[i]
					}
				}
				gotValues, gotSizes := keptOf(svc)
				require.Equal(t, values, gotValues, "labels")
				require.Equal(t, values, slices.Sorted(maps.Keys(svc.nodeTypes)), "types")
				require.Equal(t, values, slices.Sorted(maps.Keys(svc.nodeChunkSpans)), "chunk places")
				if where == "file" { // their vectors are in no memory that is counted
					sizes = slices.DeleteFunc(sizes, func(id string) bool { return !strings.HasPrefix(id, "nornic:edge") })
				}
				require.Equal(t, sizes, gotSizes, "sizes")
				require.Equal(t, resident(entries, relationships), svc.VectorStorageStatus().ResidentBytes)
			}
			for _, node := range []*storage.Node{keptNode("both", "alpha", vec), keptNode("none", "", nil), keptNode("text", "alpha", nil), keptNode("vector", "", vec)} {
				engine.commit(t, node)
			}
			for _, edge := range []*storage.Edge{keptEdge("edge-none", "x"), keptEdge("edge-vector", vec)} {
				require.NoError(t, engine.CreateEdge(ctx, edge))
			}

			svc := open()
			require.NoError(t, svc.BuildIndexes(ctx))
			check(svc, []string{"both", "text", "vector"}, []string{"both", "edge-vector", "vector"}, 2, 1)

			// Writes: new ones, and one that gains a text or a vector.
			engine.store(t, svc, keptNode("later", "", nil))
			engine.store(t, svc, keptNode("later-text", "alpha", nil))
			require.NoError(t, svc.IndexEdge(keptEdge("edge-later", "x")))
			check(svc, []string{"both", "later-text", "text", "vector"}, []string{"both", "edge-vector", "vector"}, 2, 1)
			engine.store(t, svc, keptNode("later", "", vec))
			engine.store(t, svc, keptNode("none", "alpha", nil))
			require.NoError(t, svc.IndexEdge(keptEdge("edge-later", vec)))
			check(svc, []string{"both", "later", "later-text", "none", "text", "vector"}, []string{"both", "edge-later", "edge-vector", "later", "vector"}, 3, 2)
			opts := DefaultSearchOptions()
			opts.Limit, opts.Types = 10, []string{"kind"}
			found, err := svc.Search(ctx, "alpha", nil, opts)
			require.NoError(t, err)
			require.Len(t, found.Results, 4, "both, later-text, none and text, by their property type")

			// What was indexed goes again, in part and whole.
			engine.store(t, svc, keptNode("both", "", vec))
			engine.store(t, svc, keptNode("later", "", nil))
			engine.store(t, svc, keptNode("none", "", nil))
			engine.store(t, svc, keptNode("later-text", "", nil))
			require.NoError(t, svc.IndexEdge(keptEdge("edge-later", "x")))
			check(svc, []string{"both", "text", "vector"}, []string{"both", "edge-vector", "vector"}, 2, 1)
			if where == "memory" {
				return
			}

			svc.PersistIndexesToDisk()
			require.NoError(t, svc.Close())
			started := open()
			require.NoError(t, started.BuildIndexes(ctx))
			check(started, []string{"both", "text", "vector"}, []string{"edge-vector"}, 2, 1)
		})
	}
}

// Files that an earlier version saved have the labels of every node. A start takes
// those of the nodes in the indexes, whether it takes the files as they are or compares
// them with the stored nodes, and an earlier version finds the same in files of this one.
func TestStartFromFilesWithLabelsOfEveryNode(t *testing.T) {
	for _, compared := range []bool{false, true} {
		t.Run(fmt.Sprintf("compared %t", compared), func(t *testing.T) {
			t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
			engine := newInstallHookEngine(t)
			dir := t.TempDir()
			open := func(dir string) *Service {
				svc := newSearchPersistenceTestService(t, engine, dir, true)
				svc.SetFulltextProperties([]string{"text"})
				return svc
			}
			for i := range 40 {
				node := keptNode(fmt.Sprintf("n%02d", i), "", nil)
				if i%4 == 1 {
					node = keptNode(fmt.Sprintf("n%02d", i), "alpha", nil)
				} else if i%4 == 2 {
					node = keptNode(fmt.Sprintf("n%02d", i), "", []float32{1, float32(i), 0})
				}
				engine.commit(t, node)
			}
			first := open(dir)
			require.NoError(t, first.BuildIndexes(t.Context()))
			first.indexMu.Lock()
			for i := range 40 { // as v1.5.6 keeps and saves them
				id := fmt.Sprintf("nornic:n%02d", i)
				first.nodeLabels[id], first.nodeTypes[id] = []string{"Doc"}, "kind"
			}
			first.indexMu.Unlock()
			first.PersistIndexesToDisk()
			saved, _, _, _, _ := first.vectorFileStore.NodeQueryMetadata()
			require.Len(t, saved, 40)
			require.NoError(t, first.Close())
			if compared {
				engine.commit(t, keptNode("n01", "bravo", nil))
			}
			started := open(dir)
			require.NoError(t, started.BuildIndexes(t.Context()))
			values, _ := keptOf(started)
			require.Len(t, values, 20)
			saved, _, _, _, _ = started.vectorFileStore.NodeQueryMetadata()
			require.Len(t, saved, 20, "the start has saved them so")
			fresh := open(t.TempDir())
			require.NoError(t, fresh.BuildIndexes(t.Context()))
			requireSameIndexes(t, fresh, started, savedQueries, savedVectorQueries)
		})
	}
}

// Nodes with equal labels share one list of them.
func TestKeptLabelsShareTheirText(t *testing.T) {
	svc := ownVectorService(t, newNamespacedEngine(t), 3)
	labels := func(i int) []string { return []string{strings.Clone("Doc"), fmt.Sprint("Part", i%2)} }
	for i := range 6 {
		require.NoError(t, svc.IndexNode(&storage.Node{ID: storage.NodeID(fmt.Sprint("n", i)), Labels: labels(i), Properties: map[string]any{"text": "alpha"}}))
	}
	for i := range 6 {
		kept := svc.nodeLabels[fmt.Sprint("n", i)]
		require.Equal(t, labels(i), kept)
		require.Same(t, &svc.nodeLabels[fmt.Sprint("n", i%2)][0], &kept[0])
	}

	// A list stays one while a node has it, and goes with the last.
	require.Len(t, svc.labelLists.lists, 2)
	write := func(i int, labels ...string) {
		require.NoError(t, svc.IndexNode(&storage.Node{ID: storage.NodeID(fmt.Sprint("n", i)), Labels: labels, Properties: map[string]any{"text": "alpha"}}))
	}
	for i := 6; i < 3000; i++ {
		write(i, "Doc", fmt.Sprint("Own", i))
	}
	require.Len(t, svc.labelLists.lists, 2996)
	require.Same(t, &svc.nodeLabels["n0"][0], &svc.nodeLabels["n4"][0])
	for i := 6; i < 3000; i++ {
		if i%2 == 0 {
			require.NoError(t, svc.RemoveNode(storage.NodeID(fmt.Sprint("n", i))))
		} else {
			write(i, "Doc", "Part1")
		}
	}
	require.Len(t, svc.labelLists.lists, 2)
	require.Equal(t, 1500, svc.labelLists.find([]string{"Doc", "Part1"}).users)
	require.Same(t, &svc.nodeLabels["n1"][0], &svc.nodeLabels["n2999"][0])
	svc.ClearIndexes()
	require.Empty(t, svc.labelLists.lists)
	write(0, "Doc")
	require.Len(t, svc.labelLists.lists, 1)
}

// A client that may not read the whole graph must not learn that a vector is hidden
// from it: neither from its hits nor from what its search reads, reports in a profile
// or fails with. Its exact search reads every node with the label, also one that has
// nothing in the indexes.
func TestExactSearchOfALimitedClientReadsEveryNodeOfTheLabel(t *testing.T) {
	node := func(kind string) auth.FineGrainedScope {
		return auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{kind}}
	}
	withVec := func(kind string) auth.FineGrainedScope {
		scope := node(kind)
		scope.Properties = []string{"vec"}
		return scope
	}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "see", Action: "graph.node.traverse", Scope: node("Doc")},
			{ID: "see-public", Action: "graph.node.traverse", Scope: node("Public")},
			{ID: "embeddings", Action: "graph.node.embedding.read", Scope: node("Doc")},
			{ID: "vec", Action: "graph.node.property.read", Scope: withVec("Doc")},
			{ID: "no-secret-vec", Action: "graph.node.property.read", Scope: withVec("Secret"), Deny: true},
		},
		Assignments: map[string][]string{
			"nothing of the label": {"access"},
			"a part of it":         {"access", "see-public", "embeddings", "vec"},
			"a denied property":    {"access", "see", "embeddings", "vec", "no-secret-vec"},
		},
	})
	require.NoError(t, err)
	wantHits := map[string]int{"nothing of the label": 0, "a part of it": 4, "a denied property": 4}
	for _, where := range []string{"file", "memory"} {
		for role, visible := range wantHits {
			t.Run(where+"/"+role, func(t *testing.T) {
				_ = t.TempDir() // so that it is removed after the service has closed its files
				secret := func(i int, properties map[string]any) *storage.Node {
					return &storage.Node{ID: storage.NodeID(fmt.Sprint("secret", i)), Labels: []string{"Doc", "Secret"}, Properties: properties}
				}
				var nodes []*storage.Node
				for i := range 4 {
					nodes = append(nodes, &storage.Node{ID: storage.NodeID(fmt.Sprint("public", i)), Labels: []string{"Doc", "Public"}, Properties: map[string]any{"vec": towards(0.9-float64(i)/10, 1)}},
						secret(i, map[string]any{"n": int64(i)}), &storage.Node{ID: storage.NodeID(fmt.Sprint("other", i)), Labels: []string{"Other"}})
				}
				svc, spy := newExactFileService(t, nodes...)
				if where == "memory" {
					svc = newExactMemoryService(t, spy)
				}
				svc.SetFulltextProperties([]string{"text"})
				request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{role}), DatabaseID: func(string) string { return "id" }, Fingerprint: role}
				type seen struct {
					Hits, Read   []string
					Seeks, Fails int64
				}
				search := func() seen {
					spy.reset()
					observer := &fixtureowner.QueryReadObserver{}
					hits, err := svc.VectorQueryNodes(queryprofile.WithObserver(auth.WithFineGrainedRequest(t.Context(), &request), observer), towards(1, 0),
						VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Similarity: "cosine", Limit: 10})
					require.NoError(t, err)
					rows, hidden, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
					point, _ := spy.reads()
					slices.Sort(point)
					return seen{Hits: propertyVectorQueryIDs(hits), Read: point, Seeks: rows, Fails: hidden}
				}
				write := func(node *storage.Node) {
					require.NoError(t, spy.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
					require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
				}
				for i := range 4 { // written in the service's own way, so without a text
					write(secret(i, map[string]any{"n": int64(i)}))
				}
				without := search()
				require.Len(t, without.Hits, visible)
				require.Len(t, without.Read, 8, "each node with the label is read once, and no other")
				for i := range 4 {
					write(secret(i, map[string]any{"n": int64(i), "vec": towards(0.99, 1)}))
					require.Equal(t, without, search(), "%d hidden vectors", i+1)
				}
				for i := range 4 {
					write(secret(i, map[string]any{"n": int64(i)}))
				}
				require.Equal(t, without, search(), "the hidden vectors are gone again")

				// A node that cannot be read ends the search, with a hidden vector or without.
				for _, properties := range []map[string]any{{"n": int64(1)}, {"n": int64(1), "vec": towards(0.99, 1)}} {
					write(secret(1, properties))
					engine := spy.Engine
					spy.Engine = unreadableNode{Engine: engine, id: "secret1"}
					_, err := svc.VectorQueryNodes(auth.WithFineGrainedRequest(t.Context(), &request), towards(1, 0), VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 10})
					require.ErrorIs(t, err, errUnreadable)
					require.Equal(t, errHitRead.Error(), err.Error(), "the cause can name a node that the client may not see")
					spy.Engine = engine
				}
			})
		}
	}
}

// A hidden vector that an index memory limit refuses shows as little: the node is read
// as before. v1.5.6 did not read it any more, and so told that it has a vector.
func TestExactSearchOfALimitedClientDoesNotShowARefusedVector(t *testing.T) {
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}}},
		Assignments: map[string][]string{"none": {"access"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"none"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "none"}
	spy := &indexedVectorReadSpy{Engine: newNamespacedEngine(t)}
	svc := NewService(spy, 3, &ServiceOptions{VectorMemoryMaxBytes: 3 * 8}) // one vector
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetFulltextProperties([]string{"text"})
	node := func(id string, properties map[string]any) *storage.Node {
		return &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: properties}
	}
	for _, stored := range []*storage.Node{node("first", map[string]any{"vec": []float32{1, 0, 0}}), node("second", nil)} {
		_, err := spy.CreateNode(t.Context(), stored)
		require.NoError(t, err)
		require.NoError(t, svc.RefreshNode(t.Context(), stored.ID))
	}
	reads := func() []string {
		spy.reset()
		hits, err := svc.VectorQueryNodes(auth.WithFineGrainedRequest(t.Context(), &request), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 10})
		require.NoError(t, err)
		require.Empty(t, hits)
		point, _ := spy.reads()
		slices.Sort(point)
		return point
	}
	before := reads()
	require.Equal(t, []string{"first", "second"}, before)
	require.NoError(t, spy.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node("second", map[string]any{"vec": []float32{0, 1, 0}})}))
	require.ErrorIs(t, svc.RefreshNode(t.Context(), "second"), ErrIndexMemoryBudgetExceeded)
	require.Equal(t, before, reads())
}

// unreadableBuild is an engine with a body that a build cannot read and leaves out.
type unreadableBuild struct {
	*storage.NamespacedEngine
	id    storage.NodeID
	later *storage.NodeID // one that the build could read
}

func (e unreadableBuild) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if id == e.id || e.later != nil && id == *e.later {
		return nil, errUnreadable
	}
	return e.NamespacedEngine.GetNode(ctx, id)
}

func (e unreadableBuild) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := storage.OpenReadSnapshot(ctx, e.NamespacedEngine)
	return unreadableSnapshot{view, e.id}, err
}

type unreadableSnapshot struct {
	storage.ReadSnapshotView
	id storage.NodeID
}

func (s unreadableSnapshot) IterateSearchNodes(ctx context.Context, fn func(*storage.Node) bool) (skipped int, err error) {
	err = s.IterateSearchNodesSkipping(ctx, fn, func(storage.NodeID) { skipped++ })
	return skipped, err
}

func (s unreadableSnapshot) IterateSearchNodesSkipping(ctx context.Context, fn func(*storage.Node) bool, skip func(storage.NodeID)) error {
	return s.ReadSnapshotView.(storage.SkippedNodeSnapshot).IterateSearchNodesSkipping(ctx, func(node *storage.Node) bool {
		if node.ID == s.id {
			skip(node.ID)
			return true
		}
		return fn(node)
	}, skip)
}

// Whatever becomes of a node, the search of a client that may not see it reads the same
// with a hidden vector as without one, also before the index hears of the change. A node
// that the build could not read does not end the search.
func TestExactSearchOfALimitedClientFollowsTheStoreAlone(t *testing.T) {
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}}},
		Assignments: map[string][]string{"none": {"access"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"none"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "none"}
	type world struct {
		base   *storage.BadgerEngine
		engine storage.Engine
		svc    *Service
		node   *storage.Node
	}
	hide := func(w world) error {
		return w.base.SetManualSuppression(t.Context(), storage.StoredEntityNodeKind, "work:x", true)
	}
	relabel := func(w world) error {
		node := storage.CopyNode(w.node)
		node.Labels = []string{"Else"}
		return w.engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node})
	}
	remove := func(w world) error { return w.engine.DeleteNode(t.Context(), "x") }
	refresh := func(w world) error { return w.svc.RefreshNode(t.Context(), "x") }
	reserve := func(w world) error { w.svc.ReserveNodeMutation("x"); return nil }
	for name, test := range map[string]struct {
		unreadable bool
		steps      []func(world) error
		reads      int64 // the ordinary node included
	}{
		"as built":                 {reads: 2},
		"suppressed":               {steps: []func(world) error{hide}, reads: 2},
		"suppressed and refreshed": {steps: []func(world) error{hide, refresh}, reads: 2},
		"deleted":                  {steps: []func(world) error{remove}, reads: 1},
		"deleted, its write waits": {steps: []func(world) error{reserve, remove}, reads: 1},
		"deleted and refreshed":    {steps: []func(world) error{remove, refresh}, reads: 1},
		"another label":            {steps: []func(world) error{relabel}, reads: 1},
		"another label, refreshed": {steps: []func(world) error{relabel, refresh}, reads: 1},
		"unreadable at the build":  {unreadable: true, reads: 2},
	} {
		for _, hidden := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, hidden vector %t", name, hidden), func(t *testing.T) {
				base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
				named := storage.NewNamespacedEngine(base, "work")
				w := world{base: storage.UnwrapEngine(base).(*storage.BadgerEngine), engine: named, node: &storage.Node{ID: "x", Labels: []string{"Doc"}, Properties: map[string]any{"n": int64(1)}}}
				if hidden {
					w.node.Properties["vec"] = []float32{1, 0}
				}
				for _, node := range []*storage.Node{w.node, {ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"vec": []float32{0, 1}}}} {
					_, err := named.CreateNode(t.Context(), node)
					require.NoError(t, err)
				}
				if test.unreadable {
					w.engine = unreadableBuild{NamespacedEngine: named, id: "x"}
				}
				w.svc = NewService(w.engine, 2, nil)
				t.Cleanup(func() { require.NoError(t, w.svc.Close()) })
				w.svc.SetFulltextProperties([]string{"text"})
				require.NoError(t, w.svc.BuildIndexes(t.Context()))
				for _, step := range test.steps {
					require.NoError(t, step(w))
				}
				observer := &fixtureowner.QueryReadObserver{}
				limited := queryprofile.WithObserver(auth.WithFineGrainedRequest(t.Context(), &request), observer)
				spec := VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 5}
				hits, err := w.svc.VectorQueryNodes(limited, []float32{1, 0}, spec)
				require.NoError(t, err)
				require.Empty(t, hits)
				_, reads, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
				require.Equal(t, test.reads, reads)

				// Without a label it is every stored node, and one whose removal waits.
				stored := 0
				if name == "deleted, its write waits" {
					stored++
				}
				require.NoError(t, named.StreamNodesWithOptions(t.Context(), storage.StreamNodesOptions{Projection: []string{}}, func(*storage.Node) error { stored++; return nil }))
				spec.Label = ""
				hits, err = w.svc.VectorQueryNodes(limited, []float32{1, 0}, spec)
				require.NoError(t, err)
				require.Empty(t, hits)
				_, all, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
				require.EqualValues(t, stored, all-reads)
			})
		}
	}
}

// The search of a limited client scores a node by what is stored. A vector that the index
// has not heard of is found, one that a limit refused is not.
func TestExactSearchOfALimitedClientFindsAStoredVector(t *testing.T) {
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "see", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "embeddings", Action: "graph.node.embedding.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "vec", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}, Properties: []string{"vec"}}},
		},
		Assignments: map[string][]string{"part": {"access", "see", "embeddings", "vec"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"part"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "part"}
	for name, limit := range map[string]int64{"no limit": 0, "a limit of one vector": 3 * 8} {
		t.Run(name, func(t *testing.T) {
			engine := newNamespacedEngine(t)
			node := func(id string, vec []float32) *storage.Node {
				node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"n": int64(1)}}
				if vec != nil {
					node.Properties["vec"] = vec
				}
				return node
			}
			svc := NewService(engine, 3, &ServiceOptions{VectorMemoryMaxBytes: limit})
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			svc.SetFulltextProperties([]string{"text"})
			for _, stored := range []*storage.Node{node("first", []float32{1, 0, 0}), node("later", nil)} {
				_, err := engine.CreateNode(t.Context(), stored)
				require.NoError(t, err)
			}
			require.NoError(t, svc.BuildIndexes(t.Context()))
			find := func() []string {
				hits, err := svc.VectorQueryNodes(auth.WithFineGrainedRequest(t.Context(), &request), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 10})
				require.NoError(t, err)
				return propertyVectorQueryIDs(hits)
			}
			require.Equal(t, []string{"first"}, find())
			require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node("later", []float32{1, 1, 0})}))
			require.Equal(t, []string{"first", "later"}, find(), "the index has not heard of it yet")
			if err := svc.RefreshNode(t.Context(), "later"); limit == 0 {
				require.NoError(t, err)
				require.Equal(t, []string{"first", "later"}, find())
			} else {
				require.ErrorIs(t, err, ErrIndexMemoryBudgetExceeded)
				require.Equal(t, []string{"first"}, find(), "nobody finds a refused vector")
			}
		})
	}
}

// readsDocs is a client that may read the nodes with the label Doc, except those with the
// label Secret.
func readsDocs(t *testing.T) context.Context {
	t.Helper()
	docs := auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "see", Action: "graph.node.traverse", Scope: docs},
			{ID: "no-secret", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Secret"}}, Deny: true},
			{ID: "embeddings", Action: "graph.node.embedding.read", Scope: docs},
			{ID: "properties", Action: "graph.node.property.read", Scope: docs},
		},
		Assignments: map[string][]string{"part": {"access", "see", "no-secret", "embeddings", "properties"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"part"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "part"}
	return auth.WithFineGrainedRequest(t.Context(), &request)
}

// A limited client's exact search scores by what is stored. Which stored vectors count
// does not depend on what the index charges for them, nor on whether it has one of the
// node: only on whether it was offered the node and does not have it.
func TestWhichStoredVectorsCount(t *testing.T) {
	const wide = 1 << 20
	limits := map[string]ServiceOptions{"no limit": {}, "words": {BM25MemoryMaxBytes: wide}, "vectors": {VectorMemoryMaxBytes: wide}, "what goes with them": {MetadataMemoryMaxBytes: wide}}
	type world struct {
		t      *testing.T
		engine *storage.NamespacedEngine
		svc    *Service
		again  func() *Service // closes the service and starts another from its files
	}
	node := func(id string, vec []float32) *storage.Node {
		// Under a temporal constraint each is the valid version of a key of its own.
		node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha", "key": id, "valid_from": time.Now().Add(-time.Hour)}}
		if vec != nil {
			node.Properties["vec"] = vec
		}
		return node
	}
	store := func(w world, id string, vec []float32) {
		require.NoError(w.t, w.engine.UpdateNode(w.t.Context(), storage.NodeUpdateRequest{After: node(id, vec)}))
	}
	for name, test := range map[string]struct {
		step          func(world) *Service
		limited, full []string
	}{
		"as built": {func(w world) *Service { return w.svc }, []string{"a", "b"}, []string{"a", "b"}},
		"a first vector is stored and not announced": {func(w world) *Service {
			store(w, "c", []float32{1, 2, 0})
			return w.svc
		}, []string{"a", "b", "c"}, []string{"a", "b"}},
		"the property is not indexed any more": {func(w world) *Service {
			w.svc.RemovePropertyVectorIndex("vec")
			return w.svc
		}, []string{"a", "b"}, nil},
		"started from the files": {func(w world) *Service {
			svc := w.again()
			if len(w.engine.GetSchema().GetAllConstraints()) == 0 {
				require.Zero(w.t, svc.GetBuildProgress().ProcessedNodes, "the files are taken as they are")
			}
			return svc
		}, []string{"a", "b"}, []string{"a", "b"}},
		"started from the files, then one not announced": {func(w world) *Service {
			svc := w.again()
			store(w, "c", []float32{1, 2, 0})
			return svc
		}, []string{"a", "b", "c"}, []string{"a", "b"}},
		"the index is cleared": {func(w world) *Service {
			require.NoError(w.t, w.svc.ClearVectorIndex())
			return w.svc
		}, nil, nil},
		"cleared, and one is taken again": {func(w world) *Service {
			require.NoError(w.t, w.svc.ClearVectorIndex())
			require.NoError(w.t, w.svc.RefreshNode(w.t.Context(), "b"))
			return w.svc
		}, []string{"b"}, []string{"b"}},
		"cleared and built again": {func(w world) *Service {
			require.NoError(w.t, w.svc.ClearVectorIndex())
			require.NoError(w.t, w.svc.BuildIndexes(w.t.Context()))
			return w.svc
		}, []string{"a", "b"}, []string{"a", "b"}},
	} {
		// Of a version only what the index has counts.
		versions := map[string][]string{
			"a first vector is stored and not announced":     {"a", "b"},
			"the property is not indexed any more":           nil,
			"started from the files, then one not announced": {"a", "b"},
		}
		runs := map[string]ServiceOptions{"a version, no limit": {}}
		maps.Copy(runs, limits)
		for limit, options := range runs {
			t.Run(name+"/"+limit, func(t *testing.T) {
				engine, open := savedWithLimits(t)
				if strings.HasPrefix(limit, "a version") {
					require.NoError(t, engine.GetSchema().AddConstraint(storage.Constraint{Name: "versions", Type: storage.ConstraintTemporal, Label: "Doc", Properties: []string{"key", "valid_from", "valid_to"}}))
				}
				for id, vec := range map[string][]float32{"a": {1, 0, 0}, "b": {1, 1, 0}, "c": nil} {
					_, err := engine.CreateNode(t.Context(), node(id, vec))
					require.NoError(t, err)
				}
				w := world{t: t, engine: engine, svc: open(options)}
				w.again = func() *Service {
					w.svc.PersistIndexesToDisk()
					require.NoError(t, w.svc.Close())
					return open(options)
				}
				limited := test.limited
				if want, differs := versions[name]; differs && strings.HasPrefix(limit, "a version") {
					limited = want
				}
				requireVecHits(t, test.step(w), limited, test.full)
			})
		}
	}
	t.Run("refused by a limit", func(t *testing.T) {
		for name, limit := range map[string]ServiceOptions{"vectors": {VectorMemoryMaxBytes: 3 * 8}, "what goes with them": {MetadataMemoryMaxBytes: wide}} {
			t.Run(name, func(t *testing.T) {
				engine := newNamespacedEngine(t)
				_, err := engine.CreateNode(t.Context(), node("a", []float32{1, 0, 0}))
				require.NoError(t, err)
				svc := NewService(engine, 3, &limit)
				t.Cleanup(func() { require.NoError(t, svc.Close()) })
				svc.SetFulltextProperties([]string{"text"})
				require.NoError(t, svc.BuildIndexes(t.Context()))
				svc.indexMu.Lock()
				if svc.metadataMemoryMaxBytes != 0 {
					svc.metadataMemoryMaxBytes = svc.vectorMetadataBytes + int64(len("b")+16+len("Doc")+8) // room for a node without a vector
				}
				svc.indexMu.Unlock()
				_, err = engine.CreateNode(t.Context(), node("b", []float32{1, 1, 0}))
				require.NoError(t, err)
				require.ErrorIs(t, svc.RefreshNode(t.Context(), "b"), ErrIndexMemoryBudgetExceeded)
				requireVecHits(t, svc, []string{"a"}, []string{"a"})
				require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node("b", nil)}))
				require.NoError(t, svc.RefreshNode(t.Context(), "b"))
				require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node("b", []float32{1, 1, 0})}))
				requireVecHits(t, svc, []string{"a", "b"}, []string{"a"}) // taken since, so it is as any other
			})
		}
	})
}

// savedWithLimits is a stored graph and what opens its search service, each time from the
// same files.
func savedWithLimits(t *testing.T) (*storage.NamespacedEngine, func(ServiceOptions) *Service) {
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(filepath.Join(t.TempDir(), "graph")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = base.Close() })
	engine, dir := storage.NewNamespacedEngine(base, "nornic"), t.TempDir()
	return engine, func(options ServiceOptions) *Service {
		svc := NewService(engine, 3, &options)
		t.Cleanup(func() { _ = svc.Close() })
		svc.FixVectorDimensions()
		svc.SetFulltextProperties([]string{"text"})
		svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
		svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
		svc.SetPersistenceEnabled(true)
		require.NoError(t, svc.BuildIndexes(t.Context()))
		return svc
	}
}

// requireVecHits compares the exact hits of a limited client and of one with full rights.
func requireVecHits(t *testing.T, svc *Service, limited, full []string) {
	t.Helper()
	for client, want := range map[string][]string{"limited": limited, "full rights": full} {
		ctx := t.Context()
		if client == "limited" {
			ctx = readsDocs(t)
		}
		hits, err := svc.VectorQueryNodes(ctx, []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 10})
		require.NoError(t, err)
		require.Equal(t, append([]string{}, want...), append([]string{}, propertyVectorQueryIDs(hits)...), client)
	}
}

// That a build could not read one node says nothing of another. When that one cannot be
// read later, the search ends with an error, with a hidden vector or without one.
func TestAnUnreadableNodeAtTheBuildHidesNoOtherError(t *testing.T) {
	for _, test := range []struct {
		damaged string // the label of the node that the build could not read
		hidden  bool
	}{{"Doc", false}, {"Doc", true}, {"Other", false}, {"Other", true}} {
		t.Run(fmt.Sprintf("damaged %s, hidden vector %t", test.damaged, test.hidden), func(t *testing.T) {
			named := newNamespacedEngine(t).(*storage.NamespacedEngine)
			secret := &storage.Node{ID: "secret", Labels: []string{"Doc", "Secret"}, Properties: map[string]any{"n": int64(1)}}
			if test.hidden {
				secret.Properties["vec"] = []float32{1, 0, 0}
			}
			for _, node := range []*storage.Node{secret, {ID: "damaged", Labels: []string{test.damaged}}, {ID: "open", Labels: []string{"Doc"}, Properties: map[string]any{"vec": []float32{1, 1, 0}}}} {
				_, err := named.CreateNode(t.Context(), node)
				require.NoError(t, err)
			}
			later := storage.NodeID("")
			svc := NewService(unreadableBuild{NamespacedEngine: named, id: "damaged", later: &later}, 3, nil)
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			svc.SetFulltextProperties([]string{"text"})
			require.NoError(t, svc.BuildIndexes(t.Context()))
			search := func() ([]VectorQueryHit, error) {
				return svc.VectorQueryNodes(readsDocs(t), []float32{1, 1, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 1})
			}
			hits, err := search()
			require.NoError(t, err, "the build went on without the damaged node, and so does the search")
			require.Equal(t, []string{"open"}, propertyVectorQueryIDs(hits))
			later = "secret"
			_, err = search()
			require.ErrorIs(t, err, errUnreadable)
			require.Equal(t, errHitRead.Error(), err.Error())
		})
	}
}

// After a memory limit has refused vectors, a client with limited rights gets the answers
// of one with full rights without the nodes it may not see: by words, by vectors through
// the index and exactly, and by both together. The words of a refused node are still found.
func TestLimitedClientGetsTheSameAnswersAfterARefusedVector(t *testing.T) {
	open := auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Open"}}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "see", Action: "graph.node.traverse", Scope: open},
			{ID: "properties", Action: "graph.node.property.read", Scope: open},
			{ID: "embeddings", Action: "graph.node.embedding.read", Scope: open},
		},
		Assignments: map[string][]string{"part": {"access", "see", "properties", "embeddings"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"part"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "part"}
	limited := auth.WithFineGrainedRequest(t.Context(), &request)
	engine := newNamespacedEngine(t)
	svc := NewService(engine, 3, &ServiceOptions{VectorMemoryMaxBytes: 3 * 3 * 8}) // three vectors
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetFulltextProperties([]string{"text"})
	node := func(id string, vec []float32) *storage.Node {
		label := "Open"
		if strings.HasPrefix(id, "secret") {
			label = "Secret"
		}
		node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc", label}, Properties: map[string]any{"text": "alpha"}}
		if vec != nil {
			node.Properties["vec"] = vec
		}
		return node
	}
	for _, stored := range []*storage.Node{node("open1", []float32{1, 0, 0}), node("open2", []float32{1, 0.5, 0}), node("secret1", []float32{1, 0.1, 0}), node("open3", nil), node("secret2", nil)} {
		_, err := engine.CreateNode(t.Context(), stored)
		require.NoError(t, err)
	}
	require.NoError(t, svc.BuildIndexes(t.Context()))
	query := []float32{1, 0, 0}
	check := func(when string) {
		t.Helper()
		for client, ctx := range map[string]context.Context{"full rights": t.Context(), "limited": limited} {
			visible := func(ids ...string) []string {
				if client == "limited" {
					ids = slices.DeleteFunc(ids, func(id string) bool { return strings.HasPrefix(id, "secret") })
				}
				return ids
			}
			for _, exact := range []bool{false, true} {
				hits, err := svc.VectorQueryNodes(ctx, query, VectorQuerySpec{Exact: exact, Label: "Doc", Property: "vec", Limit: 10})
				require.NoError(t, err)
				require.Equal(t, visible("open1", "secret1", "open2"), propertyVectorQueryIDs(hits), "%s, %s, exact %t", when, client, exact)
			}
			for name, vec := range map[string][]float32{"words": nil, "words and vector": query} {
				opts := DefaultSearchOptions()
				opts.Limit, opts.MinRRFScore, opts.Types = 10, 0, []string{"Doc"}
				found, err := svc.Search(ctx, "alpha", vec, opts)
				require.NoError(t, err)
				var ids []string
				for _, hit := range found.Results {
					ids = append(ids, hit.ID)
				}
				require.ElementsMatch(t, visible("open1", "open2", "open3", "secret1", "secret2"), ids, "%s, %s, %s", when, client, name)
			}
		}
	}
	check("before")
	for id, vec := range map[string][]float32{"open3": {1, 0.2, 0}, "secret2": {1, 0.05, 0}} {
		require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node(id, vec)}))
		require.ErrorIs(t, svc.RefreshNode(t.Context(), storage.NodeID(id)), ErrIndexMemoryBudgetExceeded)
	}
	check("after two refusals")
}

// A build that is tried again charges what it indexes, and nothing of the one that failed.
func TestABuildTriedAgainChargesAnew(t *testing.T) {
	engine := newInstallHookEngine(t)
	svc := NewService(engine, 3, &ServiceOptions{VectorMemoryMaxBytes: 1 << 20})
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	for _, id := range []string{"gone", "stays"} {
		engine.commit(t, keptNode(id, "", []float32{1, 0, 0}))
	}
	require.NoError(t, svc.IndexEdge(keptEdge("edge", []float32{1, 0, 0})))
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NoError(t, engine.DeleteNode(t.Context(), "nornic:gone"))
	svc.population.state.Store(populationFailed)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.EqualValues(t, 3*8, svc.VectorStorageStatus().ResidentBytes)
	require.Len(t, svc.indexCapacityByNode, 1)
	require.Equal(t, []string{"nornic:stays"}, slices.Collect(maps.Keys(svc.vectorMembers.nodes)))
	require.Equal(t, []string{"nornic:stays"}, slices.Collect(maps.Keys(svc.vectorMembers.expanded)))
}

// Without an embedder the relationship search keeps nothing of a relationship beside
// its words.
func TestRelationshipSearchWithoutAnEmbedderKeepsNoEntries(t *testing.T) {
	engine := newInstallHookEngine(t)
	for _, id := range []string{"both", "none"} {
		engine.commit(t, keptNode(id, "", nil))
	}
	for i := range 20 {
		require.NoError(t, engine.CreateEdge(t.Context(), keptEdge(fmt.Sprint("e", i), []any{"alpha", int64(1)}[i%2])))
	}
	svc := ownVectorService(t, engine, 3)
	svc.SetRelationshipFulltextProperties([]string{"p"})
	svc.EnableRelationshipSearch(nil)
	svc.StartRelationshipIndex()
	find := func() int {
		found, err := svc.SearchRelationships(t.Context(), "alpha", nil, &SearchOptions{Limit: 100, RelationshipWhere: func(context.Context, *storage.Edge, *storage.Node, *storage.Node) (bool, error) { return true, nil }})
		require.NoError(t, err)
		return len(found.Results)
	}
	require.Equal(t, 10, find())
	rs := svc.relationshipSearch()
	require.Empty(t, rs.entries)
	require.Empty(t, rs.pending)
	svc.IndexRelationship(keptEdge("e1", "alpha"))
	svc.RemoveRelationship("nornic:e0")
	require.Equal(t, 10, find())
	require.Empty(t, rs.entries)
}

// A relationship can begin or end at another relationship. What is kept of it follows its
// own text and vector and not the kind of its ends, for a build as for a write.
func TestARelationshipBetweenRelationshipsIsKeptAndFound(t *testing.T) {
	engine := newNamespacedEngine(t)
	for _, id := range []string{"a", "b"} {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}})
		require.NoError(t, err)
	}
	edge := func(id string, start, end storage.NodeID, properties map[string]any) *storage.Edge {
		edge := &storage.Edge{ID: storage.EdgeID(id), StartNode: start, EndNode: end, Type: "LINK", Properties: properties}
		require.NoError(t, engine.CreateEdge(t.Context(), edge))
		return edge
	}
	found := func() map[string]any { return map[string]any{"note": "iridescent", "vec": []float32{1, 0, 0}} }
	edge("plain", "a", "b", found())
	edge("bare", "a", "b", nil)
	edge("between two", storage.EdgeEndpointID("plain"), storage.EdgeEndpointID("bare"), found())
	edge("from a node", "a", storage.EdgeEndpointID("bare"), found())
	edge("bare between two", storage.EdgeEndpointID("plain"), storage.EdgeEndpointID("bare"), nil)

	svc := ownVectorService(t, engine, 3)
	svc.SetRelationshipFulltextProperties([]string{"note"})
	svc.EnableRelationshipSearch(nil)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	svc.StartRelationshipIndex()
	check := func(want ...string) {
		t.Helper()
		byText, err := svc.SearchRelationships(t.Context(), "iridescent", nil, &SearchOptions{Limit: 10})
		require.NoError(t, err)
		ids := []string{}
		for _, result := range byText.Results {
			ids = append(ids, string(result.Relationship.ID))
		}
		require.ElementsMatch(t, want, ids, "by text")
		byVector, err := svc.VectorQueryRelationships(t.Context(), []float32{1, 0, 0}, RelationshipVectorQuerySpec{Type: "LINK", Property: "vec", Limit: 10})
		require.NoError(t, err)
		ids = ids[:0]
		for _, hit := range byVector {
			ids = append(ids, hit.ID)
		}
		require.ElementsMatch(t, want, ids, "by vector")
		svc.indexMu.RLock()
		defer svc.indexMu.RUnlock()
		require.ElementsMatch(t, want, slices.Collect(maps.Keys(svc.edgeTypes)), "nothing is kept of the others")
	}
	check("plain", "between two", "from a node")

	written := edge("written", storage.EdgeEndpointID("between two"), "b", found())
	bare := edge("written bare", storage.EdgeEndpointID("between two"), "b", nil)
	for _, edge := range []*storage.Edge{written, bare} {
		require.NoError(t, svc.RefreshEdge(t.Context(), edge.ID))
		svc.IndexRelationship(edge)
	}
	check("plain", "between two", "from a node", "written")
}

// Whatever empties one index, what is kept follows the other: a node whose vector is
// refused or cleared keeps its labels for its text. Taking the vectors of a property away
// leaves the sizes and what an exact search finds, as before.
func TestKeptValuesFollowTheIndexThatIsLeft(t *testing.T) {
	engine := newInstallHookEngine(t)
	svc := NewService(engine, 3, &ServiceOptions{VectorMemoryMaxBytes: 3 * 8}) // one vector
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetFulltextProperties([]string{"text"})
	engine.store(t, svc, keptNode("both", "alpha", []float32{1, 0, 0}))
	engine.commit(t, keptNode("refused", "alpha", []float32{0, 1, 0}))
	require.ErrorIs(t, svc.RefreshNode(t.Context(), "nornic:refused"), ErrIndexMemoryBudgetExceeded)
	engine.commit(t, keptNode("nothing", "", []float32{0, 0, 1}))
	require.ErrorIs(t, svc.RefreshNode(t.Context(), "nornic:nothing"), ErrIndexMemoryBudgetExceeded)
	labels, _ := keptOf(svc)
	require.Equal(t, []string{"nornic:both", "nornic:refused"}, labels)

	svc.ClearVectorIndex()
	labels, _ = keptOf(svc)
	require.Equal(t, []string{"nornic:both", "nornic:refused"}, labels)
	require.Empty(t, svc.nodeChunkSpans)
	require.Zero(t, svc.VectorStorageStatus().ResidentBytes)
	require.Len(t, svc.labelLists.lists, 1)
	require.NoError(t, svc.ClearIndexes())
	labels, sizes := keptOf(svc)
	require.Empty(t, labels)
	require.Empty(t, sizes)

	property := keptNode("property", "", nil)
	property.Properties["vec"] = []float32{1, 0, 0}
	engine.store(t, svc, property)
	svc.RemovePropertyVectorIndex("vec")
	require.EqualValues(t, 3*8, svc.VectorStorageStatus().ResidentBytes)
	other := keptNode("other", "", []float32{1, 1, 0})
	engine.commit(t, other)
	require.ErrorIs(t, svc.RefreshNode(t.Context(), other.ID), ErrIndexMemoryBudgetExceeded)
}

// A client that may not see them learns nothing of past versions either: the index leaves
// them out, and so does the search that reads every node.
func TestExactSearchOfALimitedClientReadsNoPastVersion(t *testing.T) {
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}}},
		Assignments: map[string][]string{"none": {"access"}},
	})
	require.NoError(t, err)
	request := auth.FineGrainedRequest{Access: policy.ForRoles([]string{"none"}), DatabaseID: func(string) string { return "id" }, Fingerprint: "none"}
	engine := newNamespacedEngine(t)
	require.NoError(t, engine.GetSchema().AddConstraint(storage.Constraint{Name: "versions", Type: storage.ConstraintTemporal, Label: "FactVersion", Properties: []string{"fact_key", "valid_from", "valid_to"}}))
	start := time.Now().UTC().Add(-100 * time.Hour)
	for i := range 5 {
		properties := map[string]any{"fact_key": "k", "valid_from": start.Add(time.Duration(i) * time.Hour), "valid_to": start.Add(time.Duration(i+1) * time.Hour)}
		if i == 4 {
			properties["valid_to"] = nil
			properties["vec"] = []float32{1, 0, 0}
		}
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("version", i)), Labels: []string{"FactVersion", "Doc"}, Properties: properties})
		require.NoError(t, err)
	}
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "plain", Labels: []string{"Doc"}})
	require.NoError(t, err)
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	for label, want := range map[string]int64{"FactVersion": 1, "Doc": 2, "": 2} {
		observer := &fixtureowner.QueryReadObserver{}
		_, err := svc.VectorQueryNodes(queryprofile.WithObserver(auth.WithFineGrainedRequest(t.Context(), &request), observer), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: label, Property: "vec", Limit: 5})
		require.NoError(t, err)
		_, reads, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
		require.Equal(t, want, reads, "label %q", label)
	}
}

// An index memory limit counts and refuses as before. While one is set the size of
// every node is kept, also of one that is in no index: it is part of the sum.
func TestIndexMemoryLimitCountsNodesWithoutEntries(t *testing.T) {
	node := func(id string) *storage.Node {
		return &storage.Node{ID: storage.NodeID(id), Labels: []string{"Label"}, Properties: map[string]any{"n": int64(1)}}
	}
	const each = int64(len("n1") + 16 + len("Label") + 8) // v1.5.6
	svc := NewService(newNamespacedEngine(t), 3, &ServiceOptions{MetadataMemoryMaxBytes: 2 * each})
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetFulltextProperties([]string{"text"})
	require.NoError(t, svc.IndexNode(node("n1")))
	require.NoError(t, svc.IndexNode(node("n2")))
	require.Equal(t, 2*each, svc.vectorMetadataBytes)
	require.ErrorIs(t, svc.IndexNode(node("n3")), ErrIndexMemoryBudgetExceeded)
	require.NoError(t, svc.RemoveNode("n1"))
	require.NoError(t, svc.IndexNode(node("n3")))
	require.Equal(t, 2*each, svc.vectorMetadataBytes)
}

// After any sequence of writes the service holds what a build from nothing holds, and
// its filters by type answer as the stored nodes say.
func TestRandomWritesLeaveOnlyWhatIsIndexed(t *testing.T) {
	random := rand.New(rand.NewSource(1171))
	for round := range 6 {
		engine := newInstallHookEngine(t)
		open := func() *Service {
			svc := ownVectorService(t, engine, 3)
			svc.FixVectorDimensions()
			svc.SetFulltextProperties([]string{"text"})
			return svc
		}
		stored := map[string]*storage.Node{}
		write := func() *storage.Node {
			node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("nornic:n%02d", random.Intn(40))), Properties: map[string]any{}}
			for _, label := range []string{"Doc", "Other"} {
				if random.Intn(2) == 0 {
					node.Labels = append(node.Labels, label)
				}
			}
			if random.Intn(2) == 0 {
				node.Properties["text"] = []string{"alpha", "bravo", "alpha bravo", "...", ""}[random.Intn(5)]
			}
			if random.Intn(3) == 0 {
				node.Properties["type"] = []any{"Kind", "Doc", int64(1)}[random.Intn(3)]
			}
			if random.Intn(3) == 0 {
				node.NamedEmbeddings = map[string][]float32{"v": {1, random.Float32(), 0}}
			}
			if random.Intn(4) == 0 {
				node.ChunkEmbeddings = [][]float32{{0, 1, random.Float32()}, {1, 1, random.Float32()}}
			}
			stored[string(node.ID)] = node
			return node
		}
		for range 30 {
			engine.commit(t, write())
		}
		live := open()
		require.NoError(t, live.BuildIndexes(t.Context()))
		for range 200 {
			if id := storage.NodeID(fmt.Sprintf("nornic:n%02d", random.Intn(40))); random.Intn(5) == 0 && stored[string(id)] != nil {
				require.NoError(t, engine.DeleteNode(t.Context(), id))
				require.NoError(t, live.RefreshNode(t.Context(), id))
				delete(stored, string(id))
				continue
			}
			engine.store(t, live, write())
		}
		fresh := open()
		require.NoError(t, fresh.BuildIndexes(t.Context()))
		requireSameIndexes(t, fresh, live, []string{"alpha", "bravo"}, savedVectorQueries)
		require.Equal(t, fresh.VectorStorageStatus().ResidentBytes, live.VectorStorageStatus().ResidentBytes)
		require.Equal(t, fresh.indexCapacityByNode, live.indexCapacityByNode)
		users := 0
		for _, list := range live.labelLists.lists {
			users += list.users
		}
		require.Len(t, live.nodeLabels, users, "each kept node counts once for its list")

		var indexed, wanted []string
		for id, node := range stored {
			text, _ := node.Properties["text"].(string)
			hasText := strings.Contains(text, "alpha") || strings.Contains(text, "bravo")
			if hasText || len(node.NamedEmbeddings)+len(node.ChunkEmbeddings) > 0 {
				indexed = append(indexed, id)
			}
			nodeType, _ := node.Properties["type"].(string)
			if strings.Contains(text, "alpha") && (slices.Contains(node.Labels, "Doc") || nodeType == "Doc") {
				wanted = append(wanted, id)
			}
		}
		slices.Sort(indexed)
		slices.Sort(wanted)
		values, _ := keptOf(live)
		require.Equal(t, indexed, values, "round %d", round)
		opts := DefaultSearchOptions()
		opts.Limit, opts.MinRRFScore, opts.Types = 100, 0, []string{"doc"}
		found, err := live.Search(context.Background(), "alpha", nil, opts)
		require.NoError(t, err)
		var got []string
		for _, hit := range found.Results {
			got = append(got, hit.ID)
		}
		slices.Sort(got)
		require.Equal(t, wanted, got, "round %d", round)
	}
}

// In an index that was offered every node, a write notes nothing. After the index was
// emptied, only nodes without a vector are noted, until the next build has ended.
func TestWhatIsNotedOfTakenNodesIsBounded(t *testing.T) {
	engine := newInstallHookEngine(t)
	svc := ownVectorService(t, engine, 3)
	svc.SetFulltextProperties([]string{"text"})
	write := func() {
		for _, node := range []*storage.Node{keptNode("vector", "", []float32{1, 0, 0}), keptNode("text", "alpha", nil), keptNode("none", "", nil)} {
			engine.store(t, svc, node)
		}
	}
	complete := leftOutNodes{offeredAll: true}
	require.NoError(t, svc.BuildIndexes(t.Context()))
	write()
	write()
	require.Equal(t, complete, svc.leftOut)
	require.NoError(t, svc.ClearVectorIndex())
	require.Equal(t, leftOutNodes{}, svc.leftOut)
	write()
	write()
	require.Equal(t, map[string]struct{}{"nornic:text": {}, "nornic:none": {}}, svc.leftOut.taken)
	require.NoError(t, engine.DeleteNode(t.Context(), "nornic:none"))
	require.NoError(t, svc.RefreshNode(t.Context(), "nornic:none"))
	require.Len(t, svc.leftOut.taken, 1, "a node that is gone leaves no note")
	require.Empty(t, svc.leftOut.reasons)
	require.NoError(t, svc.RemoveNode("nornic:text"))
	require.Equal(t, map[string]leftOutReason{"nornic:text": leftOutDropped}, svc.leftOut.reasons)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.True(t, svc.leftOut.none(), "every note goes with a build that ends")
	require.Empty(t, svc.leftOut.taken)
}

// countingBuild is an engine from before SkippedNodeSnapshot: its snapshot leaves out a
// body that it cannot read, and only counts it.
type countingBuild struct{ unreadableBuild }

func (e countingBuild) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := e.unreadableBuild.OpenReadSnapshot(ctx)
	return countingSnapshot{view}, err
}

type countingSnapshot struct{ storage.ReadSnapshotView }

func (s countingSnapshot) IterateSearchNodes(ctx context.Context, fn func(*storage.Node) bool) (int, error) {
	return s.ReadSnapshotView.(storage.SearchNodeSnapshot).IterateSearchNodes(ctx, fn)
}

// An engine whose snapshot only counts the bodies that it could not read is used as
// before, and the log says what is missing.
func TestABuildUsesASnapshotThatOnlyCountsWhatItSkips(t *testing.T) {
	named := newNamespacedEngine(t).(*storage.NamespacedEngine)
	for _, id := range []storage.NodeID{"damaged", "open"} {
		_, err := named.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"vec": []float32{1, 0, 0}}})
		require.NoError(t, err)
	}
	svc := NewService(countingBuild{unreadableBuild{NamespacedEngine: named, id: "damaged"}}, 3, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetFulltextProperties([]string{"text"})
	said := false
	hookMessages(svc, "does not say which nodes", func() { said = true })
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.True(t, said)
	require.EqualValues(t, 1, svc.GetBuildProgress().UnreadableNodes)
	require.Equal(t, 1, svc.EmbeddingCount())
	hits, err := svc.VectorQueryNodes(t.Context(), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 5})
	require.NoError(t, err)
	require.Equal(t, []string{"open"}, propertyVectorQueryIDs(hits))
	_, err = svc.VectorQueryNodes(readsDocs(t), []float32{1, 0, 0}, VectorQuerySpec{Exact: true, Label: "Doc", Property: "vec", Limit: 5})
	require.ErrorIs(t, err, errUnreadable)
}
