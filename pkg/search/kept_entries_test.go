package search

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// keptOf returns the IDs of the nodes and relationships that svc keeps something of
// beside the indexes: values to filter hits by, chunk places and sizes.
func keptOf(svc *Service) (values, sizes []string) {
	svc.indexMu.RLock()
	defer svc.indexMu.RUnlock()
	kept := map[string]bool{}
	for id := range svc.nodeLabels {
		kept[id] = true
	}
	for id := range svc.nodeTypes {
		kept[id] = true
	}
	for id := range svc.nodeChunkSpans {
		kept[id] = true
	}
	sizes = append(slices.Collect(maps.Keys(svc.indexCapacityByNode)), slices.Collect(maps.Keys(svc.indexCapacityByEdge))...)
	slices.Sort(sizes)
	return slices.Sorted(maps.Keys(kept)), sizes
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
				require.Equal(t, values, gotValues, "labels, types and chunk places")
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
			require.Len(t, first.vectorFileStore.nodeLabels, 40)
			require.NoError(t, first.Close())
			if compared {
				engine.commit(t, keptNode("n01", "bravo", nil))
			}
			started := open(dir)
			require.NoError(t, started.BuildIndexes(t.Context()))
			values, _ := keptOf(started)
			require.Len(t, values, 20)
			require.Len(t, started.vectorFileStore.nodeLabels, 20, "the start has saved them so")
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
