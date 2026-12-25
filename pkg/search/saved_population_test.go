package search

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// comparison is what a start from saved indexes reports it did.
type comparison struct {
	compared             bool
	kept, again, removed int
	graphLoaded          bool
	graphKept            bool
}

var comparisonLine = regexp.MustCompile(`with the stored nodes: (\d+) unchanged, (\d+) indexed again, (\d+) removed; graph (kept|built)`)

// startFromSaved starts a new service on the files in dir, as after a kill: the
// service before it saves nothing more.
func startFromSaved(t *testing.T, engine storage.Engine, dir string) (*Service, comparison) {
	t.Helper()
	svc := newSearchPersistenceTestService(t, engine, dir, true)
	var mu sync.Mutex // a graph is built, and logged about, by another goroutine
	var did comparison
	svc.SetLogger(slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
		mu.Lock()
		defer mu.Unlock()
		if m := comparisonLine.FindStringSubmatch(r.Message); m != nil {
			did.compared = true
			did.kept, _ = strconv.Atoi(m[1])
			did.again, _ = strconv.Atoi(m[2])
			did.removed, _ = strconv.Atoi(m[3])
			did.graphKept = m[4] == "kept"
		}
		did.graphLoaded = did.graphLoaded || regexp.MustCompile(`HNSW index loaded from disk`).MatchString(r.Message)
		return nil
	})))
	require.NoError(t, svc.BuildIndexes(context.Background()))
	require.True(t, svc.IsReady())
	mu.Lock()
	defer mu.Unlock()
	return svc, did
}

// requireSameIndexes compares everything two services index and answer.
func requireSameIndexes(t *testing.T, want, got *Service, queries []string, vectors [][]float32) {
	t.Helper()
	type state struct {
		Texts                map[string]string
		Vectors              map[string][]float32
		Labels               map[string][]string
		Types                map[string]string
		Named, Prop          map[string]map[string]string
		Chunks               map[string][]string
		Graph                []string
		TextHits, VectorHits []string
	}
	read := func(svc *Service) state {
		s := state{Texts: map[string]string{}, Vectors: map[string][]float32{}, Graph: []string{},
			Labels: map[string][]string{}, Chunks: map[string][]string{},
			Types: maps.Clone(svc.nodeTypes), Named: maps.Clone(svc.nodeNamedVector), Prop: maps.Clone(svc.nodePropVector)}
		for id, labels := range svc.nodeLabels {
			s.Labels[id] = append([]string{}, labels...)
		}
		for id, chunks := range svc.nodeChunkVectors {
			s.Chunks[id] = append([]string{}, chunks...)
		}
		for _, id := range svc.fulltext().(*FulltextIndexV2).documentIDs() {
			s.Texts[id], _ = svc.fulltext().GetDocument(id)
		}
		if svc.vectorFileStore != nil {
			for _, id := range svc.vectorFileStore.IDs() {
				s.Vectors[id], _ = svc.vectorFileStore.GetVector(id)
			}
		}
		if graph := svc.servingHNSW(); graph != nil {
			s.Graph = graph.liveIDs()
			slices.Sort(s.Graph)
		}
		everything := -1.0
		for _, query := range queries {
			found, err := svc.Search(context.Background(), query, nil, &SearchOptions{Limit: 100})
			require.NoError(t, err)
			for _, hit := range found.Results {
				s.TextHits = append(s.TextHits, fmt.Sprintf("%s %s %.5f", query, hit.ID, hit.Score))
			}
		}
		slices.Sort(s.TextHits)
		for n, vector := range vectors {
			opts := DefaultSearchOptions()
			opts.Limit, opts.MinSimilarity = 100, &everything
			found, err := svc.VectorSearchCandidates(context.Background(), vector, opts)
			require.NoError(t, err)
			for _, hit := range found {
				s.VectorHits = append(s.VectorHits, fmt.Sprintf("%d %s %.5f", n, hit.ID, hit.Score))
			}
		}
		slices.Sort(s.VectorHits)
		return s
	}
	require.Equal(t, read(want), read(got))
}

var savedQueries = []string{"alpha", "bravo", "charlie", "delta", "Doc", "Other"}
var savedVectorQueries = [][]float32{{1, 0, 0}, {0, 1, 0}, {0.3, 0.3, 0.9}}

// TestStartFromSavedIndexesEqualsABuildFromNothing: clients create, change and
// delete nodes; some of it is indexed, some of that is saved, and the process
// ends at any point. The next start equals a build that has no files, and so does
// one on an older copy of the database than the files were saved from.
func TestStartFromSavedIndexesEqualsABuildFromNothing(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	words := []string{"alpha", "bravo", "charlie", "delta"}
	compared, again, removed := 0, 0, 0
	for seed := range uint64(12) {
		t.Run(fmt.Sprintf("history %d", seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 1070))
			engine, older := newInstallHookEngine(t), newInstallHookEngine(t)
			dir := t.TempDir()
			node := func(id string) *storage.Node {
				n := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": words[random.IntN(4)] + " " + words[random.IntN(4)]}}
				vector := func() []float32 { return []float32{random.Float32() + 0.01, random.Float32(), random.Float32()} }
				if random.IntN(3) == 0 {
					n.Labels = []string{"Other", "Doc"}
					n.Properties["type"] = "Kind"
				}
				switch random.IntN(5) {
				case 0:
					n.NamedEmbeddings = map[string][]float32{"v": vector()}
				case 1:
					n.ChunkEmbeddings = [][]float32{vector(), vector(), vector()}[:1+random.IntN(3)]
				case 2:
					n.Properties["place"] = vector()
				case 3:
					n.NamedEmbeddings = map[string][]float32{"v": vector(), "w": vector()}
				}
				return n
			}
			for i := range 40 {
				n := node(fmt.Sprintf("nornic:n%02d", i))
				engine.commit(t, n)
				older.commit(t, n)
			}
			svc := newSearchPersistenceTestService(t, engine, dir, true)
			require.NoError(t, svc.BuildIndexes(t.Context()))
			early := filepath.Join(t.TempDir(), "early")
			require.NoError(t, os.CopyFS(early, os.DirFS(dir)))
			// refresh indexes a committed change, unless the process ends before.
			refresh := func(id storage.NodeID, indexed bool) {
				if indexed {
					require.NoError(t, svc.RefreshNode(t.Context(), id))
				}
			}
			for round := range 3 {
				for range 1 + random.IntN(8) {
					id := storage.NodeID(fmt.Sprintf("nornic:n%02d", random.IntN(50)))
					indexed := round < 2 || random.IntN(2) == 0
					if _, err := engine.GetNode(t.Context(), id); err == nil && random.IntN(3) == 0 {
						require.NoError(t, engine.DeleteNode(t.Context(), id))
					} else {
						engine.commit(t, node(string(id)))
					}
					refresh(id, indexed)
				}
				if random.IntN(3) > 0 {
					svc.runPersist()
				}
			}
			for name, stored := range map[string]*installHookEngine{"the database": engine, "an older copy of it": older, "the text of an earlier save": engine} {
				files := filepath.Join(t.TempDir(), "files")
				require.NoError(t, os.CopyFS(files, os.DirFS(dir)))
				if name == "the text of an earlier save" {
					text, err := os.ReadFile(filepath.Join(early, "bm25"))
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(filepath.Join(files, "bm25"), text, 0o600))
				}
				started, did := startFromSaved(t, stored, files)
				fresh := newSearchPersistenceTestService(t, stored, t.TempDir(), true)
				require.NoError(t, fresh.BuildIndexes(t.Context()))
				t.Log(name, fmt.Sprintf("%+v", did))
				requireSameIndexes(t, fresh, started, savedQueries, savedVectorQueries)
				if did.compared {
					compared++
					again += did.again
					removed += did.removed
				}
			}
		})
	}
	require.Greater(t, compared, 12, "the files were hardly ever used")
	require.Positive(t, again)
	require.Positive(t, removed)
}

// savedCorpus is a store of count nodes and the files of a service that has
// indexed all of them.
func savedCorpus(t *testing.T, count int) (*installHookEngine, *Service, string) {
	t.Helper()
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	engine := newInstallHookEngine(t)
	for i := range count {
		engine.commit(t, corpusNode(i))
	}
	dir := t.TempDir()
	svc := newSearchPersistenceTestService(t, engine, dir, true)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	return engine, svc, dir
}

func corpusNode(i int) *storage.Node {
	return &storage.Node{ID: storage.NodeID(fmt.Sprintf("nornic:c%05d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": fmt.Sprintf("alpha number%d", i)},
		NamedEmbeddings: map[string][]float32{"v": {1, float32(i%97) / 97, float32(i%89) / 89}}}
}

// TestStartAfterWritesIndexesOnlyWhatChanged: the next start after writes and a
// save, or after writes and a kill, analyses and links only the nodes that differ
// from the files.
func TestStartAfterWritesIndexesOnlyWhatChanged(t *testing.T) {
	const count = 3000
	engine, svc, dir := savedCorpus(t, count)
	for i := count; i < count+20; i++ { // indexed and saved
		engine.store(t, svc, corpusNode(i))
	}
	svc.runPersist()
	second, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{compared: true, kept: count + 20, graphLoaded: true, graphKept: true}, did, "nothing has changed since the save")

	changed := corpusNode(7) // committed only
	changed.Properties["text"] = "bravo"
	engine.commit(t, changed)
	require.NoError(t, engine.DeleteNode(t.Context(), corpusNode(8).ID))
	engine.commit(t, corpusNode(count+20))
	third, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{compared: true, kept: count + 18, again: 2, removed: 1, graphLoaded: true, graphKept: true}, did)
	require.Equal(t, []string{"nornic:c00007"}, buildWriteSearchIDs(t, third, "bravo"))
	require.Equal(t, count+20, third.servingHNSW().Size())

	// A start of an unchanged database takes the files as they are.
	fourth, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{graphLoaded: true}, did)
	require.Equal(t, count+20, fourth.servingHNSW().Size())
	require.Equal(t, count+20, second.servingHNSW().Size())
}

// TestStartBuildsTheGraphAnewAfterManyChanges: past the point where a new graph
// is faster, the graph is not brought up to date vector by vector.
func TestStartBuildsTheGraphAnewAfterManyChanges(t *testing.T) {
	const count = 400
	engine, _, dir := savedCorpus(t, count)
	for i := range count {
		n := corpusNode(i)
		n.NamedEmbeddings["v"][0] = -1
		engine.commit(t, n)
	}
	svc, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{compared: true, again: count, graphLoaded: true}, did)
	require.Equal(t, count, svc.servingHNSW().Size())
	require.Zero(t, svc.servingHNSW().TombstoneRatio(), "the graph was built anew")
}

// TestGraphOfOtherVectorsIsNotUsed: a process that ends after the vectors' file
// and before the graph's leaves two files that do not belong together.
func TestGraphOfOtherVectorsIsNotUsed(t *testing.T) {
	const count = 300
	engine, svc, dir := savedCorpus(t, count)
	graph, err := os.ReadFile(filepath.Join(dir, "hnsw"))
	require.NoError(t, err)
	moved := corpusNode(3)
	moved.NamedEmbeddings["v"] = []float32{0, 0, 1}
	engine.store(t, svc, moved)
	engine.store(t, svc, corpusNode(count))
	svc.runPersist()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "hnsw"), graph, 0o600))

	next, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{compared: true, kept: count + 1, graphKept: true}, did)
	require.Equal(t, count+1, next.servingHNSW().Size())
	everything := -1.0
	opts := DefaultSearchOptions()
	opts.Limit, opts.MinSimilarity = 1, &everything
	found, err := next.VectorSearchCandidates(t.Context(), []float32{0, 0, 1}, opts)
	require.NoError(t, err)
	require.Equal(t, "nornic:c00003", found[0].ID)
}

// TestSavedGraphLeavesOutVectorsWithoutLinks: a save between the place and the
// links of a vector writes a graph without it, and the next start inserts it.
func TestSavedGraphLeavesOutVectorsWithoutLinks(t *testing.T) {
	const count = 300
	engine, svc, dir := savedCorpus(t, count)
	late := corpusNode(count)
	engine.commit(t, late)
	finish, err := svc.PublishNode(t.Context(), late.ID)
	require.NoError(t, err)
	graph := svc.servingHNSW()
	require.Len(t, graph.unlinkedIDs(), 1)
	require.NoError(t, svc.saveVectorStore(svc.vectorFileStore, filepath.Join(dir, "hnsw")))
	require.Len(t, graph.unlinkedIDs(), 1, "the save waits for no link")
	saved, err := LoadHNSWIndex(filepath.Join(dir, "hnsw"), svc.getVectorLookup())
	require.NoError(t, err)
	require.Equal(t, count, saved.Size())
	finish()

	next, did := startFromSaved(t, engine, dir)
	require.True(t, did.graphLoaded)
	require.Equal(t, count+1, next.servingHNSW().Size())
}

// TestStopSavesTheIndexes: a service stopped with its database saves what it has
// indexed before it releases it; one that is replaced saves nothing.
func TestStopSavesTheIndexes(t *testing.T) {
	const count = 300
	for _, saving := range []bool{true, false} {
		t.Run(fmt.Sprintf("saving %t", saving), func(t *testing.T) {
			engine, svc, dir := savedCorpus(t, count)
			engine.store(t, svc, corpusNode(count))
			if saving {
				svc.BeginShutdownSaving()
			} else {
				svc.BeginShutdown()
			}
			require.NoError(t, svc.Close())
			_, did := startFromSaved(t, engine, dir)
			want := comparison{compared: true, kept: count + 1, graphLoaded: true, graphKept: true}
			if !saving {
				want.kept, want.again = count, 1
			}
			require.Equal(t, want, did)
		})
	}
}

// TestServiceSavesNothingBeforeItsBuild: a service that has not opened the saved
// indexes yet holds only what was written since it began. That does not replace
// them.
func TestServiceSavesNothingBeforeItsBuild(t *testing.T) {
	const count = 300
	engine, svc, dir := savedCorpus(t, count)
	svc.BeginShutdownSaving()
	require.NoError(t, svc.Close())
	early := newSearchPersistenceTestService(t, engine, dir, true)
	engine.store(t, early, corpusNode(count))
	early.runPersist()
	early.PersistIndexesToDisk()
	_, did := startFromSaved(t, engine, dir)
	require.Equal(t, count, did.kept)
	require.Equal(t, 1, did.again)
}

// TestLiveSaveWithdrawsTheCertificate: the certificate names the state of the
// build. A text saved later may be of a write the machine loses, and then the
// database equals that state again.
func TestLiveSaveWithdrawsTheCertificate(t *testing.T) {
	engine, svc, _ := savedCorpus(t, 3)
	record, err := svc.savedPopulationSource()
	require.NoError(t, err)
	require.NotEmpty(t, record.SourceStamp)
	svc.runPersist()
	record, err = svc.savedPopulationSource()
	require.NoError(t, err)
	require.NotEmpty(t, record.SourceStamp, "nothing has changed")
	engine.store(t, svc, corpusNode(3))
	svc.runPersist()
	record, err = svc.savedPopulationSource()
	require.NoError(t, err)
	require.True(t, record.Complete)
	require.Empty(t, record.SourceStamp)
}

// TestStartFromSavedIndexesUnderChangingVisibility: with decay, or with a
// temporal rule, the nodes to index can change without a write, so nothing
// certifies the files. The comparison reads the nodes as a build does.
func TestStartFromSavedIndexesUnderChangingVisibility(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	t.Cleanup(func() { _ = engine.Close() })
	past := corpusNode(1000)
	past.Labels = []string{"Historical"}
	past.Properties["key"] = "past"
	past.Properties["from"] = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	past.Properties["to"] = time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, node := range []*storage.Node{corpusNode(0), corpusNode(1), corpusNode(2), past} {
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	dir := t.TempDir()
	start := func(why string, want comparison) {
		t.Helper()
		started, did := startFromSaved(t, engine, dir)
		did.graphLoaded, did.graphKept = false, false
		require.Equal(t, want, did, why)
		fresh := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
		require.NoError(t, fresh.BuildIndexes(t.Context()))
		requireSameIndexes(t, fresh, started, savedQueries, savedVectorQueries)
		require.NoError(t, started.Close())
	}
	start("no files yet", comparison{})

	engine.SetDecayEnabled(true)
	start("decay", comparison{compared: true, kept: 4})
	engine.SetDecayEnabled(false)

	rule := storage.Constraint{Name: "historical_time", Type: storage.ConstraintTemporal, Label: "Historical", Properties: []string{"key", "from", "to"}}
	schema := engine.GetSchemaForNamespace("nornic")
	require.NoError(t, schema.AddConstraint(rule))
	start("the rule excludes a node", comparison{compared: true, kept: 3, removed: 1})
	require.NoError(t, schema.DropConstraint(rule.Name))
	start("the rule is gone", comparison{compared: true, kept: 3, again: 1})
}
