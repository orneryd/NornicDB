package search

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// comparison is what a start from saved indexes reports it did.
type comparison struct {
	compared             bool
	kept, again, removed int
	graphLoaded          bool
	graphKept            bool
}

var comparisonLine = regexp.MustCompile(`with the stored nodes: (\d+) unchanged, (\d+) indexed again, (\d+) removed; graph (kept|not loaded|given up)`)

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
		Counts               map[VectorIndexTarget]int
		Graph                []string
		TextHits, VectorHits []string
	}
	read := func(svc *Service) state {
		s := state{Texts: map[string]string{}, Vectors: map[string][]float32{}, Graph: []string{},
			Labels: map[string][]string{}, Chunks: map[string][]string{}, Counts: map[VectorIndexTarget]int{},
			Types: maps.Clone(svc.nodeTypes), Named: maps.Clone(svc.nodeNamedVector), Prop: maps.Clone(svc.nodePropVector)}
		for id, labels := range svc.nodeLabels {
			s.Labels[id] = append([]string{}, labels...)
		}
		maps.Copy(s.Counts, svc.vectorCounts)
		for id, chunks := range svc.nodeChunkVectors {
			s.Chunks[id] = append([]string{}, chunks...)
		}
		for _, id := range svc.fulltext().(*FulltextIndexV2).documentIDs() {
			s.Texts[id], _ = indexedRecord(svc.fulltext(), id)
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
	svc := newSearchPersistenceTestService(t, engine, dir, true)
	var loaded *HNSWIndex
	hookMessages(svc, "comparing them with the stored nodes", func() { loaded = svc.servingHNSW() })
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NotNil(t, loaded)
	require.NotSame(t, loaded, svc.servingHNSW())
	require.LessOrEqual(t, len(loaded.internalToID), count+count/10+1, "the comparison went on working on the graph it gives up")
	require.Equal(t, count, svc.servingHNSW().Size())
	require.Zero(t, svc.servingHNSW().TombstoneRatio(), "the graph was built anew")
}

// TestStartBesideATextFileOfAnotherVersionKeepsVectorsAndGraph: a start after an
// upgrade builds the text anew from the stored nodes, and nothing but the text. The
// next start uses all files.
func TestStartBesideATextFileOfAnotherVersionKeepsVectorsAndGraph(t *testing.T) {
	const count = 300
	for _, name := range []string{"bm25-v155", "bm25-a23a6130"} {
		t.Run(name, func(t *testing.T) {
			engine, _, dir := savedCorpus(t, count)
			older, err := os.ReadFile(filepath.Join("testdata", name))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "bm25"), older, 0o600))
			svc, did := startFromSaved(t, engine, dir)
			require.Equal(t, comparison{compared: true, again: count, graphLoaded: true, graphKept: true}, did)
			fresh := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
			require.NoError(t, fresh.BuildIndexes(t.Context()))
			requireSameIndexes(t, fresh, svc, savedQueries, savedVectorQueries)
			svc.runPersist()
			_, did = startFromSaved(t, engine, dir)
			require.Zero(t, did.again)
			require.True(t, did.graphLoaded)
		})
	}
}

// TestStartFromSavedIndexesOfAnEmptiedDatabase: no entry stays of a database
// emptied after the save, and what is written next is indexed and saved.
func TestStartFromSavedIndexesOfAnEmptiedDatabase(t *testing.T) {
	const count = 300
	engine, _, dir := savedCorpus(t, count)
	_, _, err := engine.DeleteByPrefix("nornic:")
	require.NoError(t, err)
	engine.lastWrite = time.Now().Add(time.Hour)
	svc, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{compared: true, removed: count, graphLoaded: true}, did)
	fresh := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
	require.NoError(t, fresh.BuildIndexes(t.Context()))
	requireSameIndexes(t, fresh, svc, savedQueries, savedVectorQueries)

	engine.store(t, svc, corpusNode(1))
	svc.runPersist()
	next, _ := startFromSaved(t, engine, dir)
	require.Equal(t, []string{"nornic:c00001"}, buildWriteSearchIDs(t, next, "alpha"))
	require.Equal(t, 1, next.EmbeddingCount())
}

// TestStartFromSavedIndexesTakesTheWidthOfTheStoredVectors: with automatic
// dimensions the first stored vector decides the width of the index, also after a
// start from files that hold vectors of another width.
func TestStartFromSavedIndexesTakesTheWidthOfTheStoredVectors(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	node := func(id string, vector ...float32) *storage.Node {
		n := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha " + id}}
		if len(vector) > 0 {
			n.NamedEmbeddings = map[string][]float32{"v": vector}
		}
		return n
	}
	relate := func(t *testing.T, engine *installHookEngine, vector ...float32) {
		err := engine.CreateEdge(t.Context(), &storage.Edge{ID: "nornic:e", StartNode: "nornic:a", EndNode: "nornic:b", Type: "LINK", Properties: map[string]any{"p": vector}})
		require.NoError(t, err)
	}
	for name, test := range map[string]struct {
		change       func(*testing.T, *installHookEngine)
		width, count int
	}{
		"the only vector is wider now": {func(t *testing.T, e *installHookEngine) { e.commit(t, node("nornic:a", 0, 1, 0, 0)) }, 4, 1},
		"the first vector is wider now": {func(t *testing.T, e *installHookEngine) {
			e.commit(t, node("nornic:a", 0, 1, 0, 0))
			e.commit(t, node("nornic:c", 0, 0, 1, 0))
		}, 4, 2},
		"a later vector is wider": {func(t *testing.T, e *installHookEngine) { e.commit(t, node("nornic:c", 0, 0, 1, 0)) }, 3, 1},
		"only a relationship has a vector": {func(t *testing.T, e *installHookEngine) {
			e.commit(t, node("nornic:a"))
			relate(t, e, 0, 1, 0, 0)
		}, 4, 0},
		"no vector is left": {func(t *testing.T, e *installHookEngine) { e.commit(t, node("nornic:a")) }, 3, 0},
	} {
		t.Run(name, func(t *testing.T) {
			engine := newInstallHookEngine(t)
			engine.commit(t, node("nornic:a", 1, 0, 0))
			engine.commit(t, node("nornic:b"))
			start := func(dir string) *Service {
				svc := ownVectorService(t, engine, 3) // the width is not fixed
				svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
				svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
				svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
				svc.SetPersistenceEnabled(true)
				require.NoError(t, svc.BuildIndexes(t.Context()))
				require.True(t, svc.IsReady())
				return svc
			}
			dir := t.TempDir()
			require.NoError(t, start(dir).Close())
			test.change(t, engine)
			started, fresh := start(dir), start(t.TempDir())
			for _, svc := range []*Service{fresh, started} {
				require.Equal(t, test.width, svc.VectorIndexDimensions())
				require.Equal(t, test.count, svc.EmbeddingCount())
			}
			require.Equal(t, fresh.edgePropVector, started.edgePropVector)
			requireSameIndexes(t, fresh, started, savedQueries, nil)
			// The start after it takes over what this one saved.
			require.NoError(t, started.Close())
			next := start(dir)
			require.Equal(t, test.width, next.VectorIndexDimensions())
			requireSameIndexes(t, fresh, next, savedQueries, nil)
		})
	}
}

// comparedReads are the functions that begin a read of a service. The ones that
// read the text or the vectors of nodes pass beginComparedRead; the others say why
// they need not.
var comparedReads = map[string]string{
	"Search":                    "",
	"VectorSearchCandidates":    "",
	"vectorQueryNodes":          "",
	"VectorQueryRelationships":  "",
	"SearchRelationships":       "reads the relationship search, built from storage",
	"ReadFulltextDocuments":     "reads documents acquired from storage",
	"PrepareFulltextDocuments":  "reads the entities of a published snapshot of storage",
	"TriggerClustering":         "waits for the build",
	"BuildIndexes":              "is the build",
	"ConfigureHNSWQuantization": "changes the graph, returns no entry",
	"CrossEncoderAvailable":     "asks the reranker",
	"RerankerAvailable":         "asks the reranker",
	"RerankCandidates":          "ranks the caller's candidates",
	"RerankerName":              "asks the reranker",
}

func TestEveryReadOfTheNodeIndexesPassesTheGate(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	seen := map[string]bool{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			calls := map[string]bool{}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						calls[sel.Sel.Name] = true
					}
				}
				return true
			})
			if !calls["beginRead"] {
				continue
			}
			why, known := comparedReads[fn.Name.Name]
			require.True(t, known, "%s begins a read: decide in comparedReads whether it reads the node indexes", fn.Name.Name)
			require.Equal(t, why == "", calls["beginComparedRead"], "%s: %s", fn.Name.Name, why)
			seen[fn.Name.Name] = true
		}
	}
	for name := range comparedReads {
		require.True(t, seen[name], "%s begins no read any more", name)
	}
}

// TestNoReadAnswersFromUncomparedFiles: until the comparison is done every way
// into the node indexes refuses as building, whether or not it waits for
// readiness otherwise.
func TestNoReadAnswersFromUncomparedFiles(t *testing.T) {
	engine := newInstallHookEngine(t)
	gone := triageNode("nornic:gone")
	engine.commit(t, gone)
	engine.commit(t, triageNode("nornic:kept"))
	dir := t.TempDir()
	first := newSearchPersistenceTestService(t, engine, dir, true)
	require.NoError(t, first.BuildIndexes(t.Context()))
	require.NoError(t, first.Close())
	require.NoError(t, engine.DeleteNode(t.Context(), gone.ID))

	svc := newSearchPersistenceTestService(t, engine, dir, true)
	vector := gone.NamedEmbeddings["v"]
	search := func(query string, vector []float32, opts SearchOptions) func() (int, error) {
		return func() (int, error) {
			opts.Limit = 10
			found, err := svc.Search(t.Context(), query, vector, &opts)
			if found == nil {
				return 0, err
			}
			return len(found.Results), err
		}
	}
	nodes := func(optioned bool, spec VectorQuerySpec) func() (int, error) {
		return func() (int, error) {
			spec.Property = "v"
			query := svc.VectorQueryNodes
			if optioned {
				query = func(ctx context.Context, v []float32, spec VectorQuerySpec) ([]VectorQueryHit, error) {
					return svc.VectorQueryNodesWithOptions(ctx, v, spec, nil)
				}
			}
			hits, err := query(t.Context(), vector, spec)
			return len(hits), err
		}
	}
	ways := map[string]func() (int, error){
		"Search by text":              search("gone", nil, SearchOptions{}),
		"Search by vector":            search("", vector, SearchOptions{}),
		"Search by both":              search("gone", vector, SearchOptions{}),
		"Search of the graph":         search("gone", vector, SearchOptions{Graph: true}),
		"VectorQueryNodes":            nodes(false, VectorQuerySpec{}),
		"VectorQueryNodes, exact":     nodes(false, VectorQuerySpec{Exact: true}),
		"VectorQueryNodes, euclidean": nodes(false, VectorQuerySpec{Similarity: "euclidean"}),
		"VectorQueryNodesWithOptions": nodes(true, VectorQuerySpec{}),
		"VectorQueryRelationships": func() (int, error) {
			hits, err := svc.VectorQueryRelationships(t.Context(), vector, RelationshipVectorQuerySpec{Property: "v"})
			return len(hits), err
		},
		"VectorSearchCandidates": func() (int, error) {
			found, err := svc.VectorSearchCandidates(t.Context(), vector, nil)
			return len(found), err
		},
	}
	asked := false
	hookMessages(svc, "comparing them with the stored nodes", func() {
		asked = true
		for name, way := range ways {
			found, err := way()
			assert.ErrorIs(t, err, ErrSearchIndexBuilding, name)
			assert.Zero(t, found, name)
		}
		assert.Zero(t, svc.CountPropertyVectorEntries("v"))
	})
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.True(t, asked)
	for name, way := range ways {
		_, err := way()
		require.NoError(t, err, name)
	}

	// A read during which files are loaded is refused at its end.
	end, err := svc.beginComparedRead()
	require.NoError(t, err)
	require.NoError(t, end())
	svc.beginSavedLoad()
	svc.endSavedLoad()
	require.ErrorIs(t, end(), ErrSearchIndexBuilding)
}

// TestStartTakesOnlyTheFilesItsRecordNames: the files are taken as they are only
// if the record names them and the settings they were built with are known; the
// database is the unchanged one of the record in each case.
func TestStartTakesOnlyTheFilesItsRecordNames(t *testing.T) {
	for name, test := range map[string]struct {
		disturb  func(t *testing.T, dir string, earlierText []byte)
		compares bool
	}{
		"text of an earlier save": {func(t *testing.T, dir string, earlier []byte) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, "bm25"), earlier, 0o600))
		}, true},
		"no text file": {func(t *testing.T, dir string, _ []byte) {
			require.NoError(t, os.Remove(filepath.Join(dir, "bm25")))
		}, true},
		"no settings": {func(t *testing.T, dir string, _ []byte) {
			require.NoError(t, os.Remove(filepath.Join(dir, "build_settings")))
		}, false},
		"unreadable settings": {func(t *testing.T, dir string, _ []byte) {
			require.NoError(t, os.WriteFile(filepath.Join(dir, "build_settings"), []byte("no settings"), 0o600))
		}, false},
		"settings of another format": {func(t *testing.T, dir string, _ []byte) {
			settings, err := loadSearchBuildSettings(filepath.Join(dir, "build_settings"), nil)
			require.NoError(t, err)
			settings.FormatVersion++
			require.NoError(t, saveSearchBuildSettings(filepath.Join(dir, "build_settings"), *settings, nil))
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			source := vectorCheckpointPhysicalSource(t)
			node := &storage.Node{ID: "doc", Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha", "title": "bravo"}, ChunkEmbeddings: [][]float32{vectorOwnerAxis(0)}}
			_, err := source.CreateNode(t.Context(), node)
			require.NoError(t, err)
			dir := t.TempDir()
			start := func(property string) (*Service, bool) {
				svc := vectorCheckpointService(t, source, dir, "disk")
				svc.SetFulltextProperties([]string{property})
				compared := false
				hookMessages(svc, "comparing them with the stored nodes", func() { compared = true })
				require.NoError(t, svc.BuildIndexes(t.Context()))
				return svc, compared
			}
			first, _ := start("text")
			require.NoError(t, first.Close())
			earlier, err := os.ReadFile(filepath.Join(dir, "bm25"))
			require.NoError(t, err)
			node.Properties["text"] = "charlie"
			require.NoError(t, source.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			second, _ := start("text")
			require.NoError(t, second.Close())
			unchanged, compared := start("text")
			require.False(t, compared, "the files of an unchanged database are taken as they are")
			require.Zero(t, unchanged.GetBuildProgress().ProcessedNodes)
			require.NoError(t, unchanged.Close())

			test.disturb(t, dir, earlier)
			property, want := "text", "charlie"
			if !test.compares {
				property, want = "title", "bravo" // which nothing but the settings would tell
			}
			started, compared := start(property)
			require.Equal(t, test.compares, compared)
			text, _ := indexedWords(started.fulltext(), "doc")
			require.Equal(t, sortedWords(want), text)
			require.Equal(t, 1, started.EmbeddingCount())
		})
	}
}

// TestStoreWithoutVectorsStartsAsWithoutSavedIndexes: it builds its text, loads
// none and is ready before it saves; the saved text serves it once it has a vector.
func TestStoreWithoutVectorsStartsAsWithoutSavedIndexes(t *testing.T) {
	for name, property := range map[string]any{"no relationship": nil, "a relationship with text": "knows", "a relationship with a vector": []float32{1, 0, 0}} {
		t.Run(name, func(t *testing.T) { storeWithoutVectorsStarts(t, property) })
	}
}

func storeWithoutVectorsStarts(t *testing.T, relationship any) {
	engine := newInstallHookEngine(t)
	node := func(i int, text string) *storage.Node {
		return &storage.Node{ID: storage.NodeID(fmt.Sprintf("nornic:t%d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": text, "type": "Kind"}}
	}
	for i := range 20 {
		engine.commit(t, node(i, "alpha"))
	}
	if relationship != nil {
		require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: "nornic:e", StartNode: "nornic:t1", EndNode: "nornic:t2", Type: "KNOWS", Properties: map[string]any{"p": relationship}}))
	}
	dir := t.TempDir()
	start := func() *Service {
		svc := newSearchPersistenceTestService(t, engine, dir, true)
		saving := make(chan struct{})
		var first sync.Once // later saves are not looked at
		var ready bool
		var before, after populationRecord
		svc.SetLogger(slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
			assert.NotContains(t, r.Message, "loaded from disk")
			assert.NotContains(t, r.Message, "cleared BM25", "the text was unloaded for a graph that does not exist")
			assert.NotContains(t, r.Message, "comparing them")
			if strings.Contains(r.Message, "Persist: saving BM25") {
				first.Do(func() {
					ready = svc.IsReady()
					before, _, _ = readPopulationRecord(svc.savedRecordPath(), svc.savedFiles)
					close(saving)
				})
			}
			return nil
		})))
		require.NoError(t, svc.BuildIndexes(t.Context()))
		<-saving
		svc.persistRunMu.Lock() // the save is over
		after, _, _ = readPopulationRecord(svc.savedRecordPath(), svc.savedFiles)
		svc.persistRunMu.Unlock()
		require.True(t, ready, "the start saved before it was ready")
		require.False(t, before.Complete, "a process that ends here leaves files no start uses")
		require.True(t, after.Complete)
		fresh := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
		require.NoError(t, fresh.BuildIndexes(t.Context()))
		requireSameIndexes(t, fresh, svc, savedQueries, nil)
		return svc
	}
	require.NoError(t, start().Close())
	require.NoError(t, start().Close(), "nothing has changed")
	engine.commit(t, node(3, "bravo"))
	engine.commit(t, node(20, "charlie"))
	require.NoError(t, engine.DeleteNode(t.Context(), node(4, "").ID))
	last := start()

	vector := node(5, "delta")
	vector.NamedEmbeddings = map[string][]float32{"v": {1, 0, 0}}
	engine.store(t, last, vector)
	last.runPersist()
	engine.commit(t, node(6, "delta"))
	with, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{compared: true, kept: 19, again: 1}, did)
	require.Equal(t, 1, with.EmbeddingCount())
}

// TestStartKeepsUnchangedTextOfEveryScript: text with letters outside ASCII and
// stemmed text are found unchanged too, and a word that moved from one field to the
// next is a change, although the text of the document is the same.
func TestStartKeepsUnchangedTextOfEveryScript(t *testing.T) {
	stem := newTextAnalyzer(AnalyzerFingerprint{}, func(word string) string {
		if word == "the" {
			return ""
		}
		return strings.TrimSuffix(word, "s")
	}, false)
	for name, test := range map[string]struct {
		analyzer Analyzer
		text     string
	}{
		"ascii":   {DefaultTextAnalyzer(), "Straw houses the wolf"},
		"umlauts": {DefaultTextAnalyzer(), "Straße Häuser ﬁnden Größe"},
		"other":   {DefaultTextAnalyzer(), "Привет мир 東京 naïve"},
		"stemmed": {stem, "Straw houses the Häusers"},
	} {
		t.Run(name, func(t *testing.T) {
			index := NewFulltextIndexV2WithAnalyzer(test.analyzer)
			fields := []FulltextField{{Name: "title", Text: "title " + test.text}, {Name: "body", Text: "body x body " + test.text}}
			index.IndexFields("doc", fields[0].Text+" "+fields[1].Text, fields)
			_, stored := index.FieldProvenance("doc")
			require.True(t, stored)
			kept, _ := index.document("doc")
			require.True(t, kept.holds(prepareParts(fields)))
			moved := []FulltextField{{Name: "title", Text: "title " + test.text + " body x"}, {Name: "body", Text: "body " + test.text}}
			require.Equal(t, fields[0].Text+" "+fields[1].Text, moved[0].Text+" "+moved[1].Text)
			require.False(t, kept.holds(prepareParts(moved)))
		})
	}
}

// TestSaveEndedAtAnyStepLeavesNoOldText: a process that ends after any step of a
// save, whatever the save is for, leaves files from which a start under either text
// setting equals a build from nothing.
func TestSaveEndedAtAnyStepLeavesNoOldText(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	node := func(id, text string, vector bool) *storage.Node {
		n := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": text, "title": "bravo " + id}}
		if vector {
			n.ChunkEmbeddings = [][]float32{vectorOwnerAxis(0)}
		}
		return n
	}
	open := func(t *testing.T, source storage.Engine, dir, property string) *Service {
		svc := vectorCheckpointService(t, source, dir, "disk")
		svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
		svc.SetFulltextProperties([]string{property})
		return svc
	}
	build := func(t *testing.T, svc *Service) {
		require.NoError(t, svc.BuildIndexes(context.Background()))
	}
	for name, test := range map[string]struct {
		vectors bool
		save    func(t *testing.T, source storage.Engine, dir string, watch func())
		steps   []string
	}{
		"a build under another setting": {true, func(t *testing.T, source storage.Engine, dir string, watch func()) {
			svc := open(t, source, dir, "title")
			watch()
			build(t, svc)
		}, []string{"published bm25", "published build_settings", "published build_settings.population"}},
		"the save after a write": {true, func(t *testing.T, source storage.Engine, dir string, watch func()) {
			svc := open(t, source, dir, "text")
			build(t, svc)
			_, err := source.CreateNode(t.Context(), node("new", "charlie", true))
			require.NoError(t, err)
			require.NoError(t, svc.RefreshNode(t.Context(), "new"))
			watch()
			svc.runPersist()
		}, []string{"saved bm25", "saved vector_store", "saved settings"}},
		"a save after the setting changed in the running service": {true, func(t *testing.T, source storage.Engine, dir string, watch func()) {
			svc := open(t, source, dir, "text")
			build(t, svc)
			svc.SetFulltextProperties([]string{"title"})
			watch()
			svc.runPersist()
		}, []string{"saved bm25", "saved settings"}},
		"a build without vectors, saved afterwards": {false, func(t *testing.T, source storage.Engine, dir string, watch func()) {
			svc := open(t, source, dir, "title")
			watch()
			build(t, svc)
			svc.persistRunMu.Lock()
			svc.persistRunMu.Unlock()
			require.Eventually(t, func() bool { return !svc.fulltext().IsDirty() }, 10*time.Second, time.Millisecond)
			svc.runPersist()
		}, []string{"saved bm25", "saved settings", "record completed"}},
	} {
		t.Run(name, func(t *testing.T) {
			source := vectorCheckpointPhysicalSource(t)
			for _, id := range []string{"a", "b"} {
				_, err := source.CreateNode(t.Context(), node(id, "alpha", test.vectors))
				require.NoError(t, err)
			}
			dir, copies := t.TempDir(), t.TempDir()
			first := open(t, source, dir, "text")
			build(t, first)
			first.BeginShutdownSaving()
			require.NoError(t, first.Close())

			var mu sync.Mutex
			var steps []string
			test.save(t, source, dir, func() {
				keep := func(step string) {
					mu.Lock()
					defer mu.Unlock()
					assert.NoError(t, os.CopyFS(filepath.Join(copies, strconv.Itoa(len(steps))), os.DirFS(dir)), step)
					steps = append(steps, step)
				}
				keep("before")
				savedFileHook = keep
				vectorCheckpointHook = func(_, phase string) { keep("vectors " + phase) }
				t.Cleanup(func() { savedFileHook, vectorCheckpointHook = nil, nil })
			})
			mu.Lock()
			defer mu.Unlock()
			savedFileHook, vectorCheckpointHook = nil, nil
			for _, step := range test.steps {
				require.Contains(t, steps, step)
			}
			for _, property := range []string{"text", "title"} {
				fresh := open(t, source, t.TempDir(), property)
				build(t, fresh)
				for i, step := range steps {
					files := filepath.Join(t.TempDir(), "files")
					require.NoError(t, os.CopyFS(files, os.DirFS(filepath.Join(copies, strconv.Itoa(i)))))
					started := open(t, source, files, property)
					build(t, started)
					t.Logf("%s, ended after %q", property, step)
					requireSameIndexes(t, fresh, started, savedQueries, nil)
				}
			}
		})
	}
}

// TestStartAfterChangedTextLabels: the labels whose nodes the text index holds are
// a setting as its properties are, also if the database is unchanged.
func TestStartAfterChangedTextLabels(t *testing.T) {
	source := vectorCheckpointPhysicalSource(t)
	for id, label := range map[string]string{"a": "Doc", "b": "Other"} {
		_, err := source.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{label}, Properties: map[string]any{"text": "alpha"}, ChunkEmbeddings: [][]float32{vectorOwnerAxis(0)}})
		require.NoError(t, err)
	}
	dir := t.TempDir()
	for _, step := range []struct {
		labels []string
		count  int
	}{{nil, 2}, {[]string{"Doc"}, 1}, {[]string{"Other", "Doc"}, 2}, {nil, 2}} {
		svc := vectorCheckpointService(t, source, dir, "disk")
		svc.SetFulltextLabels(step.labels)
		require.NoError(t, svc.BuildIndexes(t.Context()))
		require.Equal(t, step.count, svc.FulltextDocCount(), "%v", step.labels)
		svc.BeginShutdownSaving()
		require.NoError(t, svc.Close())
	}
}

// TestFailedFileKeepsTheRecordIncomplete: if any file of a save cannot be written,
// a build does not say its files belong together, a later save that writes all of
// them does, and a start in between equals a build from nothing under either text
// setting.
func TestFailedFileKeepsTheRecordIncomplete(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	for name, test := range map[string]struct {
		vectors, live bool
		files         []string
	}{
		"a build under another setting":             {true, false, []string{"hnsw", "build_settings"}},
		"a build without vectors, saved afterwards": {false, false, []string{"bm25", "build_settings"}},
		"the save of a running service":             {true, true, []string{"bm25", "hnsw", "build_settings"}},
	} {
		for _, file := range test.files {
			t.Run(name+", "+file, func(t *testing.T) {
				engine := newInstallHookEngine(t)
				node := func(i int) *storage.Node {
					n := &storage.Node{ID: storage.NodeID(fmt.Sprintf("nornic:n%d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha", "title": "bravo"}}
					if test.vectors {
						n.NamedEmbeddings = map[string][]float32{"v": {1, float32(i), 0}}
					}
					return n
				}
				engine.commit(t, node(1))
				engine.commit(t, node(2))
				dir := t.TempDir()
				open := func(dir, property string) *Service {
					svc := newSearchPersistenceTestService(t, engine, dir, true)
					svc.SetFulltextProperties([]string{property})
					return svc
				}
				complete := func(svc *Service) bool {
					svc.persistRunMu.Lock()
					defer svc.persistRunMu.Unlock()
					record, _, err := readPopulationRecord(svc.savedRecordPath(), svc.savedFiles)
					require.NoError(t, err)
					return record.Complete
				}
				first := open(dir, "text")
				require.NoError(t, first.BuildIndexes(t.Context()))
				require.Eventually(t, func() bool { return complete(first) }, 10*time.Second, time.Millisecond)
				require.NoError(t, first.Close())

				// A directory in the place of the file it writes first makes a write fail.
				var blocked []string
				block := func(dir string) {
					path := filepath.Join(dir, file+".tmp")
					assert.NoError(t, os.MkdirAll(filepath.Join(path, "x"), 0o700))
					blocked = append(blocked, path)
				}
				svc := open(dir, "title")
				if test.live {
					require.NoError(t, svc.BuildIndexes(t.Context()))
					engine.store(t, svc, node(3))
					block(dir)
					svc.runPersist()
					require.True(t, complete(svc), "the files of the build can still be compared")
				} else {
					var once sync.Once
					hookMessages(svc, "building from storage", func() {
						once.Do(func() {
							block(dir)
							block(filepath.Dir(svc.population.work.working[0]))
						})
					})
					require.NoError(t, svc.BuildIndexes(t.Context()))
					svc.runPersist()
					require.False(t, complete(svc))
				}
				require.Error(t, svc.lifetimeWork.Err(), "the failure is reported")

				copied := func() string {
					// Copy one completed directory state. A background save
					// can rename a temporary file between listing and opening it.
					svc.persistRunMu.Lock()
					defer svc.persistRunMu.Unlock()
					files := filepath.Join(t.TempDir(), "files")
					require.NoError(t, os.CopyFS(files, os.DirFS(dir)))
					require.NoError(t, os.RemoveAll(filepath.Join(files, file+".tmp")))
					return files
				}
				equalsFresh := func() {
					for _, property := range []string{"text", "title"} {
						started, fresh := open(copied(), property), open(t.TempDir(), property)
						require.NoError(t, started.BuildIndexes(t.Context()))
						require.NoError(t, fresh.BuildIndexes(t.Context()))
						requireSameIndexes(t, fresh, started, savedQueries, nil)
					}
				}
				equalsFresh()
				for _, path := range blocked {
					require.NoError(t, os.RemoveAll(path))
				}
				svc.runPersist()
				require.True(t, complete(svc), "a later save writes all files")
				equalsFresh()
			})
		}
	}
}

// failingSelectionEngine fails to say which nodes are current while fail is set.
type failingSelectionEngine struct {
	*installHookEngine
	fail atomic.Bool
}

func (e *failingSelectionEngine) IsCurrentTemporalNode(ctx context.Context, node *storage.Node, now time.Time) (bool, error) {
	if e.fail.Load() {
		return false, errPopulationRead
	}
	return e.installHookEngine.IsCurrentTemporalNode(ctx, node, now)
}

// TestFailedComparisonLeavesNothingReadable: a build that fails before it has
// compared the loaded files leaves none of them to be read; the next build does.
func TestFailedComparisonLeavesNothingReadable(t *testing.T) {
	engine := &failingSelectionEngine{installHookEngine: newInstallHookEngine(t)}
	engine.commit(t, triageNode("nornic:gone"))
	engine.commit(t, triageNode("nornic:kept"))
	dir := t.TempDir()
	first := newSearchPersistenceTestService(t, engine, dir, true)
	require.NoError(t, first.BuildIndexes(t.Context()))
	require.NoError(t, first.Close())
	require.NoError(t, engine.DeleteNode(t.Context(), "nornic:gone"))

	svc := newSearchPersistenceTestService(t, engine, dir, true)
	vector, spec := []float32{1, 0, 0}, VectorQuerySpec{Property: "v"}
	engine.fail.Store(true)
	require.ErrorIs(t, svc.BuildIndexes(t.Context()), errPopulationRead)
	_, err := svc.VectorQueryNodes(t.Context(), vector, spec)
	require.ErrorIs(t, err, ErrSearchIndexFailed)
	_, err = svc.VectorSearchCandidates(t.Context(), vector, nil)
	require.ErrorIs(t, err, ErrSearchIndexFailed)
	_, err = svc.Search(t.Context(), "gone", nil, &SearchOptions{Limit: 5})
	require.ErrorIs(t, err, ErrSearchIndexFailed)
	require.Zero(t, svc.CountPropertyVectorEntries("v"))

	engine.fail.Store(false)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	hits, err := svc.VectorQueryNodes(t.Context(), vector, spec)
	require.NoError(t, err)
	require.Len(t, hits, 1)
	require.Equal(t, "nornic:kept", hits[0].ID)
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
	require.Equal(t, comparison{compared: true, kept: count + 1}, did)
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

// TestIndexedNodeIsHeldAsStored: to the comparison of a start a node is as the
// indexing of it left it, and each change of what the indexes keep of it shows.
func TestIndexedNodeIsHeldAsStored(t *testing.T) {
	_, svc, _ := savedCorpus(t, 3)
	node := func() *storage.Node {
		return &storage.Node{ID: "nornic:node", Labels: []string{"Doc", "Paper"},
			Properties:      map[string]any{"text": "Alpha bravo", "title": "charlie", "type": "Kind", "place": []float32{0, 1, 0}},
			NamedEmbeddings: map[string][]float32{"v": {1, 0, 0}}, ChunkEmbeddings: [][]float32{{0, 0, 1}, {0, 1, 1}}}
	}
	held := func(n *storage.Node) bool {
		svc.indexMu.Lock()
		defer svc.indexMu.Unlock()
		return svc.nodeIndexedAsStoredLocked(n)
	}
	require.False(t, held(node()), "it is not indexed yet")
	for name, change := range map[string]func(*storage.Node){
		"a label more":               func(n *storage.Node) { n.Labels = append(n.Labels, "New") },
		"no label":                   func(n *storage.Node) { n.Labels = nil },
		"another type":               func(n *storage.Node) { n.Properties["type"] = "Other" },
		"no type":                    func(n *storage.Node) { delete(n.Properties, "type") },
		"a type that is no text":     func(n *storage.Node) { n.Properties["type"] = int64(1) },
		"another text":               func(n *storage.Node) { n.Properties["text"] = "Alpha delta" },
		"a word in another property": func(n *storage.Node) { n.Properties["text"], n.Properties["title"] = "Alpha", "bravo charlie" },
		"no text":                    func(n *storage.Node) { n.Labels, n.Properties = nil, nil },
		"another named vector":       func(n *storage.Node) { n.NamedEmbeddings["v"] = []float32{1, 1, 0} },
		"a vector of another name":   func(n *storage.Node) { n.NamedEmbeddings = map[string][]float32{"w": {1, 0, 0}} },
		"another chunk":              func(n *storage.Node) { n.ChunkEmbeddings[1] = []float32{1, 1, 1} },
		"a chunk less":               func(n *storage.Node) { n.ChunkEmbeddings = n.ChunkEmbeddings[:1] },
		"another vector property":    func(n *storage.Node) { n.Properties["place"] = []float32{0, 1, 1} },
		"no vector":                  func(n *storage.Node) { n.NamedEmbeddings, n.ChunkEmbeddings = nil, nil; delete(n.Properties, "place") },
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, svc.IndexNode(node()))
			require.True(t, held(node()))
			changed := node()
			change(changed)
			require.False(t, held(changed))
			require.NoError(t, svc.IndexNode(changed))
			require.True(t, held(changed))
			require.False(t, held(node()))
		})
	}
}

// TestVectorOfNoNodeIsNotCompared: a start compares node by node, so a vector no
// node is recorded to have would stay for good. Its file is not used.
func TestVectorOfNoNodeIsNotCompared(t *testing.T) {
	const count = 5
	engine, svc, dir := savedCorpus(t, count)
	stray := nodeNamedVectorKey(string(corpusNode(1).ID), "stray")
	require.NoError(t, svc.vectorFileStore.Add(stray, []float32{0, 1, 0}))
	require.NoError(t, svc.saveVectorStore(svc.vectorFileStore, ""))
	engine.commit(t, corpusNode(count))
	next, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{compared: true, again: count + 1}, did, "only the text is compared")
	require.False(t, next.vectorFileStore.Has(stray))
	require.Equal(t, count+1, next.vectorFileStore.Count())
}

// TestStopSavesTheIndexes: a service stopped with its database saves what it has
// indexed before it releases it; one that is replaced saves nothing.
func TestStopSavesTheIndexes(t *testing.T) {
	const count = 300
	for _, saving := range []bool{true, false} {
		t.Run(fmt.Sprintf("saving %t", saving), func(t *testing.T) {
			engine, svc, dir := savedCorpus(t, count)
			added := corpusNode(count)
			engine.store(t, svc, added)
			if saving {
				svc.BeginShutdownSaving()
			} else {
				svc.BeginShutdown()
			}
			require.NoError(t, svc.Close())
			reopened, did := startFromSaved(t, engine, dir)
			if saving {
				require.Equal(t, comparison{graphLoaded: true}, did)
				require.Zero(t, reopened.buildProcessed.Load(), "the certified shutdown save skips the source walk")
			} else {
				require.Equal(t, comparison{compared: true, kept: count, again: 1, graphLoaded: true, graphKept: true}, did)
			}

			require.Equal(t, count+1, reopened.fulltext().Count())
			require.Equal(t, count+1, reopened.EmbeddingCount())
			hits := reopened.fulltext().Search(fmt.Sprintf("number%d", count), 1)
			require.Len(t, hits, 1)
			require.Equal(t, string(added.ID), hits[0].ID)
			require.NotNil(t, reopened.vectorFileStore)
			key := reopened.nodeNamedVector[string(added.ID)]["v"]
			require.NotEmpty(t, key)
			require.True(t, reopened.vectorFileStore.holds(key, added.NamedEmbeddings["v"]))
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

// TestPrivateFilesOfABuildDoNotStay: a build writes its files into a folder of its own
// and publishes them. The folder goes with the publication, and the next build removes
// that of a process that was killed.
func TestPrivateFilesOfABuildDoNotStay(t *testing.T) {
	source := vectorCheckpointPhysicalSource(t)
	for i := range 20 {
		_, err := source.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%d", i)), Labels: []string{"Doc"},
			Properties: map[string]any{"text": "alpha"}, ChunkEmbeddings: [][]float32{vectorOwnerAxis(i % 2)}})
		require.NoError(t, err)
	}
	private := func(dir string) []string {
		found, err := filepath.Glob(filepath.Join(dir, privatePopulationPrefix+"*"))
		require.NoError(t, err)
		return found
	}
	dir, killed := t.TempDir(), filepath.Join(t.TempDir(), "killed")
	svc := vectorCheckpointService(t, source, dir, "disk")
	var once sync.Once
	savedFileHook = func(string) {
		once.Do(func() { assert.NoError(t, os.CopyFS(killed, os.DirFS(dir))) })
	}
	t.Cleanup(func() { savedFileHook = nil })
	require.NoError(t, svc.BuildIndexes(t.Context()))
	savedFileHook = nil
	if runtime.GOOS != "windows" { // an open file cannot be removed there
		require.Empty(t, private(dir), "after the publication, while the service runs")
	}
	require.Equal(t, 20, svc.EmbeddingCount())
	require.NoError(t, svc.Close())
	require.Empty(t, private(dir), "after the stop")

	left := private(killed)
	require.Len(t, left, 1, "the process was killed during its build")
	held := filepath.Join(killed, privatePopulationPrefix+"held")
	require.NoError(t, os.Mkdir(held, 0o755))
	privatePopulations.Store(held, true)
	t.Cleanup(func() { privatePopulations.Delete(held) })
	next := vectorCheckpointService(t, source, killed, "disk")
	require.NoError(t, next.BuildIndexes(t.Context()))
	require.NoDirExists(t, left[0])
	require.DirExists(t, held, "another service of this process still has it")
	require.Equal(t, 20, next.EmbeddingCount())
	require.NoError(t, next.Close())
	require.Equal(t, []string{held}, private(killed))
}
