package search

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/rowcodes"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests start whole services one after the other on the same files, as a server does:
// a start works on a copy of the vector file in a private folder and moves it back.

// codesDatabase has one vector more than whole blocks. All numbers here go by the block.
const (
	savedCodes = 3 * exactBlock
	savedRows  = savedCodes + 1
)

func codesLine(format string, numbers ...any) string { return fmt.Sprintf(format, numbers...) }

func memoryDatabase(t *testing.T) storage.Engine {
	return storage.NewNamespacedEngine(newInstallHookEngine(t), "starts")
}

// codesDatabase is a database whose searches compare all vectors.
func codesDatabase(t *testing.T, engine storage.Engine) {
	t.Helper()
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000000")
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	for i := range savedRows {
		_, err := engine.CreateNode(t.Context(), codesNode(i))
		require.NoError(t, err)
	}
}

func codesNode(i int) *storage.Node {
	node := corpusNode(i)
	node.ID = storage.NodeID(strings.TrimPrefix(string(node.ID), "nornic:"))
	return node
}

type serviceLog struct {
	sync.Mutex
	lines []string
}

func (l *serviceLog) count(text string) (count int) {
	l.Lock()
	defer l.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, text) {
			count++
		}
	}
	return count
}

func startWithCodes(t *testing.T, engine storage.Engine, dir string) (*Service, *serviceLog) {
	t.Helper()
	svc, logged := newSearchPersistenceTestService(t, engine, dir, false), &serviceLog{}
	svc.SetLogger(slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
		logged.Lock()
		defer logged.Unlock()
		logged.lines = append(logged.lines, r.Message)
		return nil
	})))
	require.NoError(t, svc.BuildIndexes(t.Context()))
	return svc, logged
}

// waitForCodes searches until the vectors have so many codes and none are being made.
func waitForCodes(t *testing.T, svc *Service, want int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := svc.VectorQueryNodesWithOptions(t.Context(), []float32{1, 0, 0}, VectorQuerySpec{Property: "v", Limit: 1, Exact: true}, nil)
		require.NoError(t, err)
		return !makerBusy(svc.vectorFileStore) && svc.VectorStorageStatus().CodedVectors == want
	}, time.Minute, 5*time.Millisecond, "%+v", svc.VectorStorageStatus())
}

func stopSaving(t *testing.T, svc *Service) {
	t.Helper()
	svc.BeginShutdownSaving()
	require.NoError(t, svc.Close())
}

func codesFile(t *testing.T, dir string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(filepath.Join(dir, "vectors.vec"+rowcodes.Suffix))
	require.NoError(t, err)
	return info
}

func codesFit(t *testing.T, svc *Service) {
	t.Helper()
	withCodes(svc, false) // the check takes the codes away for a moment, and nobody may make others
	defer withCodes(svc, true)
	requireCodesFit(t, svc.vectorFileStore, [][]float32{{1, 0, 0}, {.26, .62, .74}})
	require.Zero(t, svc.VectorStorageStatus().DamagedCodeBlocks)
}

// The first search after a start goes over the codes that the service before has made, and
// gives the hits that it gave over the vectors.
func TestFirstSearchAfterAStartUsesTheKeptCodes(t *testing.T) {
	needsCodes(t)
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000000")
	engine, dir := memoryDatabase(t), t.TempDir()
	for i := range 3000 {
		_, err := engine.CreateNode(t.Context(), codesNode(i))
		require.NoError(t, err)
	}
	ask := func(svc *Service) (hits []VectorQueryHit) {
		for _, exact := range []bool{true, false} {
			some, err := svc.VectorQueryNodesWithOptions(t.Context(), []float32{1, .3, .4}, VectorQuerySpec{Property: "v", Limit: 20, Exact: exact}, nil)
			require.NoError(t, err)
			require.Len(t, some, 20)
			hits = append(hits, some...)
		}
		return hits
	}
	coded := int64(3000 / exactBlock * exactBlock)
	svc, _ := startWithCodes(t, engine, dir)
	waitForCodes(t, svc, coded)
	inMemory(t, yes)
	want := ask(svc)
	stopSaving(t, svc)

	svc, logged := startWithCodes(t, engine, dir)
	require.Equal(t, 1, logged.count(codesLine("the codes for %d of 3000 vectors in", coded)))
	inMemory(t, no)
	require.Equal(t, want, ask(svc))
	_, overCodes, err := sweepRows(t.Context(), svc.vectorFileStore, 0, svc.vectorFileStore.liveRows(), func(found []int, _ int64, _ float32, _ []float32, _ rowCode) []int { return found })
	require.NoError(t, err)
	require.True(t, overCodes)
	require.EqualValues(t, coded, svc.VectorStorageStatus().CodedVectors)
	require.Zero(t, logged.count("begins codes"))
}

// Codes that one service has made are used by the next ones, whether they take the saved
// indexes as they are or compare them with a database that was written to, and nothing is
// made again.
func TestRowCodesOutliveTheStartOfAService(t *testing.T) {
	needsCodes(t)
	for _, suite := range append([]string{""}, encryptionSuites...) {
		t.Run("suite "+suite, func(t *testing.T) {
			engine := memoryDatabase(t)
			if suite != "" {
				engine = encryptedCheckpointSource(t, suite, 1)
			}
			codesDatabase(t, engine)
			dir := t.TempDir()
			svc, logged := startWithCodes(t, engine, dir)
			waitForCodes(t, svc, savedCodes)
			require.Equal(t, 1, logged.count(codesLine("begins codes for %d vectors", savedCodes)))
			require.Equal(t, 1, logged.count(codesLine("made codes for %d vectors", savedCodes)))
			first := codesFile(t, dir)
			stopSaving(t, svc)

			for start := range 2 {
				svc, logged = startWithCodes(t, engine, dir)
				require.EqualValues(t, savedCodes, svc.VectorStorageStatus().CodedVectors, "start %d", start)
				require.Equal(t, 1, logged.count("skipping node-iteration rebuild"))
				require.Equal(t, 1, logged.count(codesLine("the codes for %d of %d vectors in", savedCodes, savedRows)))
				require.Zero(t, logged.count("begins codes"))
				require.True(t, os.SameFile(first, codesFile(t, dir)))
				codesFit(t, svc)
				if start == 0 {
					stopSaving(t, svc)
				}
			}

			// Written to and stopped in order, and written to with nothing running.
			count := savedRows
			for range exactBlock / 2 {
				_, err := engine.CreateNode(t.Context(), codesNode(count))
				require.NoError(t, err)
				require.NoError(t, svc.RefreshNode(t.Context(), codesNode(count).ID))
				count++
			}
			stopSaving(t, svc)
			for range exactBlock / 2 {
				_, err := engine.CreateNode(t.Context(), codesNode(count))
				require.NoError(t, err)
				count++
			}
			svc, logged = startWithCodes(t, engine, dir)
			require.Equal(t, 1, logged.count(codesLine("with the stored nodes: %d unchanged, %d indexed again", savedRows+exactBlock/2, exactBlock/2)))
			require.Equal(t, 1, logged.count(codesLine("the codes for %d of %d vectors in", savedCodes, savedRows+exactBlock/2)))
			waitForCodes(t, svc, 4*exactBlock)
			require.Zero(t, logged.count("begins codes"), "only the new ones were made")
			require.True(t, os.SameFile(first, codesFile(t, dir)))
			codesFit(t, svc)
			stopSaving(t, svc)
			svc, logged = startWithCodes(t, engine, dir)
			require.Equal(t, 1, logged.count(codesLine("the codes for %d of %d vectors in", 4*exactBlock, 4*exactBlock+1)))
			codesFit(t, svc)
		})
	}
}

// A kill of a running service keeps the codes of what was saved, also when more was written
// since. After a kill at any step of a start the indexes are built from the database, as
// before there were codes: the vector file is a new one, and gets its own.
func TestRowCodesAfterAKill(t *testing.T) {
	needsCodes(t)
	engine := memoryDatabase(t)
	codesDatabase(t, engine)
	dir := t.TempDir()
	svc, _ := startWithCodes(t, engine, dir)
	waitForCodes(t, svc, savedCodes)
	svc.runPersist()
	count := savedRows
	write := func(refresh *Service) {
		_, err := engine.CreateNode(t.Context(), codesNode(count))
		require.NoError(t, err)
		if refresh != nil {
			require.NoError(t, refresh.RefreshNode(t.Context(), codesNode(count).ID))
		}
		count++
	}
	for range exactBlock {
		write(svc)
	}
	waitForCodes(t, svc, 4*exactBlock)
	killed := copyFiles(t, dir)
	require.NoError(t, svc.Close())
	svc, logged := startWithCodes(t, engine, killed)
	require.Equal(t, 1, logged.count(codesLine("the codes for %d of %d vectors in", savedCodes, savedRows)))
	waitForCodes(t, svc, 4*exactBlock)
	require.Zero(t, logged.count("begins codes"))
	codesFit(t, svc)
	stopSaving(t, svc)
	for range exactBlock / 2 {
		write(nil)
	}

	copies := t.TempDir()
	var mu sync.Mutex
	var steps []string
	keep := func(step string) {
		mu.Lock()
		defer mu.Unlock()
		assert.NoError(t, os.CopyFS(filepath.Join(copies, strconv.Itoa(len(steps))), os.DirFS(killed)), step)
		steps = append(steps, step)
	}
	savedFileHook = keep
	vectorCheckpointHook = func(base, phase string) {
		place := "saved"
		if filepath.Dir(base) != killed {
			place = "private"
		}
		keep(place + " vectors " + phase)
	}
	t.Cleanup(func() { savedFileHook, vectorCheckpointHook = nil, nil })
	svc, logged = startWithCodes(t, engine, killed)
	mu.Lock()
	savedFileHook, vectorCheckpointHook = nil, nil
	mu.Unlock()
	require.Equal(t, 1, logged.count("are taken over from"))
	want := int64(count / exactBlock * exactBlock)
	waitForCodes(t, svc, want)
	last := "published build_settings.population"
	for _, step := range []string{"private vectors payload", "private vectors committed", "saved vectors prepared", "saved vectors payload", "saved vectors committed", last} {
		require.Contains(t, steps, step)
	}
	for i, step := range steps {
		started, logged := startWithCodes(t, engine, filepath.Join(copies, strconv.Itoa(i)))
		if step == last {
			require.Equal(t, 1, logged.count("are taken over from"))
		}
		t.Logf("killed after %q: %d taken over", step, logged.count("are taken over from"))
		waitForCodes(t, started, want)
		codesFit(t, started)
		require.NoError(t, started.Close())
	}
}

// Whether a start takes the saved vector file is decided by the stamp of its source
// (vectorStoreSourceAdmitted) or by a comparison with the stored nodes. The codes have no part
// in that and follow it: they are used when their file is, and made anew when it is.
func TestRowCodesFollowWhatAStartDecides(t *testing.T) {
	needsCodes(t)
	type world struct {
		svc   *Service
		dir   string
		write func(refresh bool)
	}
	const taken, compared = "skipping node-iteration rebuild", "with the stored nodes: "
	for name, test := range map[string]struct {
		without string // what the nodes of the database lack
		between func(t *testing.T, w *world)
		decides string
		new     bool // the vector file is a new one
	}{
		"nothing written, stopped in order": {between: func(t *testing.T, w *world) { stopSaving(t, w.svc) }, decides: taken},
		"no texts at all":                   {without: "text", between: func(t *testing.T, w *world) { stopSaving(t, w.svc) }, decides: taken},
		"written, stopped in order": {between: func(t *testing.T, w *world) {
			w.write(true)
			stopSaving(t, w.svc)
		}, decides: taken},
		"written, saved by the way, killed": {between: func(t *testing.T, w *world) {
			w.write(true)
			w.svc.PersistIndexesToDisk()
			w.dir = copyFiles(t, w.dir)
		}, decides: taken},
		"written after the last save, killed": {between: func(t *testing.T, w *world) {
			w.svc.PersistIndexesToDisk()
			w.write(true)
			w.dir = copyFiles(t, w.dir)
		}, decides: compared},
		"written while nothing ran": {between: func(t *testing.T, w *world) {
			stopSaving(t, w.svc)
			w.write(false)
		}, decides: compared},
		"no complete save": {between: func(t *testing.T, w *world) {
			stopSaving(t, w.svc)
			require.NoError(t, os.Remove(filepath.Join(w.dir, "build_settings.population")))
		}, new: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000000")
			engine := vectorCheckpointPhysicalSource(t)
			create := func(i int) storage.NodeID {
				node := codesNode(i)
				if test.without != "" {
					delete(node.Properties, test.without)
					node.Labels = nil
				}
				_, err := engine.CreateNode(t.Context(), node)
				require.NoError(t, err)
				return node.ID
			}
			for i := range savedRows {
				create(i)
			}
			w, count := &world{dir: t.TempDir()}, savedRows
			w.svc, _ = startWithCodes(t, engine, w.dir)
			waitForCodes(t, w.svc, savedCodes)
			w.write = func(refresh bool) {
				id := create(count)
				count++
				if refresh {
					require.NoError(t, w.svc.RefreshNode(t.Context(), id))
				}
			}
			test.between(t, w)
			var previousCodes string
			if test.new {
				// Keep the old inode alive after restart unlinks its name.
				// The filesystem may otherwise reuse that inode for the rebuild.
				previousCodes = filepath.Join(t.TempDir(), "previous.codes")
				require.NoError(t, os.Link(filepath.Join(w.dir, "vectors.vec"+rowcodes.Suffix), previousCodes))
			}
			svc, logged := startWithCodes(t, engine, w.dir)
			if test.decides != "" {
				require.Equal(t, 1, logged.count(test.decides), logged.lines)
			}
			if test.new {
				require.Zero(t, logged.count(taken)+logged.count(compared))
				waitForCodes(t, svc, savedCodes)
				require.Equal(t, 1, logged.count("begins codes"))
				previous, err := os.Stat(previousCodes)
				require.NoError(t, err)
				require.False(t, os.SameFile(previous, codesFile(t, w.dir)))
			} else {
				require.Equal(t, 1, logged.count(codesLine("the codes for %d of ", savedCodes)))
				require.Zero(t, logged.count("begins codes"))
				require.EqualValues(t, savedCodes, svc.VectorStorageStatus().CodedVectors)
			}
			codesFit(t, svc)
		})
	}
}

// Codes that lie beside a vector file and are not of it are not used. The log says why, and
// the service makes its own.
func TestStartWithCodesThatDoNotFit(t *testing.T) {
	needsCodes(t)
	engine, other := memoryDatabase(t), memoryDatabase(t)
	codesDatabase(t, engine)
	for i := range savedRows {
		node := codesNode(i)
		node.NamedEmbeddings["v"][0] = -1
		_, err := other.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	dir, otherDir := t.TempDir(), t.TempDir()
	for at, source := range map[string]storage.Engine{dir: engine, otherDir: other} {
		svc, _ := startWithCodes(t, source, at)
		waitForCodes(t, svc, savedCodes)
		stopSaving(t, svc)
	}
	path := filepath.Join(dir, "vectors.vec"+rowcodes.Suffix)
	own, err := os.ReadFile(path)
	require.NoError(t, err)
	foreign, err := os.ReadFile(filepath.Join(otherDir, "vectors.vec"+rowcodes.Suffix))
	require.NoError(t, err)
	spoiled := func(at int) []byte {
		spoiled := append([]byte(nil), own...)
		spoiled[at] ^= 1
		return spoiled
	}
	for name, test := range map[string]struct {
		codes []byte
		why   string
	}{
		"of other vectors": {foreign, "are not used: they belong to another state of the vector file"},
		"another form":     {spoiled(codesNameStart + 6), "are not used: their file is damaged"},
		"a damaged link":   {spoiled(codesContentsStart + 3), "are not used: their file is damaged"},
		"cut off":          {own[:codesBlocksStart+10], "are not used: their file is cut off"},
		"none":             {nil, codesLine("begins codes for %d vectors", savedCodes)},
	} {
		t.Run(name, func(t *testing.T) {
			at := t.TempDir()
			require.NoError(t, os.CopyFS(at, os.DirFS(dir)))
			at2 := filepath.Join(at, "vectors.vec"+rowcodes.Suffix)
			require.NoError(t, os.Remove(at2))
			if test.codes != nil {
				require.NoError(t, os.WriteFile(at2, test.codes, 0o600))
			}
			svc, logged := startWithCodes(t, engine, at)
			waitForCodes(t, svc, savedCodes)
			require.Equal(t, 1, logged.count(test.why))
			require.Equal(t, 1, logged.count(codesLine("begins codes for %d vectors", savedCodes)))
			require.Zero(t, logged.count("taken over"))
			codesFit(t, svc)
			stopSaving(t, svc)
			svc, logged = startWithCodes(t, engine, at)
			require.Equal(t, 1, logged.count("taken over"))
			codesFit(t, svc)
		})
	}
}

// The indexes of a running service are built again beside searches: these answer as before,
// and the codes stay.
func TestBuildBesideSearchesKeepsTheCodes(t *testing.T) {
	needsCodes(t)
	engine := memoryDatabase(t)
	codesDatabase(t, engine)
	dir := t.TempDir()
	svc, logged := startWithCodes(t, engine, dir)
	waitForCodes(t, svc, savedCodes)
	first := codesFile(t, dir)
	spec := VectorQuerySpec{Property: "v", Limit: 20, Exact: true}
	want, err := svc.VectorQueryNodesWithOptions(t.Context(), []float32{1, .3, .4}, spec, nil)
	require.NoError(t, err)
	require.Len(t, want, 20)
	stop := make(chan struct{})
	var searches sync.WaitGroup
	var answered atomic.Int64
	end := sync.OnceFunc(func() { close(stop); searches.Wait() })
	defer end()
	for range 3 {
		searches.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				got, err := svc.VectorQueryNodesWithOptions(context.Background(), []float32{1, .3, .4}, spec, nil)
				if err != nil { // as before: while the build has the files, a search is told to come back, or finds its file closed
					assert.True(t, errors.Is(err, errVecFileClosed) || strings.Contains(err.Error(), "search index being built"), err.Error())
					continue
				}
				assert.Equal(t, want, got)
				answered.Add(1)
			}
		})
	}
	for range 3 {
		require.NoError(t, svc.BuildIndexes(t.Context()))
	}
	end()
	require.NotZero(t, answered.Load())
	waitForCodes(t, svc, savedCodes)
	require.Equal(t, 1, logged.count("begins codes"))
	require.Zero(t, logged.count("failed"))
	require.Zero(t, logged.count("could not be moved"))
	require.True(t, os.SameFile(first, codesFile(t, dir)))
	codesFit(t, svc)
}

// A file that is moved while its codes are made takes them along, and the making goes on:
// into a private folder and back, and to a place where others lie.
func TestRowCodesFollowTheirFileWhileTheyAreMade(t *testing.T) {
	needsCodes(t)
	const dims, blocks = 64, 12
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			private := filepath.Join(dir, "private")
			require.NoError(t, os.Mkdir(private, 0o755))
			store, err := newVectorFileStore(filepath.Join(dir, "vectors"), dims, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			for i, vec := range randomVectors(17, blocks*exactBlock, dims) {
				require.NoError(t, store.Add(fmt.Sprint(i), vec))
			}
			require.NoError(t, store.Save())
			logged := &serviceLog{}
			slot := logTo(store)
			var working sync.WaitGroup
			store.background = func(work func(context.Context)) bool {
				working.Go(func() { work(context.Background()) })
				return true
			}
			store.wantRowCodes()
			for range 5 {
				require.NoError(t, store.relocateCheckpoint(filepath.Join(private, "vectors")))
				runtime.Gosched()
				require.NoError(t, store.relocateCheckpoint(filepath.Join(dir, "vectors")))
			}
			require.Eventually(t, func() bool { return codedRows(store) == blocks*exactBlock && !makerBusy(store) }, time.Minute, time.Millisecond)
			working.Wait()
			store.background = nil
			logged.lines = strings.Split(slot.String(), "\n")
			require.Zero(t, logged.count("failed"))
			require.Zero(t, logged.count("could not be moved"))
			require.Equal(t, filepath.Join(dir, "vectors.vec.codes"), store.vecPath+rowcodes.Suffix)
			require.NoFileExists(t, filepath.Join(private, "vectors.vec.codes"))
			questions := randomVectors(18, 2, dims)
			requireCodesFit(t, store, questions)

			// Codes of a file that was built in a private folder take the place of older ones.
			require.NoError(t, store.Save())
			fresh, err := newVectorFileStore(filepath.Join(private, "fresh"), dims, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = fresh.Close() })
			for i, vec := range randomVectors(19, 2*exactBlock, dims) {
				require.NoError(t, fresh.Add(fmt.Sprint(i), vec))
			}
			makeCodesNow(fresh)
			require.NoError(t, store.Close())
			require.NoError(t, fresh.relocateCheckpoint(filepath.Join(dir, "vectors")))
			require.NoFileExists(t, filepath.Join(private, "fresh.vec.codes"))
			requireCodesFit(t, fresh, questions)
			require.NoError(t, fresh.Close())
			last, err := newVectorFileStore(filepath.Join(dir, "vectors"), dims, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = last.Close() })
			require.NoError(t, last.Load())
			require.EqualValues(t, 2*exactBlock, codedRows(last))
			requireCodesFit(t, last, questions)

			// One without codes leaves none of the older ones behind.
			bare, err := newVectorFileStore(filepath.Join(private, "bare"), dims, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = bare.Close() })
			require.NoError(t, bare.Add("0", questions[0]))
			require.NoError(t, last.Close())
			require.NoError(t, bare.relocateCheckpoint(filepath.Join(dir, "vectors")))
			require.NoFileExists(t, filepath.Join(dir, "vectors.vec.codes"))
		})
	}
}

// A search has found its hits in the rows of one instant. Then the best one is written again and
// the vector file moves: the hit is still one, by the key of the row that it had.
func TestAMoveKeepsWhatASearchHasFound(t *testing.T) {
	needsCodes(t)
	const dims = 16
	dir := t.TempDir()
	store, err := NewVectorFileStore(filepath.Join(dir, "vectors"), dims)
	require.NoError(t, err)
	t.Cleanup(func() { exactSearchHook = nil; _ = store.Close() })
	vectors := randomVectors(22, 2*exactBlock, dims)
	for i, vec := range vectors {
		require.NoError(t, store.Add(nodeNamedVectorKey(fmt.Sprint("n", i), "v"), vec))
	}
	require.NoError(t, store.Save())
	makeCodesNow(store)
	inMemory(t, no)
	question := vector.Normalize(vectors[7])
	want, _, err := store.bestRows(t.Context(), question, 5, -1)
	require.NoError(t, err)
	require.Equal(t, nodeNamedVectorKey("n7", "v"), want[0].ID)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "private"), 0o755))
	moved := 0
	exactSearchHook = func(stage string) {
		if stage == "selection" && moved < 2 {
			require.NoError(t, store.Add(want[0].ID, vectors[7]))
			require.NoError(t, store.relocateCheckpoint(filepath.Join(dir, []string{"private", "."}[moved], "vectors")))
			moved++
		}
	}
	for range 3 {
		got, _, err := store.bestRows(t.Context(), question, 5, -1)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.Equal(t, 2, moved)
}

// Whoever takes the locks of a store, and the maker of its codes, go on beside each other.
func TestNothingAroundTheCodesStandsStill(t *testing.T) {
	needsCodes(t)
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	const dims = 16
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "private"), 0o755))
	vectors := randomVectors(23, 3*exactBlock, dims)
	inMemory(t, byChance)
	for round := range 3 { // each ends with a close in the middle of everything
		store, err := NewVectorFileStore(filepath.Join(dir, "vectors"), dims)
		require.NoError(t, err)
		for i, vec := range vectors {
			require.NoError(t, store.Add(fmt.Sprint(i), vec))
		}
		ctx, stop := context.WithCancel(t.Context())
		var work sync.WaitGroup
		stuck := false
		defer func() {
			if stop(); !stuck {
				_ = store.Close()
				work.Wait()
			}
		}()
		store.background = func(make func(context.Context)) bool { work.Go(func() { make(ctx) }); return true }
		var times [6]atomic.Int64
		for i, step := range []func(n int) error{
			func(int) error { store.wantRowCodes(); return store.Save() },
			func(n int) error {
				return store.relocateCheckpoint(filepath.Join(dir, []string{"private", "."}[n%2], "vectors"))
			},
			func(int) error { _, err := store.CompactIfNeeded(); return err },
			func(n int) error { return store.Add(fmt.Sprint(n%len(vectors)), vectors[n%len(vectors)]) },
			func(n int) error {
				_, _, err := store.bestRows(ctx, vector.Normalize(vectors[n%len(vectors)]), 5, -1)
				return err
			},
			func(int) error { store.rowCodeStatus(); return nil },
		} {
			work.Go(func() {
				for n := 0; ctx.Err() == nil; n++ {
					if err := step(n); err != nil {
						assert.True(t, errors.Is(err, errVecFileClosed) || errors.Is(err, context.Canceled), "%d: %v", i, err)
						return
					}
					times[i].Add(1)
				}
			})
		}
		require.Eventually(t, func() bool {
			for i := range times {
				if times[i].Load() < 5 {
					return false
				}
			}
			return true
		}, time.Minute, time.Millisecond, "round %d", round)
		closed := make(chan error, 1)
		go func() { closed <- store.Close() }()
		select {
		case err := <-closed:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			stuck = true
			t.Fatal("the store does not close")
		}
		stop()
		ended := make(chan struct{})
		go func() { work.Wait(); close(ended) }()
		select {
		case <-ended:
		case <-time.After(time.Minute):
			stuck = true
			t.Fatal("somebody waits for ever")
		}
		require.Len(t, rowCodeTurn, 0)
	}
}

// panicsAtRest lets the maker take its turn, and panics when it rests after the first block.
type panicsAtRest struct {
	context.Context
	asked int
}

func (p *panicsAtRest) Done() <-chan struct{} {
	if p.asked++; p.asked > 1 {
		panic("at rest")
	}
	return p.Context.Done()
}

// A panic in the making of codes gives back the turn that all stores share.
func TestAPanicInTheMakerGivesTheTurnBack(t *testing.T) {
	needsCodes(t)
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 16)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	for i, vec := range randomVectors(24, exactBlock, 16) {
		require.NoError(t, store.Add(fmt.Sprint(i), vec))
	}
	store.background = func(make func(context.Context)) bool { make(&panicsAtRest{Context: t.Context()}); return true }
	require.Panics(t, store.wantRowCodes)
	require.Len(t, rowCodeTurn, 0)
	require.False(t, makerBusy(store))
	makeCodesNow(store)
	require.EqualValues(t, exactBlock, codedRows(store))
}

// Rows that were not saved are gone after a start, and others get their numbers. The codes
// do not name the state with the lost rows any more once others have codes there.
func TestRowCodesForgetAStateThatWasNotReached(t *testing.T) {
	needsCodes(t)
	const dims = 8
	base := filepath.Join(t.TempDir(), "vectors")
	open := func() *VectorFileStore {
		store, err := NewVectorFileStore(base, dims)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		require.NoError(t, store.Load())
		return store
	}
	add := func(store *VectorFileStore, seed int64, count int) {
		for i, vec := range randomVectors(seed, count, dims) {
			require.NoError(t, store.Add(fmt.Sprint(seed, "-", i), vec))
		}
	}
	store := open()
	add(store, 1, exactBlock)
	require.NoError(t, store.Save())
	add(store, 2, exactBlock)
	makeCodesNow(store)
	older := t.TempDir()
	vectorCheckpointHook = func(_, phase string) { // the codes name both states here
		if phase == "prepared" {
			require.NoError(t, os.CopyFS(older, os.DirFS(filepath.Dir(base))))
		}
	}
	t.Cleanup(func() { vectorCheckpointHook = nil })
	require.NoError(t, store.Save())
	vectorCheckpointHook = nil
	require.NoError(t, store.Close())
	reached := t.TempDir()
	require.NoError(t, os.CopyFS(reached, os.DirFS(filepath.Dir(base))))

	base = filepath.Join(older, "vectors")
	store = open()
	require.EqualValues(t, exactBlock, codedRows(store))
	add(store, 3, exactBlock)
	makeCodesNow(store)
	require.NoError(t, store.Close())
	// The state that was not reached, with these codes.
	codes, err := os.ReadFile(base + ".vec.codes")
	require.NoError(t, err)
	base = filepath.Join(reached, "vectors")
	require.NoError(t, os.WriteFile(base+".vec.codes", codes, 0o600))
	store = open()
	require.Nil(t, store.codes)
	requireCodesFit(t, store, randomVectors(4, 2, dims))
}
