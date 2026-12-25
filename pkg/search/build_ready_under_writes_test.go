package search

// A build ends although clients never stop writing. What a build still has to
// install before it publishes readiness is what was written until its queue
// closed; nothing written later adds to it, and nothing acknowledged is lost.

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// installHookEngine calls onInstall each time the build installs a queued
// refresh, after it has read the node and before it takes indexMu. The call
// runs in the build's goroutine and is not repeated for what it does itself.
type installHookEngine struct {
	*storage.MemoryEngine
	onInstall func(storage.NodeID)
	inHook    atomic.Bool
	lastWrite time.Time
}

func (e *installHookEngine) LastWriteTime() time.Time { return e.lastWrite }

func newInstallHookEngine(t *testing.T) *installHookEngine {
	t.Helper()
	engine := &installHookEngine{MemoryEngine: fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func (e *installHookEngine) IsCurrentTemporalNode(_ context.Context, node *storage.Node, _ time.Time) (bool, error) {
	if e.onInstall != nil && buildWriteCallerOnStack("applyStoredBuildRefresh") && e.inHook.CompareAndSwap(false, true) {
		defer e.inHook.Store(false)
		e.onInstall(node.ID)
	}
	return true, nil
}

// store commits node and refreshes the search index, as a COMMIT does.
func (e *installHookEngine) store(t *testing.T, svc *Service, node *storage.Node) {
	t.Helper()
	e.commit(t, node)
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
}

func (e *installHookEngine) commit(t *testing.T, node *storage.Node) {
	t.Helper()
	if _, err := e.GetNode(t.Context(), node.ID); err == nil {
		require.NoError(t, e.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: storage.CopyNode(node)}))
		return
	}
	_, err := e.CreateNode(t.Context(), storage.CopyNode(node))
	require.NoError(t, err)
}

// otherLaneID returns an ID with prefix whose mutation lane is none of those of
// taken: the hook runs while the build holds the lane of the node it installs.
func otherLaneID(svc *Service, prefix string, taken ...storage.NodeID) storage.NodeID {
	for i := 0; ; i++ {
		id := storage.NodeID(fmt.Sprintf("%s-%d", prefix, i))
		free := true
		for _, other := range taken {
			free = free && mutationLaneOf(svc, string(id)) != mutationLaneOf(svc, string(other))
		}
		if free {
			return id
		}
	}
}

// mutationLaneOf is the lane lockMutation takes for id, without taking it.
func mutationLaneOf(svc *Service, id string) *sync.Mutex {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(id))
	return &svc.mutationLanes[hash.Sum64()%uint64(len(svc.mutationLanes))].Mutex
}

// messageHook calls during for every log line that contains match.
type messageHook struct {
	match  string
	during func()
}

func (h *messageHook) Handle(_ context.Context, r slog.Record) error {
	if strings.Contains(r.Message, h.match) {
		h.during()
	}
	return nil
}

func hookMessages(svc *Service, match string, during func()) {
	svc.SetLogger(slog.New(fixtureowner.RawLogHandler((&messageHook{match: match, during: during}).Handle)))
}

const saveMessage = "Persist: syncing"

// TestBuildBecomesReadyWhileWritesNeverStop: a client writes again whenever the
// build saves, or whenever it installs a queued write, so the queue is never
// empty when the build looks. The build must publish readiness while the client
// still writes, must have saved no more often than without any write, and every
// write acknowledged until then must be found.
func TestBuildBecomesReadyWhileWritesNeverStop(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	const endless = 60 // the client stops here, so that a build that waits for it still ends
	savesWithoutWrites := func() int {
		engine := newInstallHookEngine(t)
		engine.commit(t, triageNode("nornic:baseline"))
		svc := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
		saves := 0
		hookMessages(svc, saveMessage, func() { saves++ })
		require.NoError(t, svc.BuildIndexes(context.Background()))
		return saves
	}()
	for _, tc := range []struct {
		name             string
		saved            bool
		onSave, onReplay bool
	}{
		{name: "saved/written while it saves", saved: true, onSave: true},
		{name: "saved/written while it installs", saved: true, onReplay: true},
		{name: "not saved/written while it installs", onReplay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newInstallHookEngine(t)
			engine.commit(t, triageNode("nornic:baseline"))
			var svc *Service
			dir := t.TempDir()
			if tc.saved {
				svc = newSearchPersistenceTestService(t, engine, dir, true)
			} else {
				svc = ownVectorService(t, engine, 3)
				svc.FixVectorDimensions()
			}
			var written []storage.NodeID
			write := func(installing ...storage.NodeID) {
				if len(written) == endless {
					return
				}
				id := otherLaneID(svc, fmt.Sprintf("nornic:written%d", len(written)), installing...)
				written = append(written, id)
				engine.store(t, svc, triageNode(string(id)))
			}
			if tc.onReplay {
				engine.onInstall = func(id storage.NodeID) { write(id) }
			}
			saves := 0
			started := false
			svc.SetLogger(slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
				switch {
				case strings.Contains(r.Message, "starting vector pipeline warmup") && !started:
					started = true
					write()
				case strings.Contains(r.Message, saveMessage):
					saves++
					if tc.onSave {
						write()
					}
				}
				return nil
			})))
			require.NoError(t, svc.BuildIndexes(context.Background()))
			require.True(t, svc.IsReady())
			require.False(t, svc.BuildInProgress())
			require.NotEmpty(t, written)
			require.Less(t, len(written), endless, "the build waited until the client stopped writing")
			if tc.saved {
				require.Equal(t, savesWithoutWrites, saves, "writes made the build save again")
			}
			requireAll := func(svc *Service, moment string) {
				for _, id := range append(slices.Clone(written), "nornic:baseline") {
					_, found := svc.getVectorLookup()(nodeNamedVectorKey(string(id), "v"))
					require.True(t, found, "%s: %s was acknowledged before readiness and is not found", moment, id)
				}
				require.Equal(t, len(written)+1, svc.FulltextDocCount(), moment)
			}
			requireAll(svc, "ready")
			if !tc.saved {
				return
			}
			// The process ends here, without a save after readiness. The files
			// hold the build's population and not the writes installed after it.
			engine.onInstall = nil
			next := newSearchPersistenceTestService(t, engine, dir, true)
			require.NoError(t, next.BuildIndexes(context.Background()))
			requireAll(next, "next start")
		})
	}
}

// TestSettingsAreNotAppliedInsideABuild: on a storage without read snapshots,
// where nothing is queued, a setting waits for the running build too, so that all of
// its nodes are indexed under one setting.
func TestSettingsAreNotAppliedInsideABuild(t *testing.T) {
	for name, set := range map[string]func(*Service){
		"text properties": func(s *Service) { s.SetFulltextProperties([]string{"other"}) },
		"text labels":     func(s *Service) { s.SetFulltextLabels([]string{"Other"}) },
		"embedding space": func(s *Service) { s.SetEmbeddingSpace("other") },
		"dimensions":      func(s *Service) { s.FixVectorDimensions() },
		"index flags":     func(s *Service) { s.SetIndexFlags(false, true) },
		"drop a property": func(s *Service) { s.RemovePropertyVectorIndex("v") },
	} {
		t.Run(name, func(t *testing.T) {
			gate := newNodeSnapshotGateEngine(t)
			_, err := gate.CreateNode(t.Context(), triageNode("nornic:a"))
			require.NoError(t, err)
			svc := buildWriteService(t, &snapshotlessGateEngine{Engine: gate.MemoryEngine, gate: gate}, "", "v2", nil)
			t.Cleanup(func() { _ = svc.Close() })
			t.Cleanup(gate.open)
			built, applied := make(chan error, 1), make(chan struct{})
			go func() { built <- svc.BuildIndexes(context.Background()) }()
			select {
			case <-gate.entered:
			case err := <-built:
				t.Fatalf("the build ended before it read the nodes: %v", err)
			}
			go func() { set(svc); close(applied) }()
			select {
			case <-applied:
				t.Fatal("the setting was applied while the build read the nodes")
			case <-time.After(100 * time.Millisecond):
			}
			gate.open()
			require.NoError(t, <-built)
			<-applied
			if name != "index flags" {
				require.Equal(t, 1, svc.FulltextDocCount(), "the node was indexed under the setting before")
			}
			require.Equal(t, 1, svc.EmbeddingCount())
		})
	}
}

// TestBuildReportsItselfFromItsFirstMoment: also while it still opens its view of
// storage, a service that builds again is not ready.
func TestBuildReportsItselfFromItsFirstMoment(t *testing.T) {
	stored := newInstallHookEngine(t)
	stored.commit(t, triageNode("nornic:a"))
	engine := &failedPopulationEngine{MemoryEngine: stored.MemoryEngine, mode: "open", entered: make(chan struct{}), release: make(chan struct{})}
	svc := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	engine.active.Store(true)
	built := make(chan error, 1)
	go func() { built <- svc.BuildIndexes(context.Background()) }()
	select {
	case <-engine.entered:
	case err := <-built:
		t.Fatalf("the build ended before it opened storage: %v", err)
	}
	progress := svc.GetBuildProgress()
	close(engine.release)
	require.ErrorIs(t, <-built, errPopulationRead)
	require.True(t, progress.Building)
	require.False(t, progress.Ready)
	require.False(t, svc.BuildInProgress())
}

// startHandOver runs a build whose hand-over holds the nodes ids, in order, and
// parks it at the first one. Each of ids is committed while the build publishes
// its saved files, after its last drain.
func startHandOver(t *testing.T, engine *installHookEngine, svc *Service, ids ...storage.NodeID) (parked <-chan struct{}, release func(), built <-chan error) {
	t.Helper()
	entered, open := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(open) })
	t.Cleanup(release)
	park := sync.OnceFunc(func() { close(entered); <-open })
	engine.onInstall = func(id storage.NodeID) {
		if id == ids[0] {
			park()
		}
	}
	base := svc.vectorIndexPath
	vectorCheckpointHook = func(path, phase string) {
		if path == base && phase == "committed" && buildWriteCallerOnStack("publishPopulationArtifacts") {
			for _, id := range ids {
				engine.store(t, svc, triageNode(string(id)))
			}
		}
	}
	t.Cleanup(func() { vectorCheckpointHook = nil })
	done := make(chan error, 1)
	go func() { done <- svc.BuildIndexes(context.Background()) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("the build ended without installing %s: %v", ids[0], err)
	case <-time.After(20 * time.Second):
		t.Fatalf("the build did not reach the hand-over\n%s", serviceLockStacks())
	}
	return entered, release, done
}

func requireBuilt(t *testing.T, built <-chan error) {
	t.Helper()
	select {
	case err := <-built:
		require.NoError(t, err)
	case <-time.After(20 * time.Second):
		t.Fatalf("the build did not end\n%s", serviceLockStacks())
	}
}

// TestBuildHandOverInstallsBesideLiveWrites: while the build installs its last
// queued writes, a COMMIT installs itself and does not wait for the build; a
// newer state of a node still queued is not overwritten by the queued one; and
// the service still reports that it is building.
func TestBuildHandOverInstallsBesideLiveWrites(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	engine := newInstallHookEngine(t)
	engine.commit(t, triageNode("nornic:baseline"))
	svc := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
	first := storage.NodeID("nornic:first")
	second := otherLaneID(svc, "nornic:second", first)
	live := otherLaneID(svc, "nornic:live", first, second)
	_, release, built := startHandOver(t, engine, svc, first, second)

	require.False(t, svc.IsReady())
	progress := svc.GetBuildProgress()
	require.True(t, progress.Building, "a service that is not ready and still installs writes is building")
	require.Equal(t, "installing_queued_writes", progress.Phase)
	state, failure := svc.VectorIndexState("any")
	require.NoError(t, failure)
	require.Equal(t, VectorIndexPopulating, state)

	newer := triageNode(string(second))
	newer.NamedEmbeddings["v"] = []float32{0, 1, 0}
	requireReturnsDuringBuild(t, "a COMMIT in the hand-over", func() error {
		engine.commit(t, triageNode(string(live)))
		engine.commit(t, newer)
		if err := svc.RefreshNode(context.Background(), live); err != nil {
			return err
		}
		return svc.RefreshNode(context.Background(), second)
	})
	requireBuildWriteVector(t, svc, nodeNamedVectorKey(string(live), "v"), []float32{1, 0, 0})
	requireBuildWriteVector(t, svc, nodeNamedVectorKey(string(second), "v"), []float32{0, 1, 0})

	release()
	requireBuilt(t, built)
	require.True(t, svc.IsReady())
	require.False(t, svc.BuildInProgress())
	requireBuildWriteVector(t, svc, nodeNamedVectorKey(string(first), "v"), []float32{1, 0, 0})
	requireBuildWriteVector(t, svc, nodeNamedVectorKey(string(second), "v"), []float32{0, 1, 0})
}

// TestBuildHandOverKeepsOrderedOperationsBehindIt: an administrative operation
// and a payload write made in the hand-over depend on what is ahead of them, so
// they are installed after all of it.
func TestBuildHandOverKeepsOrderedOperationsBehindIt(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	engine := newInstallHookEngine(t)
	engine.commit(t, triageNode("nornic:baseline"))
	svc := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
	first := storage.NodeID("nornic:first")
	second := otherLaneID(svc, "nornic:second", first)
	_, release, built := startHandOver(t, engine, svc, first, second)

	payload := triageNode(string(second))
	payload.NamedEmbeddings["v"] = []float32{0, 0, 1}
	settings, written := make(chan struct{}), make(chan error, 1)
	go func() { svc.SetFulltextProperties([]string{"other"}); close(settings) }()
	go func() { written <- svc.IndexNode(payload) }()
	select {
	case <-settings:
		t.Fatal("a setting was changed ahead of writes acknowledged before it")
	case <-written:
		t.Fatal("a payload write was installed ahead of writes acknowledged before it")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	requireBuilt(t, built)
	<-settings
	require.NoError(t, <-written)
	require.Contains(t, buildWriteSearchIDs(t, svc, string(first)), string(first), "a write acknowledged before the setting was indexed under it")
	requireBuildWriteVector(t, svc, nodeNamedVectorKey(string(second), "v"), []float32{0, 0, 1})
}

// TestBuildHandOverIsPassedByNoOrderedOperation: an operation that depends on what
// is ahead of it takes effect after every write acknowledged before it, whether it
// begins while the build still saves, and is queued or waits for the build, or
// while the build installs its last writes.
func TestBuildHandOverIsPassedByNoOrderedOperation(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	const first = storage.NodeID("nornic:first")
	type fixture struct {
		*Service
		second storage.NodeID
	}
	written := func(id storage.NodeID) *storage.Node {
		n := triageNode(string(id))
		n.Properties["text"] = "rewritten"
		n.NamedEmbeddings["v"] = []float32{0, 0, 1}
		return n
	}
	noVectors := func(t *testing.T, f fixture) { require.Zero(t, f.EmbeddingCount()) }
	vectors := func(count int) func(*testing.T, fixture) {
		return func(t *testing.T, f fixture) { require.Equal(t, count, f.EmbeddingCount()) }
	}
	indexedBefore := func(t *testing.T, f fixture) {
		require.Equal(t, 3, f.EmbeddingCount())
		require.NotEmpty(t, buildWriteSearchIDs(t, f.Service, string(f.second)), "a write acknowledged before the setting was indexed under it")
	}
	operations := map[string]struct {
		run   func(fixture) error
		after func(*testing.T, fixture)
	}{
		"index a node": {func(f fixture) error { return f.IndexNode(written(f.second)) }, func(t *testing.T, f fixture) {
			requireBuildWriteVector(t, f.Service, nodeNamedVectorKey(string(f.second), "v"), []float32{0, 0, 1})
			require.Equal(t, []string{string(f.second)}, buildWriteSearchIDs(t, f.Service, "rewritten"))
		}},
		"remove a node": {func(f fixture) error { return f.RemoveNode(f.second) }, vectors(2)},
		"index a relationship": {func(f fixture) error {
			return f.IndexEdge(&storage.Edge{ID: "nornic:e", Type: "LINK", Properties: map[string]any{"p": []float32{1, 0, 0}}})
		}, func(t *testing.T, f fixture) { require.True(t, f.HasRelationshipVectorEntries("LINK", "p")) }},
		"remove a relationship": {func(f fixture) error { return f.RemoveEdge("nornic:e") }, vectors(3)},
		"clear the vectors":     {func(f fixture) error { return f.ClearVectorIndex() }, noVectors},
		"clear all": {func(f fixture) error { return f.ClearIndexes() }, func(t *testing.T, f fixture) {
			noVectors(t, f)
			require.Zero(t, f.FulltextDocCount())
		}},
		"switch the saving": {func(f fixture) error { f.SetPersistenceEnabled(false); return nil }, func(t *testing.T, f fixture) {
			require.Equal(t, 3, f.FulltextDocCount())
			noVectors(t, f) // their file is closed
		}},
		"index flags":            {func(f fixture) error { f.SetIndexFlags(true, false); return nil }, func(t *testing.T, f fixture) { require.False(t, f.VectorEnabled()) }},
		"fixed dimensions":       {func(f fixture) error { f.FixVectorDimensions(); return nil }, vectors(3)},
		"embedding space":        {func(f fixture) error { f.SetEmbeddingSpace("other"); return nil }, vectors(3)},
		"text properties":        {func(f fixture) error { f.SetFulltextProperties([]string{"other"}); return nil }, indexedBefore},
		"text labels":            {func(f fixture) error { f.SetFulltextLabels([]string{"Other"}); return nil }, indexedBefore},
		"embedding text options": {func(f fixture) error { f.SetEmbedTextOptions(nil); return nil }, vectors(3)},
		"drop a property":        {func(f fixture) error { f.RemovePropertyVectorIndex("p"); return nil }, vectors(3)},
		"cluster":                {func(f fixture) error { _ = f.TriggerClustering(context.Background()); return nil }, vectors(3)},
		"close":                  {func(f fixture) error { return f.Close() }, nil},
	}
	for name, op := range operations {
		for _, moment := range []string{"while the build saves", "while it installs its last writes"} {
			for _, budget := range []bool{false, true} { // under a budget a payload call waits instead of being queued
				if budget && name != "index a node" && name != "index a relationship" {
					continue
				}
				t.Run(fmt.Sprintf("%s, %s, budget %t", name, moment, budget), func(t *testing.T) {
					engine := newInstallHookEngine(t)
					engine.commit(t, triageNode("nornic:baseline"))
					svc := ownVectorService(t, engine, 3) // automatic dimensions: a payload with a vector waits
					dir := t.TempDir()
					svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
					svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
					svc.SetPersistenceEnabled(true)
					if budget {
						svc.metadataMemoryMaxBytes = 1 << 40
					}
					f := fixture{svc, otherLaneID(svc, "nornic:second", first)}
					var effective atomic.Bool
					done := make(chan error, 1)
					start := func() { go func() { err := op.run(f); effective.Store(true); done <- err }() }
					installing, early := false, false
					engine.onInstall = func(id storage.NodeID) {
						if id != first || !buildWriteCallerOnStack("installHandedOver") {
							return
						}
						installing = true
						if moment != "while the build saves" {
							start()
						}
						ending := svc.buildWrites.ending.Load()
						time.Sleep(100 * time.Millisecond)
						early = effective.Load() && ending != nil && moment != "while the build saves"
					}
					saves := sync.OnceFunc(func() {
						if moment == "while the build saves" {
							// The writes are acknowledged, then the operation begins.
							engine.store(t, svc, triageNode(string(first)))
							engine.store(t, svc, triageNode(string(f.second)))
							start()
							time.Sleep(50 * time.Millisecond)
						}
					})
					vectorCheckpointHook = func(path, phase string) {
						if moment != "while the build saves" && path == svc.vectorIndexPath && phase == "committed" && buildWriteCallerOnStack("publishPopulationArtifacts") {
							engine.store(t, svc, triageNode(string(first)))
							engine.store(t, svc, triageNode(string(f.second)))
						}
					}
					t.Cleanup(func() { vectorCheckpointHook = nil })
					hookMessages(svc, saveMessage, func() {
						if svc.GetBuildProgress().Phase == "persisting_final_indexes" {
							saves()
						}
					})
					built := make(chan error, 1)
					go func() { built <- svc.BuildIndexes(context.Background()) }()
					if name == "close" {
						<-built // a service that stops need not become ready
						<-done
						require.False(t, early, "it did not wait for the build")
						return
					}
					requireBuilt(t, built)
					select {
					case err := <-done:
						require.NoError(t, err)
					case <-time.After(20 * time.Second):
						t.Fatalf("it did not end\n%s", serviceLockStacks())
					}
					if moment != "while the build saves" {
						require.True(t, installing, "the build had nothing left to install")
					}
					require.False(t, early, "it passed writes acknowledged before it")
					op.after(t, f)
				})
			}
		}
	}
}

// TestBuildHandOverYieldsToALaterBuild: a build that begins in the hand-over
// takes over what is left and owns readiness.
func TestBuildHandOverYieldsToALaterBuild(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	engine := newInstallHookEngine(t)
	engine.commit(t, triageNode("nornic:baseline"))
	svc := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
	first := storage.NodeID("nornic:first")
	second := otherLaneID(svc, "nornic:second", first)
	_, release, built := startHandOver(t, engine, svc, first, second)

	warming, open := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(open) })
	t.Cleanup(finish)
	var once sync.Once
	hookMessages(svc, "starting vector pipeline warmup", func() { once.Do(func() { close(warming); <-open }) })
	later := make(chan error, 1)
	go func() { later <- svc.BuildIndexes(context.Background()) }()
	require.Eventually(t, func() bool { return svc.buildWrites.open.Load() }, 10*time.Second, time.Millisecond)
	release()
	select {
	case <-warming:
	case <-time.After(20 * time.Second):
		t.Fatalf("the later build did not start\n%s", serviceLockStacks())
	}
	requireBuilt(t, built)
	require.False(t, svc.IsReady(), "readiness belongs to the build that runs now")
	require.True(t, svc.BuildInProgress())
	finish()
	requireBuilt(t, later)
	require.True(t, svc.IsReady())
	for _, id := range []storage.NodeID{"nornic:baseline", first, second} {
		_, found := svc.getVectorLookup()(nodeNamedVectorKey(string(id), "v"))
		require.True(t, found, id)
	}
}
