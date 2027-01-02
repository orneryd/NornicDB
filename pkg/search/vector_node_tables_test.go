package search

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The number that names the state of a vector file changes with the tables of its nodes
// exactly when a comparison of the tables finds a difference. A saved graph refers to it.
func TestTheNumberOfAVectorFileFollowsItsNodeTables(t *testing.T) {
	differ := func(a, b vectorNodeTables) bool {
		return !maps.EqualFunc(a.Labels, b.Labels, slices.Equal[[]string]) || !maps.Equal(a.Types, b.Types) ||
			!maps.EqualFunc(a.Named, b.Named, maps.Equal[map[string]string, map[string]string]) ||
			!maps.EqualFunc(a.Properties, b.Properties, maps.Equal[map[string]string, map[string]string]) ||
			!maps.EqualFunc(a.Chunks, b.Chunks, slices.Equal[[]string])
	}
	open := func(t *testing.T) (*VectorFileStore, func(vectorNodeTables, bool) bool) {
		store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 2)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		return store, func(tables vectorNodeTables, typed bool) bool {
			before := store.generation
			store.noteNodeTables(tables, typed, nil)
			return store.generation != before
		}
	}
	base := vectorNodeTables{
		Labels:     map[string][]string{"a": {"Doc", "Open"}, "b": {"Doc"}, "none": {}},
		Types:      map[string]string{"a": "note"},
		Named:      map[string]map[string]string{"a": {"v": "a-v", "w": "a-w"}},
		Properties: map[string]map[string]string{"b": {"vec": "b-vec"}},
		Chunks:     map[string][]string{"b": {"b-main", "b-1"}},
	}
	for name, change := range map[string]func(*vectorNodeTables){
		"the same again":           func(*vectorNodeTables) {},
		"no list for an empty one": func(n *vectorNodeTables) { n.Labels["none"] = nil },
		"a node added":             func(n *vectorNodeTables) { n.Labels["c"] = []string{"Doc"} },
		"a node without labels":    func(n *vectorNodeTables) { n.Labels["c"] = nil },
		"a node removed":           func(n *vectorNodeTables) { delete(n.Labels, "b") },
		"another label":            func(n *vectorNodeTables) { n.Labels["b"] = []string{"Page"} },
		"a label more":             func(n *vectorNodeTables) { n.Labels["b"] = []string{"Doc", "Open"} },
		"labels in another order":  func(n *vectorNodeTables) { n.Labels["a"] = []string{"Open", "Doc"} },
		"labels cut otherwise":     func(n *vectorNodeTables) { n.Labels["a"] = []string{"DocOpen"} },
		"labels of two exchanged":  func(n *vectorNodeTables) { n.Labels["a"], n.Labels["b"] = n.Labels["b"], n.Labels["a"] },
		"another type":             func(n *vectorNodeTables) { n.Types["a"] = "page" },
		"a type more":              func(n *vectorNodeTables) { n.Types["b"] = "note" },
		"a type gone":              func(n *vectorNodeTables) { delete(n.Types, "a") },
		"a named vector gone":      func(n *vectorNodeTables) { delete(n.Named["a"], "w") },
		"a named vector's key":     func(n *vectorNodeTables) { n.Named["a"]["w"] = "a-x" },
		"names exchanged":          func(n *vectorNodeTables) { n.Named["a"] = map[string]string{"v": "a-w", "w": "a-v"} },
		"a node with no names":     func(n *vectorNodeTables) { n.Named["b"] = nil },
		"a property for a name":    func(n *vectorNodeTables) { n.Named, n.Properties = n.Properties, n.Named },
		"a chunk more":             func(n *vectorNodeTables) { n.Chunks["b"] = append(n.Chunks["b"], "b-2") },
		"chunks in another order":  func(n *vectorNodeTables) { n.Chunks["b"] = []string{"b-1", "b-main"} },
		"everything gone":          func(n *vectorNodeTables) { *n = vectorNodeTables{} },
	} {
		t.Run(name, func(t *testing.T) {
			_, note := open(t)
			require.True(t, note(base, true), "the first tables")
			next := base.clone()
			change(&next)
			require.Equal(t, differ(base, next), note(next, true))
			require.False(t, note(next.clone(), true), "the same once more")
			require.True(t, note(next, false), "the file says no more that it knows the types")
		})
	}

	// The same for many changes at random.
	_, note := open(t)
	note(base, true)
	last, rng := base, rand.New(rand.NewSource(1))
	pick := func(from ...string) string { return from[rng.Intn(len(from))] }
	same := 0
	for step := range 4000 {
		next := last.clone()
		for range rng.Intn(3) {
			id, name, value := pick("a", "b", "c", "d"), pick("v", "w"), pick("x", "y")
			switch rng.Intn(8) {
			case 0:
				next.Labels[id] = [][]string{nil, {}, {"Doc"}, {"Doc", "Open"}, {"Open", "Doc"}}[rng.Intn(5)]
			case 1:
				delete(next.Labels, id)
			case 2:
				next.Types[id] = value
			case 3:
				delete(next.Types, id)
			case 4:
				next.Named[id] = map[string]string{name: value}
			case 5:
				next.Properties[id] = map[string]string{name: value}
			case 6:
				delete(next.Named, id)
			case 7:
				next.Chunks[id] = [][]string{nil, {value}, {value, "z"}}[rng.Intn(3)]
			}
		}
		want := differ(last, next)
		require.Equal(t, want, note(next, true), "step %d: %v to %v", step, last, next)
		if !want {
			same++
		}
		last = next
	}
	require.Greater(t, same, 500, "steps without a change")
}

// The tables of the nodes are in the service and in the file, not in the open vector file
// as well: after a save, after a start, and after the file was moved or compacted.
func TestAVectorFileKeepsNoNodeTables(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	const count = 3000 // enough for a graph
	engine, svc, dir := savedCorpus(t, count)
	check := func(svc *Service, when string) {
		t.Helper()
		vectors := svc.vectorFileStore
		require.Nil(t, vectors.tables, when)
		saved, complete := vectorNodeTables{}, false
		saved.Labels, saved.Types, saved.Named, saved.Properties, saved.Chunks, complete = vectors.NodeQueryMetadataWithTypes()
		require.True(t, complete, when)
		require.Nil(t, vectors.tables, when)
		svc.indexMu.RLock()
		defer svc.indexMu.RUnlock()
		require.Equal(t, vectorNodeTables{Labels: svc.nodeLabels, Types: svc.nodeTypes, Named: svc.nodeNamedVector, Properties: svc.nodePropVector, Chunks: svc.nodeChunkVectors}.digest(), saved.digest(), when)
		require.Len(t, saved.Named, count, when)
	}
	svc.runPersist()
	check(svc, "after a save")

	// A save without a change leaves the state, its number and the vectors as they are.
	_, slots, generation := svc.vectorFileStore.stateVersion()
	digest := svc.vectorFileStore.checkpointDigest
	require.NoError(t, svc.saveVectorStore(svc.vectorFileStore, ""))
	_, again, same := svc.vectorFileStore.stateVersion()
	require.Equal(t, generation, same)
	require.Equal(t, slots, again)
	require.Equal(t, digest, svc.vectorFileStore.checkpointDigest)

	started, did := startFromSaved(t, engine, dir)
	require.Equal(t, comparison{graphLoaded: true}, did, "the graph was saved before the last save of the vectors")
	check(started, "after a start")

	require.NoError(t, started.vectorFileStore.relocateCheckpoint(filepath.Join(t.TempDir(), "moved")))
	check(started, "after the file was moved")
	key := nodeNamedVectorKey("nornic:c00000", "v")
	vec, found := started.vectorFileStore.GetVector(key)
	require.True(t, found)
	require.True(t, started.vectorFileStore.Remove(key))
	require.NoError(t, started.vectorFileStore.Add(key, vec))
	compacted, err := started.vectorFileStore.CompactIfNeeded()
	require.NoError(t, err)
	require.True(t, compacted)
	check(started, "after a compaction")
}

// A compaction and a move of the file read the tables of the last save from its .meta
// file, in a service. When that cannot be read, the step ends with the error and the open
// file stays as it is. The next save of the service writes the .meta file, and then the
// step works.
func TestAMissingMetaFileLeavesTheVectorFileAsItIs(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	for name, step := range map[string]func(*VectorFileStore, string) error{
		"compaction": func(v *VectorFileStore, _ string) error { _, err := v.CompactIfNeeded(); return err },
		"move":       func(v *VectorFileStore, to string) error { return v.relocateCheckpoint(to) },
	} {
		t.Run(name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vectors")
			store, err := NewVectorFileStore(base, 2)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			tables := vectorNodeTables{Labels: map[string][]string{"a": {"Doc"}, "b": {"Doc"}}, Named: map[string]map[string]string{"a": {"v": "a-v"}, "b": {"v": "b-v"}}}
			save := func() {
				store.noteNodeTables(tables, true, nil)
				capture, err := store.captureCheckpoint(&tables)
				require.NoError(t, err)
				require.NoError(t, capture.publish())
			}
			for key, vec := range map[string][]float32{"a-v": {1, 0}, "b-v": {0, 1}, "gone": {1, 1}} {
				require.NoError(t, store.Add(key, vec))
			}
			require.True(t, store.Remove("gone"))
			save()
			require.NoError(t, os.Remove(base+".meta"))
			_, slots, generation := store.stateVersion()
			require.ErrorIs(t, step(store, base+"-new"), os.ErrNotExist)
			count, slotsAfter, generationAfter := store.stateVersion()
			require.Equal(t, []any{2, slots, generation}, []any{count, slotsAfter, generationAfter})
			require.Equal(t, base+".vec", store.vecPath)
			require.NoError(t, store.checkpointHealth())
			for _, left := range []string{base + ".vec.next", base + "-new.vec", base + "-new.vec.next"} {
				require.NoFileExists(t, left)
			}
			for key, want := range map[string][]float32{"a-v": {1, 0}, "b-v": {0, 1}} {
				vec, found := store.GetVector(key)
				require.True(t, found)
				require.Equal(t, want, vec)
			}
			save()
			require.NoError(t, step(store, base+"-new"))
			saved, named, _, _, complete := store.NodeQueryMetadata()
			require.True(t, complete)
			require.Equal(t, tables.Labels, saved)
			require.Equal(t, tables.Named, named)
		})
	}
}

// Only an index build compacts or moves the file, and it works on a private copy. When
// the .meta file of the copy is lost meanwhile, the build says so and leaves the saved
// files alone; the next build, in this process or after a start, has every vector.
func TestABuildWithoutItsMetaFileFailsAndTheNextOneWorks(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	for _, again := range []string{"in this process", "after a start"} {
		t.Run(again, func(t *testing.T) {
			engine, first, dir := savedCorpus(t, 200)
			first.runPersist()
			require.NoError(t, first.Close())
			before, err := os.ReadFile(filepath.Join(dir, "vectors.vec"))
			require.NoError(t, err)
			changed := corpusNode(7) // its old vector leaves a dead row for the compaction
			changed.NamedEmbeddings["v"] = []float32{0, 0, 1}
			engine.commit(t, changed)

			svc := newSearchPersistenceTestService(t, engine, dir, true)
			lost := false
			hookMessages(svc, "comparing them with the stored nodes", func() {
				if !lost {
					lost = assert.NoError(t, os.Remove(svc.population.work.working[1]+".meta"))
				}
			})
			require.ErrorIs(t, svc.BuildIndexes(t.Context()), os.ErrNotExist)
			require.True(t, lost)
			require.False(t, svc.IsReady())
			after, err := os.ReadFile(filepath.Join(dir, "vectors.vec"))
			require.NoError(t, err)
			require.Equal(t, before, after, "the saved vectors")
			require.FileExists(t, filepath.Join(dir, "vectors.meta"))

			if again == "after a start" {
				require.NoError(t, svc.Close())
				svc = newSearchPersistenceTestService(t, engine, dir, true)
			}
			require.NoError(t, svc.BuildIndexes(t.Context()))
			require.True(t, svc.IsReady())
			fresh := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
			require.NoError(t, fresh.BuildIndexes(t.Context()))
			requireSameIndexes(t, fresh, svc, savedQueries, savedVectorQueries)
		})
	}
}

// labelled are the tables of one node with this label.
func labelled(label string) vectorNodeTables {
	return vectorNodeTables{Labels: map[string][]string{"a": {label}}, Named: map[string]map[string]string{"a": {"v": "a-v"}}}
}

func setLabelled(v *VectorFileStore, label string) {
	tables := labelled(label)
	v.SetNodeQueryMetadataWithTypes(tables.Labels, nil, tables.Named, nil, nil)
}

func savedLabel(t *testing.T, base string) (string, vectorCheckpointGeneration) {
	t.Helper()
	meta, err := decodeVectorCheckpoint(base+".meta", nil)
	require.NoError(t, err)
	require.Len(t, meta.NodeLabels["a"], 1)
	return meta.NodeLabels["a"][0], meta.Generation
}

func oneVectorStore(t *testing.T) (*VectorFileStore, string) {
	t.Helper()
	base := filepath.Join(t.TempDir(), "vectors")
	store, err := NewVectorFileStore(base, 2)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	require.NoError(t, store.Add("a-v", []float32{1, 0}))
	return store, base
}

// Tables that are set while a save writes the ones before are kept, and the next save
// writes them, although nobody sets them again.
func TestTablesSetDuringASaveAreNotLost(t *testing.T) {
	store, base := oneVectorStore(t)
	setLabelled(store, "old")
	held, release := make(chan struct{}), make(chan struct{})
	once := sync.Once{}
	vectorCheckpointHook = func(at, phase string) {
		if at == base && phase == "prepared" {
			once.Do(func() { close(held); <-release })
		}
	}
	t.Cleanup(func() { vectorCheckpointHook = nil })
	saved := make(chan error, 1)
	go func() { saved <- store.Save() }()
	<-held
	setLabelled(store, "new")
	close(release)
	require.NoError(t, <-saved)
	label, first := savedLabel(t, base)
	require.Equal(t, "old", label, "the save has what it took")

	require.NoError(t, store.Save())
	label, second := savedLabel(t, base)
	require.Equal(t, "new", label)
	require.NotEqual(t, first, second)
	require.NoError(t, store.Save())
	label, third := savedLabel(t, base)
	require.Equal(t, "new", label)
	require.Equal(t, second, third)
}

// A number stands for one state of the tables, also when they are set while another
// goroutine saves.
func TestANumberOfTheVectorFileStandsForOneStateOfItsTables(t *testing.T) {
	store, base := oneVectorStore(t)
	setLabelled(store, "0")
	const states = 400
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	done := make(chan struct{})
	checkpoint := make(chan int)
	resume := make(chan struct{}, 1)
	defer func() { cancel(); <-done }()
	go func() {
		defer close(done)
		for i := 1; i <= states && ctx.Err() == nil; i++ {
			setLabelled(store, strconv.Itoa(i))
			if i%(states/4) == 0 && i != states {
				// The writer races with saves between checkpoints and holds
				// three intermediate states until each has been observed.
				select {
				case checkpoint <- i:
				case <-ctx.Done():
					return
				}
				select {
				case <-resume:
				case <-ctx.Done():
					return
				}
			}
			time.Sleep(50 * time.Microsecond)
		}
	}()
	seen := map[vectorCheckpointGeneration]string{}
	capture := func() string {
		require.NoError(t, store.Save())
		label, number := savedLabel(t, base)
		if before, known := seen[number]; known {
			require.Equal(t, before, label, "one number for two states")
		}
		seen[number] = label
		return label
	}
	for {
		require.NoError(t, ctx.Err())
		select {
		case <-done:
			require.Equal(t, strconv.Itoa(states), capture())
			require.Greater(t, len(seen), 3)
			return
		case expected := <-checkpoint:
			require.Equal(t, strconv.Itoa(expected), capture())
			resume <- struct{}{}
		default:
			capture()
		}
	}
}

// saveAsService saves as a service does, which has the tables itself.
func saveAsService(t *testing.T, v *VectorFileStore, label string) {
	t.Helper()
	tables := labelled(label)
	v.noteNodeTables(tables, true, nil)
	capture, err := v.captureCheckpoint(&tables)
	require.NoError(t, err)
	require.NoError(t, capture.publish())
}

// A store without a service has the tables that were set or loaded. A .meta file that is
// lost, damaged, or put back from an earlier save changes nothing for it: every step
// writes its own tables.
func TestAStoreOfItsOwnKeepsItsTables(t *testing.T) {
	for name, spoil := range map[string]func(t *testing.T, meta string, earlier []byte){
		"lost":    func(t *testing.T, meta string, _ []byte) { require.NoError(t, os.Remove(meta)) },
		"damaged": func(t *testing.T, meta string, _ []byte) { require.NoError(t, os.WriteFile(meta, []byte("no"), 0o600)) },
		"an older one": func(t *testing.T, meta string, earlier []byte) {
			require.NoError(t, os.WriteFile(meta, earlier, 0o600))
		},
	} {
		for how, step := range map[string]func(*VectorFileStore, string) (string, error){
			"save": func(v *VectorFileStore, base string) (string, error) { return base, v.Save() },
			"move": func(v *VectorFileStore, base string) (string, error) {
				return base + "-new", v.relocateCheckpoint(base + "-new")
			},
			"compaction": func(v *VectorFileStore, base string) (string, error) {
				require.True(t, v.Remove("a-v"))
				require.NoError(t, v.Add("a-v", []float32{1, 0}))
				_, err := v.CompactIfNeeded()
				return base, err
			},
		} {
			for _, loaded := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, %s, loaded %t", name, how, loaded), func(t *testing.T) {
					t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
					t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
					t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
					store, base := oneVectorStore(t)
					setLabelled(store, "old")
					require.NoError(t, store.Save())
					earlier, err := os.ReadFile(base + ".meta")
					require.NoError(t, err)
					setLabelled(store, "new")
					require.NoError(t, store.Save())
					if loaded {
						require.NoError(t, store.Close())
						store, err = NewVectorFileStore(base, 2)
						require.NoError(t, err)
						t.Cleanup(func() { _ = store.Close() })
						require.NoError(t, store.Load())
					}
					spoil(t, base+".meta", earlier)
					at, err := step(store, base)
					require.NoError(t, err)
					label, _ := savedLabel(t, at)
					require.Equal(t, "new", label)
				})
			}
		}
	}
}

// The store of a service takes the tables from the .meta file only if they are the last
// ones that the service has saved, whatever number stands in the file.
func TestAForeignMetaFileIsNotTaken(t *testing.T) {
	for name, change := range map[string]func(*VectorFileStoreMeta){
		"other tables, the same number": func(m *VectorFileStoreMeta) { m.NodeLabels["a"] = []string{"foreign"} },
		"other tables and number": func(m *VectorFileStoreMeta) {
			m.NodeLabels["a"] = []string{"foreign"}
			m.Generation.Revision += 7
		},
		"a node more": func(m *VectorFileStoreMeta) { m.NodeLabels["b"] = []string{"own"} },
	} {
		t.Run(name, func(t *testing.T) {
			store, base := oneVectorStore(t)
			saveAsService(t, store, "own")
			own, err := os.ReadFile(base + ".meta")
			require.NoError(t, err)
			meta, err := decodeVectorCheckpoint(base+".meta", nil)
			require.NoError(t, err)
			change(&meta)
			require.NoError(t, writeSearchCheckpoint(base+".meta", &meta, nil))
			_, _, number := store.stateVersion()
			for _, step := range []func() error{store.Save, func() error { return store.relocateCheckpoint(base + "-new") }} {
				err := step()
				require.Error(t, err)
				require.True(t, isRejectedCheckpoint(err))
				require.NoError(t, store.checkpointHealth())
				_, _, after := store.stateVersion()
				require.Equal(t, number, after)
				require.Equal(t, base+".vec", store.vecPath)
			}
			_, _, _, _, complete := store.NodeQueryMetadata()
			require.False(t, complete)

			// Its own file again, or tables set anew, and every step works.
			require.NoError(t, os.WriteFile(base+".meta", own, 0o600))
			require.NoError(t, store.Save())
			require.NoError(t, writeSearchCheckpoint(base+".meta", &meta, nil))
			saveAsService(t, store, "own")
			require.NoError(t, store.relocateCheckpoint(base+"-new"))
			label, after := savedLabel(t, base+"-new")
			require.Equal(t, "own", label)
			require.Equal(t, number, after)
		})
	}
	t.Run("other bytes, the same tables", func(t *testing.T) {
		store, base := oneVectorStore(t)
		saveAsService(t, store, "own")
		meta, err := decodeVectorCheckpoint(base+".meta", nil)
		require.NoError(t, err)
		meta.BuildIndexedCount = 99
		require.NoError(t, writeSearchCheckpoint(base+".meta", &meta, nil))
		require.NoError(t, store.relocateCheckpoint(base+"-new"))
		label, _ := savedLabel(t, base+"-new")
		require.Equal(t, "own", label)
	})
}
