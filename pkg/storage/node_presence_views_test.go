package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/hbdb"
	"github.com/stretchr/testify/require"
)

// viewedNodes is what one read shows of each node: its labels and one value.
type viewedNodes map[int]string

func (seen viewedNodes) visit(position int, node *Node) error {
	seen[position] = "present"
	if node != nil {
		seen[position] = fmt.Sprintf("%v %v", node.Labels, node.Properties)
	}
	return nil
}

// readAtView runs a selection read of the current engine whose view is that of
// snapshot. This is what a live read becomes when others commit and read between
// the opening of its view and its first look at what they left behind.
func readAtView(t *testing.T, snapshot EntityReadSnapshot, selection NodeSelection) viewedNodes {
	t.Helper()
	view := snapshot.(*namespacedEntityReadSnapshot).reader.(*badgerReadSnapshot)
	selection.IDs = qualifiedNodeIDs("docs:", selection.IDs)
	seen := viewedNodes{}
	read, err := view.selectionRead(t.Context(), selection, seen.visit)
	require.NoError(t, err)
	read.keepBodies()
	require.NoError(t, view.view.withView(t.Context(), func(txn *badger.Txn) error { return read.run(t.Context(), txn) }))
	return seen
}

// What earlier reads left behind, the presence of nodes and their values, never
// changes what a read sees: whether its view is older than the read that left it,
// the same or newer, whatever happened to the node in between, and in whichever
// order the views are read. The answer is always that of the stored records and
// buffered writes at that view.
func TestNodeSelectionAtEveryView(t *testing.T) {
	const node, stays, hidden = NodeID("n1"), NodeID("n0"), NodeID("n2")
	write := func(id NodeID, label string, value int64) *Node {
		return &Node{ID: id, Labels: []string{label}, Properties: map[string]any{"short": value, "long": "text"}}
	}
	create := func(t *testing.T, database *NamespacedEngine, id NodeID, label string, value int64) {
		_, err := database.CreateNode(t.Context(), write(id, label, value))
		require.NoError(t, err)
	}
	changes := map[string]struct {
		before bool // the node is there before the change
		change func(t *testing.T, database *NamespacedEngine)
	}{
		"created": {false, func(t *testing.T, database *NamespacedEngine) { create(t, database, node, "New", 2) }},
		"deleted": {true, func(t *testing.T, database *NamespacedEngine) {
			require.NoError(t, database.DeleteNode(t.Context(), node))
		}},
		"created again": {true, func(t *testing.T, database *NamespacedEngine) {
			require.NoError(t, database.DeleteNode(t.Context(), node))
			create(t, database, node, "New", 2)
		}},
		"relabelled": {true, func(t *testing.T, database *NamespacedEngine) {
			require.NoError(t, database.UpdateNode(t.Context(), NodeUpdateRequest{After: write(node, "New", 2)}))
		}},
		"unchanged": {true, func(*testing.T, *NamespacedEngine) {}},
	}
	engines := map[string]func(t *testing.T) (*BadgerEngine, func()){
		"direct": func(t *testing.T) (*BadgerEngine, func()) { return createTestBadgerEngine(t), func() {} },
		"write-behind": func(t *testing.T) (*BadgerEngine, func()) {
			engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
			return engine, func() { require.NoError(t, engine.FlushWriteBehind(context.Background())) }
		},
	}
	for engineName, open := range engines {
		for changeName, change := range changes {
			for _, policy := range []bool{false, true} {
				for _, readBefore := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/policy %v/read before %v", engineName, changeName, policy, readBefore), func(t *testing.T) {
						engine, flush := open(t)
						database := NewNamespacedEngine(engine, "docs")
						create(t, database, stays, "Doc", 1)
						create(t, database, hidden, "Doc", 1)
						if change.before {
							create(t, database, node, "Doc", 1)
						}
						flush()
						if policy {
							require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, string("docs:"+hidden), true))
						}
						remembered := numberedSelection(3, numberedPresence(t, database))
						asked := NodeSelection{IDs: remembered.IDs, Presence: true}
						values := NodeSelection{IDs: remembered.IDs, Properties: []string{"short"}}
						current := func(when string) {
							t.Helper()
							for selection, plain := range map[*NodeSelection]NodeSelection{&remembered: asked, &values: values} {
								got, want := viewedNodes{}, viewedNodes{}
								require.NoError(t, database.ReadNodeSelection(t.Context(), *selection, got.visit))
								snapshot, err := OpenEntityReadSnapshot(t.Context(), database, false)
								require.NoError(t, err)
								require.NoError(t, snapshot.(NodeSelectionReader).ReadNodeSelection(t.Context(), plain, want.visit))
								snapshot.Close()
								require.Equal(t, want, got, "the current read, %s", when)
							}
						}
						view := func() EntityReadSnapshot {
							snapshot, err := OpenEntityReadSnapshot(t.Context(), database, false)
							require.NoError(t, err)
							t.Cleanup(snapshot.Close)
							return snapshot
						}

						older := view()
						if readBefore {
							current("before the change")
						}
						change.change(t, database)
						same := view()
						current("after the change")
						create(t, database, "n9", "Doc", 1)
						newer := view()

						want := map[EntityReadSnapshot][2]viewedNodes{}
						names := map[EntityReadSnapshot]string{older: "older", same: "same", newer: "newer"}
						for snapshot := range names {
							present, value := viewedNodes{}, viewedNodes{}
							require.NoError(t, snapshot.(NodeSelectionReader).ReadNodeSelection(t.Context(), asked, present.visit))
							require.NoError(t, snapshot.(NodeSelectionReader).ReadNodeSelection(t.Context(), values, value.visit))
							want[snapshot] = [2]viewedNodes{present, value}
						}
						_, there := want[older][0][1]
						require.Equal(t, change.before, there, "the older view is from before the change")
						if changeName != "unchanged" {
							require.NotEqual(t, want[older][1], want[same][1])
						}
						require.Equal(t, want[same], want[newer])
						for step, snapshot := range []EntityReadSnapshot{older, newer, same, older, older, same, newer} {
							when := fmt.Sprintf("step %d, %s view", step, names[snapshot])
							got := viewedNodes{}
							require.NoError(t, snapshot.(NodeSelectionReader).ReadNodeSelection(t.Context(), remembered, got.visit))
							require.Equal(t, want[snapshot][0], got, "snapshot, %s", when)
							require.Equal(t, want[snapshot][0], readAtView(t, snapshot, remembered), "presence, %s", when)
							require.Equal(t, want[snapshot][1], readAtView(t, snapshot, values), "values, %s", when)
							current("after " + when)
							if step == 3 {
								flush()
							}
						}
					})
				}
			}
		}
	}
}

// A commit can be written while one with an earlier version is not finished. Until
// both are published, no view includes it, and every read still sees the state
// before it.
func TestNodePresenceWhileACommitIsNotPublished(t *testing.T) {
	for name, change := range map[string]func(ctx context.Context, engine *NamespacedEngine) error{
		"deletion": func(ctx context.Context, engine *NamespacedEngine) error { return engine.DeleteNode(ctx, "n1") },
		"creation": func(ctx context.Context, engine *NamespacedEngine) error {
			_, err := engine.CreateNode(ctx, &Node{ID: "n3"})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			badger := createTestBadgerEngine(t)
			engine := NewNamespacedEngine(badger, "docs")
			selectionNodes(t, engine, 3)
			presence := numberedPresence(t, engine)
			remembered := numberedSelection(4, presence)
			plain := NodeSelection{IDs: remembered.IDs, Presence: true}
			require.Len(t, readSelection(t, engine, remembered), 3)

			earlier, err := badger.db.oracle.assign()
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- change(context.Background(), engine) }()
			require.Eventually(t, func() bool {
				presence.mu.Lock()
				defer presence.mu.Unlock()
				return len(presence.pending) > 0
			}, 10*time.Second, time.Millisecond, "the commit reports before it is published")

			unpublished, err := OpenEntityReadSnapshot(t.Context(), engine, false)
			require.NoError(t, err)
			defer unpublished.Close()
			for range 2 {
				require.Len(t, readSelection(t, engine, plain), 3)
				require.Equal(t, readSelection(t, engine, plain), readSelection(t, engine, remembered))
			}
			badger.db.oracle.finish(earlier)
			require.NoError(t, <-done)
			for range 2 {
				require.NotEqual(t, readSelection(t, unpublished.(NodeSelectionReader), plain), readSelection(t, engine, plain))
				require.Equal(t, readSelection(t, engine, plain), readSelection(t, engine, remembered))
				require.Equal(t, readSelection(t, unpublished.(NodeSelectionReader), plain), readSelection(t, unpublished.(NodeSelectionReader), remembered))
			}
		})
	}
}

// The memory knows no change from before it began, so a view from then can
// neither use it nor add to it.
func TestNodePresenceKnowsNothingFromBeforeItBegan(t *testing.T) {
	engine := NewNamespacedEngine(createTestBadgerEngine(t), "docs")
	selectionNodes(t, engine, 2)
	older, err := OpenEntityReadSnapshot(t.Context(), engine, false)
	require.NoError(t, err)
	defer older.Close()
	require.NoError(t, engine.DeleteNode(t.Context(), "n1"))
	selection := numberedSelection(2, numberedPresence(t, engine))
	for range 2 {
		require.Len(t, readSelection(t, older.(NodeSelectionReader), selection), 2)
		require.Len(t, readSelection(t, engine, selection), 1, "a deleted node an older view has seen")
	}
}

// A commit in several batches counts when it is published. One that fails
// restores what was there, so what was seen before it stays.
func TestNodePresenceAroundALargeCommit(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	batches := countBatches(t)
	const stored = 6000
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	stageLargeCreate(t, tx, stored)
	require.NoError(t, tx.Commit())
	require.Greater(t, batches.Load(), int64(1))

	database := NewNamespacedEngine(engine, "test")
	presence := NewNodePresence(database, func(id NodeID) (uint32, bool) {
		var number uint32
		_, err := fmt.Sscanf(string(id), "big-%d", &number)
		return number, err == nil
	})
	selection := NodeSelection{Presence: true, Seen: presence, Recheck: func([]bool) {}}
	for index := range stored {
		selection.IDs = append(selection.IDs, NodeID(strings.TrimPrefix(string(largeCommitNodeID(index)), "test:")))
		selection.Numbers = append(selection.Numbers, uint32(index))
	}
	require.Len(t, readSelection(t, database, selection), stored)
	older, err := OpenEntityReadSnapshot(t.Context(), database, false)
	require.NoError(t, err)
	defer older.Close()

	remove := func() error {
		tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		for index := range stored {
			require.NoError(t, tx.DeleteGraphNode(t.Context(), largeCommitNodeID(index), CascadeEdges))
		}
		return tx.Commit()
	}
	failure := errors.New("the batch cannot be written")
	restore := setLargeCommitBatchHook(func(batch int) error {
		if batch <= 2 {
			require.Len(t, readSelection(t, database, selection), stored, "a batch that is not published")
		}
		if batch == 2 {
			return failure
		}
		return nil
	})
	require.ErrorIs(t, remove(), failure)
	restore()
	require.Equal(t, stored, knownCount(presence, database, selection), "the rollback changed nothing a view has seen")
	require.Len(t, readSelection(t, database, selection), stored)
	require.Len(t, readSelection(t, database, NodeSelection{IDs: selection.IDs, Presence: true}), stored)

	require.NoError(t, remove())
	for range 2 {
		require.Empty(t, readSelection(t, database, selection))
		require.Len(t, readSelection(t, older.(NodeSelectionReader), selection), stored)
	}
}

// No reader sees anything of a publication before its nodes are reported. The
// report is held back here in each of them, after its write. A view that opens
// meanwhile shows the state from before a commit, and still does when it uses the
// memory afterwards. The physical publications change older versions as well: their
// callers hold reads, and no view opens. The first view that includes the
// publication finds nothing remembered from before it.
func TestEveryPublicationReportsBeforeItIsVisible(t *testing.T) {
	stored := func(engine *BadgerEngine, key []byte) bool {
		txn := engine.db.DB.NewTransactionAt(math.MaxUint64, false) // also what is not published
		defer txn.Discard()
		_, err := txn.Get(key)
		return err == nil
	}
	gone := func(engine *BadgerEngine) bool { return !stored(engine, nodeKey("docs:n1")) }
	source := createTestBadgerEngine(t)
	_, err := source.CreateNode(t.Context(), &Node{ID: "docs:loaded"})
	require.NoError(t, err)
	var backup bytes.Buffer
	_, err = source.db.Backup(&backup, 0)
	require.NoError(t, err)
	for name, publication := range map[string]struct {
		publish func(t *testing.T, engine *BadgerEngine) error
		written func(engine *BadgerEngine) bool
		left    int
		// physical is whether it changes older versions, so that its caller holds reads.
		physical bool
	}{
		"ordinary commit": {func(t *testing.T, engine *BadgerEngine) error {
			return engine.DeleteNode(t.Context(), "docs:n1")
		}, gone, 2, false},
		"large commit": {func(t *testing.T, engine *BadgerEngine) error {
			batches := countBatches(t)
			tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
			if err != nil {
				return err
			}
			if err := tx.DeleteGraphNode(t.Context(), "docs:n1", CascadeEdges); err != nil {
				return err
			}
			for index := range 6000 {
				if _, err := tx.CreateNode(t.Context(), &Node{ID: NodeID(fmt.Sprintf("docs:big-%d", index)), Labels: []string{"Big"}, Properties: map[string]any{"pad": strings.Repeat("0123456789abcdef", 8)}}); err != nil {
					return err
				}
			}
			if err := tx.Commit(); err != nil {
				return err
			}
			if batches.Load() < 2 {
				return errors.New("the commit was written in one batch")
			}
			return nil
		}, func(engine *BadgerEngine) bool { return gone(engine) && !stored(engine, largeCommitIntentKey) }, 2, false},
		"DropPrefix that retains snapshots": {func(t *testing.T, engine *BadgerEngine) error {
			return engine.db.DropPrefix(t.Context(), prefixDropOptions{}, []byte{prefixNode})
		}, func(engine *BadgerEngine) bool { return gone(engine) && !stored(engine, largeCommitIntentKey) }, 0, false},
		"purging DropPrefix": {func(t *testing.T, engine *BadgerEngine) error {
			return engine.db.DropPrefix(t.Context(), prefixDropOptions{mode: purgePrefixVersions}, []byte{prefixNode})
		}, gone, 0, true},
		"DropAll": {func(t *testing.T, engine *BadgerEngine) error { return engine.db.DropAll(t.Context()) }, gone, 0, true},
		"Load": {func(t *testing.T, engine *BadgerEngine) error {
			return engine.db.Load(t.Context(), bytes.NewReader(backup.Bytes()), 16)
		}, func(engine *BadgerEngine) bool { return stored(engine, nodeKey("docs:loaded")) }, 3, true},
	} {
		t.Run(name, func(t *testing.T) {
			// The physical publications leave the engine above them behind.
			engine := openLargeCommitTestEngineWithCloseAssertion(t, t.TempDir(), func(error) bool { return true })
			database := NewNamespacedEngine(engine, "docs")
			selectionNodes(t, database, 3)
			presence := numberedPresence(t, database)
			remembered := numberedSelection(3, presence)
			plain := NodeSelection{IDs: remembered.IDs, Presence: true}
			require.Len(t, readSelection(t, database, remembered), 3)
			require.Equal(t, 3, knownCount(presence, database, remembered))

			waiting := func() bool { // a report keeps this lock until every memory has it
				if !engine.nodePresences.mu.TryLock() {
					return true
				}
				engine.nodePresences.mu.Unlock()
				return false
			}
			if publication.physical {
				require.True(t, engine.db.oracle.holdReads(10*time.Second))
			}
			before := engine.db.oracle.published.Load()
			presence.mu.Lock() // holds the report back
			release := sync.OnceFunc(presence.mu.Unlock)
			defer release()
			done := make(chan error, 1)
			go func() { done <- publication.publish(t, engine) }()
			held, early := false, false
			for deadline := time.Now().Add(time.Minute); !held && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
				held = publication.written(engine) && waiting()
			}
			require.True(t, held, "written, and the report waits")
			if !publication.physical {
				// A large commit makes the names of new properties durable before, in a
				// commit of their own.
				before = engine.db.oracle.published.Load()
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			meanwhile, err := OpenEntityReadSnapshot(ctx, database, false)
			if publication.physical {
				require.ErrorIs(t, err, ErrStorageRestoring)
				require.ErrorIs(t, database.ReadNodeSelection(ctx, remembered, func(int, *Node) error { return nil }), ErrStorageRestoring)
			} else {
				require.NoError(t, err)
				defer meanwhile.Close()
				require.Len(t, readSelection(t, database, plain), 3, "a read while the report waits")
			}
			for range 50 {
				early = early || !waiting() || engine.db.oracle.published.Load() != before || len(done) > 0
				time.Sleep(time.Millisecond)
			}
			release()
			require.False(t, early, "published before it was reported")
			require.NoError(t, <-done)
			if publication.physical {
				engine.db.oracle.releaseReads()
				require.GreaterOrEqual(t, presence.floor, before, "nothing from before it is left")
			}

			require.Greater(t, engine.db.oracle.published.Load(), before)
			for range 2 {
				require.Len(t, readSelection(t, database, remembered), publication.left)
				require.Equal(t, readSelection(t, database, plain), readSelection(t, database, remembered))
				if !publication.physical {
					require.Len(t, readSelection(t, meanwhile.(NodeSelectionReader), remembered), 3, "the view from before it")
				}
			}
		})
	}
}

// A restore replaces the store under the readers' feet. It holds them back until
// the memory knows, so a read is turned away or sees the restored store.
func TestNodePresenceAcrossARestore(t *testing.T) {
	source := createTestBadgerEngine(t)
	_, err := source.CreateNode(t.Context(), &Node{ID: "docs:n1", Labels: []string{"Doc"}})
	require.NoError(t, err)
	var backup bytes.Buffer
	require.NoError(t, source.BackupTo(t.Context(), &backup))

	engine := createTestBadgerEngine(t)
	database := NewNamespacedEngine(engine, "docs")
	selectionNodes(t, database, 3)
	presence := numberedPresence(t, database)
	remembered := numberedSelection(3, presence)
	require.Len(t, readSelection(t, database, remembered), 3)

	presence.mu.Lock() // holds the report of the emptied store back
	release := sync.OnceFunc(presence.mu.Unlock)
	defer release()
	done := make(chan error, 1)
	go func() { done <- engine.RestoreFrom(t.Context(), bytes.NewReader(backup.Bytes())) }()
	read := func() ([]int, error) {
		var seen []int
		err := database.ReadNodeSelection(t.Context(), remembered, func(position int, _ *Node) error {
			seen = append(seen, position)
			return nil
		})
		return seen, err
	}
	held := false
	for deadline := time.Now().Add(time.Minute); !held && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if held = !engine.nodePresences.mu.TryLock(); !held {
			engine.nodePresences.mu.Unlock()
		}
	}
	require.True(t, held, "the report waits")
	_, err = read()
	require.ErrorIs(t, err, ErrStorageRestoring)
	release()
	for restored := false; !restored; {
		select {
		case err := <-done:
			require.NoError(t, err)
			restored = true
		default:
		}
		seen, err := read()
		if err != nil {
			require.False(t, restored)
			require.ErrorIs(t, err, ErrStorageRestoring)
			continue
		}
		require.Equal(t, []int{1}, seen)
	}
}

// Every function that writes to the store reports the changed nodes itself, or is
// listed here with the reason why it does not. A new writer fails until it does
// one or the other.
func TestEveryPublicationReportsItsNodes(t *testing.T) {
	elsewhere := map[string]string{
		"managedBadgerDB.commitDurableWrite": "the physical write all of them share",
		"largeCommit.write":                  "writes the intent record, the batches and the rollback; nothing is published before largeCommit.finish, which reports the whole commit",
		"restoreBatches.commitBatch":         "compensates unpublished batches under the live rollback gate or before startup admits any reader",
	}
	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	writers, reporters := map[string]bool{}, map[string]bool{}
	files := token.NewFileSet()
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, path, nil, 0)
		require.NoError(t, err)
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			name := function.Name.Name
			if function.Recv != nil {
				receiver := function.Recv.List[0].Type
				if pointer, ok := receiver.(*ast.StarExpr); ok {
					receiver = pointer.X
				}
				if named, ok := receiver.(*ast.Ident); ok {
					name = named.Name + "." + name
				}
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					if method, ok := call.Fun.(*ast.SelectorExpr); ok {
						switch method.Sel.Name {
						case "commitDurableWrite", "durableAction", "CommitAt":
							writers[name] = true
						case "reportNodeChanges":
							reporters[name] = true
						}
					}
				}
				return true
			})
		}
	}
	require.True(t, reporters["largeCommit.finish"])
	for name := range writers {
		if elsewhere[name] == "" {
			require.True(t, reporters[name], "%s writes to the store and does not report the changed nodes (nodePresences)", name)
		}
	}
	for name := range elsewhere {
		require.True(t, writers[name], "%s no longer writes to the store", name)
		require.False(t, reporters[name], name)
	}
}
