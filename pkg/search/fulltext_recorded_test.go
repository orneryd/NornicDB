package search

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/internal/testutil/memorypressure"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// recordedIndex is one full-text index of these tests: the documents of the nodes
// with one of its labels, or the relationships with one of its types, made of its
// properties. built counts the documents it makes.
type recordedIndex struct {
	name          string
	relationships bool
	labels        []string
	properties    []string
	built         atomic.Int64
	onBuild       atomic.Pointer[func()]
	// next is what the schema holds instead of this index, once it is dropped or
	// declared anew.
	next atomic.Pointer[recordedIndex]
}

// drop takes the index out of the schema. Nobody is told.
func (x *recordedIndex) drop() { x.next.Store(&recordedIndex{}) }

func (x *recordedIndex) declared() any {
	if next := x.next.Load(); next != nil {
		return next
	}
	return x
}

func (x *recordedIndex) member(node *storage.Node, edge *storage.Edge) bool {
	if x.relationships {
		return edge != nil && slices.Contains(x.labels, edge.Type)
	}
	return node != nil && slices.ContainsFunc(node.Labels, func(label string) bool { return slices.Contains(x.labels, label) })
}

func (x *recordedIndex) document(node *storage.Node, edge *storage.Edge) *FulltextDocument {
	if !x.member(node, edge) {
		return nil
	}
	properties := map[string]any(nil)
	if node != nil {
		properties = node.Properties
	} else {
		properties = edge.Properties
	}
	var words []string
	for _, name := range x.properties {
		if value, ok := properties[name]; ok {
			words = append(words, fmt.Sprint(name, "=", value))
		}
	}
	if len(words) == 0 {
		return nil
	}
	return &FulltextDocument{Text: strings.Join(words, " "), Tokens: len(words)}
}

func (x *recordedIndex) build(node *storage.Node, edge *storage.Edge) *FulltextDocument {
	x.built.Add(1)
	if hook := x.onBuild.Load(); hook != nil {
		(*hook)()
	}
	return x.document(node, edge)
}

func (x *recordedIndex) scope(rows bool) FulltextDocumentScope {
	return FulltextDocumentScope{Name: x.name, Definition: x.name, Relationships: x.relationships, NodeLabels: x.labels, Properties: x.properties, EntityRows: rows, QueryNodes: true, Candidate: x.member, Declaration: x, Declared: x.declared}
}

func recordedFixture(t *testing.T) (*storage.MemoryEngine, storage.Engine, *Service) {
	t.Helper()
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	store := storage.NewNamespacedEngine(base, "main")
	svc := NewService(store, DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	return base, store, svc
}

func recordedNodes(t *testing.T, store storage.Engine, count int) {
	t.Helper()
	nodes := make([]*storage.Node, count)
	for i := range nodes {
		nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%05d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": fmt.Sprint("text-", i), "unindexed": int64(0)}}
	}
	require.NoError(t, store.BulkCreateNodes(t.Context(), nodes))
}

// wholeAt reads the corpus of index whole from snapshot, from whole nodes.
func wholeAt(ctx context.Context, snapshot storage.PublishedEntitySnapshot, index *recordedIndex) (map[string]string, error) {
	want := map[string]string{}
	add := func(id string, document *FulltextDocument) {
		if document != nil {
			want[id] = document.Text
		}
	}
	if index.relationships {
		return want, snapshot.StreamEdges(ctx, func(edge *storage.Edge) error { add(string(edge.ID), index.document(nil, edge)); return nil })
	}
	return want, snapshot.IterateNodes(func(node *storage.Node) bool { add(string(node.ID), index.document(node, nil)); return true })
}

// checkedRead asks index and holds its documents, their count and their length
// against a whole read at the snapshot the answer was made at.
func checkedRead(ctx context.Context, svc *Service, store storage.Engine, index *recordedIndex, rows bool) (map[string]string, error) {
	var got map[string]string
	err := svc.ReadFulltextDocuments(ctx, store, index.scope(rows), index.build, func(ctx context.Context, d FulltextDocuments) error {
		got = map[string]string{}
		tokens := 0
		if err := d.Each(ctx, func(id string, document *FulltextDocument) error {
			got[id] = document.Text
			tokens += document.Tokens
			return nil
		}); err != nil {
			return err
		}
		snapshot, ok := d.snapshot.(storage.PublishedEntitySnapshot)
		if !ok {
			return errors.New("the read has no snapshot")
		}
		want, err := wholeAt(ctx, snapshot, index)
		if err != nil {
			return err
		}
		if fmt.Sprint(want) != fmt.Sprint(got) || d.Count() != len(want) || d.view.tokens != int64(tokens) {
			return fmt.Errorf("%s at %+v: %d documents, a whole read has %d", index.name, snapshot.PublishedCut(), len(got), len(want))
		}
		if rows {
			for id := range got {
				node, edge, err := d.Entity(ctx, id, d.view.documents[id])
				if err != nil {
					return err
				}
				if document := index.document(node, edge); document == nil || document.Text != got[id] {
					return fmt.Errorf("%s: the row of %s is not the one its document was made of", index.name, id)
				}
			}
		}
		return nil
	})
	return got, err
}

func generationOf(svc *Service, name string) uint64 {
	owner := svc.documentOwner()
	owner.changes.Lock()
	defer owner.changes.Unlock()
	if r := owner.registrations[name]; r != nil && r.projection != nil {
		return r.projection.generation
	}
	return 0
}

// copyOf is the copy the service has of an index, or nil.
func copyOf(owner *fulltextDocumentOwner, name string) *fulltextDocumentProjection {
	owner.changes.Lock()
	defer owner.changes.Unlock()
	if r := owner.registrations[name]; r != nil {
		return r.projection
	}
	return nil
}

// nothingHeld waits until no record of changes is kept for any copy.
func nothingHeld(t *testing.T, store storage.Engine) {
	t.Helper()
	require.Eventually(t, func() bool {
		readers, bytes := storage.PublishedChangesHeldForTesting(store)
		return readers == 0 && bytes == 0
	}, 10*time.Second, time.Millisecond, "the record of changes is freed")
}

// Whatever is written beside them, answers are those of a whole read at the same
// moment, on node and relationship indexes that share labels, and each corpus is
// prepared once.
func TestFulltextRecordedEqualsAWholeReadBesideWriters(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 300)
	for i := range 100 {
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("e%03d", i)), StartNode: "n00000", EndNode: storage.NodeID(fmt.Sprintf("n%05d", i)), Type: "SAYS", Properties: map[string]any{"text": "said"}}))
	}
	indexes := []*recordedIndex{
		{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}},
		{name: "nodes:both", labels: []string{"Note", "Doc"}, properties: []string{"title", "text"}},
		{name: "relationships:said", relationships: true, labels: []string{"SAYS", "TELLS"}, properties: []string{"text"}},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var writing, reading sync.WaitGroup
	stop := make(chan struct{})
	for writer := range 3 {
		writing.Go(func() {
			random := rand.New(rand.NewPCG(uint64(writer), 1448))
			for round := 0; ; round++ {
				select {
				case <-stop:
					return
				default:
				}
				// Each writer has nodes of its own, so no commit conflicts.
				id := storage.NodeID(fmt.Sprintf("w%d-%03d", writer, random.IntN(80)))
				labels := [][]string{{"Doc"}, {"Note"}, {"Doc", "Note"}, {"Other"}, nil}[random.IntN(5)]
				node, err := store.GetNode(ctx, id)
				switch {
				case errors.Is(err, storage.ErrNotFound):
					_, err = store.CreateNode(ctx, &storage.Node{ID: id, Labels: labels, Properties: map[string]any{"text": fmt.Sprint(round)}})
					if err == nil && random.IntN(3) == 0 {
						err = store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("w%d-%d", writer, round)), StartNode: id, EndNode: "n00000", Type: []string{"SAYS", "TELLS", "LINKS"}[random.IntN(3)], Properties: map[string]any{"text": fmt.Sprint(round)}})
					}
				case err != nil:
				case random.IntN(5) == 0:
					err = store.DeleteNode(ctx, id)
				default:
					switch random.IntN(4) {
					case 0:
						node.Labels = labels
					case 1:
						node.Properties["title"] = fmt.Sprint("title", round)
					case 2:
						delete(node.Properties, "text")
					default:
						node.Properties["unindexed"] = int64(round)
					}
					err = store.UpdateNode(ctx, storage.NodeUpdateRequest{After: node})
				}
				if err != nil {
					t.Errorf("writer %d: %v", writer, err)
					return
				}
			}
		})
	}
	for reader := range 2 {
		for _, index := range indexes {
			reading.Go(func() {
				for round := range 60 {
					if _, err := checkedRead(ctx, svc, store, index, (reader+round)%2 == 0); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
	}
	reading.Wait()
	close(stop)
	writing.Wait()
	for _, index := range indexes {
		require.EqualValues(t, 1, generationOf(svc, index.name), "%s is prepared once", index.name)
		_, err := checkedRead(ctx, svc, store, index, true)
		require.NoError(t, err)
	}
}

// withoutFollowing leaves what is written to the next question.
func withoutFollowing(svc *Service) {
	owner := svc.documentOwner()
	owner.changes.Lock()
	owner.follow = func(*fulltextDocumentProjection) bool { return false }
	owner.changes.Unlock()
}

// heldCommit publishes a commit of work and keeps it from ending: its writes are
// visible, and its notifications are not delivered, until release is called.
func heldCommit(t *testing.T, base *storage.MemoryEngine, work func(tx *storage.BadgerTransaction)) (release func()) {
	t.Helper()
	tx, err := base.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	work(tx)
	published, let, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		finished <- tx.PublishCommit(context.Background(), storage.CommitPublication{AfterPublication: func() { close(published); <-let }})
	}()
	select {
	case <-published:
	case err := <-finished:
		t.Fatalf("the commit ended before its publication: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the commit was not published")
	}
	release = sync.OnceFunc(func() { close(let); require.NoError(t, <-finished) })
	t.Cleanup(release)
	return release
}

// A service is told at its start which indexes are declared. One without any keeps
// nothing for them, and has nobody look at the memory.
func TestFulltextServiceWithoutAnIndexKeepsNothing(t *testing.T) {
	_, _, svc := recordedFixture(t)
	svc.ExpectFulltextDocuments()
	require.Nil(t, svc.knownDocumentOwner())
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	svc.ExpectFulltextDocuments(index.scope(false))
	require.NotNil(t, svc.knownDocumentOwner())
}

// A commit under way costs no corpus, for a question that reads rows and for one
// that does not, after a preparation and after a refresh, and whichever of them the
// commit was under way for.
func TestFulltextRecordedKeepsTheCorpusWithACommitUnderWay(t *testing.T) {
	for _, rows := range []bool{false, true} {
		t.Run(fmt.Sprintf("rows=%v", rows), func(t *testing.T) {
			base, store, svc := recordedFixture(t)
			// Another consumer keeps the event queue in use, as on a server.
			require.NoError(t, storage.SubscribeEvents(base, storage.EventHandlers{NodeWritten: func(storage.NodeWriteNotice) {}}))
			recordedNodes(t, store, 200)
			index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
			create := func(id, label string) func(tx *storage.BadgerTransaction) {
				return func(tx *storage.BadgerTransaction) {
					_, err := tx.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID("main:" + id), Labels: []string{label}, Properties: map[string]any{"text": id}})
					require.NoError(t, err)
				}
			}
			ask := func(step string, documents, built int) {
				t.Helper()
				index.built.Store(0)
				got, err := checkedRead(t.Context(), svc, store, index, rows)
				require.NoError(t, err, step)
				require.Len(t, got, documents, step)
				require.EqualValues(t, built, index.built.Load(), "%s: documents that were made", step)
			}
			release := heldCommit(t, base, create("a", "Doc"))
			ask("prepared while a commit is under way", 201, 201)
			ask("again, the commit still under way", 201, 0)
			release()
			ask("the commit has ended", 201, 0)
			release = heldCommit(t, base, create("b", "Doc"))
			ask("refreshed while a commit is under way", 202, 1)
			release()
			release = heldCommit(t, base, create("c", "Other"))
			ask("asked beside a commit that does not concern the index", 202, 0)
			release()
			_, err := store.CreateNode(t.Context(), &storage.Node{ID: "d", Labels: []string{"Doc"}, Properties: map[string]any{"text": "d"}})
			require.NoError(t, err)
			ask("refreshed in a quiet moment", 203, 1)
			release = heldCommit(t, base, create("e", "Doc"))
			ask("refreshed beside a commit after a quiet refresh", 204, 1)
			release()
			require.EqualValues(t, 1, generationOf(svc, index.name))
		})
	}
}

// Writes during the preparation belong to the next cut. They do not cost it.
func TestFulltextRecordedPreparationSurvivesWrites(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 500)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	writes := 0
	write := func() {
		if writes++; writes > 400 {
			return
		}
		_, err := store.CreateNode(context.Background(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("late-%03d", writes)), Labels: []string{"Doc"}, Properties: map[string]any{"text": "late"}})
		if err != nil {
			t.Error(err)
		}
	}
	index.onBuild.Store(&write)
	got, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 900, "what was written meanwhile is in the first answer")
	index.onBuild.Store(nil)
	index.built.Store(0)
	_, err = checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Zero(t, index.built.Load())
	require.EqualValues(t, 1, generationOf(svc, index.name))
}

// stopInPreparation starts a preparation and holds it at its first document.
func stopInPreparation(index *recordedIndex) (entered <-chan struct{}, release func()) {
	in, out := make(chan struct{}), make(chan struct{})
	enter := sync.OnceFunc(func() { close(in) })
	hold := func() { enter(); <-out }
	index.onBuild.Store(&hold)
	return in, sync.OnceFunc(func() { close(out) })
}

// A client that gives up ends its waiting and nothing else.
func TestFulltextRecordedPreparationOutlivesTheClient(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 200)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	entered, release := stopInPreparation(index)
	t.Cleanup(release)
	ctx, giveUp := context.WithCancel(t.Context())
	asked := make(chan error, 1)
	go func() {
		_, err := checkedRead(ctx, svc, store, index, true)
		asked <- err
	}()
	<-entered
	giveUp()
	select {
	case err := <-asked:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the client waits for the preparation although it gave up")
	}
	release()
	got, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 200)
	require.EqualValues(t, 200, index.built.Load(), "the work of the first client's question is used")
}

// A client that gives up while it reads the changes leaves the corpus whole.
func TestFulltextRecordedGivenUpRefreshLosesNothing(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 3000)
	withoutFollowing(svc)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	_, err := checkedRead(t.Context(), svc, store, index, false)
	require.NoError(t, err)
	for i := range 3000 {
		if i%10 == 0 {
			require.NoError(t, store.DeleteNode(t.Context(), storage.NodeID(fmt.Sprintf("n%05d", i))))
			continue
		}
		node, err := store.GetNode(t.Context(), storage.NodeID(fmt.Sprintf("n%05d", i)))
		require.NoError(t, err)
		node.Properties["text"] = "changed"
		require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
	}
	ctx, giveUp := context.WithCancel(t.Context())
	made := 0
	stop := func() {
		if made++; made == 1500 {
			giveUp()
		}
	}
	index.onBuild.Store(&stop)
	_, err = checkedRead(ctx, svc, store, index, false)
	require.ErrorIs(t, err, context.Canceled)
	index.onBuild.Store(nil)
	got, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 2700)
	require.EqualValues(t, 1, generationOf(svc, index.name))
}

// The service stops in the middle of a preparation: it joins it, and every client
// that waits is told.
func TestFulltextRecordedCloseDuringPreparation(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 200)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	entered, release := stopInPreparation(index)
	t.Cleanup(release)
	asked := make(chan error, 3)
	for range cap(asked) {
		go func() {
			_, err := checkedRead(t.Context(), svc, store, index, true)
			asked <- err
		}()
	}
	<-entered
	closed := make(chan error, 1)
	go func() { closed <- svc.Close() }()
	for range cap(asked) {
		select {
		case err := <-asked:
			// One that asks after the stop began finds the service closed.
			if !errors.Is(err, storage.ErrStorageClosed) {
				require.ErrorIs(t, err, context.Canceled)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("a client waits in a service that stops")
		}
	}
	select {
	case <-closed:
		t.Fatal("the service was released while its preparation ran")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	require.NoError(t, <-closed)
	require.Less(t, index.built.Load(), int64(200), "the preparation stopped")
}

// The index is dropped, or its definition changes while the
// corpus is prepared: the preparation ends, and nothing of it stays or comes back,
// although the question that waited goes on. That question learns that its index is gone.
func TestFulltextRecordedPreparationIsRetired(t *testing.T) {
	retire := map[string]func(*Service, *recordedIndex){
		"dropped": func(svc *Service, index *recordedIndex) { index.drop(); endUndeclared(svc) },
		// No statement tells the service: a question for another index finds it out, or
		// the preparation itself.
		"dropped untold": func(_ *Service, index *recordedIndex) { index.drop() },
	}
	for name, act := range retire {
		t.Run(name, func(t *testing.T) {
			_, store, svc := recordedFixture(t)
			recordedNodes(t, store, 3*fulltextPreparationStep)
			index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
			entered, release := stopInPreparation(index)
			t.Cleanup(release)
			asked := make(chan error, 1)
			go func() {
				asked <- svc.ReadFulltextDocuments(t.Context(), store, index.scope(false), index.build, func(context.Context, FulltextDocuments) error { return nil })
			}()
			<-entered
			act(svc, index)
			release()
			require.ErrorIs(t, <-asked, ErrFulltextIndexChanged)
			require.Zero(t, generationOf(svc, index.name), "the question that waited makes no copy again")
			require.Nil(t, copyOf(svc.documentOwner(), index.name))
			nothingHeld(t, store)
		})
	}
	t.Run("defined anew", func(t *testing.T) {
		_, store, svc := recordedFixture(t)
		recordedNodes(t, store, 3*fulltextPreparationStep)
		old := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
		entered, release := stopInPreparation(old)
		t.Cleanup(release)
		asked := make(chan error, 1)
		go func() {
			asked <- svc.ReadFulltextDocuments(t.Context(), store, old.scope(false), old.build, func(context.Context, FulltextDocuments) error { return nil })
		}()
		<-entered
		current := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"unindexed"}}
		old.next.Store(current)
		scope := current.scope(false)
		require.NoError(t, svc.ReadFulltextDocuments(t.Context(), store, scope, current.build, func(ctx context.Context, d FulltextDocuments) error {
			return d.Each(ctx, func(_ string, document *FulltextDocument) error {
				if document.Text != "unindexed=0" {
					return errors.New("a document of the old definition: " + document.Text)
				}
				return nil
			})
		}))
		release()
		require.ErrorIs(t, <-asked, ErrFulltextIndexChanged)
		require.EqualValues(t, 1, generationOf(svc, "nodes:docs"), "the copy of the new index")
		readers, _ := storage.PublishedChangesHeldForTesting(store)
		require.Equal(t, 1, readers, "only the new index has a record of changes")
	})
}

// giveUpUnused is what a shortage of memory does, long after the last question.
func giveUpUnused(svc *Service) (gone bool) {
	owner := svc.documentOwner()
	owner.changes.Lock()
	for _, r := range owner.registrations {
		r.usedAt = time.Time{}
	}
	owner.changes.Unlock()
	return releases(owner, false)
}

// releases gives up what may go, and tells whether anything did.
func releases(owner *fulltextDocumentOwner, wanted bool) bool {
	copies := func() (count int) {
		owner.changes.Lock()
		defer owner.changes.Unlock()
		for _, r := range owner.registrations {
			if r.projection != nil {
				count++
			}
		}
		return count
	}
	before := copies()
	owner.release(memory.Budget{}, wanted)
	return copies() < before
}

// reached waits until a test comes to a point, and not for ever if it does not.
func reached[T any](t *testing.T, point <-chan T) (value T) {
	t.Helper()
	select {
	case value = <-point:
	case <-time.After(30 * time.Second):
		t.Fatal("the test does not come to this point")
	}
	return value
}

// endUndeclared is what a statement that changes the declared indexes does.
func endUndeclared(svc *Service) {
	owner := svc.documentOwner()
	owner.changes.Lock()
	owner.endUndeclaredLocked()
	owner.changes.Unlock()
}

// blockedStore holds the scans of its snapshots until their context ends.
type blockedStore struct {
	*storage.NamespacedEngine
	blocked atomic.Bool
	entered chan struct{}
}

func (s *blockedStore) GetInnerEngine() storage.Engine { return s.NamespacedEngine }
func (s *blockedStore) PreservesEventView()            {}

func (s *blockedStore) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := s.NamespacedEngine.OpenReadSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &blockedSnapshot{PublishedEntitySnapshot: view.(storage.PublishedEntitySnapshot), store: s}, nil
}

type blockedSnapshot struct {
	storage.PublishedEntitySnapshot
	store *blockedStore
}

func (s *blockedSnapshot) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if s.store.blocked.Load() {
		s.store.entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	return s.PublishedEntitySnapshot.StreamNodesWithOptions(ctx, opts, visit)
}

// Taking an index's corpus out and ending its preparation is one step, whatever the
// reason and wherever the preparation is held: behind a commit that does not end, or in
// a read that does not come back. Nobody lets it go by hand. Its record of changes is
// freed, also when the client that waited goes on after it: with its answer, or knowing
// that its index is gone.
func TestFulltextRecordedRetiringEndsThePreparation(t *testing.T) {
	memorypressure.WithoutRuntimePressure(t) // nothing is prepared ahead while memory is short
	index := func() *recordedIndex {
		return &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	}
	reasons := map[string]func(*Service, *recordedIndex){
		// Only a preparation that no question waits for.
		"memory":  func(svc *Service, _ *recordedIndex) { giveUpUnused(svc) },
		"dropped": func(svc *Service, index *recordedIndex) { index.drop(); endUndeclared(svc) },
		"emptied": func(svc *Service, _ *recordedIndex) { svc.documentOwner().observeReset() },
		"closed":  nil,
	}
	for reason, retire := range reasons {
		for _, place := range []string{"behind a commit", "in a read"} {
			t.Run(reason+" "+place, func(t *testing.T) {
				base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
				t.Cleanup(func() { require.NoError(t, base.Close()) })
				store := &blockedStore{NamespacedEngine: storage.NewNamespacedEngine(base, "main"), entered: make(chan struct{}, 8)}
				recordedNodes(t, store, 100)
				svc := NewService(store, DefaultVectorDimensions, nil)
				t.Cleanup(func() { require.NoError(t, svc.Close()) })
				documents, release := 100, func() {}
				if place == "in a read" {
					store.blocked.Store(true)
				} else {
					// The first record of a store waits for a commit that has reported
					// before it and waits itself behind one that does not end.
					hold, err := storage.HoldPublicationForTesting(store)
					require.NoError(t, err)
					created := make(chan error, 1)
					go func() {
						_, err := store.CreateNode(context.Background(), &storage.Node{ID: "late", Labels: []string{"Doc"}, Properties: map[string]any{"text": "late"}})
						created <- err
					}()
					release = sync.OnceFunc(func() { hold(); require.NoError(t, <-created) })
					t.Cleanup(release)
					ended, cancel := context.WithCancel(t.Context())
					cancel()
					require.Eventually(t, func() bool {
						record, err := storage.NewPublishedEntityChanges(store, false)
						require.NoError(t, err)
						defer record.Close()
						return record.WaitCovered(ended) != nil
					}, 10*time.Second, time.Millisecond)
				}
				docs := index()
				got := 0
				asked := make(chan error, 1)
				go func() {
					if reason == "memory" {
						asked <- svc.PrepareFulltextDocuments(t.Context(), docs.scope(false), docs.build)
						return
					}
					asked <- svc.ReadFulltextDocuments(t.Context(), store, docs.scope(false), docs.build, func(_ context.Context, d FulltextDocuments) error { got = d.Count(); return nil })
				}()
				owner := svc.documentOwner()
				running := func() *fulltextPreparation {
					owner.changes.Lock()
					defer owner.changes.Unlock()
					if r := owner.registrations[docs.name]; r != nil && r.projection != nil {
						return r.projection.preparing
					}
					return nil
				}
				if place == "in a read" {
					reached(t, store.entered)
				}
				var held *fulltextPreparation
				require.Eventually(t, func() bool { held = running(); return held != nil }, 10*time.Second, time.Millisecond)
				store.blocked.Store(false)
				if retire == nil {
					closed := make(chan error, 1)
					go func() { closed <- svc.Close() }()
					// The stop reaches the preparation before the client that waits for it,
					// who may still read the answer from storage in between.
					if err := <-asked; err == nil {
						require.Equal(t, 100, got, "the client that waited has its answer")
					} else {
						require.ErrorIs(t, err, context.Canceled)
					}
					select {
					case err := <-closed:
						require.NoError(t, err)
					case <-time.After(10 * time.Second):
						t.Fatal("the service waits for a preparation that is held")
					}
				} else {
					retire(svc, docs)
					select {
					case <-held.done:
					case <-time.After(10 * time.Second):
						t.Fatal("the preparation outlives the entry it was for")
					}
					require.True(t, held.retired(), "%v", held.err)
					if place != "in a read" {
						documents++
					}
					release()
					if err := <-asked; reason == "dropped" {
						require.ErrorIs(t, err, ErrFulltextIndexChanged)
					} else {
						require.NoError(t, err)
						if reason != "memory" {
							require.Equal(t, documents, got, "the client that waited has its answer")
						}
					}
					if reason == "emptied" {
						// The index still wants a copy, so the client had it read anew.
						require.EqualValues(t, 1, generationOf(svc, docs.name))
						docs.drop()
						endUndeclared(svc)
					}
					require.Zero(t, generationOf(svc, docs.name))
				}
				nothingHeld(t, store)
			})
		}
	}
}

// A burst of writes larger than the corpus, with a commit that arrives in the middle of
// catching up with it, and one larger than the corpus while the corpus is prepared:
// every question has its answer from its own snapshot, and nothing is read whole again.
func TestFulltextRecordedBurstsLargerThanTheCorpus(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 50)
	withoutFollowing(svc)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	burst := func(name string, count int) {
		nodes := make([]*storage.Node, count)
		for i := range nodes {
			nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("%s%05d", name, i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": name}}
		}
		if err := store.BulkCreateNodes(context.Background(), nodes); err != nil {
			t.Error(err)
		}
	}
	during := func(work func()) { once := sync.OnceFunc(work); index.onBuild.Store(&once) }
	during(func() { burst("prepared", 10000) })
	got, err := checkedRead(t.Context(), svc, store, index, false)
	require.NoError(t, err)
	require.Len(t, got, 10050, "the burst during the preparation is in the first answer")
	burst("later", 12000)
	burst("more", 9000)
	during(func() { burst("meanwhile", 10) })
	index.built.Store(0)
	got, err = checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 31050, "the commit in the middle belongs to the next answer")
	require.EqualValues(t, 21000, index.built.Load(), "only what changed is read")
	got, err = checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 31060)
	require.EqualValues(t, 1, generationOf(svc, index.name))
}

// A corpus the record does not reach back to is read again as a whole, once.
func TestFulltextRecordedPassedRecordReadsAnew(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 50)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	_, err := checkedRead(t.Context(), svc, store, index, false)
	require.NoError(t, err)
	projection := copyOf(svc.documentOwner(), index.name)
	projection.lease <- struct{}{}
	projection.view.publication = storage.PublishedEntityCut{}
	<-projection.lease
	for range 2 {
		got, err := checkedRead(t.Context(), svc, store, index, false)
		require.NoError(t, err)
		require.Len(t, got, 50)
		require.EqualValues(t, 2, generationOf(svc, index.name))
	}
}

// Twelve writers with short and with long transactions, and never a moment without a
// commit that is still being written: the first question is answered while one is, and
// after it nothing is read whole again, whatever the form of the question.
func TestFulltextRecordedNeedsNoQuietMoment(t *testing.T) {
	base, store, svc := recordedFixture(t)
	recordedNodes(t, store, 2000)
	docs := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	// Few nodes of the label have what this index is made of. All the writes still
	// concern it, so its corpus is much smaller than what changes beside it.
	rare := &recordedIndex{name: "nodes:rare", labels: []string{"Doc"}, properties: []string{"title"}}
	for i := range 100 {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("titled%d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"title": fmt.Sprint(i)}})
		require.NoError(t, err)
	}
	said := &recordedIndex{name: "relationships:said", relationships: true, labels: []string{"SAYS"}, properties: []string{"text"}}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	// The store has an index in use. The first one of all would wait for the commits
	// that report before it.
	_, err := checkedRead(ctx, svc, store, &recordedIndex{name: "nodes:other", labels: []string{"Other"}, properties: []string{"text"}}, false)
	require.NoError(t, err)
	release, err := storage.HoldPublicationForTesting(store)
	require.NoError(t, err)
	stop := make(chan struct{})
	stopped := func() bool {
		select {
		case <-stop:
			return true
		default:
			return false
		}
	}
	var commits atomic.Int64
	var writing, holding sync.WaitGroup
	for writer := range 12 {
		writing.Go(func() {
			random := rand.New(rand.NewPCG(uint64(writer), 12))
			for round := 0; !stopped(); round++ {
				// A writer has a hundred nodes of its own. Every tenth transaction
				// makes a thousand more, or takes them away.
				tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
				node := func(name string) *storage.Node {
					return &storage.Node{ID: storage.NodeID("main:" + name), Labels: []string{"Doc"}, Properties: map[string]any{"text": fmt.Sprint("round ", round/3), "unindexed": int64(round)}}
				}
				if writer < 2 && round%10 == 0 {
					for i := 0; err == nil && i < 1000; i++ {
						if name := fmt.Sprintf("many%d-%d", writer, i); round%20 == 0 {
							_, err = tx.CreateNode(ctx, node(name))
						} else {
							err = tx.DeleteGraphNode(ctx, storage.NodeID("main:"+name), storage.CascadeEdges)
						}
					}
				} else {
					for range random.IntN(5) + 1 {
						if err == nil {
							err = tx.UpdateGraphNode(ctx, storage.NodeUpdateRequest{After: node(fmt.Sprintf("n%05d", writer*100+random.IntN(100)))})
						}
					}
					link := storage.EdgeID(fmt.Sprintf("main:link%d", writer))
					switch {
					case err != nil:
					case round%2 == 0:
						err = tx.CreateEdge(ctx, &storage.Edge{ID: link, StartNode: storage.NodeID(fmt.Sprintf("main:n%05d", writer*100)), EndNode: "main:n01999", Type: "SAYS", Properties: map[string]any{"text": fmt.Sprint(round)}})
					}
				}
				time.Sleep(time.Duration(random.IntN(4)) * time.Millisecond)
				if err == nil {
					err = tx.Commit()
				}
				if err == nil && round%2 == 0 && !(writer < 2 && round%10 == 0) {
					err = store.DeleteEdge(ctx, storage.EdgeID(fmt.Sprintf("link%d", writer)))
				}
				if err != nil {
					t.Errorf("writer %d, round %d: %v", writer, round, err)
					return
				}
				commits.Add(1)
			}
		})
	}
	defer func() { close(stop); release(); holding.Wait(); writing.Wait() }()
	// All writers wait behind the held commit, and it does not end before the first
	// questions are answered.
	for _, index := range []*recordedIndex{docs, rare, said} {
		_, err := checkedRead(ctx, svc, store, index, false)
		require.NoError(t, err)
	}
	require.Zero(t, commits.Load())
	held := release
	release = func() {}
	holding.Go(func() {
		for !stopped() {
			time.Sleep(20 * time.Millisecond)
			next, err := storage.HoldPublicationForTesting(store)
			if err != nil {
				t.Error(err)
				break
			}
			held()
			held = next
		}
		held()
	})
	// Exercise both forms for at least 60 rounds and keep reading until the
	// writers have applied the same minimum workload, even on a slow runner.
	for round := 0; round < 60 || commits.Load() <= 100; round++ {
		require.NoError(t, ctx.Err(), "completed %d writes", commits.Load())
		for _, index := range []*recordedIndex{docs, rare, said} {
			_, err := checkedRead(ctx, svc, store, index, round%2 == 0)
			require.NoError(t, err)
			require.EqualValues(t, 1, generationOf(svc, index.name), "round %d: read whole again", round)
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.Greater(t, commits.Load(), int64(100))
}

// The service prepares a corpus before anybody asks: the first question finds it. A
// corpus that is there is not read again, one for a new definition is, and one that was
// released for want of memory waits for a question.
func TestFulltextRecordedPreparedBeforeTheFirstQuestion(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 300)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	prepare := func(scope FulltextDocumentScope) int64 {
		index.built.Store(0)
		require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), scope, index.build))
		return index.built.Load()
	}
	require.EqualValues(t, 300, prepare(index.scope(false)))
	require.Zero(t, prepare(index.scope(false)))
	_, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Zero(t, index.built.Load(), "the first question reads no document")
	next := &recordedIndex{name: index.name, labels: index.labels, properties: index.properties}
	index.next.Store(next)
	require.Zero(t, prepare(index.scope(false)), "an index that is not declared any more")
	anew := next.scope(false)
	require.EqualValues(t, 300, prepare(anew))
	giveUpUnused(svc)
	require.Zero(t, prepare(anew), "a corpus that was given up is not prepared again by itself")
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, svc.PrepareFulltextDocuments(ended, anew, next.build), context.Canceled)
}

// lookup is the literal index of the service's copy, looked at as a question does.
func lookup(owner *fulltextDocumentOwner, name string) (literals *fulltextLiteralIndex, untidy bool) {
	projection := copyOf(owner, name)
	if projection == nil {
		return nil, false
	}
	projection.lease <- struct{}{}
	defer func() { <-projection.lease }()
	if projection.view == nil {
		return nil, false
	}
	return projection.view.literals, projection.view.untidy()
}

// searched asks index for a word and gives the nodes that have it, and the literal index
// the question used.
func searched(t *testing.T, svc *Service, store storage.Engine, index *recordedIndex, word string) (found []string, used *fulltextLiteralIndex) {
	t.Helper()
	require.NoError(t, svc.ReadFulltextDocuments(t.Context(), store, index.scope(false), index.build, func(ctx context.Context, d FulltextDocuments) error {
		found, used = nil, d.view.literals
		if err := ReadFulltextCandidates(ctx, d, FulltextLiteralSelector{Op: FulltextLiteral, Text: word}, FulltextLiteralTree{}, func(id string, document *FulltextDocument) error {
			if strings.Contains(document.Text, word) {
				found = append(found, id)
			}
			return nil
		}); err != nil {
			return err
		}
		if d.view.literals != used {
			return errors.New("the question has built the literal index")
		}
		return nil
	}))
	slices.Sort(found)
	return found, used
}

// The literal index of a copy is a part of it. It is there when the preparation ends, it
// comes when an index that was created empty is filled, and it is there again after the
// copy was compacted. No question builds it, and one that finds it missing has its answer
// without it. A client that gives up during the preparation costs nothing.
func TestFulltextRecordedLiteralIndexIsTheServices(t *testing.T) {
	word := func(round, i int) string { return fmt.Sprintf("round%d-word%d-", round, i) }
	set := func(t *testing.T, store storage.Engine, round int) {
		for i := range 200 {
			require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%05d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": word(round, i)}}}))
		}
	}
	docs := func() *recordedIndex {
		return &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	}
	t.Run("prepared", func(t *testing.T) {
		_, store, svc := recordedFixture(t)
		recordedNodes(t, store, 200)
		index := docs()
		entered, release := stopInPreparation(index)
		t.Cleanup(release)
		ctx, giveUp := context.WithCancel(t.Context())
		asked := make(chan error, 1)
		go func() {
			asked <- svc.ReadFulltextDocuments(ctx, store, index.scope(false), index.build, func(context.Context, FulltextDocuments) error { return nil })
		}()
		<-entered
		giveUp()
		require.ErrorIs(t, <-asked, context.Canceled)
		release()
		require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build))
		literals, untidy := lookup(svc.documentOwner(), index.name)
		require.NotNil(t, literals)
		require.False(t, untidy)
		found, used := searched(t, svc, store, index, "text-17")
		require.Equal(t, []string{"n00017", "n00170", "n00171", "n00172", "n00173", "n00174", "n00175", "n00176", "n00177", "n00178", "n00179"}, found)
		require.Same(t, literals, used)
		require.EqualValues(t, 200, index.built.Load())
		require.EqualValues(t, 1, generationOf(svc, index.name))
	})
	t.Run("filled later", func(t *testing.T) {
		_, store, svc := recordedFixture(t)
		index := docs()
		require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build))
		recordedNodes(t, store, 3000)
		require.Eventually(t, func() bool { literals, _ := lookup(svc.documentOwner(), index.name); return literals != nil }, 20*time.Second, time.Millisecond, "nobody has asked")
		found, _ := searched(t, svc, store, index, "text-2999")
		require.Equal(t, []string{"n02999"}, found)
	})
	t.Run("missing", func(t *testing.T) {
		_, store, svc := recordedFixture(t)
		index := docs()
		require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build))
		// Too few to be followed: the question brings them in itself.
		recordedNodes(t, store, 200)
		found, used := searched(t, svc, store, index, "text-199")
		require.Equal(t, []string{"n00199"}, found)
		require.Nil(t, used)
		require.Eventually(t, func() bool { literals, _ := lookup(svc.documentOwner(), index.name); return literals != nil }, 20*time.Second, time.Millisecond, "the question has asked for it")
	})
	t.Run("compacted", func(t *testing.T) {
		_, store, svc := recordedFixture(t)
		recordedNodes(t, store, 200)
		index := docs()
		require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build))
		first, _ := lookup(svc.documentOwner(), index.name)
		for round := range 12 {
			set(t, store, round)
			found, _ := searched(t, svc, store, index, word(round, 7))
			require.Equal(t, []string{"n00007"}, found, "round %d", round)
			require.Eventually(t, func() bool {
				literals, untidy := lookup(svc.documentOwner(), index.name)
				return literals != nil && !untidy
			}, 20*time.Second, time.Millisecond)
		}
		last, _ := lookup(svc.documentOwner(), index.name)
		require.NotSame(t, first, last, "the copy was compacted")
		found, used := searched(t, svc, store, index, word(11, 8))
		require.Equal(t, []string{"n00008"}, found)
		require.Same(t, last, used)
	})
}

// countedContext ends after so many looks at it.
type countedContext struct {
	context.Context
	left atomic.Int64
}

func (c *countedContext) Err() error {
	if c.left.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

// Dropping the index and closing the service end the building of the literal index
// wherever it is, as every other part of a preparation. Nothing half built is left.
func TestFulltextLiteralIndexEndsWithItsContext(t *testing.T) {
	view := &fulltextDocumentView{prepared: true}
	view.resetDocuments(0, true)
	for i := range 1000 {
		require.NoError(t, view.replace(t.Context(), fmt.Sprint(i), &FulltextDocument{Text: fmt.Sprint("text ", i)}))
	}
	for _, looks := range []int64{0, 1, 500, 1500} {
		ctx := &countedContext{Context: t.Context()}
		ctx.left.Store(looks)
		require.ErrorIs(t, view.tidy(ctx), context.Canceled, "after %d", looks)
		require.Nil(t, view.literals)
		require.True(t, view.untidy())
		index, err := view.literalIndex(t.Context())
		require.NoError(t, err)
		require.Nil(t, index, "a question does not build it")
	}
	require.NoError(t, view.tidy(t.Context()))
	require.NotNil(t, view.literals)
	require.False(t, view.untidy())
}

// A question brings changes into the copy, too few for the service to have come by itself,
// and its client gives up: while the changes go in, or while the answer is made. What the
// copy needs then does not wait for a question that succeeds, nor for another write, and
// its memory is accounted for.
func TestFulltextRecordedGivenUpQuestionLeavesNothingUndone(t *testing.T) {
	for _, during := range []string{"the changes", "the answer"} {
		t.Run(during, func(t *testing.T) {
			_, store, svc := recordedFixture(t)
			index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
			require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build))
			recordedNodes(t, store, 500)
			owner := svc.documentOwner()
			require.Zero(t, index.built.Load(), "too few to be followed")
			ctx, giveUp := context.WithCancel(t.Context())
			defer giveUp()
			if during == "the changes" {
				stop := func() {
					if index.built.Load() == 300 {
						giveUp()
					}
				}
				index.onBuild.Store(&stop)
			}
			err := svc.ReadFulltextDocuments(ctx, store, index.scope(false), index.build, func(ctx context.Context, d FulltextDocuments) error {
				giveUp()
				return ctx.Err()
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Eventually(t, func() bool { literals, _ := lookup(owner, index.name); return literals != nil }, 10*time.Second, time.Millisecond, "nobody asks or writes any more")
			found, _ := searched(t, svc, store, index, "text-499")
			require.Equal(t, []string{"n00499"}, found)
			require.EqualValues(t, 1, generationOf(svc, index.name))
		})
	}
	t.Run("memory", func(t *testing.T) {
		_, store, svc := recordedFixture(t)
		index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
		require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build))
		withoutFollowing(svc)
		recordedNodes(t, store, 500)
		failed := errors.New("the answer is not wanted any more")
		require.ErrorIs(t, svc.ReadFulltextDocuments(t.Context(), store, index.scope(false), index.build, func(context.Context, FulltextDocuments) error { return failed }), failed)
		status := svc.FulltextRetention()
		require.Len(t, status, 1)
		require.Equal(t, 500, status[0].Documents)
	})
}

// The service stops, or the index goes, while a copy in use is tidied: whoever still
// reads that copy finds all its documents, at whatever point the work ended.
func TestFulltextRecordedTidyingEndsWithoutALoss(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 1000)
	withoutFollowing(svc)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build))
	owner := svc.documentOwner()
	for _, literals := range []bool{true, false} {
		for _, looks := range []int64{0, 1, 2, 500, 999, 1000, 1001, 1500, 3000, 4500} {
			step := fmt.Sprintf("literals=%v, ended after %d", literals, looks)
			projection := copyOf(owner, index.name)
			projection.lease <- struct{}{}
			view := projection.view
			if view.retiredWeight = 1 << 40; !literals {
				view.literals = nil
			}
			before := view.literals
			ctx := &countedContext{Context: t.Context()}
			ctx.left.Store(looks)
			require.ErrorIs(t, view.tidy(ctx), context.Canceled, step)
			after, untidy := view.literals, view.untidy()
			<-projection.lease
			got, err := checkedRead(t.Context(), svc, store, index, true)
			require.NoError(t, err, step)
			require.Len(t, got, 1000, step)
			found, _ := searched(t, svc, store, index, "text-999")
			require.Equal(t, []string{"n00999"}, found, step)
			require.Same(t, before, after, step)
			require.True(t, untidy, step)
		}
	}
	projection := copyOf(owner, index.name)
	projection.lease <- struct{}{}
	require.NoError(t, projection.view.tidy(t.Context()))
	require.False(t, projection.view.untidy())
	<-projection.lease
	got, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 1000)
	require.EqualValues(t, 1, generationOf(svc, index.name))
}

// A write that leaves the indexed text alone leaves the corpus and what is derived
// from it alone.
func TestFulltextRecordedUnchangedTextLeavesTheCorpusAlone(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 200)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	var kept struct {
		literals    *fulltextLiteralIndex
		document    *FulltextDocument
		frequencies int
	}
	ask := func() (view *fulltextDocumentView) {
		require.NoError(t, svc.ReadFulltextDocuments(t.Context(), store, index.scope(true), index.build, func(ctx context.Context, d FulltextDocuments) error {
			view = d.view
			kept.frequencies = len(view.frequencies)
			_, err := d.BodyDocumentFrequencies(ctx, []string{"text-7"})
			return err
		}))
		return view
	}
	set := func(property string, value any) {
		node, err := store.GetNode(t.Context(), "n00007")
		require.NoError(t, err)
		node.Properties[property] = value
		require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
	}
	view := ask()
	kept.literals, kept.document = view.literals, view.documents["n00007"]
	require.NotNil(t, kept.literals)
	set("unindexed", int64(8))
	require.Same(t, view, ask())
	require.Same(t, kept.literals, view.literals)
	require.Same(t, kept.document, view.documents["n00007"])
	require.Equal(t, 1, kept.frequencies, "the counted words are still those of the corpus")
	set("text", "text-other")
	ask()
	require.NotSame(t, kept.document, view.documents["n00007"])
	require.Zero(t, kept.frequencies)
}

// Nobody asks for a long time while more is written than the record of changes
// would hold: the service follows by itself, and the next question finds little left.
func TestFulltextRecordedServiceFollowsWithoutAQuestion(t *testing.T) {
	base, store, svc := recordedFixture(t)
	recordedNodes(t, store, 200)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	_, err := checkedRead(t.Context(), svc, store, index, false)
	require.NoError(t, err)
	owner := svc.documentOwner()
	idle := func() bool {
		owner.changes.Lock()
		defer owner.changes.Unlock()
		projection := owner.registrations[index.name].projection
		return !projection.behindLocked() && !projection.following && projection.preparing == nil
	}
	waiting := func() int {
		owner.changes.Lock()
		defer owner.changes.Unlock()
		pending, covered := owner.registrations[index.name].projection.record.Pending()
		require.True(t, covered)
		return pending
	}
	const batch, batches = 1500, 10
	for round := range batches {
		nodes := make([]*storage.Node, batch)
		for i := range nodes {
			nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("late-%02d-%04d", round, i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": "late"}}
		}
		require.NoError(t, store.BulkCreateNodes(t.Context(), nodes))
		require.Eventually(t, idle, 20*time.Second, 5*time.Millisecond, "the service follows what was written")
	}
	require.LessOrEqual(t, waiting(), fulltextFollowFrom, "what is left to the question")
	got, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 200+batch*batches)
	// Documents that go concern the corpus by what they were: nodes that lose the
	// label, and nodes that are deleted.
	for _, gone := range []func(tx *storage.BadgerTransaction, id storage.NodeID) error{
		func(tx *storage.BadgerTransaction, id storage.NodeID) error {
			return tx.UpdateGraphNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: id, Labels: []string{"Other"}, Properties: map[string]any{"text": "late"}}})
		},
		func(tx *storage.BadgerTransaction, id storage.NodeID) error {
			return tx.DeleteGraphNode(t.Context(), id, storage.CascadeEdges)
		},
	} {
		tx, err := base.BeginTransaction(t.Context(), storage.OrdinaryBegin)
		require.NoError(t, err)
		for id := range got {
			if strings.HasPrefix(id, "late-") {
				require.NoError(t, gone(tx, storage.NodeID("main:"+id)))
				if delete(got, id); len(got)%3000 == 200 {
					break
				}
			}
		}
		require.NoError(t, tx.Commit())
		require.Eventually(t, func() bool { return waiting() == 0 && idle() }, 20*time.Second, 5*time.Millisecond, "the service follows what went")
	}
	left, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Equal(t, got, left)
	require.EqualValues(t, 1, generationOf(svc, index.name), "nothing was prepared again")
}

// A record of changes that lost its beginning is not one without changes. The service
// prepares the corpus anew without a question, without another write and without an
// event, and so it does when the database was emptied.
func TestFulltextRecordedLostCorpusComesBackByItself(t *testing.T) {
	for _, reason := range []string{"a commit too large for the record", "emptied"} {
		t.Run(reason, func(t *testing.T) {
			_, store, svc := recordedFixture(t)
			recordedNodes(t, store, 200)
			index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
			_, err := checkedRead(t.Context(), svc, store, index, false)
			require.NoError(t, err)
			for generation := uint64(2); generation < 5; generation++ {
				if reason == "emptied" {
					svc.documentOwner().observeReset()
				} else {
					require.NoError(t, storage.LosePublishedChangesForTesting(store))
				}
				require.Eventually(t, func() bool { return generationOf(svc, index.name) == generation }, 10*time.Second, time.Millisecond)
			}
			// One that is lost while the service catches up with it is noticed too.
			lose := sync.OnceFunc(func() {
				if err := storage.LosePublishedChangesForTesting(store); err != nil {
					t.Error(err)
				}
			})
			index.onBuild.Store(&lose)
			nodes := make([]*storage.Node, 2*fulltextFollowFrom)
			for i := range nodes {
				nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprint("late", i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": "late"}}
			}
			require.NoError(t, store.BulkCreateNodes(t.Context(), nodes))
			require.Eventually(t, func() bool { return generationOf(svc, index.name) == 5 }, 20*time.Second, time.Millisecond)
			index.onBuild.Store(nil)
			index.built.Store(0)
			got, err := checkedRead(t.Context(), svc, store, index, true)
			require.NoError(t, err)
			require.Len(t, got, 200+2*fulltextFollowFrom)
			require.Zero(t, index.built.Load(), "the question finds the corpus")
			// What is not declared any more is not prepared anew.
			index.drop()
			require.NoError(t, storage.LosePublishedChangesForTesting(store))
			nothingHeld(t, store)
			require.Zero(t, index.built.Load())
		})
	}
}

// A statement or the start of a server has read what is declared, an index goes, and
// only then its preparation begins: it makes no copy, for that index was not one any
// more when it asked.
func TestFulltextRecordedPreparationBeginsAfterTheDrop(t *testing.T) {
	for _, told := range []bool{true, false} {
		for _, prepared := range []bool{true, false} {
			t.Run(fmt.Sprintf("told=%v prepared=%v", told, prepared), func(t *testing.T) {
				_, store, svc := recordedFixture(t)
				recordedNodes(t, store, 200)
				index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
				scope := index.scope(false)
				svc.ExpectFulltextDocuments(scope)
				if prepared {
					require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), scope, index.build))
				}
				index.drop()
				if told {
					svc.ExpectFulltextDocuments()
				}
				index.built.Store(0)
				svc.ExpectFulltextDocuments(scope)
				require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), scope, index.build))
				require.Zero(t, index.built.Load())
				owner := svc.documentOwner()
				owner.changes.Lock()
				require.Empty(t, owner.registrations)
				owner.changes.Unlock()
				nothingHeld(t, store)
				ready, _ := svc.FulltextDocumentsReady(scope)
				require.True(t, ready)
			})
		}
	}
}

// An index is not ready only while its first corpus is prepared, or is about to be. It
// is ready again at once when that ends without a corpus, because memory is short, and
// it stays ready when a corpus that was there is lost and read anew.
func TestFulltextRecordedReadyButForTheFirstPreparation(t *testing.T) {
	memorypressure.WithoutRuntimePressure(t)
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 200)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	ready := func() bool { ready, _ := svc.FulltextDocumentsReady(index.scope(false)); return ready }
	prepare := func() <-chan error {
		done := make(chan error, 1)
		go func() { done <- svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build) }()
		return done
	}
	require.True(t, ready(), "nobody prepares it")
	svc.ExpectFulltextDocuments(index.scope(false))
	require.False(t, ready(), "the service is about to")
	entered, release := stopInPreparation(index)
	t.Cleanup(release)
	prepared := prepare()
	reached(t, entered)
	require.False(t, ready())
	// Memory runs short in the middle of it: the work is given up.
	owner := svc.documentOwner()
	giveUpUnused(svc)
	release()
	require.NoError(t, <-prepared)
	require.True(t, ready(), "searches answer from storage")
	// It is prepared once, and lost: that does not show any more.
	index.onBuild.Store(nil)
	_, err := checkedRead(t.Context(), svc, store, index, false)
	require.NoError(t, err)
	require.True(t, ready())
	giveUpUnused(svc)
	svc.ExpectFulltextDocuments(index.scope(false))
	require.True(t, ready())
	entered, release = stopInPreparation(index)
	t.Cleanup(release)
	asked := make(chan error, 1)
	go func() { _, err := checkedRead(t.Context(), svc, store, index, false); asked <- err }()
	<-entered
	require.True(t, ready(), "it is read anew, and a search waits for its right answer")
	release()
	require.NoError(t, <-asked)
	// Memory stays short from the start on: nothing is prepared, and nobody waits.
	next := &recordedIndex{name: index.name, labels: index.labels, properties: index.properties}
	index.next.Store(next)
	index = next
	owner.cache.Close()
	svc.ExpectFulltextDocuments(index.scope(false))
	require.False(t, ready())
	require.NoError(t, <-prepare())
	require.True(t, ready())
}

// Several indexes are expected, and somebody gives up waiting for the one the service has
// not come to: it is still expected. A first preparation that is released for want of
// memory is not waited for any more, however long its end takes.
func TestFulltextRecordedExpectedUntilItIsSettled(t *testing.T) {
	memorypressure.WithoutRuntimePressure(t)
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 200)
	first := &recordedIndex{name: "nodes:first", labels: []string{"Doc"}, properties: []string{"text"}}
	second := &recordedIndex{name: "nodes:second", labels: []string{"Doc"}, properties: []string{"text"}}
	ready := func(index *recordedIndex) bool {
		ready, _ := svc.FulltextDocumentsReady(index.scope(false))
		return ready
	}
	svc.ExpectFulltextDocuments(first.scope(false), second.scope(false))
	entered, release := stopInPreparation(first)
	t.Cleanup(release)
	prepared := make(chan error, 1)
	go func() { prepared <- svc.PrepareFulltextDocuments(t.Context(), first.scope(false), first.build) }()
	reached(t, entered)
	secondEntered, secondRelease := stopInPreparation(second)
	t.Cleanup(secondRelease)
	ctx, giveUp := context.WithCancel(t.Context())
	waited := make(chan error, 1)
	go func() { waited <- svc.PrepareFulltextDocuments(ctx, second.scope(false), second.build) }()
	reached(t, secondEntered)
	giveUp()
	require.ErrorIs(t, <-waited, context.Canceled)
	require.False(t, ready(second), "the service goes on with it")
	require.False(t, ready(first))
	states, answers := svc.FulltextStateRevision(), svc.IndexRevision()
	giveUpUnused(svc)
	require.Greater(t, svc.FulltextStateRevision(), states, "a list of indexes that was kept ends")
	require.Equal(t, answers, svc.IndexRevision(), "no search has another answer for it")
	require.True(t, ready(first), "its reading has not come back, and is of no use")
	require.True(t, ready(second))
	release()
	secondRelease()
	require.NoError(t, <-prepared)
	nothingHeld(t, store)
}

// A first preparation that fails tells whoever waits for it. Nothing prepares the index
// then, so it is shown as ready: a search answers from storage or meets the same
// failure, and the next one has it prepared again.
func TestFulltextRecordedPreparationFails(t *testing.T) {
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	store := &failingStore{NamespacedEngine: storage.NewNamespacedEngine(base, "main")}
	recordedNodes(t, store, 100)
	svc := NewService(store, DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	svc.ExpectFulltextDocuments(index.scope(false))
	store.fails.Store(true)
	require.ErrorIs(t, svc.PrepareFulltextDocuments(t.Context(), index.scope(false), index.build), errStoreFails)
	ready, _ := svc.FulltextDocumentsReady(index.scope(false))
	require.True(t, ready)
	nothingHeld(t, store)
	store.fails.Store(false)
	got, err := checkedRead(t.Context(), svc, store, index, true)
	require.NoError(t, err)
	require.Len(t, got, 100)
	require.EqualValues(t, 1, generationOf(svc, index.name))
}

var errStoreFails = errors.New("the store fails")

// failingStore fails the scans of its snapshots while it is told to.
type failingStore struct {
	*storage.NamespacedEngine
	fails atomic.Bool
}

func (s *failingStore) GetInnerEngine() storage.Engine { return s.NamespacedEngine }
func (s *failingStore) PreservesEventView()            {}

func (s *failingStore) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := s.NamespacedEngine.OpenReadSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &failingSnapshot{PublishedEntitySnapshot: view.(storage.PublishedEntitySnapshot), store: s}, nil
}

type failingSnapshot struct {
	storage.PublishedEntitySnapshot
	store *failingStore
}

func (s *failingSnapshot) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if s.store.fails.Load() {
		return errStoreFails
	}
	return s.PublishedEntitySnapshot.StreamNodesWithOptions(ctx, opts, visit)
}

// What is told of an index, its copy, and all that works for it belong to one
// declaration. When that is gone they are, whoever still asks for it, whether or not the
// service is told, and also if the next declaration has the same name and definition.
func TestFulltextRecordedLifeOfADeclaration(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		told, anew bool
	}{{"dropped", true, false}, {"dropped untold", false, false}, {"declared anew", true, true}, {"declared anew untold", false, true}} {
		t.Run(scenario.name, func(t *testing.T) {
			_, store, svc := recordedFixture(t)
			recordedNodes(t, store, 200)
			old := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
			anew := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
			_, err := checkedRead(t.Context(), svc, store, old, false)
			require.NoError(t, err)
			owner := svc.documentOwner()
			ready := func(index *recordedIndex) bool {
				ready, _ := svc.FulltextDocumentsReady(index.scope(false))
				return ready
			}
			require.True(t, ready(old))
			write := func(name string) {
				nodes := make([]*storage.Node, 2*fulltextFollowFrom)
				for i := range nodes {
					nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprint(name, i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": name}}
				}
				require.NoError(t, store.BulkCreateNodes(t.Context(), nodes))
			}
			// The service follows the writes, and is in the middle of it.
			following, release := stopInPreparation(old)
			t.Cleanup(release)
			write("first")
			<-following
			copied := copyOf(owner, old.name)
			if scenario.anew {
				old.next.Store(anew)
			} else {
				old.drop()
			}
			if scenario.told && scenario.anew {
				svc.ExpectFulltextDocuments(anew.scope(false))
				require.False(t, ready(anew), "its own copy is not there yet")
			} else if scenario.told {
				svc.ExpectFulltextDocuments()
			}
			release()
			require.Eventually(t, func() bool {
				owner.changes.Lock()
				defer owner.changes.Unlock()
				return !copied.following
			}, 10*time.Second, time.Millisecond)
			if scenario.told {
				require.Less(t, old.built.Load(), int64(200+10), "the round under way ends too")
			}
			nothingHeld(t, store)
			require.Nil(t, copyOf(owner, old.name))
			// Nothing follows any more. Whoever still has the old declaration is told to look
			// the index up again, reads nothing and leaves nothing behind. A view that has its
			// own schema, as a transaction has, is never asked here: it reads for itself.
			old.onBuild.Store(nil)
			old.built.Store(0)
			write("second")
			require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), old.scope(false), old.build))
			require.Zero(t, old.built.Load())
			require.ErrorIs(t, svc.ReadFulltextDocuments(t.Context(), store, old.scope(false), old.build, func(context.Context, FulltextDocuments) error { return errors.New("answered") }), ErrFulltextIndexChanged)
			require.Zero(t, old.built.Load())
			nothingHeld(t, store)
			if !scenario.anew {
				return
			}
			require.Equal(t, !scenario.told, ready(anew), "the old one's question does not end the waiting for it")
			require.NoError(t, svc.PrepareFulltextDocuments(t.Context(), anew.scope(false), anew.build))
			require.EqualValues(t, 200+4*fulltextFollowFrom, anew.built.Load(), "it is read for itself, although the definition is the same")
			require.True(t, ready(anew))
		})
	}
}
