package search

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// policyReaders is a service with a memory meter that a test sets, and readers with
// limited rights that ask one index.
type policyReaders struct {
	t     *testing.T
	svc   *Service
	store storage.Engine
	index *recordedIndex
	used  atomic.Int64
	meter *memory.Policy
}

func newPolicyReaders(t *testing.T, nodes int) *policyReaders {
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	return policyReadersOf(t, base, nodes)
}

// newBufferedReaders has a store with a write-behind buffer, which keeps no record of its
// changes.
func newBufferedReaders(t *testing.T, nodes int) *policyReaders {
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: true, WriteBehindInterval: time.Hour}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	return policyReadersOf(t, base, nodes)
}

func policyReadersOf(t *testing.T, base storage.Engine, nodes int) *policyReaders {
	prior := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prior) })
	r := &policyReaders{t: t, store: storage.NewNamespacedEngine(base, "main"),
		index: &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}}
	recordedNodes(t, r.store, nodes)
	r.meter = memory.NewPolicy(100<<20, 1<<20, time.Hour, func() (memory.Sample, error) { return memory.Sample{Used: r.used.Load()}, nil }, time.Now)
	options := DefaultServiceOptions("")
	options.MemoryPolicy = r.meter
	r.svc = NewService(r.store, DefaultVectorDimensions, &options)
	t.Cleanup(func() { require.NoError(t, r.svc.Close()) })
	r.short(false)
	return r
}

func (r *policyReaders) short(short bool) {
	if r.used.Store(1); short {
		r.used.Store(100 << 20)
	}
	require.NoError(r.t, r.meter.Refresh())
}

func (r *policyReaders) ask(ctx context.Context, user int, read func(context.Context, FulltextDocuments) error) error {
	scope := r.index.scope(true)
	scope.PolicyRequest = &auth.FineGrainedRequest{Fingerprint: fmt.Sprint("user-", user), DatabaseID: func(string) string { return "main" }}
	scope.PolicySource = r.store
	return r.svc.ReadFulltextDocuments(ctx, r.store, scope, r.index.build, read)
}

// kept is how many copies there are for readers with limited rights, and for how many
// questions at the moment.
func (r *policyReaders) kept() (copies, questions int) {
	owner := r.svc.documentOwner()
	owner.changes.Lock()
	defer owner.changes.Unlock()
	for _, registration := range owner.registrations {
		if registration.policy && registration.projection != nil {
			copies++
			questions += registration.users
		}
	}
	return copies, questions
}

func (r *policyReaders) keep(user int) {
	require.NoError(r.t, r.ask(r.t.Context(), user, func(context.Context, FulltextDocuments) error { return nil }))
}

// While memory is short, or would be with one more copy, what nobody uses goes before a copy
// for a reader with limited rights is made, the shared copy too, however short ago it was
// used. No such copy is kept after its question then. With room they are kept.
func TestFulltextUnusedCopiesGoBeforeACopyForLimitedRightsIsMade(t *testing.T) {
	r := newPolicyReaders(t, 50)
	shared := func() *fulltextDocumentProjection { return copyOf(r.svc.documentOwner(), r.index.name) }
	_, err := checkedRead(t.Context(), r.svc, r.store, r.index, false)
	require.NoError(t, err)
	r.keep(1)
	r.index.built.Store(0)
	r.keep(1)
	require.Zero(t, r.index.built.Load(), "with room it is kept")
	require.NotNil(t, shared())
	for pass, used := range []int64{100 << 20, 100<<20 - 1<<20 - 100} { // no room, and less than a copy takes
		r.short(false)
		_, err := checkedRead(t.Context(), r.svc, r.store, r.index, false)
		require.NoError(t, err)
		r.keep(1)
		r.used.Store(used)
		require.NoError(t, r.meter.Refresh())
		require.NotNil(t, shared(), "it was used just now")
		require.NoError(t, r.ask(t.Context(), 2+pass, func(_ context.Context, d FulltextDocuments) error { // who has no copy yet
			require.True(t, d.view.temporary())
			require.Nil(t, shared())
			copies, questions := r.kept()
			require.Equal(t, []int{0, 0}, []int{copies, questions}, "it reads for itself, and nobody else knows its rows")
			return nil
		}))
	}
	// One that was made with room ends with its question if memory ran short meanwhile.
	r.short(false)
	require.NoError(t, r.ask(t.Context(), 1, func(_ context.Context, d FulltextDocuments) error {
		require.False(t, d.view.temporary())
		r.short(true)
		return nil
	}))
	copies, _ := r.kept()
	require.Zero(t, copies)
}

// Without room a reader with limited rights has the same rows in the same order as with room,
// also when two of its questions come at the same time: neither waits for the other. Nothing
// is left of them, whether memory is short or there is only too little for a copy.
func TestFulltextWithoutRoomTheAnswerIsTheSame(t *testing.T) {
	r := newPolicyReaders(t, 50)
	ask := func(together func()) (rows []string, err error) {
		err = r.ask(t.Context(), 1, func(ctx context.Context, d FulltextDocuments) error {
			together()
			return d.Each(ctx, func(id string, document *FulltextDocument) error {
				rows = append(rows, id+" "+document.Text)
				return nil
			})
		})
		return rows, err
	}
	want, err := ask(func() {})
	require.NoError(t, err)
	require.Len(t, want, 50)
	for name, used := range map[string]int64{"memory is short": 100 << 20, "too little for a copy": 100<<20 - 1<<20 - 100} {
		for _, questions := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, %d at a time", name, questions), func(t *testing.T) {
				r.short(false)
				r.keep(1) // tells the size
				r.used.Store(used)
				require.NoError(t, r.meter.Refresh())
				owner := r.svc.documentOwner()
				owner.release(memory.Budget{}, true)
				here, all := make(chan struct{}, questions), make(chan struct{})
				type answer struct {
					rows []string
					err  error
				}
				answers := make(chan answer, questions)
				for range questions {
					go func() {
						rows, err := ask(func() { here <- struct{}{}; <-all })
						answers <- answer{rows, err}
					}()
				}
				release := sync.OnceFunc(func() { close(all) })
				t.Cleanup(release)
				for range questions {
					select {
					case <-here:
					case got := <-answers:
						t.Fatalf("a question was not answered from any rows: %v", got.err)
					case <-time.After(30 * time.Second):
						t.Fatal("one waits for the other")
					}
				}
				release()
				for range questions {
					got := reached(t, answers)
					require.NoError(t, got.err)
					require.Equal(t, want, got.rows)
				}
				owner.changes.Lock()
				defer owner.changes.Unlock()
				for _, left := range owner.registrations {
					require.False(t, left.policy, "nothing is left of it")
				}
			})
		}
	}
}

// How large a full copy of an index gets is known for as long as the index is declared, also
// when no copy is there any more, and from copies for limited rights alone. While there is no
// room for that, each question reads for itself. A reader who sees less never makes the size
// smaller. The shared copy does, and with room a full copy is made and kept.
func TestFulltextASizeIsKnownFromAnyCopyOfTheIndex(t *testing.T) {
	r := newPolicyReaders(t, 200)
	owner := r.svc.documentOwner()
	size := func() (bytes int64) {
		owner.changes.Lock()
		defer owner.changes.Unlock()
		require.LessOrEqual(t, len(owner.sizes), 1)
		for _, size := range owner.sizes {
			bytes = size.bytes
		}
		return bytes
	}
	room := func(bytes int64) {
		t.Helper()
		r.used.Store(100<<20 - 1<<20 - bytes)
		require.NoError(t, r.meter.Refresh())
	}
	ask := func(user int, temporary bool) {
		t.Helper()
		require.NoError(t, r.ask(t.Context(), user, func(_ context.Context, d FulltextDocuments) error {
			require.Equal(t, temporary, d.view.temporary())
			copies, questions := r.kept()
			want := []int{1, 1}
			if temporary {
				want = []int{0, 0}
			}
			require.Equal(t, want, []int{copies, questions}, "only the one that is asked, if there is room")
			return nil
		}))
	}
	ask(1, false)
	full := size()
	require.Positive(t, full)
	for user := range 6 { // the first of them makes the copy above go
		room(full - 1)
		ask(2+user, true)
		require.Equal(t, full, size())
	}
	room(50 << 20)
	scope := r.index.scope(true)
	scope.PolicyRequest = &auth.FineGrainedRequest{Fingerprint: "sees little", DatabaseID: func(string) string { return "main" }}
	scope.PolicySource = r.store
	require.NoError(t, r.svc.ReadFulltextDocuments(t.Context(), r.store, scope, func(node *storage.Node, edge *storage.Edge) *FulltextDocument {
		if node.ID != "n00000" {
			return nil
		}
		return r.index.document(node, edge)
	}, func(_ context.Context, d FulltextDocuments) error { require.Equal(t, 1, d.Count()); return nil }))
	require.Equal(t, full, size(), "a reader who sees less does not tell the size")
	room(full - 1)
	ask(2, true)

	nodes := make([]*storage.Node, 400)
	for i := range nodes {
		nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprint("more", i)), Labels: []string{"Doc"}, Properties: map[string]any{"text": "more"}}
	}
	require.NoError(t, r.store.BulkCreateNodes(t.Context(), nodes))
	room(50 << 20)
	ask(2, false)
	grown := size()
	require.Greater(t, grown, 2*full, "a full copy shows that the index has grown")
	copies, _ := r.kept()
	require.Equal(t, 1, copies, "with room it is kept")
	r.short(true)

	for _, node := range nodes {
		require.NoError(t, r.store.DeleteNode(t.Context(), node.ID))
	}
	_, err := checkedRead(t.Context(), r.svc, r.store, r.index, false)
	require.NoError(t, err)
	require.Less(t, size(), grown, "the shared copy tells that it is smaller")
	r.index.drop()
	endUndeclared(r.svc)
	require.Empty(t, owner.sizes, "it ends with the index")
}

// What is known of an index ends with the service, whether the index needs a declaration or not.
func TestFulltextASizeEndsWithTheService(t *testing.T) {
	for _, declared := range []bool{false, true} {
		r := newPolicyReaders(t, 20)
		scope := r.index.scope(false)
		if !declared {
			scope.Declaration, scope.Declared = nil, nil
		}
		require.NoError(t, r.svc.ReadFulltextDocuments(t.Context(), r.store, scope, r.index.build, func(context.Context, FulltextDocuments) error { return nil }))
		owner := r.svc.documentOwner()
		require.Len(t, owner.sizes, 1)
		require.NoError(t, r.svc.Close())
		require.Empty(t, owner.sizes, "declared %t", declared)
		require.Empty(t, owner.registrations)
	}
}

// The index is dropped before a question comes to the service, or at the moment when another
// copy makes room, before this one is made. The question is asked again, whoever asks, and
// whether its copy can be kept or not.
func TestFulltextAnIndexThatGoesWhileRoomIsMade(t *testing.T) {
	for name, question := range map[string]struct{ buffered, limited, kept bool }{
		"shared": {}, "shared, buffered writes": {buffered: true},
		"limited rights": {limited: true, kept: true}, "limited rights, for this question alone": {limited: true},
	} {
		for _, before := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, before it comes %t", name, before), func(t *testing.T) {
				r := newPolicyReaders(t, 50)
				if question.buffered {
					r = newBufferedReaders(t, 50)
				}
				r.short(true)
				gone := before
				if before {
					r.index.drop()
				}
				other := memory.RegisterRetainedCache(r.meter, func(_ memory.Budget, wanted bool) (int64, int64) {
					if wanted {
						r.index.drop()
						gone = true
					}
					return 0, 0
				})
				defer other.Close()
				scope := r.index.scope(!question.buffered)
				if question.limited {
					scope.PolicySource = r.store
					scope.PolicyRequest = &auth.FineGrainedRequest{DatabaseID: func(string) string { return "main" }}
					if question.kept {
						scope.PolicyRequest.Fingerprint = "user"
					}
				}
				err := r.svc.ReadFulltextDocuments(t.Context(), r.store, scope, r.index.build, func(context.Context, FulltextDocuments) error { return errors.New("answered") })
				require.True(t, gone)
				require.ErrorIs(t, err, ErrFulltextIndexChanged)
				require.Zero(t, r.index.built.Load(), "nothing is read with the old definition")
				require.Nil(t, copyOf(r.svc.documentOwner(), r.index.name))
				copies, _ := r.kept()
				require.Zero(t, copies)
			})
		}
	}
}

// An index is dropped or declared anew while a question of a reader with limited rights
// waits for the copy that another one of the same reader makes: it is asked again, and never
// answered with the old definition.
func TestFulltextReaderWithLimitedRightsWaitsWhileItsIndexGoes(t *testing.T) {
	for name, act := range map[string]func(*recordedIndex){
		"dropped":       func(index *recordedIndex) { index.drop() },
		"declared anew": func(index *recordedIndex) { index.next.Store(&recordedIndex{name: index.name}) },
	} {
		t.Run(name, func(t *testing.T) {
			r := newPolicyReaders(t, 50)
			entered, held, first, second := make(chan struct{}), make(chan struct{}), make(chan error, 1), make(chan error, 1)
			release := sync.OnceFunc(func() { close(held) })
			t.Cleanup(release)
			go func() {
				first <- r.ask(t.Context(), 1, func(context.Context, FulltextDocuments) error { close(entered); <-held; return nil })
			}()
			reached(t, entered)
			go func() {
				second <- r.ask(t.Context(), 1, func(context.Context, FulltextDocuments) error { return errors.New("answered") })
			}()
			require.Eventually(t, func() bool { _, questions := r.kept(); return questions == 2 }, 10*time.Second, time.Millisecond)
			act(r.index)
			release()
			require.NoError(t, reached(t, first))
			require.ErrorIs(t, reached(t, second), ErrFulltextIndexChanged)
			require.EqualValues(t, 50, r.index.built.Load(), "nothing was read for it")
		})
	}
}

// Beyond four, the copy that was used longest ago goes, and never one that is in use.
func TestFulltextCopiesForLimitedRightsAreFewAndStayWhileInUse(t *testing.T) {
	r := newPolicyReaders(t, 20)
	const readers = 6
	together, answers := make(chan struct{}), make(chan error, readers)
	release := sync.OnceFunc(func() { close(together) })
	t.Cleanup(release)
	var reading sync.WaitGroup
	reading.Add(readers)
	for user := range readers {
		go func() {
			answers <- r.ask(t.Context(), user, func(context.Context, FulltextDocuments) error { reading.Done(); <-together; return nil })
		}()
	}
	reading.Wait()
	r.keep(7)
	copies, _ := r.kept()
	require.Equal(t, readers, copies, "only the one that nobody uses went")
	release()
	for range readers {
		require.NoError(t, reached(t, answers))
	}
	copies, _ = r.kept()
	require.Equal(t, fulltextPolicyViewLimit, copies)
}

// The copy that was used longest ago goes before the next one is made, not after it: idle ones
// never stand beside one that is being made beyond the limit. None that is in use goes for it,
// and when the questions are done four are left.
func TestFulltextCopiesForLimitedRightsGoBeforeTheNextIsMade(t *testing.T) {
	for _, inUse := range []int{0, 1, fulltextPolicyViewLimit} {
		t.Run(fmt.Sprint(inUse, " in use"), func(t *testing.T) {
			r := newPolicyReaders(t, 20)
			held, answers, reading := make(chan struct{}), make(chan error, inUse), sync.WaitGroup{}
			release := sync.OnceFunc(func() { close(held) })
			t.Cleanup(release)
			for user := range fulltextPolicyViewLimit {
				if user < fulltextPolicyViewLimit-inUse {
					r.keep(user)
					continue
				}
				reading.Add(1)
				go func() {
					answers <- r.ask(t.Context(), user, func(context.Context, FulltextDocuments) error { reading.Done(); <-held; return nil })
				}()
			}
			reading.Wait()
			copies, _ := r.kept()
			require.Equal(t, fulltextPolicyViewLimit, copies)
			var most, asking int
			look := func() { copies, questions := r.kept(); most, asking = max(most, copies), max(asking, questions) }
			r.index.onBuild.Store(&look)
			r.keep(fulltextPolicyViewLimit)
			r.index.onBuild.Store(nil)
			require.Equal(t, max(fulltextPolicyViewLimit, inUse+1), most, "while the next one is made")
			require.Equal(t, inUse+1, asking, "none that is in use went")
			release()
			for range inUse {
				require.NoError(t, reached(t, answers))
			}
			copies, _ = r.kept()
			require.Equal(t, fulltextPolicyViewLimit, copies)
		})
	}
}

// The rows of a reader with limited rights are read by their IDs, also when its copy was
// made for this question: the nodes of all documents are not kept beside the copy.
func TestFulltextCopyForLimitedRightsKeepsNoNodes(t *testing.T) {
	r := newPolicyReaders(t, 50)
	for range 2 {
		require.NoError(t, r.ask(t.Context(), 1, func(ctx context.Context, d FulltextDocuments) error {
			require.Empty(t, d.view.images)
			for id, document := range d.view.documents {
				node, _, err := d.Entity(ctx, id, document)
				require.NoError(t, err)
				require.Equal(t, document.Text, r.index.document(node, nil).Text)
			}
			return nil
		}))
	}
	require.EqualValues(t, 50, r.index.built.Load())
}
