package search

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/stretchr/testify/require"
)

// While memory is short, all questions that come share one reading of the index. One that
// gives up, or whose own time is over, ends its waiting and nothing else.
func TestFulltextOneReadingForAllWhileMemoryIsShort(t *testing.T) {
	_, store, svc := recordedFixture(t)
	const count = 3 * fulltextPreparationStep
	recordedNodes(t, store, count)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	entered, release := stopInPreparation(index)
	t.Cleanup(release)
	ask := func(ctx context.Context) error {
		return svc.ReadFulltextDocuments(ctx, store, index.scope(false), index.build, func(_ context.Context, d FulltextDocuments) error {
			require.Equal(t, count, d.Count())
			return nil
		})
	}
	answers := make(chan error, 8)
	first, leave := context.WithCancel(t.Context())
	left := make(chan error, 1)
	go func() { left <- ask(first) }()
	<-entered
	for range cap(answers) {
		go func() { answers <- ask(t.Context()) }()
	}
	owner := svc.documentOwner()
	users := func() int {
		owner.changes.Lock()
		defer owner.changes.Unlock()
		return owner.registrations[index.name].users
	}
	require.Eventually(t, func() bool { return users() == 9 }, 10*time.Second, time.Millisecond)
	require.False(t, giveUpUnused(svc), "a reading that somebody waits for stays")
	leave()
	require.ErrorIs(t, <-left, context.Canceled)
	short, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, ask(short), context.DeadlineExceeded)
	require.False(t, giveUpUnused(svc))
	release()
	for range cap(answers) {
		require.NoError(t, <-answers)
	}
	require.EqualValues(t, count, index.built.Load(), "one reading")
	require.Zero(t, users())

	// The same while memory is really short: those that come together wait for one reading,
	// and use one copy from then on.
	r := newPolicyReaders(t, 50)
	r.short(true)
	var asking sync.WaitGroup
	for range 4 {
		asking.Go(func() {
			for range 5 {
				if err := r.svc.ReadFulltextDocuments(t.Context(), r.store, r.index.scope(false), r.index.build, func(context.Context, FulltextDocuments) error {
					time.Sleep(2 * time.Millisecond) // the others come meanwhile
					return nil
				}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	asking.Wait()
	require.EqualValues(t, 50, r.index.built.Load(), "one reading, however many ask")
}

// A copy goes only when nobody has used it for longer than it takes to make it, and for
// a second at least. The next question makes it again, for all.
func TestFulltextOnlyAnUnusedCopyGoes(t *testing.T) {
	_, store, svc := recordedFixture(t)
	recordedNodes(t, store, 100)
	index := &recordedIndex{name: "nodes:docs", labels: []string{"Doc"}, properties: []string{"text"}}
	read := func() {
		got, err := checkedRead(t.Context(), svc, store, index, true)
		require.NoError(t, err)
		require.Len(t, got, 100)
	}
	read()
	owner := svc.documentOwner()
	set := func(unused, cost time.Duration) {
		owner.changes.Lock()
		defer owner.changes.Unlock()
		r := owner.registrations[index.name]
		r.usedAt, r.cost = time.Now().Add(-unused), cost
	}
	goes := func(wanted bool) bool { return releases(owner, wanted) }
	require.False(t, goes(false), "it was used just now")
	set(time.Minute, 2*time.Minute)
	require.False(t, goes(false), "it takes longer to make")
	set(time.Minute, time.Second)
	require.NoError(t, svc.ReadFulltextDocuments(t.Context(), store, index.scope(false), index.build, func(context.Context, FulltextDocuments) error {
		set(time.Minute, time.Second)
		require.False(t, goes(false), "it is in use")
		require.False(t, goes(true))
		return nil
	}))
	require.False(t, goes(false), "it was used just now")
	require.EqualValues(t, 1, generationOf(svc, index.name))
	require.True(t, goes(true), "a question needs its room now")
	require.Nil(t, copyOf(owner, index.name))
	read()
	set(time.Minute, time.Second)
	require.True(t, goes(false))
	require.False(t, goes(false), "there is nothing left")
	require.Nil(t, copyOf(owner, index.name))
	nothingHeld(t, store)
	index.built.Store(0)
	read()
	built := index.built.Load()
	read()
	require.Equal(t, built, index.built.Load(), "the copy is there again")
}

// Of several copies that nobody uses at the moment, only the shared one that was used last is
// spared, however short ago the others were used. Every one that is in use stays. A reader
// with limited rights who came later does not take that place.
//
// What goes because nobody asks is reported, and that it is there again, each once. What
// only makes room for the copy of a question is not: with indexes in turn that is each one.
func TestFulltextOnlyTheCopyUsedLastIsSpared(t *testing.T) {
	r := newPolicyReaders(t, 50)
	owner := r.svc.documentOwner()
	var reports []string
	owner.reportTransition = func(status FulltextRetentionStatus, refilled bool) {
		reports = append(reports, fmt.Sprintf("%s %t", status.Index, refilled))
	}
	reported := func(want ...string) {
		t.Helper()
		require.ElementsMatch(t, want, reports)
		reports = nil
	}
	indexes := make([]*recordedIndex, 3)
	for i := range indexes {
		indexes[i] = &recordedIndex{name: fmt.Sprintf("nodes:d%d", i), labels: []string{"Doc"}, properties: []string{"text"}}
	}
	read := func(index *recordedIndex, during func()) {
		t.Helper()
		require.NoError(t, r.svc.ReadFulltextDocuments(t.Context(), r.store, index.scope(false), index.build, func(context.Context, FulltextDocuments) error {
			if during != nil {
				during()
			}
			return nil
		}))
	}
	there := func() (names []string) {
		for _, index := range indexes {
			if copyOf(owner, index.name) != nil {
				names = append(names, index.name)
			}
		}
		return names
	}
	for _, index := range indexes {
		read(index, nil)
	}
	r.keep(1)
	require.Len(t, there(), 3)
	r.short(true)
	require.Equal(t, []string{"nodes:d2"}, there())
	copies, _ := r.kept()
	require.Zero(t, copies)
	r.short(true)
	require.Equal(t, []string{"nodes:d2"}, there(), "it was used just now")
	reported("d0 false", "d1 false")

	r.short(false)
	for _, index := range indexes {
		read(index, nil)
	}
	read(indexes[0], func() {
		read(indexes[1], func() {
			r.short(true)
			require.Equal(t, []string{"nodes:d0", "nodes:d1"}, there(), "both are in use")
		})
	})

	reported("d0 true", "d1 true", "d2 false")

	// While memory is short a copy that a question has made takes the place of the others.
	read(indexes[2], nil)
	require.Equal(t, []string{"nodes:d2"}, there())
	reported("d2 true")
	for range 3 {
		for i, index := range indexes[:2] {
			read(index, nil)
			require.Equal(t, []string{indexes[i].name}, there())
		}
	}
	reported()
	require.True(t, giveUpUnused(r.svc))
	require.False(t, giveUpUnused(r.svc))
	reported("d1 false")
	read(indexes[1], nil)
	read(indexes[1], nil)
	reported("d1 true")
}

// The application's memory is full, and many requests are refused. A copy that is asked all
// the time stays through them if they have no room without it either: the index is read once.
// It goes if a request has its room by that, and not while a question uses it.
func TestFulltextRefusedRequestsCostNoCopyThatIsAsked(t *testing.T) {
	r := newPolicyReaders(t, 50)
	ask := func(read func()) {
		t.Helper()
		require.NoError(t, r.svc.ReadFulltextDocuments(t.Context(), r.store, r.index.scope(false), r.index.build, func(context.Context, FulltextDocuments) error { read(); return nil }))
	}
	refused := func(bytes int64) {
		t.Helper()
		_, err := r.meter.Reserve(bytes)
		require.ErrorIs(t, err, memory.ErrLimitExceeded)
	}
	ask(func() {})
	r.used.Store(100<<20 - 1<<20 - 1) // room for one byte
	require.NoError(t, r.meter.Refresh())
	for range 200 {
		refused(1 << 20)
		ask(func() {})
		time.Sleep(5 * time.Millisecond)
	}
	require.EqualValues(t, 50, r.index.built.Load(), "one reading")
	ask(func() { refused(2) })
	require.NotNil(t, copyOf(r.svc.documentOwner(), r.index.name), "it is in use")
	refused(2)
	require.Nil(t, copyOf(r.svc.documentOwner(), r.index.name), "the request has its room without it")
}

// A copy that is in use gives a request nothing. So the spared copy of another database goes
// if the request has its room by that alone, and stays if it took the one in use as well.
func TestFulltextACopyInUseGivesARequestNothing(t *testing.T) {
	r := newPolicyReaders(t, 50)
	options := DefaultServiceOptions("")
	options.MemoryPolicy = r.meter
	other := NewService(r.store, DefaultVectorDimensions, &options)
	t.Cleanup(func() { require.NoError(t, other.Close()) })
	ask := func(svc *Service, read func()) {
		t.Helper()
		require.NoError(t, svc.ReadFulltextDocuments(t.Context(), r.store, r.index.scope(false), r.index.build, func(context.Context, FulltextDocuments) error { read(); return nil }))
	}
	size := func(svc *Service) int64 {
		t.Helper()
		status := svc.FulltextRetention()
		require.Len(t, status, 1)
		require.Positive(t, status[0].Bytes)
		return status[0].Bytes
	}
	ask(r.svc, func() {})
	r.used.Store(100<<20 - 1<<20 - 1) // room for one byte
	require.NoError(t, r.meter.Refresh())
	ask(r.svc, func() {
		ask(other, func() {})
		for _, request := range []struct {
			bytes int64
			stays bool
		}{{1 + size(other) + size(r.svc), true}, {1 + size(other) + 1, true}, {1 + size(other), false}} {
			_, err := r.meter.Reserve(request.bytes)
			require.ErrorIs(t, err, memory.ErrLimitExceeded, "the next reading of the memory shows what went")
			require.Equal(t, request.stays, copyOf(other.documentOwner(), r.index.name) != nil, "%d bytes", request.bytes)
			require.NotNil(t, copyOf(r.svc.documentOwner(), r.index.name), "it is in use")
		}
	})
}
