package multidb

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type contextualDropProbe struct {
	storage.Engine
	entered chan context.Context
	release chan struct{}
}

func (p *contextualDropProbe) GetInnerEngine() storage.Engine { return p.Engine }

func (p *contextualDropProbe) DeleteByPrefixContext(ctx context.Context, prefix string) (int64, int64, error) {
	p.entered <- ctx
	select {
	case <-p.release:
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	}
	return p.Engine.DeleteByPrefix(prefix)
}

// The accepted DROP passes its owner context through the storage adapter,
// even after the request has stopped waiting for completion.
func TestAcceptedDropPassesOwnerContextToPrefixDelete(t *testing.T) {
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	probe := &contextualDropProbe{Engine: base, entered: make(chan context.Context, 1), release: make(chan struct{})}
	manager, err := NewDatabaseManager(t.Context(), probe, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	var once sync.Once
	release := func() { once.Do(func() { close(probe.release) }) }
	t.Cleanup(release)
	require.NoError(t, manager.CreateDatabase(t.Context(), DatabaseCreateRequest{Name: "target"}))
	request, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- manager.DropDatabase(request, "target") }()
	var ownerContext context.Context
	select {
	case ownerContext = <-probe.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("accepted DROP did not reach context-aware prefix deletion")
	}
	cancel()
	requireAcceptedDropOutcome(t, receiveWithin(t, result, "DROP request returning after cancellation"))
	require.NoError(t, ownerContext.Err(), "accepted completion retains its owner lifetime")
	release()
	require.Eventually(t, func() bool { return !manager.Exists("target") }, 5*time.Second, 10*time.Millisecond)
}

// receiveWithin bounds a test wait, so a missing step fails instead of hanging.
func receiveWithin[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen within 10s", what)
	}
	var zero T
	return zero
}

// requireAcceptedDropOutcome accepts a finished DROP (nil) or the accepted
// outcome of one whose request stopped waiting; never a plain rejection.
func requireAcceptedDropOutcome(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	var accepted *storage.AcceptedCommitError
	require.ErrorAs(t, err, &accepted, "a request that stops after acceptance gets the accepted outcome")
	require.NotEqual(t, storage.CommitDiscarded, accepted.State)
}

// Author: NOR-288 lane (Claude), 2026-10-31. Once a DROP's intent is
// accepted, its completion belongs to the DROP owner, not to the request.
// The request is cancelled at each point where it can end after acceptance:
// while the intent settles, during the data purge, while the final catalog
// change waits for the catalog gate, just before that change is submitted,
// and while its outcome is awaited. Each time the caller gets the accepted
// outcome, and the owner still purges the data, removes the record and clears
// the fence, so CREATE of the name succeeds with no further DROP and no
// restart.
func TestDropOwnerFinishesAcceptedDropAtEveryRequestBoundary(t *testing.T) {
	for _, boundary := range []string{"intent-wait", "purge", "catalog-gate", "final-submit", "final-wait"} {
		t.Run(boundary, func(t *testing.T) {
			manager, probe, native, _ := newCatalogDropBarrier(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch boundary {
			case "intent-wait":
				probe.mode, probe.faultAfter, probe.submitted = "accepted-wait", 1, make(chan struct{})
			case "purge", "catalog-gate":
				native.purgeEntered = make(chan int32, 1)
				native.purgePermits = []chan struct{}{make(chan struct{})}
			case "final-submit":
				// The request ends just before the final change is submitted.
				probe.mode, probe.faultAfter, probe.submitted = "accepted-wait", 2, make(chan struct{})
				probe.beforeSubmit = cancel
			case "final-wait":
				probe.mode, probe.faultAfter, probe.submitted = "accepted-wait", 2, make(chan struct{})
			}
			result := make(chan error, 1)
			go func() { result <- manager.DropDatabase(ctx, "target") }()
			switch boundary {
			case "intent-wait":
				receiveWithin(t, probe.submitted, "intent submission")
				// Later catalog transitions (the owner's completion) commit natively.
				probe.mode = ""
				cancel()
				requireAcceptedDropOutcome(t, receiveWithin(t, result, "DROP returning after cancellation"))
				require.NoError(t, storagefault.FinishPreparedReceipt(probe.prepared, probe.receiptOwner, storage.CommitOutcome{State: storage.CommitApplied}))
			case "purge":
				receiveWithin(t, native.purgeEntered, "data purge")
				cancel()
				close(native.purgePermits[0])
				requireAcceptedDropOutcome(t, receiveWithin(t, result, "DROP returning after cancellation"))
			case "catalog-gate":
				receiveWithin(t, native.purgeEntered, "data purge")
				// Hold the catalog gate, so the final change waits for it.
				receiveWithin(t, manager.catalogGate, "catalog gate")
				close(native.purgePermits[0])
				cancel()
				requireAcceptedDropOutcome(t, receiveWithin(t, result, "DROP returning after cancellation"))
				manager.catalogGate <- struct{}{}
			case "final-submit", "final-wait":
				receiveWithin(t, probe.submitted, "final catalog submission")
				if boundary == "final-wait" {
					cancel()
				}
				requireAcceptedDropOutcome(t, receiveWithin(t, result, "DROP returning after cancellation"))
				probe.mode = ""
				require.NoError(t, storagefault.FinishPreparedReceipt(probe.prepared, probe.receiptOwner, storage.CommitOutcome{State: storage.CommitApplied}))
			}
			require.Eventually(t, func() bool {
				_, readErr := native.GetNode(t.Context(), "target:old")
				manager.mu.RLock()
				fenced := manager.pendingDrops["target"]
				manager.mu.RUnlock()
				return !manager.Exists("target") && !fenced && errors.Is(readErr, storage.ErrNotFound)
			}, 10*time.Second, 10*time.Millisecond, "the DROP owner finishes the accepted drop")
			require.NoError(t, manager.CreateDatabase(t.Context(), DatabaseCreateRequest{Name: "target"}))
			view, err := manager.GetStorage("target")
			require.NoError(t, err)
			_, err = view.CreateNode(t.Context(), &storage.Node{ID: "fresh"})
			require.NoError(t, err)
			_, err = view.GetNode(t.Context(), "fresh")
			require.NoError(t, err)
		})
	}
}
