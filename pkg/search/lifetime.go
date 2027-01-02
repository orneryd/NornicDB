package search

import (
	"context"
	"time"

	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/util"
)

// BeginShutdown closes service admission and signals accepted work. Close owns
// the join and disposal. DB owners signal every service before joining workers
// that may themselves be waiting for a service's cancellation.
func (s *Service) BeginShutdown() {
	if s == nil {
		return
	}
	s.lifetimeWork.BeginStop(s.closeResources)
}

// SignalShutdown closes service admission and cancels accepted work, and releases
// nothing yet: BeginShutdown, BeginShutdownSaving or Close does that. A database
// that stops signals first, so that work waiting for the service returns, and
// decides on the last save when its storage is settled.
func (s *Service) SignalShutdown() {
	if s == nil {
		return
	}
	s.lifetimeWork.CloseAdmission()
	s.lifetimeWork.Cancel()
}

// BeginShutdownSaving is BeginShutdown for a service whose database stops and is
// opened again: once its accepted work has returned, the service saves its
// indexes and only then releases them. A service that is replaced or dropped is
// stopped without it.
func (s *Service) BeginShutdownSaving() {
	if s == nil {
		return
	}
	s.saveAtStop.Store(true)
	s.BeginShutdown()
}

// saveForNextStart is the last save. No reader, writer, build or timer is left.
func (s *Service) saveForNextStart() {
	s.persistRunMu.Lock()
	s.population.closing = true
	s.persistRunMu.Unlock()
	// Admission and in-flight work have ended. Complete the final save
	// before disposing the service even though its work context is canceled.
	s.persistIndexesToDisk(context.WithoutCancel(s.lifecycleCtx))
	s.persistRunMu.Lock()
	s.population.closing = false
	s.persistRunMu.Unlock()
}

// LifetimeContext is immutable and is canceled by BeginShutdown/Close.
func (s *Service) LifetimeContext() context.Context { return s.lifecycleCtx }

// beginRead keeps a synchronous native/provider operation in the same service
// owner as its producers. State locks protect publication only; Close signals
// this context and joins the ticket before disposing native resources.
func (s *Service) beginRead(ctx context.Context) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if s == nil {
		return nil, nil, context.Canceled
	}
	ctx, release, accepted := s.lifetimeWork.Acquire(ctx)
	if !accepted {
		return nil, nil, context.Canceled
	}
	request := ctx
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.lifecycleCtx, cancel)
	return &readContext{Context: ctx, request: request, cancel: cancel}, func() { stop(); cancel(); release() }, nil
}

// A statement can observe its caller's cancellation in Err before its lazy
// Done relay runs. WithCancel alone loses that synchronous observation. Poll
// the request at this shared read boundary and close our own Done immediately;
// the derived context still carries service-shutdown cancellation and values.
type readContext struct {
	context.Context
	request context.Context
	cancel  context.CancelFunc
}

func (c *readContext) Err() error {
	if err := c.request.Err(); err != nil {
		c.cancel()
		return err
	}
	return c.Context.Err()
}

func (s *Service) retainBackground() (func(), bool) {
	if s == nil || s.Closed() {
		return func() {}, false
	}
	_, release, accepted := s.lifetimeWork.Acquire(s.lifecycleCtx)
	return release, accepted
}

// RunBackgroundTask enrolls before dispatch. A DB build trampoline uses the
// same service owner even when its caller already holds the DB state lock.
func (s *Service) RunBackgroundTask(fn func()) bool {
	release, accepted := s.retainBackground()
	if !accepted {
		return false
	}
	go func() { defer release(); fn() }()
	return true
}

// AfterFunc retains the real callback, including a callback already running
// when Stop returns false. Origin/provenance decisions remain with its caller.
func (s *Service) AfterFunc(delay time.Duration, fn func()) *lifecycle.OwnedTimer {
	return lifecycle.AfterFuncOwned(s.lifecycleCtx, time.AfterFunc, delay, s.retainBackground, fn)
}

func (s *Service) recordLifetimeOutcome(operation string, err error) {
	// Cancellation caused by this owner's stop is an expected terminal status;
	// a joined real sibling must survive that disposition.
	if s.Closed() && util.ErrorIsOnly(err, context.Canceled) {
		return
	}
	s.lifetimeWork.RecordError(operation, err)
}
