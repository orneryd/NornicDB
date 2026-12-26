package lifecycle

import (
	"context"
	"runtime"
	"testing"
	"time"
	"weak"
)

type heldByTimer struct{ payload [1 << 16]byte }

// The runtime keeps the function of a stopped timer for as long as it likes.
// The test keeps it in the runtime's place.
func TestStoppedOwnedTimerLetsGoOfWhatItsFunctionRefersTo(t *testing.T) {
	var kept func()
	ran := false
	released := 0
	refersTo := func(held *heldByTimer) (func(), weak.Pointer[heldByTimer]) {
		return func() { ran = held.payload[0] == 0 }, weak.Make(held)
	}
	fn, reference := refersTo(new(heldByTimer))
	timer := AfterFuncOwned(context.Background(), func(delay time.Duration, fn func()) *time.Timer {
		kept = fn
		return time.AfterFunc(delay, fn)
	}, time.Hour, func() (func(), bool) { return func() { released++ }, true }, fn)
	runtime.GC()
	if reference.Value() == nil {
		t.Fatal("an armed timer needs what its function refers to")
	}
	if !timer.Stop() || released != 1 {
		t.Fatalf("stop did not settle the timer, released %d times", released)
	}
	runtime.GC()
	if reference.Value() != nil {
		t.Error("the stopped timer still holds what its function refers to")
	}
	kept()
	if ran {
		t.Error("the function ran after the timer was stopped")
	}
	runtime.KeepAlive(timer)
}

func TestTimerFuncRunsUntilItIsReleased(t *testing.T) {
	runs := 0
	fn := NewTimerFunc(func() { runs++ })
	fn.Run()
	fn.Run()
	fn.Release()
	fn.Run()
	if runs != 2 {
		t.Fatalf("ran %d times, want 2", runs)
	}
	(*TimerFunc)(nil).Release()
}
