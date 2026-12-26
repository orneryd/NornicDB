package lifecycle

import "sync/atomic"

// TimerFunc is the function of a timer that its owner can let go of.
//
// Stop does not take a timer out of the runtime's list. The entry stays there,
// with its function and everything that function refers to, until its time comes
// or the runtime tidies the list. An owner whose function refers to something
// large, such as a transaction, arms the timer with Run and calls Release when
// it has stopped the timer for good.
type TimerFunc struct{ fn atomic.Pointer[func()] }

// NewTimerFunc returns the releasable form of fn.
func NewTimerFunc(fn func()) *TimerFunc {
	f := new(TimerFunc)
	f.fn.Store(&fn)
	return f
}

// Run calls the function unless it has been released.
func (f *TimerFunc) Run() {
	if fn := f.fn.Load(); fn != nil {
		(*fn)()
	}
}

// Release lets go of the function. A call of Run in progress is not affected.
func (f *TimerFunc) Release() {
	if f != nil {
		f.fn.Store(nil)
	}
}
