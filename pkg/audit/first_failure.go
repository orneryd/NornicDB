package audit

import "sync"

// FirstFailure hands on only the first failure of an operation that can fail
// again for every piece of work as long as its cause lasts, and whose failures
// are counted and reported elsewhere. An owner that kept all of them until its
// shutdown would let a full disk fill the memory. The zero value is ready to use.
type FirstFailure struct{ once sync.Once }

// Record calls record, for example lifecycle.WorkLifetime.RecordError,
// with the first err that is not nil.
func (f *FirstFailure) Record(record func(operation string, err error), operation string, err error) {
	if err != nil {
		f.once.Do(func() { record(operation, err) })
	}
}
