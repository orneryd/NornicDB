package memory

import (
	"errors"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// RefusalCode is the Neo4j status of work the application memory limit refuses.
const RefusalCode = "Neo.TransientError.General.MemoryPoolOutOfMemoryError"

// RefusedError marks an error as the refusal of a statement's rows by the
// application memory limit. A journal outcome can contain the limit's error as
// well and is none.
type RefusedError struct{ Cause error }

func (e *RefusedError) Error() string { return e.Cause.Error() }
func (e *RefusedError) Unwrap() error { return e.Cause }

// RefusalMessage is what the client is told when the application memory limit
// refuses its work with err.
func RefusalMessage(err error) localization.Message {
	if errors.Is(err, ErrStaleSample) {
		return localization.ApplicationMemoryUnavailable()
	}
	return localization.ApplicationMemoryPressure()
}
