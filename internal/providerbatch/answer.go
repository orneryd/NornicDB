package providerbatch

import (
	"errors"
	"fmt"
	"io"
)

var (
	// ErrNoAnswer reports that an answer broke off.
	ErrNoAnswer = errors.New("the answer broke off")
	// ErrUnreadable reports a whole answer that is not one of the provider, such as a page of a proxy.
	ErrUnreadable = errors.New("the answer can't be read")
)

// ReadAnswer reads the whole body of an answer and has it decoded into value, for every
// provider. Only here is it known which of the two has failed.
func ReadAnswer(body io.Reader, value any, decode func([]byte, any) error) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrNoAnswer, err)
	}
	if err := decode(raw, value); err != nil {
		return fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return nil
}
