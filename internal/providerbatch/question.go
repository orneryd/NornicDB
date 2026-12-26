package providerbatch

import (
	"context"
	"errors"
)

// ErrNotSent reports a request that has not left, because its texts may not leave now.
var ErrNotSent = errors.New("the request was not sent: its texts may not leave now")

type questionKey struct{}

// WithQuestion returns a context under which every request asks before it leaves, by Ask.
// A question that ctx already holds is asked first.
func WithQuestion(ctx context.Context, ask func() error) context.Context {
	if outer, ok := ctx.Value(questionKey{}).(func() error); ok {
		inner := ask
		ask = func() error {
			if err := outer(); err != nil {
				return err
			}
			return inner()
		}
	}
	return context.WithValue(ctx, questionKey{}, ask)
}

// Ask asks whether a request may leave now. A provider calls it once for each request,
// with everything prepared, as the last step before the request leaves. Without a question
// the answer is yes.
func Ask(ctx context.Context) error {
	if ask, ok := ctx.Value(questionKey{}).(func() error); ok {
		return ask()
	}
	return nil
}
