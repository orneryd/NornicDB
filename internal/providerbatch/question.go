package providerbatch

import (
	"context"
	"errors"
)

// ErrNotSent reports a request that has not left, because its texts may not leave now. If it
// was redirected (Do), the service before can have them.
var ErrNotSent = errors.New("the request was not sent: its texts may not leave now")

type questionKey struct{}

// WithQuestion returns a context under which every request asks before it leaves (Send).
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

// Asks reports whether the requests of ctx are of automatic embedding, whose queue keeps
// the wait that a provider asks for. Nobody waits behind any other request.
func Asks(ctx context.Context) bool {
	return ctx.Value(questionKey{}) != nil
}

// Question is the question of ctx, for one that is asked together with it. Without one the
// answer is yes.
func Question(ctx context.Context) func() error {
	if ask, ok := ctx.Value(questionKey{}).(func() error); ok {
		return ask
	}
	return func() error { return nil }
}

// Send makes one request, if its texts may leave now. It is the only place that asks, and
// everything that sends a text to a provider does so in it: the clients of the providers for
// each HTTP request (by Do), the local model for each text, and embed for each call of a
// provider that an application brings. So whatever loops over documents, splits a batch or
// repeats a request can't send twice for one answer. Everything is prepared before; send
// only sends. If the answer is no, the error is ErrNotSent. For example:
//
//	vector, err := providerbatch.Send(ctx, func() ([]float32, error) { return model.Embed(ctx, text) })
func Send[T any](ctx context.Context, send func() (T, error)) (T, error) {
	if err := asked(Question(ctx)); err != nil {
		var none T
		return none, err
	}
	return send()
}
