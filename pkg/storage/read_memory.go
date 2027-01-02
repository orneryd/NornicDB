package storage

import "context"

type readMemoryKey struct{}

// WithReadMemory lets the reads below ctx charge what they keep for themselves to the statement they
// run for. charge takes estimated bytes, and its error ends the read. A negative number gives bytes
// back, which cannot fail.
func WithReadMemory(ctx context.Context, charge func(bytes int64) error) context.Context {
	return context.WithValue(ctx, readMemoryKey{}, charge)
}

// chargeReadMemory charges bytes before they are allocated. Whoever gets no error calls giveBack when
// they are no longer used.
func chargeReadMemory(ctx context.Context, bytes int64) (giveBack func(), err error) {
	charge, _ := ctx.Value(readMemoryKey{}).(func(bytes int64) error)
	if charge == nil {
		return func() {}, nil
	}
	if err := charge(bytes); err != nil {
		return nil, err
	}
	return func() { _ = charge(-bytes) }, nil
}
