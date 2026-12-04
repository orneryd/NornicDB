package storage

import "context"

// DeleteByPrefixWithContext carries an existing request or accepted-work
// lifetime into engines that support cancellation-aware namespace retirement.
// Older Engine implementations retain their existing context-free contract.
func DeleteByPrefixWithContext(ctx context.Context, engine Engine, prefix string) (int64, int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if contextual, ok := engine.(interface {
		DeleteByPrefixContext(context.Context, string) (int64, int64, error)
	}); ok {
		return contextual.DeleteByPrefixContext(ctx, prefix)
	}
	return engine.DeleteByPrefix(prefix)
}
