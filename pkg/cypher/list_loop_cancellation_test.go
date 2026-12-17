package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestPublicListLoopsStopOnCancellation(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "list_loop_cancel"))
	items := make([]any, 500000)
	for i := range items {
		items[i] = int64(i)
	}
	params := map[string]any{"items": items}
	for _, expr := range []string{
		"[x IN $items | size(randomUUID())]",
		"[x IN $items WHERE size(randomUUID()) > 0]",
		"any(x IN $items WHERE size(randomUUID()) < 0)",
		"none(x IN $items WHERE size(randomUUID()) < 0)",
		"single(x IN $items WHERE size(randomUUID()) < 0)",
		"all(x IN $items WHERE size(randomUUID()) > 0)",
	} {
		t.Run(expr, func(t *testing.T) {
			for range 3 {
				requireCanceledWithinBudget(t, exec, "RETURN "+expr+" AS v", params, 20*time.Millisecond)
			}
		})
	}
}

func TestListLoopCancellationBoundary(t *testing.T) {
	for _, form := range []string{"any", "comprehension"} {
		t.Run(form, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			bound := 0
			bind := func(any) { bound++ }
			eval := func() (any, bool, error) {
				cancel()
				return false, true, nil
			}
			items := []any{1, 2, 3}
			var err error
			if form == "any" {
				_, _, err = rowQuantifierLoop(ctx, form, items, bind, eval)
			} else {
				_, _, err = rowComprehensionLoop(ctx, items, bind, nil, eval)
			}
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 1, bound)
		})
	}
}
