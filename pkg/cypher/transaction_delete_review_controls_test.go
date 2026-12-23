package cypher

import (
	"context"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A DELETE's controlling property decision must still hold on its locked
// image when the peer publishes during the lock wait, not only beforehand.
func TestDeleteAdmissionChangedDuringLockWaitRetriesSafely(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE(:H{id:'t',holders:1})", nil)
	require.NoError(t, err)
	holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
	_, err = holder.Execute(ctx, "MATCH(h:H{id:'t'}) SET h.holders=2", nil)
	require.NoError(t, err)
	waiter := beginTransactionForStaleWriteTest(t, ctx, store, "waiter")
	got, err := waiter.Execute(ctx, "MATCH(h:H{id:'t'}) RETURN h.holders", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, got.Rows)
	waits := fixtureowner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 1)
	done := make(chan error, 1)
	go func() {
		_, err := waiter.Execute(ctx, "MATCH(h:H{id:'t'}) WHERE h.holders=1 DETACH DELETE h", nil)
		done <- err
	}()
	select {
	case <-waits:
	case err := <-done:
		t.Fatalf("DELETE did not reach its retained-lock wait: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	select {
	case err = <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err == nil {
		_, err = waiter.Execute(ctx, "COMMIT", nil)
	}
	require.ErrorIs(t, err, storage.ErrConflict, "a newly used node must not be deleted after waiting for its user")
	_, err = waiter.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
	got, err = setup.Execute(ctx, "MATCH(h:H{id:'t'}) RETURN h.holders", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(2)}}, got.Rows)
	_, err = setup.Execute(ctx, "MATCH(h:H{id:'t'}) SET h.healthy=true", nil)
	require.NoError(t, err, "failed admission releases retained locks on rollback")
}

func TestDeleteAdmissionResolvesRowScalarsAndFunctions(t *testing.T) {
	for _, query := range []string{
		"UNWIND [1] AS expected MATCH(h:H{id:'t'}) WHERE h.holders=expected DELETE h",
		"UNWIND [1] AS expected MATCH(h:H{id:'t'}) WHERE h.holders=coalesce(expected,0) DELETE h",
		"UNWIND [1] AS expected WITH expected,'t' AS key MATCH(h:H{id:key,holders:expected}) DELETE h",
	} {
		t.Run(query, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE(:H{id:'t',holders:1})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			_, err = writer.Execute(ctx, "MATCH(h:H) RETURN h.holders", nil)
			require.NoError(t, err)
			_, err = setup.Execute(ctx, "MATCH(h:H{id:'t'}) SET h.touch=true", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, query, nil)
			require.NoError(t, err, "row values must reach the canonical admission evaluator")
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			got, err := setup.Execute(ctx, "MATCH(h:H{id:'t'}) RETURN count(h)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, got.Rows)
		})
	}
}
