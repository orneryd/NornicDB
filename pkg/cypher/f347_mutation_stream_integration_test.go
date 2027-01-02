package cypher

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// These are integration controls for the existing derived-read contract and
// f347's pre-projection windows. They do not require ordinary MATCH phantoms
// or make UNWIND prefixes newly eligible for population certification.
func TestF347MutationWindowContinuation(t *testing.T) {
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	for _, tc := range []struct {
		name, seed, peer, prefix string
		want                     int64
		changed                  bool
	}{
		{"bounded_count_changed", "", "CREATE (:Counted {score:5})", "MATCH (n:Counted) WITH n LIMIT 1 WITH count(n) AS total", 1, true},
		{"zero_limit", "", "CREATE (:Counted {score:5})", "MATCH (n:Counted) WITH n LIMIT 0 WITH count(n) AS total", 0, false},
		{"window_filtered_out", "", "CREATE (:Counted {score:5})", "MATCH (n:Counted) WITH n LIMIT 1 WHERE n.score>10 WITH count(n) AS total", 0, false},
		{"skipped_scalar_alias", "CREATE (:Counted {score:0})", "MATCH (n:Counted) SET n.score=5", "MATCH (n:Counted) WITH n.score AS score SKIP 1 WITH count(score) AS total", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetTransactionMemory(t)
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 2 << 20})
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			seed := []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})"}
			if tc.seed != "" {
				seed = append(seed, tc.seed)
			}
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, seed)
			for _, q := range []string{held, tc.peer, "COMMIT"} {
				_, err := peer.Execute(ctx, q, nil)
				require.NoError(t, err, q)
			}
			query := tc.prefix + " " + held + " WITH total MATCH (m:Doc {id:'m'}) SET m.copy=total"
			_, actionErr := writer.Execute(ctx, query, nil)
			// Always attempt COMMIT, including after a statement error.
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN m.copy,t.taken", nil)
			require.NoError(t, err)
			t.Logf("query=%s action=%v commit=%v durable=%v", query, actionErr, commitErr, result.Rows)
			if tc.changed && (errors.Is(actionErr, storage.ErrConflict) || errors.Is(commitErr, storage.ErrConflict)) {
				require.Error(t, commitErr, "ignoring derived certification failure must not publish")
				require.Equal(t, [][]any{{int64(-1), int64(1)}}, result.Rows)
			} else {
				require.NoError(t, actionErr)
				require.NoError(t, commitErr)
				require.Equal(t, [][]any{{tc.want, int64(2)}}, result.Rows)
			}
			requirePoolsEmpty(t, "test")
		})
	}
}

// No changed source population is asserted here: UNWIND remains outside the
// supported materialized derived-prefix recipe. The public source chain must
// still preserve its rows, reduction and durable write after a newer holder.
func TestF347MutationConsecutiveUnwind(t *testing.T) {
	for _, tc := range []struct {
		name, second string
		want         int64
	}{
		{"nonempty", "[x,x+10]", 4}, {"empty", "[]", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0})"})
			const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
			for _, q := range []string{held, "COMMIT"} {
				_, err := peer.Execute(ctx, q, nil)
				require.NoError(t, err)
			}
			// The read-only inner body exercises f347's source-fed consecutive UNWIND.
			query := "CALL { MATCH (n:Counted) UNWIND [1,2] AS x UNWIND " + tc.second + " AS y RETURN count(y) AS total } " + held + " WITH total MATCH (m:Doc {id:'m'}) SET m.copy=total"
			_, err := writer.Execute(ctx, query, nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			got, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN m.copy,t.taken", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{tc.want, int64(2)}}, got.Rows)
		})
	}
}

func TestF347MutationSourceQuotaCannotCommit(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 64 << 10})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Counted {score:0})"})
	_, err := peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH (m:Doc {id:'m'}) SET m.copy=7", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "CALL { MATCH (n:Counted) UNWIND [1,2] AS x UNWIND range(1,20000) AS y RETURN collect(y) AS values } WITH size(values) AS total MATCH (m:Doc {id:'m'}) SET m.copy=total", nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.Error(t, err)
	got, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(-1)}}, got.Rows)
	requirePoolsEmpty(t, "test")
}

func TestF347MutationSourceCancellationCannotCommit(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 2 << 20})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, waits := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0})"})
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	_, err := peer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH (m:Doc {id:'m'}) SET m.copy=7", nil)
	require.NoError(t, err)
	drainMergeKeyWaits(waits)
	work, cancelWork := context.WithCancel(ctx)
	done := make(chan struct{})
	var actionErr error
	// Join before fixture teardown; cancellation never closes a live producer.
	defer func() { cancelWork(); f4CurrentRollback(peer); <-done }()
	go func() {
		defer close(done)
		_, actionErr = writer.Execute(work, "CALL { MATCH (n:Counted) UNWIND [1,2] AS x UNWIND [x,x+10] AS y RETURN count(y) AS total } "+held+" WITH total MATCH (m:Doc {id:'m'}) SET m.copy=total", nil)
	}()
	select {
	case <-waits:
	case <-done:
		t.Fatalf("did not reach held key: %v", actionErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancelWork()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.ErrorIs(t, actionErr, context.Canceled)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.Error(t, err)
	_, err = peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	got, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN m.copy,t.taken", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(-1), int64(1)}}, got.Rows)
	requirePoolsEmpty(t, "test")
}
