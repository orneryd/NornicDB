package cypher

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedPendingQueryQuotaCannotCommit(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 64 << 10})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0})",
	})
	_, err := peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH (m:Doc {id:'m'}) SET m.copy=7", nil)
	require.NoError(t, err)
	fields := make([]string, 1000)
	for i := range fields {
		fields[i] = fmt.Sprintf("n.p%d", i)
	}
	query := "MATCH (n:Counted) WITH [" + strings.Join(fields, ",") + "] AS values MERGE (t:Doc {id:'key-b'}) SET t.taken=1 WITH size(values) AS total MATCH (m:Doc {id:'m'}) SET m.copy=total"
	_, err = writer.Execute(ctx, query, nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.Error(t, err)
	result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN m.copy,t.taken", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(-1), int64(0)}}, result.Rows)
	requirePoolsEmpty(t, "test")
}

func TestMutationDerivedPendingQueryCancellationJoinsBeforeClose(t *testing.T) {
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0})",
	})
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	_, err := peer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH (m:Doc {id:'m'}) SET m.copy=7", nil)
	require.NoError(t, err)
	waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 1)
	work, cancelWork := context.WithCancel(ctx)
	done := make(chan struct{})
	var actionErr error
	defer func() {
		cancelWork()
		f4CurrentRollback(peer)
		// Owner cleanup cannot race a surviving worker. The enclosing test
		// timeout reports a stuck join; it does not close an active engine.
		<-done
	}()
	go func() {
		defer close(done)
		_, actionErr = writer.Execute(work, "MATCH (n:Counted) WITH n.score AS score "+held+" WITH score WHERE score>10 MATCH (m:Doc {id:'m'}) SET m.copy=score", nil)
	}()
	select {
	case <-waits:
	case <-done:
		t.Fatalf("writer did not reach held key: %v", actionErr)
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
	result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN m.copy,t.taken", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(-1), int64(1)}}, result.Rows)
	requirePoolsEmpty(t, "test")
}

func TestMutationDerivedPendingOwnScalarKeepsOriginalPhase(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})",
	})
	_, err := writer.Execute(ctx, "CREATE (:Counted {score:0})", nil)
	require.NoError(t, err)
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	_, err = peer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, err = peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH (n:Counted) WITH n,n.score AS score SET n.score=99 "+held+" WITH score WHERE score>10 MATCH (m:Doc {id:'m'}) SET m.copy=score", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	result, err := setup.Execute(ctx, "MATCH (n:Counted),(m:Doc {id:'m'}),(t:Doc {id:'key-b'}) RETURN n.score,m.copy,t.taken", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(99), int64(-1), int64(2)}}, result.Rows)
}

func TestMutationDerivedDomainConfiguredParallelTraversalRetiresMetadata(t *testing.T) {
	restoreParallelConfigAfter(t)
	SetParallelConfig(ParallelConfig{Enabled: true, MaxWorkers: 2, MinBatchSize: 1})
	resetTransactionMemory(t)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 2 << 20})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
		"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})",
		"UNWIND range(0,31) AS i CREATE (:Left {k:0})-[:C]->(:Right)",
	})
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
	for _, q := range []string{held, "CREATE (:Left {k:5})-[:C]->(:Right)", "COMMIT"} {
		_, err := peer.Execute(ctx, q, nil)
		require.NoError(t, err)
	}
	_, err := writer.Execute(ctx, held, nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "MATCH (a:Left)-[r:C*1..2]->(:Right) WHERE a.k>10 WITH count(r) AS total MATCH (m:Doc {id:'m'}) SET m.copy=total", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(0)}}, result.Rows)
	requirePoolsEmpty(t, "test")
}
