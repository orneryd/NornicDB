package bolt

import (
	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"

	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	neo4jdriver "github.com/neo4j/neo4j-go-driver/v5/neo4j"
	neo4jconfig "github.com/neo4j/neo4j-go-driver/v5/neo4j/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestBoltConcurrentBareRelationshipMergeConverges reproduces issue #357:
// two managed transactions begin before either runs the same relationship
// MERGE between bound nodes. The second waits for the first to commit, both
// return the same relationship without a driver retry, and the graph contains
// one relationship.
func TestBoltConcurrentBareRelationshipMergeConverges(t *testing.T) {
	baseStore := runtimeFixtureOwner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { _ = baseStore.Close() })
	store := storage.NewNamespacedEngine(baseStore, "neo4j")
	_, port := startBoltIntegrationServer(t, store, boltIntegrationExplicitTx)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	driver, err := neo4jdriver.NewDriverWithContext(
		fmt.Sprintf("bolt://127.0.0.1:%d", port),
		neo4jdriver.NoAuth(),
		func(config *neo4jconfig.Config) {
			config.MaxTransactionRetryTime = 5 * time.Second
		},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(context.Background()) })
	require.NoError(t, driver.VerifyConnectivity(ctx))

	setup := driver.NewSession(ctx, neo4jdriver.SessionConfig{AccessMode: neo4jdriver.AccessModeWrite})
	result, err := setup.Run(ctx, `CREATE (:Workload {id: 'source'}), (:Workload {id: 'target'})`, nil)
	require.NoError(t, err)
	_, err = result.Consume(ctx)
	require.NoError(t, err)
	require.NoError(t, setup.Close(ctx))

	const query = `MATCH (source:Workload {id: $s})
MATCH (target:Workload {id: $t})
MERGE (source)-[rel:DEPENDS_ON]->(target)
SET rel.confidence = 0.9
RETURN elementId(rel)`
	params := map[string]any{"s": "source", "t": "target"}

	type writerResult struct {
		writer   int
		identity any
		err      error
	}
	ready := make(chan int, 2)
	start := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	staged := make(chan struct{}, 1)
	commitFirst := make(chan struct{})
	done := make(chan writerResult, 2)
	var attempts [2]atomic.Int32
	waits := runtimeFixtureOwner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 16)

	for writer := range 2 {
		go func() {
			session := driver.NewSession(ctx, neo4jdriver.SessionConfig{AccessMode: neo4jdriver.AccessModeWrite})
			defer func() { _ = session.Close(ctx) }()

			identity, executeErr := session.ExecuteWrite(ctx, func(tx neo4jdriver.ManagedTransaction) (any, error) {
				firstAttempt := attempts[writer].Add(1) == 1
				if firstAttempt {
					pinned, pinErr := tx.Run(ctx, `MATCH (:Workload {id: $s}), (:Workload {id: $t}) RETURN count(*)`, params)
					if pinErr != nil {
						return nil, pinErr
					}
					if _, pinErr = pinned.Consume(ctx); pinErr != nil {
						return nil, pinErr
					}
					ready <- writer
					select {
					case <-start[writer]:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				result, runErr := tx.Run(ctx, query, params)
				if runErr != nil {
					return nil, runErr
				}
				record, singleErr := result.Single(ctx)
				if singleErr != nil {
					return nil, singleErr
				}
				if writer == 0 && firstAttempt {
					staged <- struct{}{}
					select {
					case <-commitFirst:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return record.Values[0], nil
			})
			done <- writerResult{writer: writer, identity: identity, err: executeErr}
		}()
	}

	for range 2 {
		select {
		case <-ready:
		case early := <-done:
			t.Fatalf("writer %d completed before the concurrency barrier: %v", early.writer, early.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(start[0])
	select {
	case <-staged:
	case early := <-done:
		t.Fatalf("first writer completed before its relationship was staged: %v", early.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The first transaction holds the absent identity's write lock until its
	// managed commit. Observe the second writer attempting that lock before
	// releasing the first; a timer-only absence check would not prove waiting.
	nor213DrainEntityWriteWaits(waits)
	close(start[1])
	select {
	case <-waits:
	case early := <-done:
		t.Fatalf("writer %d completed before the first commit: %v", early.writer, early.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case early := <-done:
		t.Fatalf("writer %d returned while the first held the identity lock: %v", early.writer, early.err)
	default:
	}
	close(commitFirst)
	var identities [2]any
	for range 2 {
		select {
		case writer := <-done:
			require.NoErrorf(t, writer.err, "writer %d", writer.writer)
			identities[writer.writer] = writer.identity
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	require.Equal(t, int32(1), attempts[0].Load(), "first writer must not retry")
	require.Equal(t, int32(1), attempts[1].Load(), "waiting writer must not retry")
	require.NotEmpty(t, identities[0])
	require.Equal(t, identities[0], identities[1], "both writers returned the same relationship")

	check := driver.NewSession(ctx, neo4jdriver.SessionConfig{AccessMode: neo4jdriver.AccessModeRead})
	defer func() { _ = check.Close(ctx) }()
	result, err = check.Run(ctx, `MATCH (:Workload {id: 'source'})-[rel:DEPENDS_ON]->(:Workload {id: 'target'})
RETURN count(rel)`, nil)
	require.NoError(t, err)
	record, err := result.Single(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, record.Values[0])
}
