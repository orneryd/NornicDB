package bolt

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestBoltRelationshipMergeBatchesCommitWithoutRetry verifies that the Bolt
// auto-commit path does not report a successful batch before its relationships
// are committed, or refuse overlapping relationship MERGE creators.
func TestBoltRelationshipMergeBatchesCommitWithoutRetry(t *testing.T) {
	const workers = 8
	batches, rowsPerBatch, keys := 16, 16, 64
	if os.Getenv("N152261_REPORT_SCALE") == "1" {
		batches, rowsPerBatch, keys = 120, 100, 400
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	if base != nil {
		fixtureowner.Own(t, base)
	}
	require.NoError(t, err)
	store := storage.NewNamespacedEngine(base, "test")
	_, port := startBoltIntegrationServer(t, store, boltIntegrationAutocommit)
	driver, err := neo4j.NewDriverWithContext(fmt.Sprintf("bolt://127.0.0.1:%d", port), neo4j.NoAuth())
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(context.Background()) })
	setup := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite, DatabaseName: "test"})
	for _, query := range []string{
		"CREATE CONSTRAINT claim_id FOR (n:Claim) REQUIRE n.id IS UNIQUE",
		"CREATE CONSTRAINT link_id FOR ()-[r:LINK]-() REQUIRE r.id IS UNIQUE",
	} {
		result, runErr := setup.Run(ctx, query, nil)
		require.NoError(t, runErr)
		_, runErr = result.Consume(ctx)
		require.NoError(t, runErr)
	}
	ids := make([]interface{}, keys)
	for i := range ids {
		ids[i] = fmt.Sprintf("k%03d", i)
	}
	result, err := setup.Run(ctx, "UNWIND $ids AS id CREATE (:Claim {id: id})", map[string]interface{}{"ids": ids})
	require.NoError(t, err)
	_, err = result.Consume(ctx)
	require.NoError(t, err)
	require.NoError(t, setup.Close(ctx))

	const query = `UNWIND $rows AS row
		MATCH (a:Claim {id: row.a}), (b:Claim {id: row.b})
		MERGE (a)-[r:LINK {id: row.k}]->(b)
		SET r.v = row.v
		RETURN count(r)`
	jobs := make(chan int, batches)
	for i := 0; i < batches; i++ {
		jobs <- i
	}
	close(jobs)
	failures := make([]error, batches)
	start := make(chan struct{})
	var done sync.WaitGroup
	for client := 0; client < workers; client++ {
		done.Add(1)
		go func() {
			defer done.Done()
			session := driver.NewSession(ctx, neo4j.SessionConfig{AccessMode: neo4j.AccessModeWrite, DatabaseName: "test"})
			defer session.Close(ctx)
			<-start
			for batch := range jobs {
				rows := make([]interface{}, rowsPerBatch)
				for offset := range rows {
					key := (batch%(keys/rowsPerBatch))*rowsPerBatch + offset
					rows[offset] = map[string]interface{}{
						"a": fmt.Sprintf("k%03d", key),
						"b": fmt.Sprintf("k%03d", (key+1)%keys),
						"k": fmt.Sprintf("k%03d", key),
						"v": int64(batch),
					}
				}
				queryResult, runErr := session.Run(ctx, query, map[string]interface{}{"rows": rows})
				if runErr != nil {
					failures[batch] = runErr
					continue
				}
				record, runErr := queryResult.Single(ctx)
				if runErr == nil && (len(record.Values) != 1 || record.Values[0] != int64(rowsPerBatch)) {
					runErr = fmt.Errorf("returned %v rows, want %d", record.Values, rowsPerBatch)
				}
				failures[batch] = runErr
			}
		}()
	}
	close(start)
	done.Wait()
	for batch, failure := range failures {
		require.NoError(t, failure, "batch %d", batch)
	}
	check := driver.NewSession(ctx, neo4j.SessionConfig{DatabaseName: "test"})
	defer check.Close(ctx)
	countResult, err := check.Run(ctx, "MATCH ()-[r:LINK]->() RETURN count(r)", nil)
	require.NoError(t, err)
	count, err := countResult.Single(ctx)
	require.NoError(t, err)
	require.EqualValues(t, keys, count.Values[0])
}
