package cypher

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestConcurrentIndexedWriteBatchesAfterPeerChurn(t *testing.T) {
	_, store, readers := newPinnedPeerChurnFixture(t, 6)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	type outcome struct {
		client        int
		stage, commit time.Duration
		err           error
	}
	done := make(chan outcome, len(readers))
	for client, writer := range readers {
		go func() {
			pairs := make([]any, 200)
			for i := range pairs {
				id := int64(client*400 + i*2)
				pairs[i] = map[string]any{"a": id, "b": id + 1}
			}
			started := time.Now()
			result, err := writer.Execute(ctx, `UNWIND $pairs AS pair
MATCH (a:Lookup {id:pair.a}) MATCH (b:Lookup {id:pair.b})
CREATE (a)-[:ChildOf]->(b) RETURN count(*) AS made`, map[string]any{"pairs": pairs})
			stage := time.Since(started)
			if err == nil && (len(result.Rows) != 1 || len(result.Rows[0]) != 1 || result.Rows[0][0] != int64(200)) {
				err = fmt.Errorf("unexpected batch result: %v", result.Rows)
			}
			started = time.Now()
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			done <- outcome{client: client, stage: stage, commit: time.Since(started), err: err}
		}()
	}
	results := make([]outcome, 0, len(readers))
	for range readers {
		results = append(results, <-done)
	}
	for _, result := range results {
		require.NoError(t, result.err, "client %d", result.client)
		t.Logf("client %d: 200 relationships, staging=%s commit=%s", result.client, result.stage, result.commit)
	}
	count, err := store.EdgeCount(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1200, count, "all six committed batches must be present")
}
