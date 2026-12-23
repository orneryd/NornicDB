package nornicdb

import (
	"context"
	"testing"
	"time"

	testfixture "github.com/orneryd/nornicdb/internal/testfixture"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestStaleMutationSourceDerivedWriteReturnsConflictAcrossStorageModes
// exercises the existing storage-mode fixture matrix: a writer that observed
// a source at its snapshot must reject a SET value derived from that source
// after a peer commits the source, in memory, durable and write-behind modes.
func TestStaleMutationSourceDerivedWriteReturnsConflictAcrossStorageModes(t *testing.T) {
	for _, mode := range writeRaceModes() {
		t.Run(mode, func(t *testing.T) {
			db := openWriteRaceDB(t, mode)
			defer db.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			_, err := db.ExecuteCypher(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1}), (:Doc {id:'key'})", nil)
			require.NoError(t, err)

			writer := cypher.NewStorageExecutor(db.GetStorage())
			_, err = writer.Execute(ctx, "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })

			result, err := writer.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)

			holder := cypher.NewStorageExecutor(db.GetStorage())
			_, err = holder.Execute(ctx, "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = holder.Execute(context.Background(), "ROLLBACK", nil) })
			_, err = holder.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x=1", nil)
			require.NoError(t, err)
			_, err = holder.Execute(ctx, "MERGE (k:Doc {id:'key'}) ON MATCH SET k.held=1", nil)
			require.NoError(t, err)
			waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 16)
			done := make(chan error, 1)
			go func() {
				_, writeErr := writer.Execute(ctx, `MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'})
WITH m, n.x AS before MERGE (k:Doc {id:'key'}) ON MATCH SET k.waited=1
SET m.copy=before`, nil)
				done <- writeErr
			}()
			select {
			case <-waits:
			case err := <-done:
				t.Fatalf("writer did not wait after capturing its source: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, err = holder.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			err = <-done
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			require.ErrorIs(t, err, storage.ErrConflict, "stale source-derived SET must be a retryable conflict in %s mode", mode)
			_, _ = writer.Execute(ctx, "ROLLBACK", nil)

			observed, err := db.ExecuteCypher(ctx, "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) RETURN n.x, m.copy", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1), int64(-1)}}, observed.Rows)
		})
	}
}
