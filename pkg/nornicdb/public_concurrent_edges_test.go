package nornicdb

import (
	"fmt"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// All chains are disjoint. Only the aggregate counts for Item and NEXT
// overlap. A post-WAL conflict on those counts used to fence the store.
func TestPublicConcurrentEdges(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%t", async), func(t *testing.T) {
			cfg := plaintextTestConfig()
			cfg.Memory.DecayEnabled = false
			cfg.Memory.AutoLinksEnabled = false
			cfg.Database.AsyncWritesEnabled = async
			db, err := Open(t.TempDir(), cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			ctx := t.Context()
			const writers, perWriter = 8, 120
			var errs [writers]error
			var wg sync.WaitGroup
			start := make(chan struct{})
			for w := range writers {
				wg.Go(func() {
					<-start
					prev := ""
					for i := range perWriter {
						node, err := db.CreateNode(ctx, []string{"Item"}, map[string]any{"w": int64(w), "i": int64(i)})
						if err != nil {
							errs[w] = fmt.Errorf("node %d: %w", i, err)
							return
						}
						if i != 0 {
							if _, err := db.CreateEdge(ctx, prev, node.ID, "NEXT", nil); err != nil {
								errs[w] = fmt.Errorf("edge %d: %w", i, err)
								return
							}
						}
						prev = node.ID
					}
				})
			}
			close(start)
			wg.Wait()
			for w, err := range errs {
				require.NoError(t, err, "writer %d", w)
			}
			_, err = db.ExecuteCypher(ctx, "CREATE (:AfterRun {v:1})", nil)
			require.NoError(t, err)
			base, ok := storage.UnwrapEngine(db.GetStorage()).(*storage.BadgerEngine)
			require.True(t, ok)
			require.NoError(t, base.FlushWriteBehind(ctx))
			const edges = writers * (perWriter - 1)
			nodes, err := db.ExecuteCypher(ctx, "MATCH (n:Item) RETURN count(n)", nil)
			require.NoError(t, err)
			require.EqualValues(t, writers*perWriter, nodes.Rows[0][0])
			startCount, err := base.EdgeCountByStartLabelInNamespace(ctx, "nornic", "Item", "NEXT")
			require.NoError(t, err)
			require.EqualValues(t, edges, startCount)
			endCount, err := base.EdgeCountByEndLabelInNamespace(ctx, "nornic", "Item", "NEXT")
			require.NoError(t, err)
			require.EqualValues(t, edges, endCount)
		})
	}
}
