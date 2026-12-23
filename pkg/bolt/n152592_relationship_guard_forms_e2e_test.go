package bolt

import (
	"context"
	"fmt"
	"testing"

	neo4jdriver "github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestN152592GuardedCreateAfterPeerCommitOverBolt(t *testing.T) {
	for _, tc := range []struct {
		name, query string
	}{
		{"optional null", "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) OPTIONAL MATCH (a)-[x:LINK]->(b) WITH a,b,x WHERE x IS NULL CREATE (a)-[r:LINK]->(b) RETURN count(r)"},
		{"optional count", "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) OPTIONAL MATCH (a)-[x:LINK]->(b) WITH a,b,count(x) AS n WHERE n=0 CREATE (a)-[r:LINK]->(b) RETURN count(r)"},
		{"comprehension size", "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) WHERE size([(a)-[:LINK]->(b) | 1])=0 CREATE (a)-[r:LINK]->(b) RETURN count(r)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			base, err := testfixture.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true}))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, base.Close()) })
			store := storage.NewNamespacedEngine(base, "nornic")
			server := New(&Config{Port: 0, MaxConnections: 8}, newTxCapableCypherQueryExecutor(store))
			port := serveBoltIntegrationServer(t, server)
			driver, err := neo4jdriver.NewDriverWithContext(fmt.Sprintf("bolt://127.0.0.1:%d", port), neo4jdriver.NoAuth())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, driver.Close(ctx)) })
			writer := driver.NewSession(ctx, neo4jdriver.SessionConfig{DatabaseName: "nornic"})
			peer := driver.NewSession(ctx, neo4jdriver.SessionConfig{DatabaseName: "nornic"})
			defer writer.Close(ctx)
			defer peer.Close(ctx)
			run := func(session neo4jdriver.SessionWithContext, query string) []any {
				result, err := session.Run(ctx, query, nil)
				require.NoError(t, err)
				rows, err := result.Collect(ctx)
				require.NoError(t, err)
				if len(rows) == 0 {
					return nil
				}
				return rows[0].Values
			}
			run(peer, "CREATE (:Entry {key:'a'}), (:Entry {key:'b'})")
			tx, err := writer.BeginTransaction(ctx)
			require.NoError(t, err)
			defer tx.Close(ctx)
			pinned, err := tx.Run(ctx, "MATCH (a:Entry {key:'a'}) RETURN count(a)", nil)
			require.NoError(t, err)
			_, err = pinned.Consume(ctx)
			require.NoError(t, err)
			run(peer, "MATCH (a:Entry {key:'a'}), (b:Entry {key:'b'}) CREATE (a)-[:LINK]->(b)")
			guarded, err := tx.Run(ctx, tc.query, nil)
			require.NoError(t, err)
			rows, err := guarded.Collect(ctx)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, int64(0), rows[0].Values[0])
			require.NoError(t, tx.Commit(ctx))
			require.Equal(t, []any{int64(1)}, run(peer, "MATCH (:Entry {key:'a'})-[r:LINK]->(:Entry {key:'b'}) RETURN count(r)"))
		})
	}
}
