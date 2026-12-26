package main

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/bolt"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestResultBudgetForEveryShapeOfAResult: 64 MiB of the same stored values,
// returned as a property, as whole nodes, relationships, paths, maps and
// collected lists, against a 32 MiB limit. An answer whose rows go out as they
// are made is let in, whatever its size; one that is held whole is refused.
func TestResultBudgetForEveryShapeOfAResult(t *testing.T) {
	ctx := context.Background()
	config := nornicdb.DefaultConfig()
	config.Database.EncryptionPassword = cliTestStoragePassword
	config.Memory.DecayEnabled = false
	config.Memory.AutoLinksEnabled = false
	config.Database.AsyncWritesEnabled = false
	db, err := nornicdb.Open(t.TempDir(), config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	store := db.GetStorage()
	const nodes, size, limit = 16, 4 << 20, 32 << 20
	for i := 0; i < nodes; i++ {
		list := make([]float64, size/8)
		for j := range list {
			list[j] = float64(i+j) + 0.25
		}
		for label, v := range map[string]any{"Floats": list, "Strings": strings.Repeat(fmt.Sprintf("%08d", i), size/8)} {
			a, b := storage.NodeID(fmt.Sprintf("%s%d", label, i)), storage.NodeID(fmt.Sprintf("%s%d-end", label, i))
			_, err := store.CreateNode(ctx, &storage.Node{ID: a, Labels: []string{label}, Properties: map[string]any{"v": v, "i": int64(i)}})
			require.NoError(t, err)
			_, err = store.CreateNode(ctx, &storage.Node{ID: b, Labels: []string{"End"}, Properties: map[string]any{}})
			require.NoError(t, err)
			require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(a), StartNode: a, EndNode: b, Type: "R" + label, Properties: map[string]any{"v": v}}))
		}
	}
	policy := memory.NewPolicy(limit, 0, time.Hour, func() (memory.Sample, error) {
		return memory.Sample{Used: 1 << 20, Ceiling: 4 << 30}, nil
	}, time.Now)
	require.NoError(t, policy.Refresh())
	server := bolt.New(&bolt.Config{Port: 0, MaxConnections: 32, ReadBufferSize: 8192, WriteBufferSize: 8192}, NewDBQueryExecutor(db))
	server.SetMemoryPolicy(policy)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close(); <-served })
	driver, err := neo4j.NewDriverWithContext("bolt://"+listener.Addr().String(), neo4j.NoAuth())
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(context.Background()) })

	for _, explicit := range []bool{false, true} {
		for _, label := range []string{"Strings", "Floats"} {
			for _, shape := range []struct{ name, q string }{
				{"property", "MATCH (n:$L) RETURN n.v"},
				{"node", "MATCH (n:$L) RETURN n"},
				{"everything", "MATCH (n:$L) RETURN *"},
				{"relationship", "MATCH (n:$L)-[r:R$L]->() RETURN r"},
				{"path", "MATCH p = (n:$L)-[:R$L]->() RETURN p"},
				{"property, ordered", "MATCH (n:$L) RETURN n.v AS v, n.i AS i ORDER BY i"},
				{"node, ordered", "MATCH (n:$L) RETURN n ORDER BY n.i"},
				{"relationship, ordered", "MATCH (n:$L)-[r:R$L]->() RETURN r ORDER BY n.i"},
				{"relationship property, ordered", "MATCH (n:$L)-[r:R$L]->() RETURN r.v AS v ORDER BY n.i"},
				{"path, ordered", "MATCH p = (n:$L)-[:R$L]->() RETURN p ORDER BY n.i"},
				{"properties map, ordered", "MATCH (n:$L) RETURN properties(n) AS m ORDER BY n.i"},
				{"map with the node, ordered", "MATCH (n:$L) RETURN {node: n} AS m ORDER BY n.i"},
				{"collected nodes", "MATCH (n:$L) RETURN collect(n) AS l"},
				{"collected properties", "MATCH (n:$L) RETURN collect(n.v) AS l"},
			} {
				q := strings.ReplaceAll(shape.q, "$L", label)
				session := driver.NewSession(ctx, neo4j.SessionConfig{FetchSize: 1})
				var result neo4j.ResultWithContext
				var tx neo4j.ExplicitTransaction
				var err error
				if explicit {
					tx, err = session.BeginTransaction(ctx)
					require.NoError(t, err)
					result, err = tx.Run(ctx, q, nil)
				} else {
					result, err = session.Run(ctx, q, nil)
				}
				reserved, rows := policy.Reserved(), 0
				outcome := "admitted"
				if err != nil {
					outcome = "refused: " + err.Error()
				} else {
					for result.Next(ctx) {
						rows++
						reserved = max(reserved, policy.Reserved())
					}
					if result.Err() != nil {
						outcome = "refused while reading: " + result.Err().Error()
					}
				}
				if tx != nil {
					_ = tx.Close(ctx)
				}
				_ = session.Close(ctx)
				t.Logf("transaction=%v\t%s\t%s\t%d rows\tlargest reservation %d bytes\t%.130s", explicit, label, shape.name, rows, reserved, outcome)
				streams := !strings.Contains(shape.name, "ordered") && !strings.Contains(shape.name, "collected")
				if streams != (outcome == "admitted") || streams && (rows != nodes || reserved < size) {
					t.Errorf("transaction=%v %s as %s: %s after %d rows, reserving at most %d bytes", explicit, label, shape.name, outcome, rows, reserved)
				}
				require.Eventually(t, func() bool { return policy.Reserved() == 0 }, 10*time.Second, 10*time.Millisecond, "%s: bytes stay reserved", shape.name)
			}
		}
	}
}
