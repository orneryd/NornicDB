package storage_test

// Public transport regression for autocommit index creation. The fill
// hook parks a private build while ordinary writes complete. Publication must
// then reconcile all changed postings before exposing the declaration.
// Both public routes and both write-behind modes use the same native owner.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// publicDDLJoinBudget bounds a wait for a launched public statement.
const publicDDLJoinBudget = 60 * time.Second

// publicDDLStatement is one statement launched through a public client.
type publicDDLStatement struct {
	done chan struct{}
	mu   sync.Mutex
	err  error
}

func launchPublicStatement(run func() ([][]interface{}, error)) *publicDDLStatement {
	statement := &publicDDLStatement{done: make(chan struct{})}
	go func() {
		_, err := run()
		statement.mu.Lock()
		statement.err = err
		statement.mu.Unlock()
		close(statement.done)
	}()
	return statement
}

// join waits for the launched statement's outcome.
func (s *publicDDLStatement) join(t *testing.T, what string) error {
	t.Helper()
	select {
	case <-s.done:
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.err
	case <-time.After(publicDDLJoinBudget):
		t.Fatalf("%s did not return within %s", what, publicDDLJoinBudget)
		return nil
	}
}

// TestPublicDDLCommitSurvivesConcurrentDataWriter runs the regression over both
// public transports, with write-behind off and on.
func TestPublicDDLCommitSurvivesConcurrentDataWriter(t *testing.T) {
	for _, writeBehind := range []bool{false, true} {
		for _, route := range []string{"Bolt", "HTTP"} {
			t.Run(fmt.Sprintf("writeBehind=%v/%s", writeBehind, route), func(t *testing.T) {
				fixture := openProtocolServerFixture(t, protocolServerOptions{writeBehind: writeBehind})
				fixture.seed(t, "CREATE (:W {v:'seed'}), (:W {v:'change'}), (:W {v:'retire'}), (:Other {v:'other'})")
				ddl := pr1655OpenPublicClient(t, fixture.server, route)
				writer := pr1655OpenPublicClient(t, fixture.server, route)

				entered := make(chan struct{})
				release := make(chan struct{})
				var enterOnce, releaseOnce sync.Once
				unpark := func() { releaseOnce.Do(func() { close(release) }) }
				restore := storage.SetSchemaIndexFillHookForTesting(func(name, _ string) error {
					if name != "w_v" {
						return nil
					}
					enterOnce.Do(func() { close(entered) })
					<-release
					return nil
				})
				// A failed assertion leaves no statement parked and no hook set.
				t.Cleanup(func() {
					unpark()
					restore()
				})

				staged := launchPublicStatement(func() ([][]interface{}, error) {
					return ddl.run("CREATE INDEX w_v FOR (n:W) ON (n.v)")
				})
				select {
				case <-entered:
				case <-time.After(publicDDLJoinBudget):
					t.Fatalf("the DDL never entered its index fill within %s", publicDDLJoinBudget)
				}

				data := launchPublicStatement(func() ([][]interface{}, error) {
					return writer.run("CREATE (:W {v:'peer'})")
				})
				select {
				case <-data.done:
					require.NoError(t, data.join(t, "the data writer"))
				case <-time.After(3 * time.Second):
					t.Fatal("the data writer cannot complete while the index fill is parked")
				}
				schema := fixture.engine.GetSchemaForNamespace("nornic")
				_, published := schema.GetCompositeIndex("w_v")
				require.False(t, published, "the partial index must remain private")

				for _, query := range []string{
					"MATCH (n:W {v:'change'}) SET n.v='replaced'",
					"MATCH (n:W {v:'retire'}) REMOVE n:W",
					"MATCH (n:Other {v:'other'}) SET n:W",
				} {
					_, err := writer.run(query)
					require.NoError(t, err)
				}
				unpark()
				require.NoError(t, staged.join(t, "the DDL statement"))

				// A write-behind acknowledgement may complete the data write
				// before its replay applies it: drain through the existing public
				// flush, then assert the published index holds both nodes.
				require.NoError(t, fixture.engine.FlushWriteBehind(context.Background()))
				_, published = schema.GetCompositeIndex("w_v")
				require.True(t, published, "the DDL must publish its index")
				for _, value := range []string{"seed", "peer", "replaced", "other"} {
					ids, err := schema.PropertyIndexLookup(context.Background(), "W", "v", value)
					require.NoError(t, err)
					require.Lenf(t, ids, 1, "the published index must hold the %q node", value)
				}
				for _, value := range []string{"change", "retire"} {
					ids, err := schema.PropertyIndexLookup(context.Background(), "W", "v", value)
					require.NoError(t, err)
					require.Emptyf(t, ids, "the index must retire the %q posting", value)
				}
			})
		}
	}
}
