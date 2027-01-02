package cypher

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A store can hold two nodes with one value under a UNIQUE constraint, because an earlier
// version did not see that the values are equal. MERGE finds both, as MATCH does.
func TestMergeFindsEachNodeThatSharesAValue(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("write-behind %t", buffered), func(t *testing.T) {
			options := storage.BadgerOptions{DataDir: t.TempDir(), LowMemory: true, WriteBehind: buffered, WriteBehindInterval: time.Hour}
			engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(options))
			require.NoError(t, err)
			for i, duration := range []*CypherDuration{{Minutes: 1}, {Seconds: 60}} {
				_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprint("test:n", i)), Labels: []string{"Doc"}, Properties: map[string]any{"k": duration, "i": int64(i)}})
				require.NoError(t, err)
			}
			require.NoError(t, engine.FlushWriteBehind(t.Context()))
			// The schema's own method does not look at the data.
			require.NoError(t, engine.GetSchemaForNamespace("test").AddConstraint(storage.Constraint{Name: "u", Type: storage.ConstraintUnique, Label: "Doc", Properties: []string{"k"}}))
			require.NoError(t, engine.Close())
			engine, err = fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(options))
			require.NoError(t, err)

			exec := NewStorageExecutor(storage.NewNamespacedEngine(engine, "test"))
			for _, clause := range []string{"MATCH", "MERGE"} {
				for pattern, want := range map[string][][]interface{}{
					"(n:Doc {k: duration('PT60S')})":       {{int64(0)}, {int64(1)}},
					"(n:Doc {k: duration('PT60S'), i: 0})": {{int64(0)}},
					"(n:Doc {k: duration('PT60S'), i: 1})": {{int64(1)}},
				} {
					result, err := exec.Execute(t.Context(), clause+" "+pattern+" RETURN n.i ORDER BY n.i", nil)
					require.NoError(t, err, "%s %s", clause, pattern)
					require.Equal(t, want, result.Rows, "%s %s", clause, pattern)
				}
			}
			result, err := exec.Execute(t.Context(), "MATCH (n:Doc) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(2)}}, result.Rows)
			_, err = exec.Execute(t.Context(), "CREATE (:Doc {k: duration('PT1M')})", nil)
			require.Error(t, err)
			require.NoError(t, engine.Close())
		})
	}
}
