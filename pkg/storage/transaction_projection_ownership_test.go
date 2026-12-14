package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTxReadsProjectedListOwnership(t *testing.T) {
	for _, mode := range []string{"completed", "stopped", "whole"} {
		t.Run(mode, func(t *testing.T) {
			db := newTestMemoryEngine(t)
			ctx := t.Context()
			_, err := db.CreateNode(ctx, &Node{ID: "test:one", Labels: []string{"Doc"}, Properties: map[string]any{"numbers": []int64{1, 2, 3}, "skip": "private"}})
			require.NoError(t, err)
			tx, err := db.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			projection := []string{"numbers"}
			if mode == "whole" {
				projection = nil
			}
			for round := 0; round < 3; round++ {
				visits := 0
				var returned []int64
				err := tx.StreamNodesByLabelProjected(ctx, "Doc", projection, func(row *Node) error {
					visits++
					require.Equal(t, []string{"Doc"}, row.Labels)
					require.Equal(t, []int64{1, 2, 3}, row.Properties["numbers"])
					if projection != nil {
						require.NotContains(t, row.Properties, "skip")
					}
					returned = row.Properties["numbers"].([]int64)
					if mode == "stopped" && round == 0 {
						return ErrIterationStopped
					}
					return nil
				})
				if mode == "stopped" && round == 0 {
					require.ErrorIs(t, err, ErrIterationStopped)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, 1, visits)
				returned[0] = 99
			}
		})
	}
}
