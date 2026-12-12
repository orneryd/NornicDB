package storage

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestReplayNodeSizeMatchesStoredFrame(t *testing.T) {
	for _, projected := range []bool{false, true} {
		for _, experimental := range []bool{false, true} {
			t.Run(fmt.Sprintf("projected=%t/experimental=%t", projected, experimental), func(t *testing.T) {
				opts := BadgerOptions{InMemory: true, Projected: projected, ExperimentalLayout: experimental}
				b, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
				require.NoError(t, err)
				require.NoError(t, b.withUpdate(t.Context(), updateRequest{}, func(txn *badger.Txn) error {
					values := []any{
						nil, []byte(nil), []byte{},
						strings.Repeat("x", 127), bytes.Repeat([]byte{13}, 128),
						strings.Repeat("x", maxNodeSize), bytes.Repeat([]byte{1}, 1<<20),
						[]any{int64(17), time.Unix(17000, 11).UTC()},
						map[string]any{"array": []int64{0, -1, 1}},
					}
					for i, value := range values {
						node := &Node{ID: NodeID(fmt.Sprintf("test:n%d", i)), Properties: map[string]any{"payload": value}, ChunkEmbeddings: [][]float32{{0.25, 0.5}}}
						want, storedSeparate, writeErr := b.encodeNodeInTxn(txn, "test", node)
						got, separate, err := b.nodeFrameInTxn(txn, "test", node, true)
						require.NoError(t, writeErr)
						require.NoError(t, err)
						require.Equal(t, len(want), got.size)
						require.Equal(t, storedSeparate, separate)
						if !projected {
							require.Nil(t, got.data)
						}
						states := commitStates{nodes: map[NodeID]commitEntityState[*Node]{node.ID: {after: node}}}
						require.NoError(t, b.replayedBodyLimitError(t.Context(), txn, txn, "test", states, int64(len(want))))
						require.ErrorIs(t, b.replayedBodyLimitError(t.Context(), txn, txn, "test", states, int64(len(want)-1)), ErrStoreValueTooLarge)
					}
					invalid := &Node{ID: "test:invalid", Properties: map[string]any{"payload": make(chan int)}}
					_, _, writeErr := b.encodeNodeInTxn(txn, "test", invalid)
					require.Error(t, writeErr)
					_, _, measureErr := b.nodeFrameInTxn(txn, "test", invalid, true)
					require.EqualError(t, measureErr, writeErr.Error())
					return nil
				}))
			})
		}
	}
}
