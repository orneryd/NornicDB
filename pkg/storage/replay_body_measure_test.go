package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

type replaySizeProperty struct {
	calls  int
	refuse error
}

func (*replaySizeProperty) PropertyValueKind() string { return "point" }

func (p *replaySizeProperty) EncodeMsgpack(encoder *msgpack.Encoder) error {
	writer, ok := encoder.Writer().(*bytes.Buffer)
	if !ok || writer.Len() != 0 {
		return fmt.Errorf("expected an empty value buffer, got %T", encoder.Writer())
	}
	p.calls++
	if p.refuse != nil {
		return p.refuse
	}
	return encoder.EncodeString("custom")
}

// The oracle is the actual stored body. Measuring the bytes must still invoke
// the value encoder and surface its errors each time the WAL asks.
func TestReplayAdmissionMatchesStoredBody(t *testing.T) {
	for _, projected := range []bool{false, true} {
		for _, experimental := range []bool{false, true} {
			t.Run(fmt.Sprintf("projected=%t/experimental=%t", projected, experimental), func(t *testing.T) {
				engine, err := testfixture.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{
					InMemory: true, Projected: projected, ExperimentalLayout: experimental,
				}))
				require.NoError(t, err)
				txn, ts, err := engine.db.beginTxn(true)
				require.NoError(t, err)
				t.Cleanup(func() { txn.Discard(); engine.db.endRead(ts) })
				for _, kind := range []string{"node", "relationship"} {
					t.Run(kind, func(t *testing.T) {
						custom := new(replaySizeProperty)
						props := map[string]any{"payload": strings.Repeat("x", 128<<10), "value": custom}
						var op Operation
						var size int
						if kind == "node" {
							n := &Node{ID: "test:a", Properties: props}
							op = Operation{Type: OpCreateNode, Node: n}
							body, _, err := engine.nodeFrameInTxn(txn, "test", n, false)
							require.NoError(t, err)
							size = len(body.data)
						} else {
							e := &Edge{ID: "test:e", Type: "LINK", StartNode: "test:a", EndNode: "test:b", Properties: props}
							op = Operation{Type: OpCreateEdge, Edge: e}
							body, err := engine.encodeEdgeInTxn(txn, "test", e)
							require.NoError(t, err)
							size = len(body)
						}
						states, err := newCommitStates(t.Context(), []Operation{op})
						require.NoError(t, err)
						measure := func(ctx context.Context, limit int) error {
							return engine.replayedBodyLimitError(ctx, txn, txn, "test", states, int64(limit))
						}
						require.Equal(t, 1, custom.calls)
						require.NoError(t, measure(t.Context(), size))
						require.ErrorIs(t, measure(t.Context(), size-1), ErrStoreValueTooLarge)
						custom.refuse = errors.New("property encoder refused")
						require.ErrorIs(t, measure(t.Context(), size), custom.refuse)
						require.Equal(t, 4, custom.calls)
						ctx, cancel := context.WithCancel(t.Context())
						cancel()
						require.ErrorIs(t, measure(ctx, size), context.Canceled)
						require.Equal(t, 4, custom.calls)
					})
				}
			})
		}
	}
}

func TestProjectedPropertyChecksumOnlyForStoredFrames(t *testing.T) {
	engine := newTestEngine(t)
	props := map[string]any{"data": strings.Repeat("x", 128<<10)}
	require.NoError(t, engine.withUpdate(t.Context(), updateRequest{}, func(txn *badger.Txn) error {
		var stored tokenizedPropertyOutput
		physical, err := engine.writeTokenizedProperties(txn, "test", props, true, &stored)
		require.NoError(t, err)
		require.Len(t, physical, 1)
		r := physical[0]
		want := crc32.Checksum(stored.buf.Bytes()[r.start:r.start+r.length], projectedNodeCRC)
		require.NotZero(t, want)
		require.Equal(t, want, r.crc)

		measured := tokenizedPropertyOutput{measureOnly: true, preserveValueWriter: true}
		sizes, err := engine.writeTokenizedProperties(txn, "test", props, true, &measured)
		require.NoError(t, err)
		require.Len(t, sizes, 1)
		require.Equal(t, stored.Len(), measured.Len())
		require.Empty(t, measured.buf.Bytes())
		r.crc = 0
		require.Equal(t, r, sizes[0], "the size check needs the region bounds but discards its checksum")
		return nil
	}))
}
