package storage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestCompactWALOwnedWire(t *testing.T) {
	for _, distinct := range []int{0, 1, 2, 6, 10} {
		var ops []Operation
		for i := range 14 {
			blob := strings.Repeat("ABC", 24<<10)
			if i < distinct {
				blob = strings.Repeat(fmt.Sprint(i%10), 70<<10)
			}
			ops = append(ops, Operation{Type: OpUpdateNode, Node: &Node{ID: "test:a", Properties: map[string]any{"blob": blob, "rev": int64(i)}}})
		}
		req := EntityTransactionRequest{Namespace: "test", LogicalID: "compact-owned-wire", Mode: CommitModeExplicit, Operations: ops}
		orig, err := EncodeEntityTransaction(req)
		require.NoError(t, err)
		full := make([]byte, len(orig), len(orig)+4096)
		copy(full, orig)
		want := compactWALPropertyPayload(orig, ops)
		got := compactWALProperties(full, ops, true)
		require.Equal(t, want, got)
		buf, private, used := compactReplayBuffers(full, got)
		require.Equal(t, len(got) <= max(len(full), cap(full)-walCompactEnvelopeAllowance)/3, used)
		if used {
			require.Same(t, &full[:cap(full)][cap(full)-len(got)], &got[0])
			require.Equal(t, len(private), cap(private))
			require.Equal(t, len(got), cap(got))
			buf.Write(bytes.Repeat([]byte{22}, buf.Cap()+30))
			clear(got)
			expanded, err := expandWALPropertyPayload(private)
			require.NoError(t, err)
			require.Equal(t, orig, expanded)
		} else {
			require.Equal(t, orig, private)
		}
	}
}

func TestCompactWALOwnedMutatingOuterCodec(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_MUTATING_WAL_CODEC") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCompactWALOwnedMutatingOuterCodec$", "-test.v")
		cmd.Env = append(os.Environ(), "NORNICDB_TEST_MUTATING_WAL_CODEC=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return
	}
	b := newTestEngine(t)
	ctx := t.Context()
	const id NodeID = "test:compact"
	blob := strings.Repeat("x", 32<<10)
	_, err := b.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"blob": blob}})
	require.NoError(t, err)
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	for i := range 7 {
		journalReplayUpdate(t, ctx, tx, id, func(n *Node) { n.Properties["rev"] = int64(i) })
	}
	p, err := tx.PrepareEntityCommit(ctx, EntityCommitRequest{LogicalID: "parked-overwrite"})
	require.NoError(t, err)
	defer p.Abort()
	enc := new(valueEncoder)
	h, full, err := acceptEntityCommit(ctx, b, EntityTransactionRequest{Prepared: p}, enc)
	require.NoError(t, err)
	defer h.Settled()
	compact := compactWALProperties(full, p.operations, true)
	buf, private, ok := compactReplayBuffers(full, compact)
	require.True(t, ok)
	require.True(t, h.begin())
	h.park(context.Canceled)
	invoked := 0
	msgpack.Register([]byte(nil), func(e *msgpack.Encoder, value reflect.Value) error {
		invoked++
		data := value.Bytes()
		if err := e.EncodeBytes(data); err != nil {
			return err
		}
		clear(data)
		return nil
	}, nil)
	_, err = marshalWALRecoveryPayload(buf, &walEntityCommitData{Payload: compact})
	require.NoError(t, err)
	require.Positive(t, invoked)
	require.Equal(t, make([]byte, len(compact)), compact)
	clear(buf.Bytes())
	lease := walEntityPayloadLease{encoder: enc, data: private, compact: true}
	require.NoError(t, lease.apply(ctx, h))
	got, err := b.GetStoredNode(ctx, id)
	require.NoError(t, err)
	require.Equal(t, blob, got.Properties["blob"])
	require.Equal(t, int64(6), got.Properties["rev"])
}
