package storage

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	badger "github.com/orneryd/hbdb"
	"github.com/stretchr/testify/require"
)

const writeBehindCrashDir = "NORNIC_HBDB_WRITEBEHIND_CRASH_DIR"

func TestHBDBWriteBehindCrash(t *testing.T) {
	const id NodeID = "test:write-behind-kill"
	if dir := os.Getenv(writeBehindCrashDir); dir != "" {
		engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{
			dataDir: dir, wal: true,
		})
		ctx := t.Context()
		for version := int64(1); version <= 3; version++ {
			tx := bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
				if version == 1 {
					_, err := tx.CreateNode(ctx, &Node{ID: id, Labels: []string{"Crash"}, Properties: map[string]any{"v": version}})
					return err
				}
				node, err := tx.GetNode(ctx, id)
				if err != nil {
					return err
				}
				before := CopyNode(node)
				node.Properties["v"] = version
				return tx.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: node, Policy: ClientNodeEdits})
			})
			require.True(t, tx.AcknowledgedBuffered())
			got, err := engine.GetNode(ctx, id)
			require.NoError(t, err)
			require.EqualValues(t, version, got.Properties["v"])
		}
		// Prove the writes are in the overlay and journal when the child is
		// killed. Use the actual ACK policy without an extra sync or Close.
		require.Positive(t, engine.writeBehind.PendingOps())
		require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
			options := badger.DefaultIteratorOptions
			options.PrefetchValues = false
			it := txn.NewIterator(options)
			defer it.Close()
			prefix := []byte{prefixNode}
			it.Seek(prefix)
			require.False(t, it.ValidForPrefix(prefix), "the child already materialized its acknowledged node")
			return nil
		}))
		fmt.Println("ACK write-behind 3")
		_, _ = io.Copy(io.Discard, os.Stdin)
		t.Fatal("parent stopped the child without killing it")
	}
	dir := t.TempDir()
	childBin := os.Getenv("NORNIC_HBDB_WRITEBEHIND_CHILD_BIN")
	if childBin == "" {
		childBin = os.Args[0]
	}
	child := exec.CommandContext(t.Context(), childBin, "-test.run=^TestHBDBWriteBehindCrash$")
	child.Env = append(os.Environ(), writeBehindCrashDir+"="+dir)
	var stderr bytes.Buffer
	child.Stderr = &stderr
	stdout, err := child.StdoutPipe()
	require.NoError(t, err)
	_, err = child.StdinPipe() // Hold the child at the acknowledgement boundary.
	require.NoError(t, err)
	require.NoError(t, child.Start())
	t.Cleanup(func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	})
	ack := make(chan bool, 1)
	var childOutput bytes.Buffer
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "ACK write-behind 3" {
				ack <- true
				return
			}
			fmt.Fprintln(&childOutput, scanner.Text())
		}
		ack <- false
	}()
	select {
	case ready := <-ack:
		if !ready {
			_ = child.Wait()
			t.Fatalf("child exited before acknowledging pending writes:\n%s%s", childOutput.String(), stderr.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("child did not reach the acknowledgement boundary")
	}
	require.NoError(t, child.Process.Kill())
	require.Error(t, child.Wait())
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: dir, wal: true})
	n, err := RecoverBufferedCommitsAtOpen(engine, engine.bufferedCommitWAL)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	node, err := engine.GetStoredNode(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 3, node.Properties["v"])
	count, err := engine.NodeCountByLabelInNamespace(t.Context(), "test", "Crash")
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
	n, err = RecoverBufferedCommitsAtOpen(engine, engine.bufferedCommitWAL)
	require.NoError(t, err)
	require.Zero(t, n, "reopening the WAL again must not duplicate replay")
}

func BenchmarkHBDBWriteBehindReadWrite(b *testing.B) {
	const id NodeID = "test:write-behind-benchmark"
	for _, mixed := range []bool{false, true} {
		name := "pending-read"
		if mixed {
			name = "mixed-7-reads-1-write"
		}
		b.Run(name, func(b *testing.B) {
			engine := newWriteBehindTestEngine(b, time.Hour, writeBehindTestOptions{manualDrain: true, wal: true})
			ctx := context.Background()
			bufferedCreate(b, engine, &Node{ID: id, Labels: []string{"Bench"}, Properties: map[string]any{"v": int64(0)}})
			require.Positive(b, engine.writeBehind.PendingOps())
			read := func(want int64) {
				got, err := engine.GetNode(ctx, id)
				if err != nil || got.Properties["v"] != want {
					b.Fatalf("read after ACK version %d: %v, %v", want, got, err)
				}
			}
			update := func(version int64) {
				tx := bufferedWrite(b, engine, func(tx *BadgerTransaction) error {
					node, err := tx.GetNode(ctx, id)
					if err != nil {
						return err
					}
					before := CopyNode(node)
					node.Properties["v"] = version
					return tx.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: node, Policy: ClientNodeEdits})
				})
				if !tx.AcknowledgedBuffered() {
					b.Fatal("update bypassed write-behind")
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			version := int64(0)
			for i := 0; i < b.N; i++ {
				if mixed && i%8 == 0 {
					version++
					update(version)
					if version%64 == 0 {
						if err := engine.FlushWriteBehind(ctx); err != nil {
							b.Fatal(err)
						}
					}
				} else {
					read(version)
				}
			}
			b.StopTimer()
			require.NoError(b, engine.FlushWriteBehind(ctx))
			node, err := engine.GetStoredNode(ctx, id)
			require.NoError(b, err)
			require.EqualValues(b, version, node.Properties["v"])
		})
	}
}
