package storage

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

const (
	killStepEnv = "NORNICDB_TEST_KILL_STEP"
	killRootEnv = "NORNICDB_TEST_KILL_ROOT"
	killKeepEnv = "NORNICDB_TEST_KILL_RETENTION"
)

// The steps of a snapshot at which TestKillAtEachStepOfASnapshotKeepsEveryWrite
// kills the process, besides those the journal names itself.
const (
	killSealed    = "the journal is sealed at the cut"
	killHalf      = "half of the snapshot is written"
	killPublished = "the snapshot is published"
	killRead      = "the finished files are read"
	killDone      = "the snapshot is done"
	killLater     = "later writes"
)

// A process that is killed at any step of a snapshot leaves files that open
// again, and from which every write it had acknowledged can be recovered even if
// the native store is lost. The writes go on while the snapshot is written.
func TestKillAtEachStepOfASnapshotKeepsEveryWrite(t *testing.T) {
	if step := os.Getenv(killStepEnv); step != "" {
		writeUntilKilled(t, step)
		return
	}
	for _, retention := range []time.Duration{0, time.Hour} {
		for _, step := range []string{killSealed, killHalf, killPublished, killRead, string(walStepMoved), string(walStepListed), string(walStepRetire), string(walStepDelete), killDone, killLater} {
			if retention > 0 && step == string(walStepDelete) {
				continue // retention keeps every file
			}
			t.Run(fmt.Sprintf("retention=%v/%s", retention, step), func(t *testing.T) {
				root := t.TempDir()
				acknowledged := killAt(t, root, step, retention)
				require.GreaterOrEqual(t, len(acknowledged), 40)

				// The untouched files, without the native store.
				lost := t.TempDir()
				copyFiles(t, filepath.Join(root, "wal"), filepath.Join(lost, "wal"))
				copyFiles(t, filepath.Join(root, "snapshots"), filepath.Join(lost, "snapshots"))
				source := RecoverySource{SnapshotDir: filepath.Join(lost, "snapshots"), JournalDir: filepath.Join(lost, "wal")}
				point, err := source.RecoveryPoint(t.Context())
				require.NoError(t, err)
				require.NoError(t, point.Refused)
				recovered, err := fixtureowner.OwnResult[*MemoryEngine](t, ErrStorageClosed)(RecoverFromWAL(t.Context(), source.JournalDir, point.Path))
				require.NoError(t, err)
				requireWrites(t, recovered, acknowledged)

				// The store itself, and its next snapshot.
				lab := &snapshotDueLab{t: t, root: root, retention: retention}
				lab.open()
				requireWrites(t, lab, acknowledged)
				require.NoError(t, lab.createSnapshotAndCompactAt(t.Context(), saveCompactionSnapshot, lab.snapshotDir, true))
				lab.set("after the kill", map[string]any{"rev": int64(1)})
				unfinished, err := filepath.Glob(filepath.Join(lab.snapshotDir, "*.tmp"))
				require.NoError(t, err)
				require.Empty(t, unfinished)
			})
		}
	}
}

func requireWrites(t *testing.T, engine interface {
	GetNode(context.Context, NodeID) (*Node, error)
}, acknowledged map[string]int64) {
	t.Helper()
	for id, rev := range acknowledged {
		node, err := engine.GetNode(t.Context(), NodeID("test:"+id))
		require.NoError(t, err, "%s: an acknowledged write is lost", id)
		require.GreaterOrEqual(t, node.Properties["rev"], rev, "%s: an acknowledged write is lost", id)
		require.Len(t, node.Properties["text"], killTextSize)
	}
}

// killAt runs this test in a process of its own, kills it when it reports the
// step, and returns the writes it had acknowledged.
func killAt(t *testing.T, root, step string, retention time.Duration) map[string]int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKillAtEachStepOfASnapshotKeepsEveryWrite$", "-test.count=1")
	child.Env = append(os.Environ(), killStepEnv+"="+step, killRootEnv+"="+root, killKeepEnv+"="+retention.String())
	out, err := child.StdoutPipe()
	require.NoError(t, err)
	child.Stderr = os.Stderr
	require.NoError(t, child.Start())
	acknowledged := map[string]int64{}
	reached := false
	var output strings.Builder
	for lines := bufio.NewScanner(out); !reached && lines.Scan(); {
		var id string
		var rev int64
		switch line := lines.Text(); {
		case line == "REACHED":
			reached = true
			require.NoError(t, child.Process.Kill())
		default:
			if n, _ := fmt.Sscanf(line, "ACKNOWLEDGED %s %d", &id, &rev); n == 2 {
				acknowledged[id] = rev
			} else {
				output.WriteString(line + "\n")
			}
		}
	}
	_ = child.Wait()
	require.True(t, reached, "the process ended before the step: %s", output.String())
	return acknowledged
}

const killTextSize = 64 << 10

// writeUntilKilled is the process that gets killed.
func writeUntilKilled(t *testing.T, step string) {
	retention, err := time.ParseDuration(os.Getenv(killKeepEnv))
	require.NoError(t, err)
	lab := newSnapshotDueLab(t)
	require.NoError(t, lab.Close())
	lab.root, lab.retention, lab.syncMode = os.Getenv(killRootEnv), retention, "immediate"
	lab.open()
	text := strings.Repeat("t", killTextSize)
	write := func(from, to int, rev int64) {
		for i := from; i < to; i++ {
			id := fmt.Sprintf("doc-%d", i)
			lab.set(id, map[string]any{"rev": rev, "text": text})
			fmt.Printf("ACKNOWLEDGED %s %d\n", id, rev)
		}
	}
	armed := false
	at := func(name string) {
		if armed && name == step {
			fmt.Println("REACHED")
			select {}
		}
	}
	write(0, 40, 0)
	require.Len(t, lab.check(), 1)
	write(0, 30, 1) // some 2 MiB before the cut
	armed = true
	lab.wal.atStep = func(reached walStep) error { at(string(reached)); return nil }
	lab.wal.beforeSnapshotLock = func() { at(killRead) }
	require.NoError(t, lab.createSnapshotAndCompactAt(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
		at(killSealed)
		write(20, 50, 2) // as much behind it, while the snapshot is written
		if err := saveCompactionSnapshot(ctx, snapshot, path); err != nil {
			return err
		}
		if step == killHalf {
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, os.Remove(path))
			require.NoError(t, os.WriteFile(path+".tmp", raw[:len(raw)/2], 0o600))
			at(killHalf)
		}
		at(killPublished)
		return nil
	}, lab.snapshotDir, true))
	at(killDone)
	write(0, 5, 3)
	at(killLater)
	t.Fatalf("the step was not reached: %s", step)
}
