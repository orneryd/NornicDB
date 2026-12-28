package storage

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// stepContext calls at when the backup looks at its context for the n-th time.
type stepContext struct {
	context.Context
	calls atomic.Int64
	n     int64
	at    func()
}

func (c *stepContext) Err() error {
	if c.calls.Add(1) == c.n {
		c.at()
	}
	return c.Context.Err()
}

// attemptContext calls at when takeBackupMoment is about to try: the buffers are
// flushed, and it does not hold the oracles yet.
type attemptContext struct {
	context.Context
	attempts int
	at       func(attempt int)
}

func (c *attemptContext) Err() error {
	if caller, _, _, _ := runtime.Caller(1); strings.HasSuffix(runtime.FuncForPC(caller).Name(), ".takeBackupMoment") {
		c.attempts++
		c.at(c.attempts)
	}
	return c.Context.Err()
}

func setBackupValue(t testing.TB, store *BadgerEngine, id NodeID, value int64) {
	node := &Node{ID: id, Properties: map[string]any{"v": value}}
	if store.writeBehind == nil || id == "test:direct" {
		if err := store.UpdateNode(context.Background(), NodeUpdateRequest{After: node}); err != nil {
			t.Error(err)
		}
		return
	}
	bufferedWrite(t, store, func(tx *BadgerTransaction) error {
		return tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
	})
}

func newBackupMomentStore(t *testing.T, writeBehind bool) *BadgerEngine {
	t.Helper()
	store := newTestEngine(t)
	if writeBehind {
		store = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{lowMemory: true})
	}
	for _, id := range []NodeID{"test:value", "test:direct"} {
		_, err := store.CreateNode(t.Context(), &Node{ID: id, Properties: map[string]any{"v": int64(0)}})
		require.NoError(t, err)
	}
	return store
}

// backupValue restores a backup into target, which it replaces.
func backupValue(t *testing.T, target *BadgerEngine, backup io.Reader, id NodeID) int64 {
	t.Helper()
	require.NoError(t, target.RestoreFrom(t.Context(), backup))
	node, err := target.GetNode(t.Context(), id)
	require.NoError(t, err)
	return node.Properties["v"].(int64)
}

func archiveValues(t *testing.T, target *BadgerEngine, path string, key []byte) map[string]int64 {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	archive, err := ReadDatabaseBackupArchive(file)
	require.NoError(t, err)
	values := map[string]int64{}
	for id := range archive.Stores {
		member, err := archive.OpenMember(id, key)
		require.NoError(t, err)
		values[id] = backupValue(t, target, member, "test:value")
		require.NoError(t, member.Close())
	}
	return values
}

// A client writes once and, when that is acknowledged, a second time. Wherever in
// the backup that happens, the backup does not hold the second write without the first.
func TestBackupIsOfOneMoment(t *testing.T) {
	const steps = 40
	// each runs one backup per step of it; the client writes at that step.
	each := func(t *testing.T, client func(value int64), backup func(context.Context), check func(step int64)) {
		for step := int64(1); step <= steps; step++ {
			written := make(chan struct{})
			ctx := &stepContext{Context: t.Context(), n: step, at: func() {
				go func() { defer close(written); client(step) }()
				select {
				case <-written:
				case <-time.After(100 * time.Millisecond): // the backup asked under a lock that the client needs
				}
			}}
			backup(ctx)
			if ctx.calls.Load() < step {
				require.Greater(t, step, int64(5), "the client wrote beside the backup")
				return
			}
			<-written
			check(step)
		}
	}
	t.Run("one store with write-behind", func(t *testing.T) {
		store, target := newBackupMomentStore(t, true), newTestEngine(t)
		var image bytes.Buffer
		each(t, func(value int64) {
			setBackupValue(t, store, "test:value", value)
			setBackupValue(t, store, "test:direct", value)
		}, func(ctx context.Context) {
			image.Reset()
			require.NoError(t, store.BackupTo(ctx, &image))
		}, func(step int64) {
			first, second := backupValue(t, target, bytes.NewReader(image.Bytes()), "test:value"), backupValue(t, target, bytes.NewReader(image.Bytes()), "test:direct")
			require.GreaterOrEqual(t, first, second, "step %d", step)
		})
	})
	for name, test := range map[string]struct {
		writeBehind bool
		key         []byte
	}{
		"several stores":                   {},
		"several stores, encrypted":        {key: bytes.Repeat([]byte{7}, 32)},
		"several stores with write-behind": {writeBehind: true},
	} {
		for _, rootFirst := range []bool{true, false} {
			direction := ", the client begins with the root"
			if !rootFirst {
				direction = ", the client ends with the root"
			}
			t.Run(name+direction, func(t *testing.T) {
				first, second := "", uuid.NewString()
				if !rootFirst {
					first, second = second, first
				}
				stores := map[string]*BadgerEngine{first: newBackupMomentStore(t, test.writeBehind), second: newBackupMomentStore(t, test.writeBehind)}
				path, target := filepath.Join(t.TempDir(), "full.backup"), newTestEngine(t)
				each(t, func(value int64) {
					setBackupValue(t, stores[first], "test:value", value)
					setBackupValue(t, stores[second], "test:value", value)
				}, func(ctx context.Context) {
					require.NoError(t, WriteDatabaseBackupArchiveWithKey(ctx, path, map[string]Engine{first: stores[first], second: stores[second]}, test.key))
				}, func(step int64) {
					values := archiveValues(t, target, path, test.key)
					require.GreaterOrEqual(t, values[first], values[second], "step %d", step)
				})
			})
		}
	}
}

// A commit that chose the buffer before the backup began is acknowledged after the
// buffers were flushed, and then a client writes to another store. There is no
// moment until that commit is applied.
func TestBackupMomentSeesACommitThatReachesTheBufferLate(t *testing.T) {
	buffered, direct := newBackupMomentStore(t, true), newBackupMomentStore(t, false)
	reached, resume := make(chan struct{}), make(chan struct{})
	var held atomic.Bool
	require.NoError(t, buffered.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) {
		return func(StoredEntityPublication) (func(), error) { // called after the route is chosen, before AppendCommit
			if held.CompareAndSwap(false, true) {
				close(reached)
				<-resume
			}
			return nil, nil
		}, nil
	}, nil))
	acknowledged := make(chan struct{})
	go func() { defer close(acknowledged); setBackupValue(t, buffered, "test:value", 1) }()
	<-reached
	ctx := &attemptContext{Context: t.Context(), at: func(attempt int) {
		if attempt == 1 {
			close(resume)
			<-acknowledged
			require.Positive(t, buffered.writeBehind.PendingOps(), "the commit is in the buffer")
			setBackupValue(t, direct, "test:value", 1)
		}
	}}
	second, path := uuid.NewString(), filepath.Join(t.TempDir(), "full.backup")
	require.NoError(t, WriteDatabaseBackupArchive(ctx, path, map[string]Engine{"": buffered, second: direct}))
	require.Equal(t, map[string]int64{"": 1, second: 1}, archiveValues(t, newTestEngine(t), path, nil))
	require.Equal(t, 2, ctx.attempts)
}

// A client that writes before every attempt does not keep the backup from its moment.
func TestBackupMomentComesUnderBusyWriters(t *testing.T) {
	store := newBackupMomentStore(t, true)
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := &attemptContext{Context: parent, at: func(attempt int) {
		setBackupValue(t, store, "test:value", int64(attempt))
		if attempt == 20 {
			cancel()
		}
	}}
	var image bytes.Buffer
	require.NoError(t, store.BackupTo(ctx, &image), "no moment in %d attempts", ctx.attempts)
	require.Equal(t, 1, ctx.attempts)
	require.EqualValues(t, 1, backupValue(t, newTestEngine(t), &image, "test:value"))
	requireNoBackupHold(t, store)
}
