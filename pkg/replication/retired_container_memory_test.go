package replication

import (
	"runtime"
	"testing"
	"time"
	"weak"

	hbdbreplication "github.com/orneryd/hbdb/replication"
	"github.com/stretchr/testify/require"
)

func TestRetiredReplicationWALCollectible(t *testing.T) {
	owner := &StorageAdapter{}
	reference := func() weak.Pointer[WALEntry] {
		entry := &WALEntry{Position: 1}
		owner.memWAL = []*WALEntry{entry}
		ref := weak.Make(entry)
		owner.PruneWALEntries(1)
		return ref
	}()
	runtime.GC()
	require.Nil(t, reference.Value())
	runtime.KeepAlive(owner)
}

func TestRetiredReplicationBatchCollectible(t *testing.T) {
	writer, err := hbdbreplication.NewJournalWriter[*walWriteRequest](1, 1, time.Hour)
	require.NoError(t, err)
	reference := func() weak.Pointer[walWriteRequest] {
		request := &walWriteRequest{done: make(chan walCompletion, 1)}
		ref := weak.Make(request)
		require.NoError(t, writer.Enqueue(request))
		writer.CloseAdmission()
		stop := make(chan struct{})
		close(stop)
		writer.Run(stop, func(batch []*walWriteRequest) {
			require.Len(t, batch, 1)
			batch[0].complete(walCompletion{position: 1})
		}, nil)
		require.Equal(t, uint64(1), (<-request.done).position)
		return ref
	}()
	runtime.GC()
	require.Nil(t, reference.Value())
	runtime.KeepAlive(writer)
}

func TestRetiredRaftConflictTailCollectible(t *testing.T) {
	owner, _ := newCoverageRaftReplicator(t)
	owner.currentTerm = 1
	reference := func() weak.Pointer[RaftLogEntry] {
		retired := &RaftLogEntry{Index: 2, Term: 1}
		owner.log = []*RaftLogEntry{{Index: 0}, {Index: 1, Term: 1}, retired}
		ref := weak.Make(retired)
		response := owner.handleAppendEntriesRequest(&AppendEntriesRequest{
			Term: 2, LeaderID: "leader", PrevLogIndex: 0,
			Entries: []*RaftLogEntry{{Index: 1, Term: 2}},
		})
		require.True(t, response.Success)
		require.Len(t, owner.log, 2)
		return ref
	}()
	runtime.GC()
	require.Nil(t, reference.Value())
	runtime.KeepAlive(owner)
}
