package storagecensus

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

// entityWriteLocks.latest counts the held locks whose entity a commit the
// transaction's snapshot does not hold already committed: only
// lockEntityForWrite changes it. Snapshot, buffered projection, equality
// population, and conflict validation readers consult it. The index
// selects the lock whose latest flag guards conflict validation, so its writer
// is constrained too. A rogue writer or reader of latest, an unreviewed field
// and a lookalike type still fail.
func TestEntityWriteLockFieldsRetainExactPublicationOwners(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
 type entityWriteLock struct{latest bool}
 type entityWriteLocks struct { held []entityWriteLock; index map[string]int; latest int; unreviewed int }
 type entityWriteLocksLookalike struct { held []entityWriteLock; index map[string]int; latest int }
 type BadgerTransaction struct{entityLocks entityWriteLocks}
 type lookalikeHolder struct{locks entityWriteLocksLookalike}
 func(l *entityWriteLocks)add(key string)*entityWriteLock{l.held=append(l.held,entityWriteLock{});if l.index!=nil{l.index[key]=len(l.held)-1};return &l.held[len(l.held)-1]}
 func(l *entityWriteLocks)find(key string)*entityWriteLock{if l.index!=nil{if at,found:=l.index[key];found{return &l.held[at]}};for at:=range l.held{if at==0{return &l.held[at]}};return nil}
 func(tx *BadgerTransaction)lockEntityForWrite(){held:=tx.entityLocks.add("k");held.latest=true;tx.entityLocks.latest++}
 func(tx *BadgerTransaction)readsLatestLocked()bool{return tx.entityLocks.latest!=0}
 func(tx *BadgerTransaction)enrollCommittedWriteLocked()bool{return tx.entityLocks.latest!=0}
 func(tx *BadgerTransaction)nodesAheadOfIndexesLocked()bool{return tx.entityLocks.latest!=0}
 func(tx *BadgerTransaction)writesOldImageLocked()bool{return tx.entityLocks.latest!=0}
 func(tx *BadgerTransaction)mergePendingAdjacentEdgesLocked()bool{return tx.entityLocks.latest!=0}
 func(tx *BadgerTransaction)ReadBufferedNodeProjection()bool{return tx.entityLocks.latest!=0}
 func(tx *BadgerTransaction)mutationReadCutAdvancedLocked()bool{return tx.entityLocks.latest!=0}
 func(tx *BadgerTransaction)populationEqualityCandidates()bool{return tx.entityLocks.latest!=0}
 func rogueWrite(tx *BadgerTransaction){tx.entityLocks.latest++}
 func rogueRead(tx *BadgerTransaction)int{return tx.entityLocks.latest}
 func rogueIndex(tx *BadgerTransaction){tx.entityLocks.index["k"]=0}
 func unreviewedWrite(tx *BadgerTransaction){tx.entityLocks.unreviewed++}
 func lookalikeWrite(h *lookalikeHolder){h.locks.latest++;h.locks.index["k"]=0}
 `, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	r := &Report{}
	(&analysis{p: p}).checkFields(r)
	text := strings.Join(r.Violations, "\n")
	name := "pkg/storage.entityWriteLocks.latest"
	row, ok := classOf(name)
	require.True(t, ok)
	require.Equal(t, "publication-order", row.class)
	require.Equal(t, []string{"pkg/storage.BadgerTransaction.lockEntityForWrite"}, row.owners)
	readers := []string{
		"pkg/storage.BadgerTransaction.readsLatestLocked",
		"pkg/storage.BadgerTransaction.enrollCommittedWriteLocked",
		"pkg/storage.BadgerTransaction.mergePendingAdjacentEdgesLocked",
		"pkg/storage.BadgerTransaction.nodesAheadOfIndexesLocked",
		"pkg/storage.BadgerTransaction.writesOldImageLocked",
		"pkg/storage.BadgerTransaction.ReadBufferedNodeProjection",
		"pkg/storage.BadgerTransaction.mutationReadCutAdvancedLocked",
		"pkg/storage.BadgerTransaction.populationEqualityCandidates",
		"pkg/storage.BadgerTransaction.StreamNodesWithOptions",
	}
	require.ElementsMatch(t, readers, row.readers)
	for _, misuse := range []struct{ kind, caller string }{{"change", "rogueWrite"}, {"read", "rogueRead"}} {
		found := false
		for _, violation := range r.Violations {
			found = found || strings.Contains(violation, "unowned publication-order "+misuse.kind+": "+name) && strings.Contains(violation, "in pkg/storage."+misuse.caller)
		}
		require.True(t, found, "%s must reject %s in %s", name, misuse.kind, misuse.caller)
	}
	require.NotContains(t, text, "in pkg/storage.BadgerTransaction.lockEntityForWrite")
	for _, reader := range readers {
		require.NotContains(t, text, "in "+reader)
	}
	index, ok := classOf("pkg/storage.entityWriteLocks.index")
	require.True(t, ok, "the lock lookup index is reviewed, so it is not an unclassified field")
	require.Equal(t, "publication-order", index.class)
	require.Equal(t, []string{"pkg/storage.entityWriteLocks.add"}, index.owners)
	require.Contains(t, text, "unowned publication-order change: pkg/storage.entityWriteLocks.index")
	require.NotContains(t, text, "in pkg/storage.entityWriteLocks.add")
	require.NotContains(t, text, "in pkg/storage.entityWriteLocks.find")
	require.Contains(t, text, "unclassified field: pkg/storage.entityWriteLocks.unreviewed is changed")
	_, ok = classOf("pkg/storage.entityWriteLocksLookalike.latest")
	require.False(t, ok)
	_, ok = classOf("pkg/storage.entityWriteLocksLookalike.index")
	require.False(t, ok)
	require.Contains(t, text, "unclassified field: pkg/storage.entityWriteLocksLookalike.latest is changed")
	require.Contains(t, text, "unclassified field: pkg/storage.entityWriteLocksLookalike.index is changed")
}
