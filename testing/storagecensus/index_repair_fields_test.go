package storagecensus

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

// The current label probe caches only a lower bound on a label population that
// exceeded a candidate bound. The bound selects between two complete candidate
// alternatives, so the transaction-local planning bounds are transaction read
// cache, while unreviewed and lookalike fields still fail.
func TestIndexRepairLabelProbeBoundsAreTransactionReadCache(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
type BadgerTransaction struct {
	indexRepairCurrentLabel string
	indexRepairCurrentLabelGen uint64
	indexRepairCurrentLabelMin int64
	unreviewed uint64
}
func (tx *BadgerTransaction) nodeCandidatesSinceSnapshot() uint64 {
	if tx.indexRepairCurrentLabel == "Person" && tx.indexRepairCurrentLabelGen == 7 && tx.indexRepairCurrentLabelMin > 10 {
		return uint64(tx.indexRepairCurrentLabelMin)
	}
	tx.indexRepairCurrentLabelGen = 7
	tx.indexRepairCurrentLabelMin = 11
	return tx.indexRepairCurrentLabelGen + uint64(tx.indexRepairCurrentLabelMin)
}
func (tx *BadgerTransaction) clearIndexRepairLabelProbesLocked() {
	tx.indexRepairCurrentLabel = ""
	tx.indexRepairCurrentLabelGen = 0
	tx.indexRepairCurrentLabelMin = 0
}
func unreviewedWrite(tx *BadgerTransaction) { tx.unreviewed++ }
type BadgerTransactionLookalike struct { indexRepairCurrentLabelGen, indexRepairCurrentLabelMin int64 }
func (tx *BadgerTransactionLookalike) change() { tx.indexRepairCurrentLabelGen++; tx.indexRepairCurrentLabelMin++ }
func CensusFixtureUses(tx *BadgerTransaction, look *BadgerTransactionLookalike) {
	_ = tx.nodeCandidatesSinceSnapshot()
	tx.clearIndexRepairLabelProbesLocked()
	unreviewedWrite(tx)
	look.change()
}
`, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	analysis := &analysis{p: p}
	r := &Report{}
	analysis.checkFields(r)
	text := strings.Join(r.Violations, "\n")
	for _, field := range []string{"indexRepairCurrentLabelGen", "indexRepairCurrentLabelMin"} {
		name := "pkg/storage.BadgerTransaction." + field
		row, ok := classOf(name)
		require.True(t, ok, name)
		require.Equal(t, "transaction read cache", row.class, name)
		require.Empty(t, row.owners, name)
		require.Empty(t, row.readers, name)
		require.NotContains(t, text, "unclassified field: "+name+" ")
		look := "pkg/storage.BadgerTransactionLookalike." + field
		_, ok = classOf(look)
		require.False(t, ok, look)
		require.Contains(t, text, "unclassified field: "+look+" ")
	}
	require.Contains(t, text, "unclassified field: pkg/storage.BadgerTransaction.unreviewed ")
	writes := map[string]int{}
	for _, w := range r.FieldWrites {
		if strings.HasPrefix(w.Field, "pkg/storage.BadgerTransaction.indexRepair") {
			require.Equal(t, "transaction read cache", w.Class, w.Field)
			writes[w.Field]++
		}
	}
	require.Equal(t, map[string]int{
		"pkg/storage.BadgerTransaction.indexRepairCurrentLabelGen": 2,
		"pkg/storage.BadgerTransaction.indexRepairCurrentLabelMin": 2,
	}, writes, "the fixture must expose every allowed bound write")
}

// The node index generation keeps its two scope owners. Only the node
// generation admits the candidate planner as a reader; the edge
// generation keeps its snapshot-capture reader only.
func TestIndexNodesGenerationReadersAreFieldSpecific(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
type durableCacheState struct {
	indexNodesGeneration uint64
	indexEdgesGeneration uint64
	unreviewed uint64
}
type BadgerEngine struct { durableCaches durableCacheState }
func (b *BadgerEngine) issueDurableCacheScope() {
	b.durableCaches.indexNodesGeneration++
	b.durableCaches.indexEdgesGeneration++
}
func (state *durableCacheState) clearIndexScopeLocked() {
	state.indexNodesGeneration++
	state.indexEdgesGeneration++
}
type BadgerTransaction struct{}
func (tx *BadgerTransaction) snapshotIndexChanges(state *durableCacheState) uint64 {
	return state.indexNodesGeneration + state.indexEdgesGeneration
}
func (tx *BadgerTransaction) nodeCandidatesSinceSnapshot(state *durableCacheState) uint64 {
	return state.indexNodesGeneration
}
func rogueWrite(state *durableCacheState) { state.indexNodesGeneration++; state.indexEdgesGeneration++ }
func rogueRead(state *durableCacheState) (uint64, uint64) { return state.indexNodesGeneration, state.indexEdgesGeneration }
func unreviewedWrite(state *durableCacheState) { state.unreviewed++ }
type durableCacheStateLookalike struct { indexNodesGeneration, indexEdgesGeneration uint64 }
func (state *durableCacheStateLookalike) change() { state.indexNodesGeneration++; state.indexEdgesGeneration++ }
func CensusFixtureUses(b *BadgerEngine, state *durableCacheState, tx *BadgerTransaction, look *durableCacheStateLookalike) {
	b.issueDurableCacheScope()
	state.clearIndexScopeLocked()
	_ = tx.snapshotIndexChanges(state)
	_ = tx.nodeCandidatesSinceSnapshot(state)
	rogueWrite(state)
	_, _ = rogueRead(state)
	unreviewedWrite(state)
	look.change()
}
`, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	r := &Report{}
	(&analysis{p: p}).checkFields(r)
	text := strings.Join(r.Violations, "\n")
	owners := []string{"pkg/storage.BadgerEngine.issueDurableCacheScope", "pkg/storage.durableCacheState.clearIndexScopeLocked"}
	expected := map[string][]string{
		"pkg/storage.durableCacheState.indexNodesGeneration": {"pkg/storage.BadgerTransaction.snapshotIndexChanges", "pkg/storage.BadgerTransaction.nodeCandidatesSinceSnapshot"},
		"pkg/storage.durableCacheState.indexEdgesGeneration": {"pkg/storage.BadgerTransaction.snapshotIndexChanges"},
	}
	for field, readers := range expected {
		row, ok := classOf(field)
		require.True(t, ok, field)
		require.Equal(t, "publication-order", row.class, field)
		require.ElementsMatch(t, owners, row.owners, field)
		require.Equal(t, readers, row.readers, field)
		for _, misuse := range []struct{ kind, caller string }{{"change", "rogueWrite"}, {"read", "rogueRead"}} {
			found := false
			for _, violation := range r.Violations {
				found = found || strings.Contains(violation, "unowned publication-order "+misuse.kind+": "+field) && strings.Contains(violation, "in pkg/storage."+misuse.caller)
			}
			require.True(t, found, "%s must reject %s in %s", field, misuse.kind, misuse.caller)
		}
	}
	for _, allowed := range []string{
		"pkg/storage.BadgerEngine.issueDurableCacheScope",
		"pkg/storage.durableCacheState.clearIndexScopeLocked",
		"pkg/storage.BadgerTransaction.snapshotIndexChanges",
		"pkg/storage.BadgerTransaction.nodeCandidatesSinceSnapshot",
	} {
		require.NotContains(t, text, "in "+allowed+" ", "allowed reader or owner %s must pass", allowed)
	}
	for _, field := range []string{"pkg/storage.durableCacheState.unreviewed", "pkg/storage.durableCacheStateLookalike.indexNodesGeneration", "pkg/storage.durableCacheStateLookalike.indexEdgesGeneration"} {
		require.Contains(t, text, "unclassified field: "+field+" ")
	}
}
