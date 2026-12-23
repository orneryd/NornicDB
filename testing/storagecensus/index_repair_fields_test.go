package storagecensus

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

// The snapshot and current label probes cache only a lower bound on a label
// population that exceeded a candidate bound. Each bound selects between two
// complete candidate alternatives, so the transaction-local planning bounds
// are transaction read cache, while unreviewed and lookalike fields still fail.
func TestIndexRepairLabelProbeBoundsAreTransactionReadCache(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
type BadgerTransaction struct {
	indexRepairSnapshotLabel string
	indexRepairSnapshotLabelMin int64
	indexRepairCurrentLabel string
	indexRepairCurrentLabelGen uint64
	indexRepairCurrentLabelMin int64
	unreviewed uint64
}
func (tx *BadgerTransaction) ReconcileNodeIndexCandidates() int64 {
	skip := tx.indexRepairSnapshotLabel == "Person" && tx.indexRepairSnapshotLabelMin > 10
	if !skip {
		if tx.indexRepairSnapshotLabel != "Person" {
			tx.indexRepairSnapshotLabel = "Person"
			tx.indexRepairSnapshotLabelMin = 0
		}
		if bound := int64(11); bound > tx.indexRepairSnapshotLabelMin {
			tx.indexRepairSnapshotLabelMin = bound
		}
	}
	return tx.indexRepairSnapshotLabelMin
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
	tx.indexRepairSnapshotLabel = ""
	tx.indexRepairSnapshotLabelMin = 0
	tx.indexRepairCurrentLabel = ""
	tx.indexRepairCurrentLabelGen = 0
	tx.indexRepairCurrentLabelMin = 0
}
func unreviewedWrite(tx *BadgerTransaction) { tx.unreviewed++ }
type BadgerTransactionLookalike struct { indexRepairSnapshotLabelMin, indexRepairCurrentLabelGen, indexRepairCurrentLabelMin int64 }
func (tx *BadgerTransactionLookalike) change() { tx.indexRepairSnapshotLabelMin++; tx.indexRepairCurrentLabelGen++; tx.indexRepairCurrentLabelMin++ }
func CensusFixtureUses(tx *BadgerTransaction, look *BadgerTransactionLookalike) {
	_ = tx.ReconcileNodeIndexCandidates()
	_ = tx.CurrentNodeChangesSinceSnapshot()
	tx.clearIndexRepairLabelProbesLocked()
	unreviewedWrite(tx)
	look.change()
}
`, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	analysis := &analysis{p: p}
	r := &Report{}
	analysis.checkFields(r)
	text := strings.Join(r.Violations, "\n")
	for _, field := range []string{"indexRepairSnapshotLabelMin", "indexRepairCurrentLabelGen", "indexRepairCurrentLabelMin"} {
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
		"pkg/storage.BadgerTransaction.indexRepairSnapshotLabelMin": 3,
		"pkg/storage.BadgerTransaction.indexRepairCurrentLabelGen":  2,
		"pkg/storage.BadgerTransaction.indexRepairCurrentLabelMin":  2,
	}, writes, "the fixture must expose every allowed bound write")
}

// The node index generation keeps its two scope owners. Only the node
// generation admits the two candidate planners as readers; the edge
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
func (tx *BadgerTransaction) ReconcileNodeIndexCandidates(state *durableCacheState) uint64 {
	return state.indexNodesGeneration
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
	_ = tx.ReconcileNodeIndexCandidates(state)
	_ = tx.CurrentNodeChangesSinceSnapshot(state)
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
		"pkg/storage.durableCacheState.indexNodesGeneration": {"pkg/storage.BadgerTransaction.snapshotIndexChanges", "pkg/storage.BadgerTransaction.ReconcileNodeIndexCandidates", "pkg/storage.BadgerTransaction.nodeCandidatesSinceSnapshot"},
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
		"pkg/storage.BadgerTransaction.ReconcileNodeIndexCandidates",
		"pkg/storage.BadgerTransaction.nodeCandidatesSinceSnapshot",
	} {
		require.NotContains(t, text, "in "+allowed+" ", "allowed reader or owner %s must pass", allowed)
	}
	for _, field := range []string{"pkg/storage.durableCacheState.unreviewed", "pkg/storage.durableCacheStateLookalike.indexNodesGeneration", "pkg/storage.durableCacheStateLookalike.indexEdgesGeneration"} {
		require.Contains(t, text, "unclassified field: "+field+" ")
	}
}

// The negative pinned-head reservation proof keeps remember as its only stamp
// writer, remember plus clear as the reservation-set writers, and the matching
// reader as its only reader.
func TestInflightIndexNegativeProofKeepsExactPublicationOwners(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
type BadgerTransaction struct {
	indexDeltaAll, indexDeltaNodeGeneration, indexDeltaEdgeGeneration, indexDeltaReadTs uint64
	indexDeltaKind uint8
	inflightIndexNegativeAll uint64
	inflightIndexNegativeNodeGeneration uint64
	inflightIndexNegativeEdgeGeneration uint64
	inflightIndexNegativeReadTs uint64
	inflightIndexNegativeKind uint8
	inflightIndexNegativeRequired []uint64
	unreviewed uint64
}
func (tx *BadgerTransaction) rememberInflightIndexNegativeLocked(required []uint64) {
	tx.inflightIndexNegativeAll = tx.indexDeltaAll
	tx.inflightIndexNegativeNodeGeneration = tx.indexDeltaNodeGeneration
	tx.inflightIndexNegativeEdgeGeneration = tx.indexDeltaEdgeGeneration
	tx.inflightIndexNegativeReadTs = tx.indexDeltaReadTs
	tx.inflightIndexNegativeKind = tx.indexDeltaKind
	tx.inflightIndexNegativeRequired = append(tx.inflightIndexNegativeRequired[:0], required...)
}
func (tx *BadgerTransaction) clearInflightIndexNegativeLocked() {
	tx.inflightIndexNegativeRequired = nil
}
func (tx *BadgerTransaction) inflightIndexNegativeMatchesLocked(required []uint64) bool {
	return tx.inflightIndexNegativeAll == tx.indexDeltaAll &&
		tx.inflightIndexNegativeNodeGeneration == tx.indexDeltaNodeGeneration &&
		tx.inflightIndexNegativeEdgeGeneration == tx.indexDeltaEdgeGeneration &&
		tx.inflightIndexNegativeReadTs == tx.indexDeltaReadTs &&
		tx.inflightIndexNegativeKind == tx.indexDeltaKind &&
		len(tx.inflightIndexNegativeRequired) == len(required)
}
func rogueWrite(tx *BadgerTransaction, required []uint64) {
	tx.inflightIndexNegativeAll++
	tx.inflightIndexNegativeNodeGeneration++
	tx.inflightIndexNegativeEdgeGeneration++
	tx.inflightIndexNegativeReadTs++
	tx.inflightIndexNegativeKind++
	tx.inflightIndexNegativeRequired = required
}
func rogueRead(tx *BadgerTransaction) (uint64, uint64, uint64, uint64, uint8, int) {
	return tx.inflightIndexNegativeAll, tx.inflightIndexNegativeNodeGeneration, tx.inflightIndexNegativeEdgeGeneration, tx.inflightIndexNegativeReadTs, tx.inflightIndexNegativeKind, len(tx.inflightIndexNegativeRequired)
}
type BadgerTransactionLookalike struct {
	inflightIndexNegativeAll uint64
	inflightIndexNegativeNodeGeneration uint64
	inflightIndexNegativeEdgeGeneration uint64
	inflightIndexNegativeReadTs uint64
	inflightIndexNegativeKind uint8
	inflightIndexNegativeRequired []uint64
}
func (tx *BadgerTransactionLookalike) change() {
	tx.inflightIndexNegativeAll++
	tx.inflightIndexNegativeNodeGeneration++
	tx.inflightIndexNegativeEdgeGeneration++
	tx.inflightIndexNegativeReadTs++
	tx.inflightIndexNegativeKind++
	tx.inflightIndexNegativeRequired = append(tx.inflightIndexNegativeRequired, 1)
}
func unreviewedWrite(tx *BadgerTransaction) { tx.unreviewed++ }
func CensusFixtureUses(tx *BadgerTransaction, look *BadgerTransactionLookalike) {
	tx.rememberInflightIndexNegativeLocked([]uint64{1})
	tx.clearInflightIndexNegativeLocked()
	_ = tx.inflightIndexNegativeMatchesLocked([]uint64{1})
	rogueWrite(tx, []uint64{2})
	_, _, _, _, _, _ = rogueRead(tx)
	unreviewedWrite(tx)
	look.change()
}
`, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	r := &Report{}
	(&analysis{p: p}).checkFields(r)
	all := strings.Join(r.Violations, "\n")
	const remember = "pkg/storage.BadgerTransaction.rememberInflightIndexNegativeLocked"
	const clear = "pkg/storage.BadgerTransaction.clearInflightIndexNegativeLocked"
	const matches = "pkg/storage.BadgerTransaction.inflightIndexNegativeMatchesLocked"
	for _, field := range []string{"inflightIndexNegativeAll", "inflightIndexNegativeNodeGeneration", "inflightIndexNegativeEdgeGeneration", "inflightIndexNegativeReadTs", "inflightIndexNegativeKind"} {
		name := "pkg/storage.BadgerTransaction." + field
		row, ok := classOf(name)
		require.True(t, ok, name)
		require.Equal(t, "publication-order", row.class, name)
		require.Equal(t, []string{remember}, row.owners, name)
		require.Equal(t, []string{matches}, row.readers, name)
		require.Contains(t, all, "unowned publication-order change: "+name+" ")
		require.Contains(t, all, "unowned publication-order read: "+name+" ")
	}
	required := "pkg/storage.BadgerTransaction.inflightIndexNegativeRequired"
	row, ok := classOf(required)
	require.True(t, ok)
	require.Equal(t, "publication-order", row.class)
	require.ElementsMatch(t, []string{remember, clear}, row.owners)
	require.Equal(t, []string{matches}, row.readers)
	require.Contains(t, all, "unowned publication-order change: "+required+" ")
	require.Contains(t, all, "unowned publication-order read: "+required+" ")
	for _, allowed := range []string{remember, clear, matches} {
		// The stale-row diagnostics name functions without "in"; only a real
		// unowned change or read uses this exact call-site form.
		for _, violation := range r.Violations {
			if strings.Contains(violation, "in "+allowed+" ") && strings.Contains(violation, "pkg/storage.BadgerTransaction.inflightIndexNegative") {
				t.Fatalf("allowed proof owner or reader %s must pass: %s", allowed, violation)
			}
		}
	}
	for _, field := range []string{
		"pkg/storage.BadgerTransactionLookalike.inflightIndexNegativeAll",
		"pkg/storage.BadgerTransactionLookalike.inflightIndexNegativeNodeGeneration",
		"pkg/storage.BadgerTransactionLookalike.inflightIndexNegativeEdgeGeneration",
		"pkg/storage.BadgerTransactionLookalike.inflightIndexNegativeReadTs",
		"pkg/storage.BadgerTransactionLookalike.inflightIndexNegativeKind",
		"pkg/storage.BadgerTransactionLookalike.inflightIndexNegativeRequired",
	} {
		_, ok := classOf(field)
		require.False(t, ok, field)
		require.Contains(t, all, "unclassified field: "+field+" ")
	}
	require.Contains(t, all, "unclassified field: pkg/storage.BadgerTransaction.unreviewed ")
}
