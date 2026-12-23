package storagecensus

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

func TestIndexSnapshotPublicationOwners(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
type BadgerTransaction struct {
	indexDeltaAll, indexDeltaNodeGeneration, indexDeltaReadTs, indexDeltaEdgeGeneration uint64
	indexDeltaKind uint8
	indexRepairBytes int64
	unreviewed uint64
}
func (tx *BadgerTransaction) snapshotIndexChanges() {
	remember := func() { tx.indexDeltaAll, tx.indexDeltaNodeGeneration, tx.indexDeltaReadTs, tx.indexDeltaKind, tx.indexDeltaEdgeGeneration = 1, 2, 3, 1, 1 }
	remember()
	tx.indexDeltaNodeGeneration++ // The enclosing method may read the deltas but only remember publishes them.
}
func (tx *BadgerTransaction) outside() {
	tx.indexDeltaAll++
	tx.indexDeltaNodeGeneration++
	tx.indexDeltaReadTs++
	tx.indexDeltaKind++
	tx.indexDeltaEdgeGeneration++
	tx.indexRepairBytes++ // A transaction-local read-cache size is classified but not publication state.
	tx.unreviewed++
}
`, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	r := &Report{}
	(&analysis{p: p}).checkFields(r)
	const tx = "pkg/storage.BadgerTransaction."
	const owner = tx + "snapshotIndexChanges"
	var violations []string
	for _, violation := range r.Violations {
		if strings.Contains(violation, tx+"index") {
			violations = append(violations, violation)
		}
	}
	// Each outside increment is an illegal read and write. The only other
	// violation is the direct write in the method that reads the deltas.
	require.Len(t, violations, 11)
	text := strings.Join(violations, "\n")
	require.Regexp(t, "unowned publication-order change: "+regexp.QuoteMeta(tx+"indexDeltaNodeGeneration")+" .* in "+regexp.QuoteMeta(owner)+" ", text)
	for _, field := range []string{"indexDeltaAll", "indexDeltaNodeGeneration", "indexDeltaReadTs", "indexDeltaKind", "indexDeltaEdgeGeneration"} {
		name := tx + field
		row, ok := classOf(name)
		require.True(t, ok, name)
		require.Equal(t, "publication-order", row.class, name)
		if strings.HasPrefix(field, "indexDelta") {
			require.Equal(t, []string{owner + "$1"}, row.owners, name)
			require.Equal(t, []string{owner}, row.readers, name)
		} else {
			require.Equal(t, []string{owner}, row.owners, name)
			require.Empty(t, row.readers, name)
		}
		for _, kind := range []string{"read", "change"} {
			require.Regexp(t, "unowned publication-order "+kind+": "+regexp.QuoteMeta(name)+" .* in "+regexp.QuoteMeta(tx+"outside")+" ", text)
		}
	}
	cacheRow, ok := classOf(tx + "indexRepairBytes")
	require.True(t, ok)
	require.Equal(t, "transaction read cache", cacheRow.class)
	require.Contains(t, strings.Join(r.Violations, "\n"), "unclassified field: "+tx+"unreviewed ")
}
