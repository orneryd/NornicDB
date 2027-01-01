package storagecensus

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

func TestPostingPositionsArePrivateToIndexMaintenance(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
type postingPositions struct {
	slots, deletedTree []uint32
	deletedWords []uint64
	lastOrdinal, unreviewed uint32
}
type otherPosting struct { slots []uint32 }
func (p *postingPositions) rebuild() { p.slots[0] = 1; p.lastOrdinal = 1 }
func (p *postingPositions) remove() { p.deletedWords[0] |= 1; p.deletedTree[1]++ }
func (p *postingPositions) indexAfterDeletion() uint64 {
	return p.deletedWords[0] + uint64(p.deletedTree[1])
}
func outside(p *postingPositions, other *otherPosting) {
	p.slots[0]++
	p.lastOrdinal++
	p.deletedWords[0]++
	p.deletedTree[1]++
	p.unreviewed++
	other.slots[0]++
}
`, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	r := &Report{}
	(&analysis{p: p}).checkFields(r)
	violations := strings.Join(r.Violations, "\n")
	for _, field := range []string{"slots", "lastOrdinal", "deletedWords", "deletedTree"} {
		name := "pkg/storage.postingPositions." + field
		row, ok := classOf(name)
		require.True(t, ok, name)
		require.Equal(t, "derived posting positions", row.class)
		require.Contains(t, violations, "unowned "+row.class+" change: "+name+" ")
		require.Contains(t, violations, "unowned "+row.class+" read: "+name+" ")
	}
	for _, owner := range []string{"rebuild", "remove", "indexAfterDeletion"} {
		require.NotContains(t, violations, "in pkg/storage.postingPositions."+owner)
	}
	require.Contains(t, violations, "unclassified field: pkg/storage.postingPositions.unreviewed ")
	require.Contains(t, violations, "unclassified field: pkg/storage.otherPosting.slots ")
}
