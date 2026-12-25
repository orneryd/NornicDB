package storagecensus

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/tools/go/ssa"
)

// mutationSourceDependencies.entries keeps its exact writers and readers;
// RequiresCommitValidation is a read-only commit-validation consumer that
// must not require a physical write, while rogue writers and readers fail.
func TestMutationSourceDependenciesKeepExactOwnersAndCommitValidationReader(t *testing.T) {
	p, _ := ssaFixture(t, `package storage
type mutationSourceDependencies struct { entries map[string]uint8 }
type BadgerTransaction struct { mutationSources mutationSourceDependencies }
func (tx *BadgerTransaction) recordMutationReadSource() {
	if tx.mutationSources.entries == nil {
		tx.mutationSources.entries = make(map[string]uint8)
	}
	tx.mutationSources.entries["n"] = 1
}
func (tx *BadgerTransaction) recordMutationReadConflictLocked() { tx.mutationSources.entries["n"] = 4 }
func (tx *BadgerTransaction) deliveredNewerLocked() int { return len(tx.mutationSources.entries) }
func (tx *BadgerTransaction) classifyMutationSourceOriginsLocked() {
	classify := func() { tx.mutationSources.entries["n"] = 2 }
	classify()
	_ = len(tx.mutationSources.entries)
}
func (tx *BadgerTransaction) validateMutationReadSourcesLocked() int { return len(tx.mutationSources.entries) }
func (tx *BadgerTransaction) appendMutationSourceAuthorityLocked() int { return len(tx.mutationSources.entries) }
func (tx *BadgerTransaction) RequiresCommitValidation() bool { return len(tx.mutationSources.entries) > 0 }
func (tx *BadgerTransaction) closeLocked() { tx.mutationSources.entries = nil }
func rogueWrite(tx *BadgerTransaction) { tx.mutationSources.entries["x"] = 3 }
func rogueRead(tx *BadgerTransaction) int { return len(tx.mutationSources.entries) }
type mutationSourceDependenciesLookalike struct { entries map[string]uint8 }
func (d *mutationSourceDependenciesLookalike) change() { d.entries = make(map[string]uint8); d.entries["x"] = 1 }
func CensusFixtureUses(tx *BadgerTransaction, look *mutationSourceDependenciesLookalike) {
	tx.recordMutationReadSource()
	tx.recordMutationReadConflictLocked()
	_ = tx.deliveredNewerLocked()
	tx.classifyMutationSourceOriginsLocked()
	_ = tx.validateMutationReadSourcesLocked()
	_ = tx.appendMutationSourceAuthorityLocked()
	_ = tx.RequiresCommitValidation()
	tx.closeLocked()
	rogueWrite(tx)
	_ = rogueRead(tx)
	look.change()
}
`, "pkg/storage", ssa.SanityCheckFunctions, importableFixture)
	r := &Report{}
	(&analysis{p: p}).checkFields(r)
	name := "pkg/storage.mutationSourceDependencies.entries"
	row, ok := classOf(name)
	require.True(t, ok)
	require.Equal(t, "publication-order", row.class)
	require.ElementsMatch(t, []string{
		"pkg/storage.BadgerTransaction.recordMutationReadSource",
		"pkg/storage.BadgerTransaction.recordMutationReadConflictLocked",
		"pkg/storage.BadgerTransaction.classifyMutationSourceOriginsLocked$1",
		"pkg/storage.BadgerTransaction.closeLocked",
	}, row.owners)
	require.ElementsMatch(t, []string{
		"pkg/storage.BadgerTransaction.classifyMutationSourceOriginsLocked",
		"pkg/storage.BadgerTransaction.validateMutationReadSourcesLocked",
		"pkg/storage.BadgerTransaction.appendMutationSourceAuthorityLocked",
		"pkg/storage.BadgerTransaction.RequiresCommitValidation",
		"pkg/storage.BadgerTransaction.deliveredNewerLocked",
		"pkg/storage.mutationSourceDependencies.heldBytes",
	}, row.readers)
	allowed := []string{
		"pkg/storage.BadgerTransaction.recordMutationReadSource",
		"pkg/storage.BadgerTransaction.recordMutationReadConflictLocked",
		"pkg/storage.BadgerTransaction.classifyMutationSourceOriginsLocked$1",
		"pkg/storage.BadgerTransaction.classifyMutationSourceOriginsLocked",
		"pkg/storage.BadgerTransaction.validateMutationReadSourcesLocked",
		"pkg/storage.BadgerTransaction.appendMutationSourceAuthorityLocked",
		"pkg/storage.BadgerTransaction.RequiresCommitValidation",
		"pkg/storage.BadgerTransaction.deliveredNewerLocked",
		"pkg/storage.BadgerTransaction.closeLocked",
	}
	var fieldViolations []string
	for _, violation := range r.Violations {
		if !strings.Contains(violation, name) {
			continue
		}
		if !strings.HasPrefix(violation, "unowned publication-order ") && !strings.HasPrefix(violation, "unclassified field: ") {
			continue
		}
		fieldViolations = append(fieldViolations, violation)
	}
	text := strings.Join(fieldViolations, "\n")
	for _, fn := range allowed {
		require.NotContains(t, text, "in "+fn+" ", "allowed owner or reader %s must pass", fn)
	}
	require.Contains(t, text, "unowned publication-order change: "+name)
	require.Contains(t, text, "in pkg/storage.rogueWrite")
	require.Contains(t, text, "unowned publication-order read: "+name)
	require.Contains(t, text, "in pkg/storage.rogueRead")
	require.NotContains(t, text, "unclassified field: "+name+" ")
	all := strings.Join(r.Violations, "\n")
	look := "pkg/storage.mutationSourceDependenciesLookalike.entries"
	_, ok = classOf(look)
	require.False(t, ok)
	require.Contains(t, all, "unclassified field: "+look+" ")
}
