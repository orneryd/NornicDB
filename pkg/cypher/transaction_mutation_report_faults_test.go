package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// withMutationReportFault makes the statements of a test make one report another way.
func withMutationReportFault(t *testing.T, fault mutationReportFault) {
	t.Helper()
	before := mutationReportFaults.Swap(uint32(fault))
	t.Cleanup(func() { mutationReportFaults.Store(before) })
}

// mutationReportsLeftOut are the reports of mutation_read_scope.go, each with a
// statement that is refused without it, although what the other client changes has
// nothing to do with it. late is that the change comes before the COMMIT.
var mutationReportsLeftOut = []struct {
	name          string
	fault         mutationReportFault
	write, change string
	late          bool
}{
	{"what the text names", withoutNames, "MATCH (a:P {id:'a'}) CREATE (:C {copy: a.x})", "MATCH (a:P {id:'a'}) SET a.seen = 1", true},
	{"that nothing rests on what is read after the last write", withoutLastWrite, "CREATE (c:C) WITH c MATCH (a:P {id:'a'}) RETURN a.x", "MATCH (a:P {id:'a'}) SET a.x = 1", true},
	{"what a MATCH turned away", withoutRows, "MATCH (a:P) WHERE a.id = 'a' CREATE (:C {copy: a.x})", "MATCH (b:P {id:'b'}) SET b.x = 1", true},
	{"what a filter turned away", withoutFilter, "MATCH (a:P) WITH a WHERE a.id = 'a' CREATE (:C {copy: a.x})", "MATCH (b:P {id:'b'}) SET b.x = 1", true},
	{"what a search turned away", withoutLookup, "MERGE (a {id:'a'}) CREATE (:C)", "MATCH (b:P {id:'b'}) SET b.id = 'c'", true},
	{"what describes the schema", withoutCatalog, "CALL db.labels() YIELD label WITH count(label) AS labels CREATE (:C {copy: labels})", "MATCH (a:P {id:'a'}) SET a.x = 1", true},
	{"what a write lock decides again", withoutLock, "MATCH (a:P {id:'a'}) SET a.x = a.x + 1", "MATCH (a:P {id:'a'}) SET a.x = 1", false},
	{"what a MERGE found", withoutFound, "MERGE (a:P {id:'a'}) CREATE (:C)", "MATCH (a:P {id:'a'}) DETACH DELETE a", true},
}

func runBesideAChange(t *testing.T, write, change string, late bool) error {
	t.Helper()
	store, setup := newMergeRaceStore(t)
	run := func(by *StorageExecutor, statement string) error {
		_, err := by.Execute(t.Context(), statement, nil)
		return err
	}
	require.NoError(t, run(setup, "CREATE (:P {id:'a', x:0}), (:P {id:'b', x:0}), (:Other {v:0})"))
	writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
	require.NoError(t, run(writer, "MATCH (o:Other) RETURN o.v"))
	if !late {
		require.NoError(t, run(setup, change))
	}
	err := run(writer, write)
	if late {
		require.NoError(t, err)
		require.NoError(t, run(setup, change))
	}
	if err == nil {
		err = run(writer, "COMMIT")
	}
	return err
}

// The owner of what a statement reads is storage. What this package tells it only
// saves conflicts: with any one of the reports left out, or all of them, no statement
// does something else than alone, whatever it reads, through whichever name and
// whenever a peer changes it.
func TestNoReportIsNeededAgainstAnOldValue(t *testing.T) {
	share := oldValueRouteShare
	oldValueRouteShare = 6*share + 1
	defer func() { oldValueRouteShare = share }()
	all := mutationReportFault(0)
	for _, report := range mutationReportsLeftOut {
		all |= report.fault
	}
	run := func(name string, fault mutationReportFault) {
		t.Run(name, func(t *testing.T) {
			withMutationReportFault(t, fault)
			forEachOldValueSlice(t, oldValueMoments, func(t *testing.T, alone *oldValueStores, route oldValueRoute, outcome oldValueOutcome) {
				outcome.requireAsAlone(t, alone, route.write)
			})
		})
	}
	for _, report := range mutationReportsLeftOut {
		t.Run(report.name+", with and without", func(t *testing.T) {
			require.NoError(t, runBesideAChange(t, report.write, report.change, report.late))
			withMutationReportFault(t, report.fault)
			require.ErrorIs(t, runBesideAChange(t, report.write, report.change, report.late), storage.ErrConflict)
		})
		run("without "+report.name, report.fault)
	}
	run("without any", all)
	// That a candidate is dropped too early does no harm: a row that has it binds it.
	run("candidates dropped before the row is bound", dropsFirst)
}

// The one thing that has to be right is which candidates a MATCH says it turned away
// (matchedRowScope). Where it is not certain and says so all the same, a statement
// writes on an old value, and the routes notice it.
func TestDroppingACandidateThatCountsIsNoticed(t *testing.T) {
	const write, change = "MATCH (o:Other) SET o.v = COUNT { MATCH (p:P) WHERE p.x = 1 }", "MATCH (b:P {id:'b'}) SET b.x = 1"
	require.ErrorIs(t, runBesideAChange(t, write, change, true), storage.ErrConflict)
	withMutationReportFault(t, dropsAll)
	require.NoError(t, runBesideAChange(t, write, change, true), "this is the old value that the certainty is for")
}
