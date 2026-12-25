package cypher_test

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/internal/auditcases"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func changeFixture(t *testing.T) (storage.Engine, *cypher.StorageExecutor) {
	base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	cypher.ClearUserProcedures()
	t.Cleanup(cypher.ClearUserProcedures)
	require.NoError(t, auditcases.RegisterProcedures(t.Context))
	return base, cypher.NewStorageExecutor(storage.NewNamespacedEngine(base, "nornic"))
}

// What the record says is what the store holds more or less than before.
func TestStatementRecordSaysWhatTheStoreSays(t *testing.T) {
	base, exec := changeFixture(t)
	seen := map[audit.Change]int{}
	before, err := auditcases.ReadStored(t.Context(), base)
	require.NoError(t, err)
	for i, query := range auditcases.Statements {
		ctx, record := cypher.WithStatementRecord(t.Context())
		_, failure := exec.Execute(ctx, query, nil)
		after, err := auditcases.ReadStored(t.Context(), base)
		require.NoError(t, err)
		change := before.Change(after)
		assert.Equal(t, change, record.Change(), "%d: %s (error: %v)", i, query, failure)
		seen[change]++
		before = after
	}
	for _, change := range []audit.Change{audit.NoChange, audit.DataChange, audit.AdministrationChange} {
		require.NotZero(t, seen[change], "no statement with change %d", change)
	}
}

// A command that finds nothing to do is no change and does not wait, whatever it
// is for. Commands that this executor lacks the owner for (users, databases) run
// over HTTP and Bolt, which run auditcases.Statements, too.
func TestStatementWithNothingToDoIsNoChange(t *testing.T) {
	base, exec := changeFixture(t)
	ran := 0
	for _, statements := range auditcases.NothingToDo {
		for i, query := range statements {
			before, err := auditcases.ReadStored(t.Context(), base)
			require.NoError(t, err)
			ctx, record := cypher.WithStatementRecord(t.Context())
			_, failure := exec.Execute(ctx, query, nil)
			if i < len(statements)-1 {
				continue
			}
			after, err := auditcases.ReadStored(t.Context(), base)
			require.NoError(t, err)
			assert.Equal(t, audit.NoChange, before.Change(after), "not a no-op: %s", query)
			assert.Equal(t, audit.NoChange, record.Change(), "%s (error: %v)", query, failure)
			assert.False(t, auditcases.Waits(record.Change(), true), query)
			if failure == nil {
				ran++
			} else {
				t.Logf("NOT RUN %s: %v", query, failure)
			}
		}
	}
	require.GreaterOrEqual(t, ran, 24)
}

// In an explicit transaction a statement has changed something as soon as the
// transaction holds it. COMMIT and ROLLBACK are not statements with a line.
func TestStatementRecordInAnExplicitTransaction(t *testing.T) {
	_, exec := changeFixture(t)
	_, err := exec.Execute(t.Context(), "CREATE DECAY PROFILE in_transaction OPTIONS {halfLifeSeconds: 3600, function: 'none', scope: 'NODE', scoreFrom: 'CREATED'}", nil)
	require.NoError(t, err)
	_, err = exec.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		query string
		want  audit.Change
	}{
		{"RETURN 1 AS one", audit.NoChange},
		{"CREATE (:InTransaction {id: 1})", audit.DataChange},
		{"MATCH (n:InTransaction) RETURN n", audit.NoChange},
		{"MATCH (n:InTransaction) SET n.v = 1", audit.DataChange}, // adds no operation: the node is new
		{"MATCH (n:NoSuchCase) SET n.v = 1", audit.NoChange},
		{"CALL auditcases.omitted()", audit.DataChange},
		{"CALL auditcases.ownResult()", audit.DataChange}, // only the transaction shows it
		{"CALL auditcases.nothing()", audit.NoChange},
		{"CALL apoc.cypher.run('CREATE (:InTransaction) RETURN 1 AS one', {})", audit.DataChange},
		{"CALL db.labels()", audit.NoChange},
		{"ALTER DECAY PROFILE in_transaction SET OPTIONS {halfLifeSeconds: 3600}", audit.NoChange}, // it has that value
		{"DROP DECAY PROFILE IF EXISTS absent", audit.NoChange},
		{"DROP DECAY PROFILE in_transaction", audit.AdministrationChange},
		{"MATCH (n:InTransaction) RETURN 1 / 0 AS fails", audit.NoChange},
	} {
		ctx, record := cypher.WithStatementRecord(t.Context())
		_, err := exec.Execute(ctx, tc.query, nil)
		assert.Equal(t, tc.want, record.Change(), "%s (error: %v)", tc.query, err)
	}
	_, err = exec.Execute(t.Context(), "ROLLBACK", nil)
	require.NoError(t, err)

	// A COMMIT that a client sends as a statement changes what the transaction holds.
	for _, tc := range []struct {
		query string
		want  audit.Change
	}{{"MATCH (n:InTransaction) RETURN n", audit.NoChange}, {"MATCH (n:NoSuchCase) SET n.v = 1", audit.NoChange}, {"CREATE (:InTransaction)", audit.DataChange}} {
		for _, query := range []string{"BEGIN", tc.query} {
			_, err = exec.Execute(t.Context(), query, nil)
			require.NoError(t, err)
		}
		ctx, record := cypher.WithStatementRecord(t.Context())
		_, err = exec.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err)
		require.Equal(t, tc.want, record.Change(), "COMMIT after %s", tc.query)
	}
}

// acceptedStore commits and reports an error all the same, as an accepted commit
// does whose settlement is still open.
type acceptedStore struct{ storage.Engine }

func (s acceptedStore) GetInnerEngine() storage.Engine { return s.Engine }
func (s acceptedStore) CommitTransaction(ctx context.Context, tx *storage.BadgerTransaction) error {
	if err := tx.CommitContext(ctx); err != nil {
		return err
	}
	return storage.AcceptedOutcome(storage.CommitRecoveryPending, "accepted", errors.New("not settled"))
}

func TestAcceptedCommitWithAnErrorIsAChange(t *testing.T) {
	base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	exec := cypher.NewStorageExecutor(acceptedStore{storage.NewNamespacedEngine(base, "nornic")})
	ctx, record := cypher.WithStatementRecord(t.Context())
	_, err := exec.Execute(ctx, "CREATE (:Accepted)", nil)
	require.Error(t, err)
	nodes, readErr := base.AllNodes(t.Context())
	require.NoError(t, readErr)
	require.Len(t, nodes, 1)
	require.Equal(t, audit.DataChange, record.Change())
}

// A write that is refused inside a procedure has changed nothing.
func TestRefusedNestedWriteIsNoChange(t *testing.T) {
	_, exec := changeFixture(t)
	_, err := exec.Execute(t.Context(), "CREATE PROCEDURE refused.indirect() MODE READ AS CALL apoc.cypher.run('CREATE (:Refused) RETURN 1 AS n', {}) YIELD value RETURN value.n AS n", nil)
	require.NoError(t, err)
	reader := cypher.WithDatabasePermissionResolver(t.Context(), "nornic", func(_, permission string) bool { return permission != "write" })
	for _, query := range []string{"CREATE (:Refused)", "CALL refused.indirect() YIELD n RETURN n", "CALL auditcases.declaredRead()"} {
		ctx, record := cypher.WithStatementRecord(reader)
		_, err := exec.Execute(ctx, query, nil)
		require.Error(t, err, query)
		require.Equal(t, audit.NoChange, record.Change(), query)
	}
	found, err := exec.Execute(t.Context(), "MATCH (n) WHERE n:Refused OR n:AuditRegistered RETURN count(n) AS c", nil)
	require.NoError(t, err)
	require.EqualValues(t, 0, found.Rows[0][0])
}

// The one exception (publishDirectStatementCommit): a stored procedure that
// declares READ runs dynamic text without a transaction. If that fails and can
// write, it counts as a change, although it changed nothing here. The same text
// alone runs in a transaction, and a failed text that only reads is no change.
func TestFailedDirectWriteCountsAsAChange(t *testing.T) {
	const write, read = "UNWIND [0] AS i WITH 1 / i AS x CREATE (:AuditNever {x: x}) RETURN 1 AS n", "UNWIND [0] AS i RETURN 1 / i AS n"
	base, exec := changeFixture(t)
	for name, text := range map[string]string{"fails.writing": write, "fails.reading": read} {
		_, err := exec.Execute(t.Context(), "CREATE PROCEDURE "+name+"() MODE READ AS CALL apoc.cypher.run('"+text+"', {}) YIELD value RETURN value.n AS n", nil)
		require.NoError(t, err)
	}
	before, err := auditcases.ReadStored(t.Context(), base)
	require.NoError(t, err)
	for _, tc := range []struct {
		query string
		want  audit.Change
	}{
		{"CALL fails.writing() YIELD n RETURN n", audit.DataChange},
		{"CALL fails.reading() YIELD n RETURN n", audit.NoChange},
		{"CALL apoc.cypher.run('" + write + "', {})", audit.NoChange},
		{write, audit.NoChange},
	} {
		ctx, record := cypher.WithStatementRecord(t.Context())
		_, err := exec.Execute(ctx, tc.query, nil)
		require.Error(t, err, tc.query)
		assert.Equal(t, tc.want, record.Change(), tc.query)
	}
	after, err := auditcases.ReadStored(t.Context(), base)
	require.NoError(t, err)
	require.Equal(t, audit.NoChange, before.Change(after))
}

func TestTerminatedTransactionIsAnAdministrationChange(t *testing.T) {
	_, exec := changeFixture(t)
	running := exec
	_, err := running.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	shown, err := running.Execute(t.Context(), "SHOW TRANSACTIONS YIELD transactionId RETURN transactionId", nil)
	require.NoError(t, err)
	require.NotEmpty(t, shown.Rows)
	other := cypher.NewStorageExecutor(storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "nornic"))
	ctx, record := cypher.WithStatementRecord(t.Context())
	result, err := other.Execute(ctx, "TERMINATE TRANSACTIONS '"+shown.Rows[0][0].(string)+"'", nil)
	require.NoError(t, err)
	require.Equal(t, "Transaction terminated.", result.Rows[0][2])
	require.Equal(t, audit.AdministrationChange, record.Change())
}
