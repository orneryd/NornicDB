package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// In an explicit transaction nobody has accepted a change before COMMIT, and the
// transaction itself shows that a right was granted. It is one in the system
// database, whatever database the client opened it on.
func TestGrantInAnExplicitTransactionIsAnAdministrationChange(t *testing.T) {
	for _, database := range []string{"system", "nornic"} {
		t.Run(database, func(t *testing.T) {
			inner := newTestMemoryEngine(t)
			exec := NewStorageExecutor(storage.NewNamespacedEngine(inner, database))
			exec.SetDatabaseManager(systemOnlyManager{engine: storage.Engine(storage.NewNamespacedEngine(inner, "system"))})
			for _, tc := range []struct {
				statement string
				change    audit.Change
			}{
				{"BEGIN", audit.NoChange},
				{"SHOW PRIVILEGES", audit.NoChange},
				{"GRANT EXECUTE BOOSTED PROCEDURE db.cdc.* ON DBMS TO viewer", audit.AdministrationChange},
				{"GRANT EXECUTE BOOSTED PROCEDURE db.cdc.* ON DBMS TO viewer", audit.NoChange}, // the same again
				{"REVOKE EXECUTE PROCEDURE db.ping ON DBMS FROM viewer", audit.NoChange},       // never granted
				{"SHOW PRIVILEGES", audit.NoChange},
				{"COMMIT", audit.AdministrationChange},
				{"BEGIN", audit.NoChange},
				{"GRANT EXECUTE BOOSTED PROCEDURE db.cdc.* ON DBMS TO viewer", audit.NoChange}, // granted before
				{"REVOKE EXECUTE BOOSTED PROCEDURE db.cdc.* ON DBMS FROM viewer", audit.AdministrationChange},
				{"ROLLBACK", audit.NoChange},
			} {
				ctx, record := WithStatementRecord(t.Context())
				_, err := exec.Execute(ctx, tc.statement, nil)
				require.NoError(t, err, tc.statement)
				require.Equal(t, tc.change, record.Change(), tc.statement)
			}
		})
	}
}
