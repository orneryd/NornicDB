package main

import (
	"testing"
	"time"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

// A server without the database manager tells its Bolt sessions too when
// their transaction is terminated, so they can give its open answers back.
func TestDBQueryExecutorReportsTermination(t *testing.T) {
	config := nornicdb.DefaultConfig()
	config.Database.EncryptionPassword = cliTestStoragePassword
	config.Memory.DecayEnabled = false
	config.Memory.AutoLinksEnabled = false
	db, err := nornicdb.Open(t.TempDir(), config)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	executor := NewDBQueryExecutor(db)
	require.Nil(t, executor.TransactionTermination().Done(), "no transaction is open")

	require.NoError(t, executor.BeginTransaction(t.Context(), nil))
	termination := executor.TransactionTermination()
	select {
	case <-termination.Done():
		t.Fatal("nothing has ended the transaction")
	default:
	}
	listed, err := db.ExecuteCypher(t.Context(), "SHOW TRANSACTIONS YIELD transactionId, currentQuery WHERE currentQuery = '' RETURN transactionId", nil)
	require.NoError(t, err)
	require.Len(t, listed.Rows, 1)
	_, err = db.ExecuteCypher(t.Context(), "TERMINATE TRANSACTIONS '"+listed.Rows[0][0].(string)+"'", nil)
	require.NoError(t, err)
	select {
	case <-termination.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the session is not told")
	}
	code, _ := nornicerrors.Neo4jStatus(termination.Err())
	require.Equal(t, "Neo.ClientError.Transaction.Terminated", code)
	require.NoError(t, executor.RollbackTransaction(t.Context()))
}
