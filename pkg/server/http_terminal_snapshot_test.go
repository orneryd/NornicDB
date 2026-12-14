package server

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestHTTPExpiredSnapshotLeavesNoIdleTransaction(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"graceful", storage.ErrMVCCSnapshotGracefulCancel},
		{"hard", storage.ErrMVCCSnapshotHardExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := stopR2Server(t)
			token := "Bearer " + getAuthToken(t, s.auth, "admin")
			cypher.ClearUserProcedures()
			t.Cleanup(cypher.ClearUserProcedures)
			require.NoError(t, cypher.RegisterUserProcedure(cypher.ProcedureSpec{Name: "test.expired", Mode: cypher.ProcedureModeRead, MinArgs: 0, MaxArgs: 0}, func(context.Context, *cypher.StorageExecutor, string, []interface{}) (*cypher.ExecuteResult, error) {
				return nil, tc.err
			}))
			idle := func() [][]any {
				rows, err := s.db.ExecuteCypher(t.Context(), "SHOW TRANSACTIONS YIELD transactionId, currentQuery WHERE currentQuery = '' RETURN transactionId", nil)
				require.NoError(t, err)
				return rows.Rows
			}
			before := idle()
			status, opened := lifecycleTransactionPost(t, s, token, "/db/nornic/tx")
			require.Equal(t, http.StatusCreated, status)
			require.Empty(t, opened.Errors)
			path := strings.TrimSuffix(opened.Commit, "/commit")
			session, ok := s.txSessions.GetForOwner(path[strings.LastIndex(path, "/")+1:], lifecycleTransactionOwner(t, s, token))
			require.True(t, ok)
			exec := session.Executor
			t.Cleanup(func() {
				if exec.HasActiveTransaction() {
					_, _ = exec.Execute(cypher.WithTransactionControl(context.Background()), "ROLLBACK", nil)
				}
			})
			require.Len(t, idle(), len(before)+1)
			_, response := lifecycleTransactionPost(t, s, token, path, "CALL test.expired()")
			require.NotEmpty(t, response.Errors)
			require.False(t, exec.HasActiveTransaction())
			require.ElementsMatch(t, before, idle())
			status, _ = lifecycleTransactionPost(t, s, token, opened.Commit)
			require.Equal(t, http.StatusNotFound, status)
			require.Equal(t, http.StatusNotFound, makeRequest(t, s, http.MethodDelete, path, nil, token).Code)
			require.ElementsMatch(t, before, idle())
		})
	}
}
