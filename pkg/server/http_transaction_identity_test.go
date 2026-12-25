package server

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHTTPTransactionAppearsWithItsUsername(t *testing.T) {
	s, authenticator := setupTestServer(t)
	token := "Bearer " + getAuthToken(t, authenticator, "admin")
	status, opened := lifecycleTransactionPost(t, s, token, "/db/nornic/tx")
	require.Equal(t, http.StatusCreated, status)
	require.Empty(t, opened.Errors)
	t.Cleanup(func() { lifecycleTransactionPost(t, s, token, opened.Commit) })

	rows, err := s.db.ExecuteCypher(t.Context(), "SHOW TRANSACTIONS YIELD transactionId, username, currentQuery WHERE currentQuery = '' RETURN transactionId, username", nil)
	require.NoError(t, err)
	var transactionID string
	for _, row := range rows.Rows {
		if len(row) > 1 && row[1] == "admin" {
			transactionID, _ = row[0].(string)
		}
	}
	require.NotEmpty(t, transactionID, "open HTTP transaction must be attributed to its user")
	ended, err := s.db.ExecuteCypher(t.Context(), "TERMINATE TRANSACTIONS '"+transactionID+"'", nil)
	require.NoError(t, err)
	require.NotEmpty(t, ended.Rows, "the attributed transaction must be terminable")
}
