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

	rows, err := s.db.ExecuteCypher(t.Context(), "SHOW TRANSACTIONS YIELD username, currentQuery WHERE currentQuery = '' RETURN username", nil)
	require.NoError(t, err)
	found := false
	for _, row := range rows.Rows {
		if len(row) > 0 && row[0] == "admin" {
			found = true
		}
	}
	require.True(t, found, "open HTTP transaction must be attributed to its user")
}
