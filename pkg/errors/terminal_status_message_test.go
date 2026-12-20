package errors

import (
	stderrors "errors"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/stretchr/testify/require"
)

func TestTerminalStatusMessageDoesNotRepeatItsOwnCode(t *testing.T) {
	cause := stderrors.New("disk quota exceeded")
	for _, tc := range []struct {
		name    string
		failure error
		code    string
	}{
		{"commit", NewTerminalFailure(TerminalCommit, false, cause, nil, localization.Message{}), DatabaseTransactionCommitFailed},
		{"committed-log", NewTerminalFailure(TerminalCommit, true, nil, cause, localization.CypherTransactionsWALCommitFailed("tx-21", cause)), DatabaseTransactionLogError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, message := RenderStatus(tc.failure, nil)
			require.Equal(t, tc.code, code)
			require.NotEmpty(t, message)
			require.False(t, strings.HasPrefix(message, code+":"), "the status field already carries the code")
			require.Contains(t, message, cause.Error())
			messageOnly := AppendStatusDiagnostics(tc.failure, "", nil)
			require.True(t, strings.HasPrefix(messageOnly, code+":"), "message-only consumers need the code")
			require.Contains(t, messageOnly, cause.Error())
		})
	}
}
