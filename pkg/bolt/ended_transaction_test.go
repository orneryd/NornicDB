package bolt

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const memoryRefused = "Neo.TransientError.General.MemoryPoolOutOfMemoryError"

// When a transaction ends without its client, its open answers give back all
// they hold at once, and not with the client's next message.
func TestEndedTransactionGivesItsAnswersBack(t *testing.T) {
	const timedOut = "0 Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration"
	for _, answer := range []struct{ name, query, taken string }{
		{"a stream nobody pulled", largeRead, ""},
		{"a stream", largeRead, "PULL 10"},
		{"a complete answer", "UNWIND range(1, 500) AS i RETURN toString(i) + $t AS v ORDER BY v", ""},
		{"a complete answer, begun", "UNWIND range(1, 500) AS i RETURN toString(i) + $t AS v ORDER BY v", "PULL 10"},
	} {
		t.Run(answer.name, func(t *testing.T) {
			f := newAnswerFixture(t, 128*mib)
			f.readers = f.base.ActiveReaders()
			conn := openBoltTestConn(t, f.port)
			beginExplicitTransaction(t, conn, map[string]any{"tx_timeout": int64(2000)})
			require.NoError(t, SendRun(t, conn, answer.query, map[string]any{"t": strings.Repeat("x", 10000)}, nil))
			_, _, failure := readBatch(t, conn)
			require.Empty(t, failure)
			if answer.taken != "" {
				require.Equal(t, "10 SUCCESS more", openAnswerSay(t, conn, answer.taken))
			}
			require.Equal(t, strings.HasPrefix(answer.name, "a complete answer"), f.policy.Reserved() > 100_000)
			f.requireNothingHeld(t)
			require.Equal(t, timedOut, openAnswerSay(t, conn, "PULL 1"))
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RETURN 1"))
			require.Equal(t, "1 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
			f.requireNothingHeld(t)
		})
	}
}

// TERMINATE TRANSACTIONS does the same, and the client's next message is
// answered with it.
func TestTerminatedTransactionGivesItsAnswersBack(t *testing.T) {
	for _, query := range []string{largeRead, "UNWIND range(1, 500) AS i RETURN toString(i) + $t AS v ORDER BY v"} {
		for next, want := range map[string]string{
			"PULL -1": "0 Neo.ClientError.Transaction.Terminated", "COMMIT": "0 Neo.ClientError.Transaction.Terminated", "ROLLBACK": "0 SUCCESS",
		} {
			t.Run(next+" after "+query[:24], func(t *testing.T) {
				f := newAnswerFixture(t, 128*mib)
				f.readers = f.base.ActiveReaders()
				conn := openBoltTestConn(t, f.port)
				beginExplicitTransaction(t, conn, nil)
				require.NoError(t, SendRun(t, conn, query, map[string]any{"t": strings.Repeat("x", 10000)}, nil))
				_, _, failure := readBatch(t, conn)
				require.Empty(t, failure)
				other := openBoltTestConn(t, f.port)
				rows := runBoltQueryWithParams(t, other, "SHOW TRANSACTIONS YIELD transactionId, currentQuery", nil)
				for _, row := range rows {
					if text, _ := row[1].(string); !strings.Contains(text, "SHOW TRANSACTIONS") {
						runBoltQueryWithParams(t, other, "TERMINATE TRANSACTIONS '"+row[0].(string)+"'", nil)
					}
				}
				f.requireNothingHeld(t)
				require.Equal(t, want, openAnswerSay(t, conn, next))
			})
		}
	}
}
