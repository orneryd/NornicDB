package bolt

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const memoryRefused = "Neo.TransientError.General.MemoryPoolOutOfMemoryError"

// refusedAheadOfTheClient opens a transaction, writes a node in it, and takes
// 1,300 rows of an answer whose row 1,800 does not fit in the memory limit. The
// statement is ahead of its client: it has met the refusal when this returns.
func refusedAheadOfTheClient(t *testing.T, f *answerFixture) net.Conn {
	t.Helper()
	conn := openBoltTestConn(t, f.port)
	for _, step := range []openAnswerStep{{"BEGIN", "0 SUCCESS"}, {"CREATE (:Before)", "0 SUCCESS"}, {"PULL -1", "0 SUCCESS"}} {
		require.Equal(t, step.want, openAnswerSay(t, conn, step.send))
	}
	require.NoError(t, SendRun(t, conn, "UNWIND range(1, 2000) AS i RETURN CASE WHEN i = 1800 THEN [x IN range(1, 400) | toString(x) + $t] ELSE [] END AS v",
		map[string]any{"t": strings.Repeat("x", 10000)}, nil))
	_, _, failure := readBatch(t, conn)
	require.Empty(t, failure)
	require.Equal(t, "1300 SUCCESS more", openAnswerSay(t, conn, "PULL 1300"))
	require.Eventually(t, func() bool { return f.base.ActiveReaders() == f.readers }, 10*time.Second, time.Millisecond, "the refusal ends the transaction")
	return conn
}

// A refusal by the memory limit ends its transaction when it happens. The
// client hears of it with its next message, whichever that is, and nothing the
// transaction wrote is stored.
func TestMemoryRefusalEndsItsTransaction(t *testing.T) {
	for _, tc := range []struct {
		next  string
		want  string
		after string // what COMMIT says then
	}{
		{"PULL -1", "0 " + memoryRefused, "0 IGNORED"},
		{"PULL 100", "0 " + memoryRefused, "0 IGNORED"},
		{"RETURN 1", "0 " + memoryRefused, "0 IGNORED"},
		{"DISCARD -1", "0 " + memoryRefused, "0 IGNORED"},
		{"COMMIT", "0 " + memoryRefused, "0 IGNORED"},
		{"ROLLBACK", "0 SUCCESS", ""},
		{"RESET", "0 SUCCESS", ""},
		{"close", "", ""},
	} {
		t.Run(tc.next, func(t *testing.T) {
			f := newAnswerFixture(t, 2*mib)
			f.readers = f.base.ActiveReaders()
			conn := refusedAheadOfTheClient(t, f)
			if tc.next == "close" {
				require.NoError(t, conn.Close())
			} else {
				require.Equal(t, tc.want, openAnswerSay(t, conn, tc.next))
				if tc.after != "" {
					require.Equal(t, tc.after, openAnswerSay(t, conn, "COMMIT"))
					require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
				}
				// The connection goes on.
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RETURN 1"))
				require.Equal(t, "1 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
			}
			f.requireNothingHeld(t)
			other := openBoltTestConn(t, f.port)
			require.Equal(t, [][]any{{int64(0)}}, runBoltQueryWithParams(t, other, "MATCH (n:Before) RETURN count(n) AS c", nil))
		})
	}
}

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
			require.NotZero(t, f.policy.Reserved())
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

// Open answers reserve what they hold, and one entity in several rows counts
// once, whether the rows are sorted or not.
func TestOpenAnswersReserveWhatTheyHold(t *testing.T) {
	f := newAnswerFixture(t, 3*mib)
	_, err := f.base.CreateNode(t.Context(), &storage.Node{ID: "nornic:x", Labels: []string{"Shared"}, Properties: map[string]any{"v": strings.Repeat("x", 950_000)}})
	require.NoError(t, err)
	conn := openBoltTestConn(t, f.port)
	// The last message's own reservation goes just after its answer.
	reserves := func(least, most int64, what string) {
		t.Helper()
		var reserved int64
		require.Eventually(t, func() bool { reserved = f.policy.Reserved(); return reserved >= least && reserved <= most }, 10*time.Second, time.Millisecond, what)
	}
	for _, query := range []string{"MATCH (n:Shared) UNWIND range(1, 4) AS i RETURN n", "MATCH (n:Shared) UNWIND range(1, 4) AS i RETURN n ORDER BY i"} {
		beginExplicitTransaction(t, conn, nil)
		require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, query))
		reserves(950_000, 953_000, query)
		require.Equal(t, "4 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
		require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
		reserves(0, 0, query)
	}
	beginExplicitTransaction(t, conn, nil)
	for range 100 {
		require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "UNWIND [1] AS i RETURN i"))
	}
	reserves(100, 100*200, "100 answers of one number")
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
}
