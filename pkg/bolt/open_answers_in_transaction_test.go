package bolt

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// openAnswerStep is one message of a conversation and what it is answered with:
// "<records> <SUCCESS|SUCCESS more|IGNORED|failure code>".
type openAnswerStep struct {
	send string // BEGIN, COMMIT, ROLLBACK, RESET, "PULL n [qid]", "DISCARD n [qid]", or a statement
	want string
}

const (
	openAnswerRead  = "MATCH (n:OpenAnswer) RETURN n.k AS k"
	openAnswerFails = "UNWIND range(1, 5000) AS i RETURN 10 / (i - 2000) AS x"
)

// openAnswerConversations is what Neo4j 5.26 does with answers that are still
// open in an explicit transaction. The nodes have k = 0..2999.
var openAnswerConversations = []struct {
	name  string
	steps []openAnswerStep
}{
	{"a write after an open answer is not in it", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerRead, "0 SUCCESS"}, {"PULL 10 0", "10 SUCCESS more"},
		{"UNWIND range(1, 50) AS i CREATE (:OpenAnswer {k: -1})", "0 SUCCESS"}, {"PULL -1 1", "0 SUCCESS"},
		{"PULL -1 0", "2990 SUCCESS"}, {openAnswerRead, "0 SUCCESS"}, {"PULL -1", "3050 SUCCESS"}, {"ROLLBACK", "0 SUCCESS"},
	}},
	{"two answers in turn", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerRead, "0 SUCCESS"}, {"PULL 1500 0", "1500 SUCCESS more"},
		{openAnswerRead, "0 SUCCESS"}, {"PULL 1200 1", "1200 SUCCESS more"}, {"PULL 1000 0", "1000 SUCCESS more"},
		{"PULL -1 1", "1800 SUCCESS"}, {"PULL -1 0", "500 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
	}},
	{"COMMIT with an open answer", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"CREATE (:OpenAnswer {k: -2})", "0 SUCCESS"}, {"PULL -1", "0 SUCCESS"},
		{openAnswerRead, "0 SUCCESS"}, {"PULL 10", "10 SUCCESS more"}, {"COMMIT", "0 SUCCESS"},
		{"MATCH (n:OpenAnswer {k: -2}) RETURN n.k", "0 SUCCESS"}, {"PULL -1", "1 SUCCESS"},
	}},
	{"ROLLBACK with an open answer", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerRead, "0 SUCCESS"}, {"PULL 10", "10 SUCCESS more"}, {"ROLLBACK", "0 SUCCESS"},
		{"RETURN 1", "0 SUCCESS"}, {"PULL -1", "1 SUCCESS"},
	}},
	{"RESET with an open answer", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerRead, "0 SUCCESS"}, {"PULL 10", "10 SUCCESS more"}, {"RESET", "0 SUCCESS"},
		{"RETURN 1", "0 SUCCESS"}, {"PULL -1", "1 SUCCESS"},
	}},
	{"DISCARD of an open answer", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerRead, "0 SUCCESS"}, {"PULL 10", "10 SUCCESS more"}, {"DISCARD -1 0", "0 SUCCESS"},
		{openAnswerRead, "0 SUCCESS"}, {"DISCARD 2000", "0 SUCCESS more"}, {"PULL -1", "1000 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
	}},
	{"an error past the rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerFails, "0 SUCCESS"}, {"PULL 1000", "1000 SUCCESS more"},
		{"PULL -1", "999 Neo.ClientError.Statement.ArithmeticError"}, {"COMMIT", "0 IGNORED"}, {"RESET", "0 SUCCESS"},
	}},
	{"an error in an answer that stays open", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerFails, "0 SUCCESS"}, {"PULL 1000 0", "1000 SUCCESS more"},
		{"RETURN 1", "0 SUCCESS"}, {"PULL -1 1", "1 SUCCESS"},
		{"PULL -1 0", "999 Neo.ClientError.Statement.ArithmeticError"}, {"COMMIT", "0 IGNORED"}, {"RESET", "0 SUCCESS"},
	}},
	{"no row outside SKIP and LIMIT is computed", []openAnswerStep{
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 1500) AS a LIMIT 1100", "0 SUCCESS"}, {"PULL -1", "1100 SUCCESS"},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 1500) AS a LIMIT 1000", "0 SUCCESS"}, {"PULL -1", "1000 SUCCESS"},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 10) AS a SKIP 11", "0 SUCCESS"}, {"PULL -1", "1989 SUCCESS"},
		{"UNWIND range(1, 2000) AS i RETURN *, 1 / (i - 10) AS a SKIP 11", "0 SUCCESS"}, {"PULL -1", "1989 SUCCESS"},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 10) AS a SKIP 11 LIMIT 5", "0 SUCCESS"}, {"PULL -1", "5 SUCCESS"},
		{"UNWIND range(1, 2000) AS i WITH 1 / (i - 10) AS a SKIP 11 RETURN a", "0 SUCCESS"}, {"PULL -1", "1989 SUCCESS"},
		{"UNWIND range(1, 2000) AS i WITH 1 / (i - 10) AS a SKIP 11 WHERE a = 0 RETURN a", "0 SUCCESS"}, {"PULL -1", "1989 SUCCESS"},
		{"UNWIND range(1, 2000) AS i WITH *, 1 / (i - 10) AS a SKIP 11 LIMIT 3 RETURN i, a", "0 SUCCESS"}, {"PULL -1", "3 SUCCESS"},
		{"UNWIND range(1, 2000) AS i WITH 1 / (i - 1500) AS a LIMIT 1100 RETURN a", "0 SUCCESS"}, {"PULL -1", "1100 SUCCESS"},
		{"UNWIND range(1, 2000) AS i RETURN * SKIP 10 LIMIT 1100", "0 SUCCESS"}, {"PULL -1", "1100 SUCCESS"},
		{"UNWIND range(1, 20) AS i RETURN * SKIP 30", "0 SUCCESS"}, {"PULL -1", "0 SUCCESS"},
		{"UNWIND range(1, 2000) AS i RETURN 1 / (i - 1500) AS a LIMIT 1500", "0 SUCCESS"}, {"PULL -1", "1499 Neo.ClientError.Statement.ArithmeticError"}, {"RESET", "0 SUCCESS"},
	}},
	{"the summary comes with the last of 999 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 999) AS i RETURN i", "0 SUCCESS"}, {"PULL 999", "999 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 999) AS i RETURN i", "0 SUCCESS"}, {"PULL 999", "999 SUCCESS"},
	}},
	{"the summary comes with the last of 1000 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 1000) AS i RETURN i", "0 SUCCESS"}, {"PULL 1000", "1000 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 1000) AS i RETURN i", "0 SUCCESS"}, {"PULL 1000", "1000 SUCCESS"},
	}},
	{"the summary comes with the last of 1001 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 1001) AS i RETURN i", "0 SUCCESS"}, {"PULL 1001", "1001 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 1001) AS i RETURN i", "0 SUCCESS"}, {"PULL 1001", "1001 SUCCESS"},
	}},
	{"the summary comes with the last of 1002 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 1002) AS i RETURN i", "0 SUCCESS"}, {"PULL 1002", "1002 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 1002) AS i RETURN i", "0 SUCCESS"}, {"PULL 1002", "1002 SUCCESS"},
	}},
	{"the summary comes with the last of 2000 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 2000) AS i RETURN i", "0 SUCCESS"}, {"PULL 2000", "2000 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 2000) AS i RETURN i", "0 SUCCESS"}, {"PULL 2000", "2000 SUCCESS"},
	}},
	{"the summary comes with the last of 2001 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 2001) AS i RETURN i", "0 SUCCESS"}, {"PULL 2001", "2001 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 2001) AS i RETURN i", "0 SUCCESS"}, {"PULL 2001", "2001 SUCCESS"},
	}},
	{"the summary comes with the last of 2002 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 2002) AS i RETURN i", "0 SUCCESS"}, {"PULL 2002", "2002 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 2002) AS i RETURN i", "0 SUCCESS"}, {"PULL 2002", "2002 SUCCESS"},
	}},
	{"the summary comes with the last of 3001 rows", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 3001) AS i RETURN i", "0 SUCCESS"}, {"PULL 3001", "3001 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
		{"UNWIND range(1, 3001) AS i RETURN i", "0 SUCCESS"}, {"PULL 3001", "3001 SUCCESS"},
	}},
	{"PULL up to the row before an error", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerFails, "0 SUCCESS"}, {"PULL 1999", "1999 SUCCESS more"}, {"PULL 1", "0 Neo.ClientError.Statement.ArithmeticError"}, {"RESET", "0 SUCCESS"},
	}},
	{"DISCARD up to the last row", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {"UNWIND range(1, 2001) AS i RETURN i", "0 SUCCESS"}, {"PULL 1", "1 SUCCESS more"}, {"DISCARD 2000", "0 SUCCESS"}, {"COMMIT", "0 SUCCESS"},
	}},
	{"COMMIT before the error is reached", []openAnswerStep{
		{"BEGIN", "0 SUCCESS"}, {openAnswerFails, "0 SUCCESS"}, {"PULL 1000 0", "1000 SUCCESS more"}, {"COMMIT", "0 SUCCESS"},
	}},
}

// TestOpenAnswersInATransaction runs the conversations against this server, or
// against the reference server that NEO4J_URI names.
func TestOpenAnswersInATransaction(t *testing.T) {
	open := openAnswerServer(t)
	for _, conversation := range openAnswerConversations {
		t.Run(conversation.name, func(t *testing.T) {
			conn := open(t)
			for _, statement := range []string{"MATCH (n:OpenAnswer) DETACH DELETE n", "UNWIND range(0, 2999) AS i CREATE (:OpenAnswer {k: i})"} {
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, statement))
				require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
			}
			for number, step := range conversation.steps {
				got := openAnswerSay(t, conn, step.send)
				t.Logf("%-60s %s", step.send, got)
				if got != step.want {
					t.Errorf("step %d, %s: %s, want %s", number, step.send, got, step.want)
				}
			}
		})
	}
}

// TestContentsOfOpenAnswers reads two open answers of a transaction in turn and
// compares what is in them: columns, statement numbers, values, order, and the
// summary. The expectations hold for Neo4j 5.26.30, which NEO4J_URI can name.
func TestContentsOfOpenAnswers(t *testing.T) {
	const first = "UNWIND range(1, 3000) AS i RETURN i, toString(i) + '!' AS s, [i, i * 2] AS l, {a: i, b: [i]} AS m, i / 2.0 AS f, null AS e"
	const second = "UNWIND range(1, 3000) AS i WITH i, i % 7 AS r RETURN r, i ORDER BY r DESC, i SKIP 3 LIMIT 1200"
	firstRows := func(from, to int64) (rows [][]any) {
		for i := from; i <= to; i++ {
			rows = append(rows, []any{i, fmt.Sprint(i) + "!", []any{i, 2 * i}, map[string]any{"a": i, "b": []any{i}}, float64(i) / 2, nil})
		}
		return rows
	}
	var secondRows [][]any
	for r := int64(6); r >= 0; r-- {
		for i := int64(1); i <= 3000; i++ {
			if i%7 == r {
				secondRows = append(secondRows, []any{r, i})
			}
		}
	}
	secondRows = secondRows[3:1203]

	conn := openAnswerServer(t)(t)
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "BEGIN"))
	run := func(statement string, qid int64, columns ...any) {
		t.Helper()
		require.NoError(t, sendNeo4jTransactionOracleRun(conn, statement))
		_, answer, failure := readBatch(t, conn)
		require.Empty(t, failure)
		require.Equal(t, columns, answer["fields"])
		require.Equal(t, qid, answer["qid"])
		require.Contains(t, answer, "t_first")
	}
	pull := func(n, qid int64, more bool, want [][]any) {
		t.Helper()
		require.NoError(t, SendMessage(conn, append([]byte{0xB1, MsgPull}, encodePackStreamMap(map[string]any{"n": n, "qid": qid})...)))
		rows, summary, failure := readBatch(t, conn)
		require.Empty(t, failure)
		require.Equal(t, want, rows)
		if more {
			require.Equal(t, map[string]any{"has_more": true}, summary)
			return
		}
		require.NotContains(t, summary, "has_more")
		require.Equal(t, "r", summary["type"])
		require.Contains(t, summary, "t_last")
		require.Contains(t, summary, "db")
		require.NotContains(t, summary, "stats")
	}
	run(first, 0, "i", "s", "l", "m", "f", "e")
	pull(1500, 0, true, firstRows(1, 1500))
	run(second, 1, "r", "i")
	pull(1000, 1, true, secondRows[:1000])
	pull(700, 0, true, firstRows(1501, 2200))
	pull(200, 1, false, secondRows[1000:])
	pull(-1, 0, false, firstRows(2201, 3000))
	run(first, 2, "i", "s", "l", "m", "f", "e")
	pull(-1, 2, false, firstRows(1, 3000))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
}

// openAnswerServer connects to a server of this package, or to the reference
// server that NEO4J_URI names.
func openAnswerServer(t *testing.T) func(t *testing.T) net.Conn {
	open := func(t *testing.T) net.Conn {
		_, port := startBoltIntegrationServer(t, nor213BoltStore(t, false), boltIntegrationExplicitTx)
		return openBoltTestConn(t, port)
	}
	if uri := os.Getenv("NEO4J_URI"); uri != "" {
		reference, err := url.Parse(uri)
		require.NoError(t, err)
		open = func(t *testing.T) net.Conn {
			conn, err := net.DialTimeout("tcp", reference.Host, 5*time.Second)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			require.NoError(t, PerformHandshake(conn))
			require.NoError(t, SendHello(t, conn, map[string]string{"user_agent": "nornicdb-reference/1", "scheme": "basic",
				"principal": os.Getenv("NEO4J_USERNAME"), "credentials": os.Getenv("NEO4J_PASSWORD")}))
			metadata, err := AssertSuccess(t, conn)
			require.NoError(t, err)
			t.Logf("reference: %v", metadata["server"])
			return conn
		}
	}
	return open
}

// openAnswerSay sends one message and reads its whole answer.
func openAnswerSay(t *testing.T, conn net.Conn, say string) string {
	t.Helper()
	word, _, _ := strings.Cut(say, " ")
	switch word {
	case "BEGIN":
		require.NoError(t, SendMessage(conn, append([]byte{0xB1, MsgBegin}, encodePackStreamMap(map[string]any{})...)))
	case "COMMIT":
		require.NoError(t, SendCommit(t, conn))
	case "ROLLBACK":
		require.NoError(t, SendRollback(t, conn))
	case "RESET":
		require.NoError(t, SendReset(t, conn))
	case "PULL", "DISCARD":
		n, qid, kind := int64(0), int64(-1), byte(MsgPull)
		_, _ = fmt.Sscanf(say, word+" %d %d", &n, &qid)
		if word == "DISCARD" {
			kind = MsgDiscard
		}
		options := map[string]any{"n": n}
		if qid >= 0 {
			options["qid"] = qid
		}
		require.NoError(t, SendMessage(conn, append([]byte{0xB1, kind}, encodePackStreamMap(options)...)))
	default:
		require.NoError(t, sendNeo4jTransactionOracleRun(conn, say))
	}
	records, success, failure := readBatch(t, conn)
	switch {
	case failure != "":
		return fmt.Sprintf("%d %s", len(records), failure)
	case success["has_more"] == true:
		return fmt.Sprintf("%d SUCCESS more", len(records))
	}
	return fmt.Sprintf("%d SUCCESS", len(records))
}
